//! Backup session: receives the files and chunks of one backup.
//!
//! The backup becomes visible only in `finish`. Until then any error ends it:
//! the session refuses everything else and its files are removed.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use aws_lc_rs::rand;
use hyper::body::Incoming;
use hyper::{Method, Request, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Mutex as AsyncMutex, SemaphorePermit, watch};
use tracing::{info, warn};

use crate::api::{App, GroupLock};
use crate::auth::now;
use crate::format::{
    Blob, Digest, DynamicIndex, FIXED_CHUNK_SIZE, FixedIndex, MANIFEST_NAME, MAX_CHUNK_SIZE,
    MAX_ENCODED_SIZE, MAX_IMAGE_SIZE, MAX_INDEX_SIZE, Manifest, ManifestFile, UNENCRYPTED_ERROR,
    check_chunk, check_index, image_size, index_chunks, is_never_encrypted, parse_digest, sha256,
};
use crate::http::{
    ApiError, ApiResult, Params, discard_body, number, param, query_params, read_body,
    reply_binary, reply_data,
};
use crate::index::Entry;
use crate::repo::{InUse, Upload};
use crate::server::Reply;
use crate::sftp;
use crate::snapshot::{Snapshot, check_file_name};

/// Clients send some 100 chunks at a time, which takes about 10 KiB.
const MAX_APPEND_BODY: usize = 256 * 1024;
const MAX_WRITERS: usize = 64;
/// Chunks to look up at once, so that other queries get their turn.
const LOOKUP_BATCH: usize = 10_000;
/// How long a client may take to notice that its backup failed.
const FAILED_SESSION_GRACE: Duration = Duration::from_secs(10);

/// How long to wait for the rest of a request that failed already. Shorter than
/// the grace period, so that the reply still arrives.
const REJECTED_BODY_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a new backup waits for another one of the same group to end.
const LOCK_TIMEOUT: Duration = Duration::from_secs(3);

pub struct Backup {
    app: Arc<App>,
    snapshot: Snapshot,
    upload: Upload,
    /// The backup that this one continues.
    previous: Option<Snapshot>,
    /// Given up as soon as the backup is finished. The client may then delete
    /// the previous one before it closes the session.
    locks: Mutex<Option<(GroupLock, Option<InUse>)>>,
    started: Instant,
    content: Mutex<Content>,
    /// The first error. It never goes away again.
    failure: watch::Sender<Option<String>>,
    /// Held by `finish` and `end`, so that they cannot overlap.
    stage: AsyncMutex<Stage>,
    received: AtomicU64,
    stored: AtomicU64,
}

#[derive(PartialEq, Eq)]
enum Stage {
    Open,
    Finished,
    Ended,
}

#[derive(Default)]
struct Content {
    writers: HashMap<u64, Writer>,
    last_writer: u64,
    /// Size of the content of chunks that were uploaded or belong to the
    /// previous backup, except for those of the usual size.
    chunk_sizes: HashMap<Digest, u64>,
    /// Indexes of the previous backup whose chunks were looked up.
    checked_indexes: HashSet<String>,
    /// Names of files that are complete or being written.
    names: HashSet<String>,
    files: HashMap<String, StoredFile>,
    /// Raw `index.json.blob`, stored last.
    manifest: Option<Vec<u8>>,
}

struct StoredFile {
    size: u64,
    checksum: Digest,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Append {
    wid: u64,
    digest_list: Vec<String>,
    offset_list: Vec<u64>,
}

impl Backup {
    pub async fn start(app: Arc<App>, params: &Params) -> Result<Arc<Self>, ApiError> {
        let snapshot = Snapshot::from_params(params)?;
        let group = &snapshot.group;
        // One that has just failed may still be cleaning up.
        let waiting = Instant::now();
        let lock = loop {
            match app.lock_group(group) {
                Some(lock) => break lock,
                None if waiting.elapsed() < LOCK_TIMEOUT => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                None => return Err(anyhow!("another backup of {group} is running").into()),
            }
        };
        let (upload, in_use) = app.repo.begin(&snapshot).await?;
        let previous = in_use.as_ref().map(|in_use| in_use.snapshot.clone());
        match &previous {
            Some(previous) => info!("{snapshot}: backup started, the previous one is {previous}"),
            None => info!("{snapshot}: first backup started"),
        }
        Ok(Arc::new(Self {
            app,
            snapshot,
            upload,
            previous,
            locks: Mutex::new(Some((lock, in_use))),
            started: Instant::now(),
            content: Mutex::default(),
            failure: watch::Sender::new(None),
            stage: AsyncMutex::new(Stage::Open),
            received: AtomicU64::new(0),
            stored: AtomicU64::new(0),
        }))
    }

    /// Serves the session until the client leaves, then cleans up.
    pub async fn run(self: Arc<Self>, session: impl Future<Output = hyper::Result<()>>) {
        let given_up = async {
            self.failed().await;
            tokio::time::sleep(FAILED_SESSION_GRACE).await;
        };
        // Clients hang up without a goodbye, so the result means nothing.
        tokio::select! {
            _ = session => {}
            () = given_up => {}
        }
        self.end().await;
    }

    /// Removes the backup unless it was finished.
    pub async fn end(&self) {
        let mut stage = self.stage.lock().await;
        if *stage == Stage::Open {
            *stage = Stage::Ended;
            self.fail("the client left before the backup was finished");
            self.app.repo.discard(&self.upload).await;
        }
    }

    pub async fn handle(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply, Infallible> {
        let (head, mut body) = req.into_parts();
        let req = Request::from_parts(head, ());
        let result = tokio::select! {
            biased;
            err = self.failed() => Err(err),
            result = self.route(&req, &mut body) => result,
        };
        let err = match result {
            Ok(reply) => return Ok(reply),
            Err(err) => err,
        };
        match *req.method() {
            // QEMU asks for the previous backup without knowing if there is one.
            Method::GET if self.previous.is_none() => {}
            // Clients then do without it. An outage has already ended the backup.
            Method::GET => warn!("{}: {}", self.snapshot, err.message),
            _ => self.fail(&err.message),
        }
        // A reply before the end of the request resets the stream, and clients
        // still sending then report the reset instead of our message.
        let _ = tokio::time::timeout(REJECTED_BODY_TIMEOUT, discard_body(&mut body)).await;
        Ok(err.reply())
    }

    async fn route(self: &Arc<Self>, req: &Request<()>, body: &mut Incoming) -> ApiResult {
        let params = query_params(req);
        match (req.method(), req.uri().path()) {
            (&Method::POST, "/blob") => self.blob(&params, body).await,
            (&Method::POST, "/fixed_index") => {
                Ok(reply_data(self.create_image(&params).await?.into()))
            }
            (&Method::POST, "/dynamic_index") => {
                Ok(reply_data(self.create_archive(&params)?.into()))
            }
            (&Method::POST, "/fixed_chunk") => {
                self.chunk(&params, body, FIXED_CHUNK_SIZE as usize).await
            }
            (&Method::POST, "/dynamic_chunk") => self.chunk(&params, body, MAX_CHUNK_SIZE).await,
            (&Method::PUT, "/fixed_index" | "/dynamic_index") => self.append(body).await,
            (&Method::POST, "/fixed_close" | "/dynamic_close") => self.close(&params).await,
            (&Method::POST, "/finish") => {
                // Must not stop halfway if the client disconnects.
                let backup = self.clone();
                let finish = tokio::spawn(async move { backup.finish().await });
                finish.await.context("finish")??;
                Ok(reply_data(Value::Null))
            }
            (&Method::GET, "/previous_backup_time") => {
                let time = self.previous.as_ref().map(|previous| previous.time);
                Ok(reply_data(json!(time)))
            }
            (&Method::GET, "/previous") => self.download_previous(&params).await,
            (method, path) => Err(ApiError::not_found(format!(
                "{method} {path} is not supported"
            ))),
        }
    }

    /// Hands out a file of the previous backup. Clients do not upload chunks that
    /// they find there.
    async fn download_previous(&self, params: &Params) -> ApiResult {
        let name = param(params, "archive-name")?;
        check_file_name(name)?;
        if !name.ends_with(".blob") {
            return Ok(reply_binary(self.previous_index(name).await?));
        }
        let data = self.load_previous(name, MAX_ENCODED_SIZE as u64).await?;
        if name == MANIFEST_NAME {
            // QEMU decides after this whether to send only what was written
            // since. If an index then turned out to be unusable, the backup
            // would fail. Without a manifest it reads the whole disk.
            for file in Manifest::parse(&data)?.0.files {
                if !file.filename.ends_with(".blob") {
                    self.previous_index(&file.filename).await?;
                }
            }
        }
        Ok(reply_binary(data))
    }

    /// Reads an index of the previous backup and takes note of its chunks.
    async fn previous_index(&self, name: &str) -> Result<Vec<u8>> {
        check_file_name(name)?;
        let raw = self.load_previous(name, MAX_INDEX_SIZE).await?;
        // Hashing takes a while, keep it off the async threads.
        let checked = tokio::task::spawn_blocking({
            let name = name.to_string();
            move || check_index(&name, &raw).map(|()| raw)
        });
        let raw = checked
            .await
            .context("checking an index")?
            .with_context(|| format!("previous {name} is damaged"))?;
        // This takes seconds per TiB, and QEMU needs each index three times.
        if self.content().checked_indexes.contains(name) {
            return Ok(raw);
        }

        // The size of an image is not covered by the checksum in the index.
        let size: u64 = index_chunks(&raw).map(|(_, size)| size).sum();
        let file = self.previous_file(name).await?;
        ensure!(
            file.size == size && file.csum == hex::encode(&raw[32..64]),
            "previous {name} is damaged: it differs from the manifest"
        );
        let mut chunks = index_chunks(&raw);
        loop {
            let batch: Vec<_> = chunks.by_ref().take(LOOKUP_BATCH).collect();
            if batch.is_empty() {
                break;
            }
            let digests = batch.iter().map(|(digest, _)| *digest).collect();
            if let Some(digest) = self.app.index.missing_chunk(digests).await? {
                bail!("previous {name} lacks chunk {}", hex::encode(digest));
            }
            let unusual = batch
                .into_iter()
                .filter(|(_, size)| *size != FIXED_CHUNK_SIZE);
            self.content().chunk_sizes.extend(unusual);
        }
        drop(chunks);
        self.content().checked_indexes.insert(name.to_string());
        Ok(raw)
    }

    fn previous(&self) -> Result<&Snapshot> {
        self.previous.as_ref().context("no previous backup")
    }

    /// What the manifest of the previous backup says about a file.
    async fn previous_file(&self, name: &str) -> Result<ManifestFile> {
        let entry = self.app.index.snapshot(self.previous()?).await?;
        let manifest: Manifest = serde_json::from_slice(&entry.context("deleted")?.manifest)?;
        let mut files = manifest.files.into_iter();
        files
            .find(|file| file.filename == name)
            .with_context(|| format!("the previous backup has no {name}"))
    }

    async fn load_previous(&self, name: &str, limit: u64) -> Result<Vec<u8>> {
        let result = self.app.repo.load_file(self.previous()?, name, limit).await;
        // Clients would go on without the previous backup, only to fail later.
        if let Err(err) = &result
            && err
                .downcast_ref::<sftp::Error>()
                .is_some_and(sftp::Error::is_outage)
        {
            self.fail(&format!("{err:#}"));
        }
        result
    }

    async fn blob(&self, params: &Params, body: &mut Incoming) -> ApiResult {
        let name = param(params, "file-name")?;
        check_file_name(name)?;
        if !name.ends_with(".blob") {
            return Err(anyhow!("{name:?} is not a blob").into());
        }
        let (_memory, data) = self.receive(params, body).await?;
        let blob = Blob::parse(&data).with_context(|| name.to_string())?;
        if self.app.require_encryption && !blob.encrypted && !is_never_encrypted(name) {
            return Err(anyhow!(UNENCRYPTED_ERROR).into());
        }
        self.reserve_name(name)?;
        if name == MANIFEST_NAME {
            self.content().manifest = Some(data);
        } else {
            self.store_file(name, &data, data.len() as u64, sha256(&data))
                .await?;
        }
        Ok(reply_data(Value::Null))
    }

    async fn chunk(&self, params: &Params, body: &mut Incoming, limit: usize) -> ApiResult {
        let digest = parse_digest(param(params, "digest")?)?;
        let size: usize = number(params, "size")?;
        let encoded_size: usize = number(params, "encoded-size")?;
        let wid: u64 = number(params, "wid")?;
        if !(1..=limit).contains(&size) {
            return Err(anyhow!("invalid chunk size {size}").into());
        }
        if !self.content().writers.contains_key(&wid) {
            return Err(anyhow!("no such writer {wid}").into());
        }

        let received = if self.app.index.has_chunk(digest).await? {
            discard_body(body).await?
        } else {
            let (_memory, data) = self.receive(params, body).await?;
            let encrypt = self.app.require_encryption;
            // Hashing takes a while, keep it off the async threads.
            let checked = tokio::task::spawn_blocking(move || {
                check_chunk(&data, &digest, size, encrypt).map(|()| data)
            });
            let data = checked
                .await
                .context("checking a chunk")?
                .with_context(|| format!("chunk {}", hex::encode(digest)))?;
            self.app.repo.store_chunk(&digest, &data).await?;
            self.stored.fetch_add(data.len() as u64, Ordering::Relaxed);
            data.len()
        };
        if received != encoded_size {
            return Err(anyhow!("got {received} instead of {encoded_size} bytes").into());
        }
        self.received.fetch_add(received as u64, Ordering::Relaxed);
        if size as u64 != FIXED_CHUNK_SIZE {
            self.content().chunk_sizes.insert(digest, size as u64);
        }
        Ok(reply_data(hex::encode(digest).into()))
    }

    /// Waits until there is memory for the body, then reads it.
    async fn receive(
        &self,
        params: &Params,
        body: &mut Incoming,
    ) -> Result<(SemaphorePermit<'_>, Vec<u8>)> {
        let size: usize = number(params, "encoded-size")?;
        ensure!(size <= MAX_ENCODED_SIZE, "encoded-size {size} is too large");
        let kib = size.div_ceil(1024) as u32;
        let memory = self.app.chunk_memory.acquire_many(kib).await?;
        let data = read_body(body, size, size).await?;
        ensure!(
            data.len() == size,
            "got {} instead of {size} bytes",
            data.len()
        );
        Ok((memory, data))
    }

    async fn create_image(&self, params: &Params) -> Result<u64> {
        let name = param(params, "archive-name")?;
        check_file_name(name)?;
        ensure!(name.ends_with(".fidx"), "{name:?} is not a disk image");
        let size = match params.contains_key("size") {
            true => Some(number(params, "size")?),
            false => None,
        };
        let writer = match params.get("reuse-csum") {
            Some(checksum) => {
                let size = size.context("incremental backups need the size")?;
                let raw = self.previous_index(name).await?;
                ImageWriter::from_previous(name, size, raw, parse_digest(checksum)?)?
            }
            None => ImageWriter::new(name, size)?,
        };
        self.add_writer(name, Writer::Image(writer))
    }

    fn create_archive(&self, params: &Params) -> Result<u64> {
        let name = param(params, "archive-name")?;
        check_file_name(name)?;
        ensure!(name.ends_with(".didx"), "{name:?} is not an archive");
        self.add_writer(name, Writer::Archive(ArchiveWriter::new(name)))
    }

    fn add_writer(&self, name: &str, writer: Writer) -> Result<u64> {
        self.reserve_name(name)?;
        let mut content = self.content();
        ensure!(content.writers.len() < MAX_WRITERS, "too many open files");
        content.last_writer += 1;
        let wid = content.last_writer;
        content.writers.insert(wid, writer);
        Ok(wid)
    }

    async fn append(&self, body: &mut Incoming) -> ApiResult {
        let body = read_body(body, 0, MAX_APPEND_BODY).await?;
        let append: Append = serde_json::from_slice(&body).context("invalid request")?;
        if append.digest_list.len() != append.offset_list.len() {
            return Err(anyhow!("digest-list and offset-list differ in length").into());
        }
        let digests = append.digest_list.iter();
        let digests: Vec<Digest> = digests
            .map(|text| parse_digest(text))
            .collect::<Result<_>>()?;
        if let Some(digest) = self.app.index.missing_chunk(digests.clone()).await? {
            return Err(anyhow!("no such chunk {}", hex::encode(digest)).into());
        }

        let mut content = self.content();
        let Content {
            writers,
            chunk_sizes,
            ..
        } = &mut *content;
        let writer = writers.get_mut(&append.wid).context("no such writer")?;
        for (digest, offset) in digests.iter().zip(append.offset_list) {
            let size = *chunk_sizes.get(digest).unwrap_or(&FIXED_CHUNK_SIZE);
            match writer {
                Writer::Image(writer) => writer.set(offset, size, digest)?,
                Writer::Archive(writer) => writer.push(offset, size, digest)?,
            }
        }
        Ok(reply_data(Value::Null))
    }

    async fn close(&self, params: &Params) -> ApiResult {
        let wid: u64 = number(params, "wid")?;
        let count: u64 = number(params, "chunk-count")?;
        let size: u64 = number(params, "size")?;
        let checksum = parse_digest(param(params, "csum")?)?;

        let writer = self.content().writers.remove(&wid);
        let writer = writer.context("no such writer")?;
        let (name, closed) = match writer {
            Writer::Image(writer) => (writer.name.clone(), writer.close(count, size)),
            Writer::Archive(writer) => (writer.name.clone(), writer.close(count, size)),
        };
        let (index, real_checksum, size) = closed.with_context(|| format!("closing {name}"))?;
        if real_checksum != checksum {
            return Err(anyhow!("{name}: wrong checksum").into());
        }
        self.store_file(&name, &index, size, checksum).await?;
        Ok(reply_data(Value::Null))
    }

    async fn store_file(&self, name: &str, data: &[u8], size: u64, checksum: Digest) -> Result<()> {
        self.app.repo.store_file(&self.upload, name, data).await?;
        let file = StoredFile { size, checksum };
        self.content().files.insert(name.to_string(), file);
        Ok(())
    }

    /// Checks that the backup is complete and makes it visible.
    async fn finish(&self) -> Result<()> {
        let mut stage = self.stage.lock().await;
        ensure!(*stage == Stage::Open, "the backup has already ended");
        if let Some(failure) = &*self.failure.borrow() {
            bail!("{failure}");
        }
        let (raw, manifest) = self.check_complete()?;
        let entry = Entry {
            snapshot: self.snapshot.clone(),
            owner: self.app.owner().to_string(),
            manifest,
            manifest_size: raw.len() as u64,
            protected: false,
            has_log: false,
        };
        let repo = &self.app.repo;
        repo.store_file(&self.upload, MANIFEST_NAME, &raw).await?;
        repo.publish(&self.upload, entry).await?;
        *stage = Stage::Finished;
        let locks = self.locks.lock();
        drop(locks.unwrap_or_else(PoisonError::into_inner).take());
        info!(
            "{}: backup finished in {} s, received {} MiB, stored {} MiB",
            self.snapshot,
            self.started.elapsed().as_secs(),
            self.received.load(Ordering::Relaxed) >> 20,
            self.stored.load(Ordering::Relaxed) >> 20,
        );
        Ok(())
    }

    /// Compares the manifest with what was uploaded. Returns it raw and decoded.
    fn check_complete(&self) -> Result<(Vec<u8>, Vec<u8>)> {
        let content = self.content();
        ensure!(content.writers.is_empty(), "there are unfinished files");
        ensure!(!content.files.is_empty(), "the backup is empty");
        let raw = content.manifest.clone().context("no manifest")?;
        let (manifest, json) = Manifest::parse(&raw)?;

        let group = &self.snapshot.group;
        ensure!(
            manifest.backup_type == group.kind
                && manifest.backup_id == group.id
                && manifest.backup_time == self.snapshot.time,
            "the manifest belongs to another backup"
        );
        for file in &manifest.files {
            let name = &file.filename;
            let stored = content
                .files
                .get(name)
                .with_context(|| format!("{name} was not uploaded"))?;
            ensure!(
                file.size == stored.size && file.csum == hex::encode(stored.checksum),
                "{name} differs from the manifest"
            );
            ensure!(
                !self.app.require_encryption
                    || file.crypt_mode == "encrypt"
                    || is_never_encrypted(name),
                UNENCRYPTED_ERROR
            );
        }
        ensure!(
            manifest.files.len() == content.files.len(),
            "the manifest does not list all files"
        );
        Ok((raw, json))
    }

    fn reserve_name(&self, name: &str) -> Result<()> {
        ensure!(
            self.content().names.insert(name.to_string()),
            "{name} was already uploaded"
        );
        Ok(())
    }

    fn fail(&self, message: &str) {
        self.failure.send_if_modified(|failure| {
            if failure.is_some() {
                return false;
            }
            warn!("{}: backup failed: {message}", self.snapshot);
            *failure = Some(message.to_string());
            true
        });
    }

    /// Resolves once the backup has failed.
    async fn failed(&self) -> ApiError {
        let mut failure = self.failure.subscribe();
        let message = match failure.wait_for(Option::is_some).await {
            Ok(message) => message.clone().unwrap_or_default(),
            // Cannot happen, the sender is in `self`.
            Err(_) => String::new(),
        };
        ApiError::new(StatusCode::BAD_REQUEST, message)
    }

    fn content(&self) -> MutexGuard<'_, Content> {
        self.content.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

enum Writer {
    Image(ImageWriter),
    Archive(ArchiveWriter),
}

/// Collects the chunks of one archive, which come in order and in any size.
struct ArchiveWriter {
    name: String,
    index: DynamicIndex,
    count: u64,
    end: u64,
}

impl ArchiveWriter {
    fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
            index: DynamicIndex::default(),
            count: 0,
            end: 0,
        }
    }

    fn push(&mut self, offset: u64, size: u64, digest: &Digest) -> Result<()> {
        let name = &self.name;
        ensure!(
            offset == self.end,
            "{name}: chunk at {offset} instead of {}",
            self.end
        );
        self.end = offset.checked_add(size).context("offset out of range")?;
        self.count += 1;
        self.index
            .push(self.end, digest)
            .with_context(|| name.clone())
    }

    /// Returns the index file, its checksum and the size of the content.
    fn close(self, count: u64, size: u64) -> Result<(Vec<u8>, Digest, u64)> {
        ensure!(self.count == count, "got {} chunks", self.count);
        ensure!(self.end == size, "got {} bytes", self.end);
        ensure!(size > 0, "the archive is empty");
        let (index, checksum) = self.index.finish(random_uuid()?, now());
        Ok((index, checksum, size))
    }
}

/// Collects the chunks of one disk image.
struct ImageWriter {
    name: String,
    /// `None` if the client did not announce it.
    size: Option<u64>,
    index: FixedIndex,
    /// Which positions of `index` are set.
    present: Vec<bool>,
    /// Number of calls to `set`.
    count: u64,
    end: u64,
    /// End of the only chunk that may be smaller than the others.
    short_end: Option<u64>,
    /// Whether this started with the content of the previous backup.
    is_incremental: bool,
}

impl ImageWriter {
    fn new(name: &str, size: Option<u64>) -> Result<Self> {
        ensure!(
            size.is_none_or(|size| (1..=MAX_IMAGE_SIZE).contains(&size)),
            "{name}: unsupported size"
        );
        let chunks = size.unwrap_or(0).div_ceil(FIXED_CHUNK_SIZE) as usize;
        Ok(Self {
            name: name.to_string(),
            size,
            index: FixedIndex::with_capacity(chunks),
            present: vec![false; chunks],
            count: 0,
            end: 0,
            short_end: None,
            is_incremental: false,
        })
    }

    /// Starts with all chunks of the previous backup. `raw` is its index, already
    /// checked, and `checksum` what the client believes it to contain.
    fn from_previous(name: &str, size: u64, raw: Vec<u8>, checksum: Digest) -> Result<Self> {
        ensure!(
            raw[32..64] == checksum,
            "{name}: the previous backup is not the one that the client knows"
        );
        ensure!(
            image_size(&raw) == size,
            "{name}: the previous backup has another size"
        );
        Ok(Self {
            name: name.to_string(),
            size: Some(size),
            index: FixedIndex::from_file(raw),
            present: vec![true; size.div_ceil(FIXED_CHUNK_SIZE) as usize],
            count: 0,
            end: size,
            short_end: (!size.is_multiple_of(FIXED_CHUNK_SIZE)).then_some(size),
            is_incremental: true,
        })
    }

    fn set(&mut self, offset: u64, size: u64, digest: &Digest) -> Result<()> {
        let name = &self.name;
        let end = offset.checked_add(size).context("offset out of range")?;
        ensure!(
            offset.is_multiple_of(FIXED_CHUNK_SIZE) && (1..=FIXED_CHUNK_SIZE).contains(&size),
            "{name}: misplaced chunk at {offset} with {size} bytes"
        );
        ensure!(
            end <= self.size.unwrap_or(MAX_IMAGE_SIZE),
            "{name}: chunk at {offset} exceeds the image"
        );
        if size < FIXED_CHUNK_SIZE {
            ensure!(
                self.short_end.is_none_or(|other| other == end),
                "{name}: more than one small chunk"
            );
            self.short_end = Some(end);
        }
        let position = (offset / FIXED_CHUNK_SIZE) as usize;
        if self.present.len() <= position {
            self.present.resize(position + 1, false);
        }
        self.present[position] = true;
        self.index.set(position, digest);
        self.count += 1;
        self.end = self.end.max(end);
        Ok(())
    }

    /// Returns the index file, its checksum and the size of the content.
    fn close(self, count: u64, size: u64) -> Result<(Vec<u8>, Digest, u64)> {
        ensure!(self.count == count, "got {} chunks", self.count);
        // For an incremental backup the client gives the size of what it sent.
        let size = match self.is_incremental {
            true => self.end,
            false => size,
        };
        ensure!(
            size == self.end && self.size.is_none_or(|expected| expected == size),
            "got {} bytes",
            self.end
        );
        ensure!(size > 0, "the image is empty");
        ensure!(
            self.short_end.is_none_or(|end| end == size),
            "a chunk in the middle is too small"
        );
        ensure!(self.present.iter().all(|set| *set), "chunks are missing");
        let (index, checksum) = self.index.finish(size, random_uuid()?, now());
        Ok((index, checksum, size))
    }
}

fn random_uuid() -> Result<[u8; 16]> {
    let mut uuid = [0; 16];
    rand::fill(&mut uuid).context("no random numbers")?;
    Ok(uuid)
}

/// Session of `proxmox-backup-client benchmark`, which measures the network and
/// stores nothing.
pub async fn speedtest(req: Request<Incoming>) -> Result<Reply, Infallible> {
    let result = match (req.method(), req.uri().path()) {
        (&Method::POST, "/speedtest") => discard_body(&mut req.into_body())
            .await
            .map_err(ApiError::from),
        _ => Err(ApiError::not_found("not available in a benchmark")),
    };
    Ok(match result {
        Ok(size) => reply_data(json!(size)),
        Err(err) => err.reply(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const CHUNK: u64 = FIXED_CHUNK_SIZE;

    fn writer(size: Option<u64>) -> ImageWriter {
        ImageWriter::new("disk.img.fidx", size).unwrap()
    }

    #[test]
    fn collects_chunks_in_any_order() {
        for size in [Some(2 * CHUNK + 512), None] {
            let mut writer = writer(size);
            writer.set(2 * CHUNK, 512, &[3; 32]).unwrap();
            writer.set(0, CHUNK, &[1; 32]).unwrap();
            writer.set(CHUNK, CHUNK, &[2; 32]).unwrap();
            let (index, checksum, _) = writer.close(3, 2 * CHUNK + 512).unwrap();
            check_index("disk.img.fidx", &index).unwrap();
            assert_eq!(checksum, sha256(&[[1; 32], [2; 32], [3; 32]].concat()));
        }
    }

    #[test]
    fn refuses_misplaced_chunks() {
        let mut writer = writer(Some(2 * CHUNK));
        for (offset, size) in [
            (512, CHUNK),
            (0, CHUNK + 1),
            (0, 0),
            (2 * CHUNK, CHUNK),
            (u64::MAX - CHUNK + 1, CHUNK),
        ] {
            assert!(writer.set(offset, size, &[0; 32]).is_err());
        }
        assert!(ImageWriter::new("x.fidx", Some(0)).is_err());
        assert!(ImageWriter::new("x.fidx", Some(u64::MAX)).is_err());
    }

    #[test]
    fn continues_the_previous_image() {
        let size = 2 * CHUNK + 512;
        let mut writer = writer(Some(size));
        writer.set(0, CHUNK, &[1; 32]).unwrap();
        writer.set(CHUNK, CHUNK, &[2; 32]).unwrap();
        writer.set(2 * CHUNK, 512, &[3; 32]).unwrap();
        let (raw, checksum, _) = writer.close(3, size).unwrap();
        let next = |size, checksum| {
            ImageWriter::from_previous("disk.img.fidx", size, raw.clone(), checksum)
        };
        assert!(next(size, [0; 32]).is_err());
        assert!(next(size + 1, checksum).is_err());

        let same = next(size, checksum).unwrap().close(0, 0).unwrap();
        assert_eq!((same.1, same.2), (checksum, size));

        let mut writer = next(size, checksum).unwrap();
        assert!(writer.set(2 * CHUNK, CHUNK, &[4; 32]).is_err());
        assert!(writer.set(CHUNK, 512, &[4; 32]).is_err());
        writer.set(CHUNK, CHUNK, &[4; 32]).unwrap();
        writer.set(2 * CHUNK, 512, &[5; 32]).unwrap();
        let (index, checksum, whole) = writer.close(2, CHUNK + 512).unwrap();
        check_index("disk.img.fidx", &index).unwrap();
        assert_eq!(whole, size);
        assert_eq!(checksum, sha256(&[[1; 32], [4; 32], [5; 32]].concat()));
        assert!(next(size, checksum).is_err());
    }

    #[test]
    fn archives_need_chunks_in_order() {
        let writer = || {
            let mut writer = ArchiveWriter::new("root.pxar.didx");
            writer.push(0, 100, &[1; 32]).unwrap();
            writer.push(100, CHUNK, &[2; 32]).unwrap();
            writer
        };
        let (index, ..) = writer().close(2, CHUNK + 100).unwrap();
        check_index("root.pxar.didx", &index).unwrap();
        for offset in [0, 100, CHUNK + 99, CHUNK + 101] {
            assert!(writer().push(offset, 1, &[3; 32]).is_err());
        }
        assert!(writer().close(1, CHUNK + 100).is_err());
        assert!(writer().close(2, CHUNK).is_err());
        assert!(ArchiveWriter::new("x.didx").close(0, 0).is_err());
    }

    #[test]
    fn refuses_incomplete_images() {
        // Chunk missing at the start, at the end, or counted wrongly.
        let mut first = writer(Some(2 * CHUNK));
        first.set(CHUNK, CHUNK, &[1; 32]).unwrap();
        assert!(first.close(1, 2 * CHUNK).is_err());
        let mut last = writer(Some(2 * CHUNK));
        last.set(0, CHUNK, &[1; 32]).unwrap();
        assert!(last.close(1, 2 * CHUNK).is_err());
        let mut count = writer(Some(CHUNK));
        count.set(0, CHUNK, &[1; 32]).unwrap();
        assert!(count.close(2, CHUNK).is_err());
        // A small chunk before a full one.
        let mut small = writer(None);
        small.set(0, 512, &[1; 32]).unwrap();
        small.set(CHUNK, CHUNK, &[1; 32]).unwrap();
        assert!(small.close(2, 2 * CHUNK).is_err());
        assert!(writer(None).close(0, 0).is_err());
    }
}
