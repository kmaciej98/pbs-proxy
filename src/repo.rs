//! The repository on the SFTP server.
//!
//! The layout is that of a Proxmox Backup Server datastore, so the data stays
//! usable without the proxy:
//!
//! ```text
//! .proxy/repo.json              identifies the repository
//! .proxy/lock                   the installation that may write
//! .proxy/tmp/                   unfinished files and backups
//! .chunks/<4 hex digits>/<digest>
//! vm/<id>/owner
//! vm/<id>/<time>/index.json.blob, *.fidx, *.blob
//! ```

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use aws_lc_rs::rand;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex as AsyncMutex;
use tracing::{debug, info, warn};

use crate::format::{Blob, Digest, MANIFEST_NAME, MAX_ENCODED_SIZE, Manifest};
use crate::index::{Entry, Index, Marker};
use crate::pool::Pool;
use crate::sftp::{self, Client, Space};
use crate::snapshot::Snapshot;

const FORMAT_VERSION: u32 = 1;
/// How often to look after the server, and how often if it is away.
const CHECK_INTERVAL: Duration = Duration::from_secs(60);
const RETRY_INTERVAL: Duration = Duration::from_secs(10);
/// Pause before using a new connection in place of a broken one.
const RECONNECT_DELAY: Duration = Duration::from_secs(1);
const MAX_META_FILE: u64 = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    /// Not checked yet.
    Starting,
    Online,
    Offline(String),
    /// Reachable, but writing could damage the repository.
    Blocked(String),
}

#[derive(Debug, Serialize, Deserialize)]
struct RepoFile {
    format: u32,
    id: String,
    epoch: String,
}

pub struct Repo {
    pool: Pool,
    root: String,
    index: Index,
    status: Mutex<Status>,
    /// Backups in progress, including their cleanup.
    active: Arc<AtomicUsize>,
    /// Held while the state of the repository is checked or changed. The value
    /// tells whether it has been opened since the start.
    opened: AsyncMutex<bool>,
}

/// Permission to write one backup into a temporary directory. Leftovers are
/// not touched as long as one of these exists.
pub struct Upload {
    pub dir: String,
    _active: ActiveGuard,
}

struct ActiveGuard(Arc<AtomicUsize>);

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Repo {
    pub fn new(pool: Pool, path: &str, index: Index) -> Self {
        Self {
            pool,
            root: path.trim_end_matches('/').to_string(),
            index,
            status: Mutex::new(Status::Starting),
            active: Arc::default(),
            opened: AsyncMutex::new(false),
        }
    }

    pub fn status(&self) -> Status {
        self.status
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Checks the server regularly, so that lists, status and new backups never
    /// have to find out that it is away.
    pub async fn monitor(&self) {
        loop {
            {
                let mut opened = self.opened.lock().await;
                let _ = self.check(&mut opened).await;
            }
            self.pool.close_idle(false);
            tokio::time::sleep(match self.status() {
                Status::Online => CHECK_INTERVAL,
                _ => RETRY_INTERVAL,
            })
            .await;
        }
    }

    /// Checks that the repository is there and still the one we know.
    async fn check(&self, opened: &mut bool) -> Result<()> {
        let result = self.try_check(opened).await;
        let status = match &result {
            Ok(()) => Status::Online,
            Err(err) if err.is::<sftp::Error>() => Status::Offline(format!("{err:#}")),
            Err(err) => Status::Blocked(format!("{err:#}")),
        };
        if matches!(status, Status::Offline(_)) {
            self.pool.close_idle(true);
        }
        let mut current = self.status.lock().unwrap_or_else(PoisonError::into_inner);
        if *current != status {
            match &status {
                Status::Offline(reason) => warn!("SFTP server is not available: {reason}"),
                Status::Blocked(reason) => warn!("backups are blocked: {reason}"),
                _ => info!("SFTP server is available"),
            }
            *current = status;
        }
        result
    }

    async fn try_check(&self, opened: &mut bool) -> Result<()> {
        let client = self.pool.get().await?;
        let result = self.check_with(&client, opened).await;
        client.release();
        result
    }

    async fn check_with(&self, client: &Client, opened: &mut bool) -> Result<()> {
        if *opened {
            self.verify(client).await?;
        } else {
            self.open(client).await?;
            self.clean_up(client).await?;
            *opened = true;
        }
        match client.space(&self.root).await {
            Ok(Some(space)) => self.index.set_space(space).await?,
            Ok(None) => {}
            Err(err) if client.is_alive() => debug!("free space unknown: {:#}", anyhow!(err)),
            Err(err) => return Err(err.into()),
        }
        Ok(())
    }

    /// Opens the repository, creating it on first use.
    async fn open(&self, client: &Client) -> Result<()> {
        // Every parent, as SFTP has no `mkdir -p`.
        for (end, _) in self
            .root
            .match_indices('/')
            .skip_while(|(end, _)| *end == 0)
        {
            let _ = make_dir(client, &self.root[..end]).await;
        }
        make_dir(client, &self.root).await?;
        make_dir(client, &self.path(".proxy")).await?;
        make_dir(client, &self.path(".proxy/tmp")).await?;

        let marker = self.index.marker().await?;
        let remote = self.read_repo_file(client).await?;
        match (marker, remote) {
            (None, None) => {
                match client.size(&self.path(".chunks")).await {
                    Err(err) if err.is_not_found() => {}
                    Err(err) => return Err(err.into()),
                    Ok(_) => bail!("{} has chunks but no .proxy/repo.json", self.root),
                }
                self.lock(client).await?;
                let marker = Marker {
                    repository: random_id()?,
                    ..Marker::default()
                };
                self.change_epoch(client, marker).await?;
                info!("created a new repository in {}", self.root);
            }
            // Creating it was interrupted.
            (Some(marker), None) if marker.epoch.is_empty() => {
                self.lock(client).await?;
                self.change_epoch(client, marker).await?;
            }
            (None, Some(_)) => bail!(
                "{} holds a repository the local index knows nothing about; \
                 use another sftp.path or restore the data directory",
                self.root
            ),
            (Some(_), None) => bail!("{} is missing", self.path(".proxy/repo.json")),
            (Some(_), Some(_)) => {
                self.lock(client).await?;
                self.verify(client).await?;
            }
        }
        Ok(())
    }

    /// Makes sure this is the only installation that writes.
    async fn lock(&self, client: &Client) -> Result<()> {
        let path = self.path(".proxy/lock");
        let instance = self.index.instance(random_id()?).await?;
        match client.write_new(&path, instance.as_bytes()).await {
            Ok(()) => return Ok(()),
            // Most servers do not say why, so see if the file is there.
            Err(err) if client.is_alive() => debug!("lock file not created: {:#}", anyhow!(err)),
            Err(err) => return Err(err.into()),
        }
        // Creating it was interrupted before the content arrived.
        if client.size(&path).await? == 0 {
            client.write(&path, instance.as_bytes()).await?;
        }
        self.verify_lock(client, &instance).await
    }

    async fn verify_lock(&self, client: &Client, instance: &str) -> Result<()> {
        let path = self.path(".proxy/lock");
        match client.get(&path, MAX_META_FILE).await {
            Ok(owner) if owner == instance.as_bytes() => Ok(()),
            Ok(_) => bail!(
                "another installation of pbs-proxy uses this repository; \
                 if it is gone for good, delete {path} on the SFTP server"
            ),
            Err(err) if err.is_not_found() => bail!("{path} is missing"),
            Err(err) => Err(err.into()),
        }
    }

    /// Compares the marker on the server with the local index.
    async fn verify(&self, client: &Client) -> Result<()> {
        let mut marker = self.index.marker().await?.context("no local marker")?;
        let instance = self.index.instance(random_id()?).await?;
        self.verify_lock(client, &instance).await?;
        let Some(remote) = self.read_repo_file(client).await? else {
            bail!("{} is missing", self.path(".proxy/repo.json"));
        };
        let known = remote.epoch == marker.epoch || remote.epoch == marker.pending;
        if remote.id != marker.repository || !known {
            bail!(
                "the repository and the local index do not match; one of them was \
                 replaced or restored from an older copy"
            );
        }
        if remote.epoch != marker.epoch {
            marker.epoch = remote.epoch;
            self.index.set_marker(marker).await?;
        }
        Ok(())
    }

    /// Gives the repository a new epoch, on both sides.
    ///
    /// Call `verify` first: an earlier change may have reached the server
    /// without us knowing, and its epoch is about to be forgotten.
    async fn change_epoch(&self, client: &Client, mut marker: Marker) -> Result<()> {
        marker.pending = random_id()?;
        self.index.set_marker(marker.clone()).await?;
        let file = RepoFile {
            format: FORMAT_VERSION,
            id: marker.repository.clone(),
            epoch: marker.pending.clone(),
        };
        let data = serde_json::to_vec_pretty(&file)?;
        let path = self.path(".proxy/repo.json");
        let new = format!("{path}.new");
        client.write(&new, &data).await?;
        if !client.features().posix_rename {
            // `read_repo_file` repairs an interruption right here.
            match client.remove(&path).await {
                Err(err) if !err.is_not_found() => return Err(err.into()),
                _ => {}
            }
        }
        client.rename(&new, &path).await?;
        marker.epoch = marker.pending.clone();
        self.index.set_marker(marker).await
    }

    async fn read_repo_file(&self, client: &Client) -> Result<Option<RepoFile>> {
        let path = self.path(".proxy/repo.json");
        let new = format!("{path}.new");
        let data = match client.get(&path, MAX_META_FILE).await {
            Err(err) if err.is_not_found() => match client.get(&new, MAX_META_FILE).await {
                Err(err) if err.is_not_found() => return Ok(None),
                // Incomplete, which only happens while creating the repository.
                Ok(data) if serde_json::from_slice::<RepoFile>(&data).is_err() => return Ok(None),
                Ok(data) => {
                    client.rename(&new, &path).await?;
                    data
                }
                Err(err) => return Err(err.into()),
            },
            result => result?,
        };
        let file: RepoFile =
            serde_json::from_slice(&data).with_context(|| format!("{path} is damaged"))?;
        ensure!(
            file.format == FORMAT_VERSION,
            "{path} has the unknown format {}",
            file.format
        );
        Ok(Some(file))
    }

    /// Removes leftovers of interrupted backups. Only call this while no backup
    /// is running and `opened` is locked.
    async fn clean_up(&self, client: &Client) -> Result<()> {
        for entry in self.index.announced().await? {
            let snapshot = entry.snapshot;
            let present = match client.list(&self.path(&snapshot.to_string())).await {
                Ok(files) => files,
                Err(err) if err.is_not_found() => Vec::new(),
                Err(err) => return Err(err.into()),
            };
            // Some servers move directories file by file.
            let manifest: Manifest = serde_json::from_slice(&entry.manifest)?;
            let mut expected = manifest.files.iter().map(|file| file.filename.as_str());
            let has = |name: &str| present.iter().any(|file| file.name == name);
            if has(MANIFEST_NAME) && expected.all(has) {
                info!("{snapshot}: complete after all");
                self.index.complete_snapshot(snapshot).await?;
            } else {
                if !present.is_empty() {
                    let path = self.path(&snapshot.to_string());
                    remove_dir_with_files(client, &path).await?;
                }
                self.index.drop_announced(snapshot).await?;
            }
        }
        let tmp = self.path(".proxy/tmp");
        for entry in client.list(&tmp).await? {
            let path = format!("{tmp}/{}", entry.name);
            debug!("removing {path}");
            match entry.is_dir {
                true => remove_dir_with_files(client, &path).await?,
                false => client.remove(&path).await?,
            }
        }
        Ok(())
    }

    fn ensure_not_offline(&self) -> Result<()> {
        match self.status() {
            Status::Offline(reason) => bail!("SFTP server is not available: {reason}"),
            _ => Ok(()),
        }
    }

    /// Prepares for a new backup. Fails at once if the server is known to be
    /// away, otherwise asks it.
    pub async fn begin(&self) -> Result<Upload> {
        self.ensure_not_offline()?;
        let mut opened = self.opened.lock().await;
        // Another check may have found out while we were waiting.
        self.ensure_not_offline()?;
        self.check(&mut opened).await?;

        let client = self.pool.get().await?;
        if self.active.load(Ordering::SeqCst) == 0 {
            self.clean_up(&client).await?;
        }
        // Uploaded chunks count even if the backup fails later, so this has to
        // come before them.
        let marker = self.index.marker().await?.context("no local marker")?;
        self.change_epoch(&client, marker).await?;
        let dir = self.path(&format!(".proxy/tmp/{}", random_id()?));
        client.create_dir(&dir).await?;
        client.release();

        self.active.fetch_add(1, Ordering::SeqCst);
        Ok(Upload {
            dir,
            _active: ActiveGuard(self.active.clone()),
        })
    }

    /// Stores a chunk. When this returns, the server has it.
    pub async fn store_chunk(&self, digest: &Digest, data: &[u8]) -> Result<()> {
        // One dropped connection should not end a backup that runs for hours.
        // Silence is different: waiting twice would take too long.
        let temp = self.path(&format!(".proxy/tmp/{}", random_id()?));
        let size = match self.try_store_chunk(&temp, digest, data).await {
            Err(err) if err.is_disconnected() => {
                warn!("storing a chunk again after: {err}");
                tokio::time::sleep(RECONNECT_DELAY).await;
                self.try_store_chunk(&temp, digest, data).await?
            }
            result => result?,
        };
        self.index.add_chunk(*digest, size).await
    }

    /// Returns the size of the stored chunk, which may have existed before with
    /// another compression.
    async fn try_store_chunk(&self, temp: &str, digest: &Digest, data: &[u8]) -> sftp::Result<u64> {
        let path = self.chunk_path(digest);
        let client = self.pool.get().await?;
        let result = async {
            client.write(temp, data).await?;
            match client.rename(temp, &path).await {
                Err(_) if client.is_alive() => {}
                result => return result.map(|()| data.len() as u64),
            }
            // Usually the first chunk in this directory.
            if let Some((dir, _)) = path.rsplit_once('/') {
                let _ = make_dir(&client, &self.path(".chunks")).await;
                let _ = make_dir(&client, dir).await;
            }
            match client.rename(temp, &path).await {
                Err(_) if client.is_alive() => {}
                result => return result.map(|()| data.len() as u64),
            }
            // Plain SFTP does not replace files. Keep the existing one if it is
            // intact.
            let existing = client.get(&path, MAX_ENCODED_SIZE as u64).await?;
            if Blob::parse(&existing).is_ok() {
                client.remove(temp).await?;
                return Ok(existing.len() as u64);
            }
            warn!("replacing the damaged chunk {path}");
            client.remove(&path).await?;
            client.rename(temp, &path).await?;
            Ok(data.len() as u64)
        }
        .await;
        if result.is_err() && client.is_alive() {
            let _ = client.remove(temp).await;
        }
        client.release();
        result
    }

    /// Reads a chunk and checks that it was not damaged.
    pub async fn load_chunk(&self, digest: &Digest) -> Result<Vec<u8>> {
        let data = self
            .load(&self.chunk_path(digest), MAX_ENCODED_SIZE as u64)
            .await?;
        Blob::parse(&data)
            .map_err(|err| anyhow!("chunk {} is damaged: {err:#}", hex::encode(digest)))?;
        Ok(data)
    }

    /// Reads a file of a complete backup.
    pub async fn load_file(&self, snapshot: &Snapshot, name: &str, limit: u64) -> Result<Vec<u8>> {
        self.load(&self.path(&format!("{snapshot}/{name}")), limit)
            .await
    }

    async fn load(&self, path: &str, limit: u64) -> Result<Vec<u8>> {
        let result = match self.try_load(path, limit).await {
            Err(err) if err.is_disconnected() => {
                tokio::time::sleep(RECONNECT_DELAY).await;
                self.try_load(path, limit).await
            }
            result => result,
        };
        result.with_context(|| format!("reading {path}"))
    }

    async fn try_load(&self, path: &str, limit: u64) -> sftp::Result<Vec<u8>> {
        let client = self.pool.get().await?;
        let result = client.get(path, limit).await;
        client.release();
        result
    }

    /// Adds a file to an unfinished backup.
    pub async fn store_file(&self, upload: &Upload, name: &str, data: &[u8]) -> Result<()> {
        let client = self.pool.get().await?;
        let result = client.write(&format!("{}/{name}", upload.dir), data).await;
        client.release();
        result.with_context(|| format!("storing {name}"))
    }

    /// Moves a backup, manifest included, to its final place.
    pub async fn publish(&self, upload: &Upload, entry: Entry) -> Result<()> {
        let _opened = self.opened.lock().await;
        let snapshot = entry.snapshot.clone();
        let client = self.pool.get().await?;

        let kind = self.path(&snapshot.group.kind);
        let group = self.path(&snapshot.group.to_string());
        make_dir(&client, &kind).await?;
        make_dir(&client, &group).await?;
        let owner = format!("{group}/owner");
        match client.size(&owner).await {
            Ok(_) => {}
            Err(err) if err.is_not_found() => {
                let data = format!("{}\n", entry.owner);
                let temp = self.path(&format!(".proxy/tmp/{}", random_id()?));
                client.write(&temp, data.as_bytes()).await?;
                client.rename(&temp, &owner).await?;
            }
            Err(err) => return Err(err.into()),
        }

        self.verify(&client).await?;
        let marker = self.index.marker().await?.context("no local marker")?;
        self.change_epoch(&client, marker).await?;
        // If anything goes wrong from here on, the server may or may not have
        // moved the directory. `clean_up` finds out before the next backup.
        self.index.announce_snapshot(entry).await?;
        let path = self.path(&snapshot.to_string());
        client.rename(&upload.dir, &path).await?;
        client.size(&format!("{path}/{MANIFEST_NAME}")).await?;
        client.release();
        self.index.complete_snapshot(snapshot).await
    }

    /// Removes an unfinished backup. Failing is harmless, the next backup cleans
    /// up as well.
    pub async fn discard(&self, upload: &Upload) {
        let mut opened = self.opened.lock().await;
        let result = async {
            self.ensure_not_offline()?;
            // If the server is away, backups waiting for `opened` learn it here
            // and do not have to find out one after another.
            self.check(&mut opened).await?;
            let client = self.pool.get().await?;
            remove_dir_with_files(&client, &upload.dir).await?;
            // Its chunks stay. With a new epoch, a copy of the server made
            // before they arrived is recognized as older.
            let marker = self.index.marker().await?.context("no local marker")?;
            self.change_epoch(&client, marker).await?;
            client.release();
            Ok::<_, anyhow::Error>(())
        };
        if let Err(err) = result.await {
            debug!("{} not removed: {err:#}", upload.dir);
        }
    }

    pub async fn space(&self) -> Result<Option<Space>> {
        self.index.space().await
    }

    fn path(&self, name: &str) -> String {
        format!("{}/{name}", self.root)
    }

    fn chunk_path(&self, digest: &Digest) -> String {
        let digest = hex::encode(digest);
        self.path(&format!(".chunks/{}/{digest}", &digest[..4]))
    }
}

/// Creates a directory unless it exists.
async fn make_dir(client: &Client, path: &str) -> sftp::Result<()> {
    match client.create_dir(path).await {
        // Servers report an existing directory in different ways.
        Err(err) if client.is_alive() => client.size(path).await.map(drop).map_err(|_| err),
        result => result,
    }
}

/// Removes a directory that holds only files, the manifest first: without it
/// the rest cannot be mistaken for a backup.
async fn remove_dir_with_files(client: &Client, path: &str) -> sftp::Result<()> {
    let mut entries = client.list(path).await?;
    entries.sort_by_key(|entry| entry.name != MANIFEST_NAME);
    for entry in entries {
        client.remove(&format!("{path}/{}", entry.name)).await?;
    }
    client.remove_dir(path).await
}

fn random_id() -> Result<String> {
    let mut id = [0; 16];
    rand::fill(&mut id).context("no random numbers")?;
    Ok(hex::encode(id))
}
