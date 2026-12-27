// SPDX-License-Identifier: Apache-2.0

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
//! vm/<id>/<time>/index.json.blob, *.fidx, *.didx, *.blob, .protected
//! ```

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use aws_lc_rs::rand;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, MutexGuard, OwnedRwLockReadGuard, RwLock};
use tracing::{debug, info, warn};

use crate::format::{
    Blob, Digest, LOG_NAME, MANIFEST_NAME, MAX_ENCODED_SIZE, Manifest, PROTECTED_NAME,
    replace_notes,
};
use crate::index::{Entry, Index, Marker, State};
use crate::pool::Pool;
use crate::sftp::{self, Client, Space};
use crate::snapshot::Snapshot;

mod jobs;

pub use jobs::{MIN_AGE, Message, Task};

const FORMAT_VERSION: u32 = 1;
/// How often to look after the server, and how often if it is away.
const CHECK_INTERVAL: Duration = Duration::from_secs(60);
const RETRY_INTERVAL: Duration = Duration::from_secs(10);
/// Pause after a refused login. Servers block accounts and addresses that keep
/// trying a wrong password.
const REFUSED_INTERVAL: Duration = Duration::from_secs(15 * 60);
/// Pause before using a new connection in place of a broken one.
const RECONNECT_DELAY: Duration = Duration::from_secs(1);
const MAX_META_FILE: u64 = 4096;
/// How long a running job may take to stop. Clients wait two minutes.
const JOB_STOP_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    /// Not checked yet.
    Starting,
    Online,
    Offline(String),
    /// Reachable, but writing could damage the repository.
    Blocked(String),
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct RepoFile {
    format: u32,
    id: String,
    epoch: String,
}

/// What can be done to a finished backup.
#[derive(Debug)]
pub enum Change {
    /// The chunks stay, as other backups may use them.
    Delete,
    Notes(String),
    Protect(bool),
    /// Adds the task log, a blob.
    Log(Vec<u8>),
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
    in_use: Arc<Mutex<Vec<Snapshot>>>,
    /// Shared by everything that writes or deletes backups. A job, see `run`,
    /// has it for itself.
    writers: Arc<RwLock<()>>,
    /// Writers waiting for a job, which then ends early.
    waiting: Arc<AtomicUsize>,
}

/// Keeps a backup from being deleted while it is read. There may be several for
/// the same one.
pub struct InUse {
    pub snapshot: Snapshot,
    all: Arc<Mutex<Vec<Snapshot>>>,
}

impl Drop for InUse {
    fn drop(&mut self) {
        let mut all = self.all.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(position) = all.iter().position(|other| *other == self.snapshot) {
            all.swap_remove(position);
        }
    }
}

fn is_refused(err: &anyhow::Error) -> bool {
    matches!(err.downcast_ref(), Some(sftp::Error::Login { .. }))
}

/// Permission to write one backup into a temporary directory. Leftovers are
/// not touched as long as one of these exists.
pub struct Upload {
    pub dir: String,
    _active: Counted,
    _writer: Writer,
}

type Writer = OwnedRwLockReadGuard<()>;

struct Counted(Arc<AtomicUsize>);

impl Counted {
    fn new(counter: &Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Self(counter.clone())
    }
}

impl Drop for Counted {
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
            in_use: Arc::default(),
            writers: Arc::default(),
            waiting: Arc::default(),
        }
    }

    pub fn use_backup(&self, snapshot: &Snapshot) -> InUse {
        let mut all = self.in_use.lock().unwrap_or_else(PoisonError::into_inner);
        all.push(snapshot.clone());
        InUse {
            snapshot: snapshot.clone(),
            all: self.in_use.clone(),
        }
    }

    pub fn is_in_use(&self, snapshot: &Snapshot) -> bool {
        let all = self.in_use.lock().unwrap_or_else(PoisonError::into_inner);
        all.contains(snapshot)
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
        let mut checked = None::<Instant>;
        let mut refused = false;
        loop {
            let pause = match self.status() {
                Status::Online => CHECK_INTERVAL,
                _ if refused => REFUSED_INTERVAL,
                // Also if a request has found an outage since the last check.
                _ => Duration::ZERO,
            };
            if checked.is_none_or(|time| time.elapsed() >= pause) {
                let mut opened = self.opened.lock().await;
                let result = self.check(&mut opened).await;
                refused = result.is_err_and(|err| is_refused(&err));
                checked = Some(Instant::now());
            }
            self.pool.close_idle(false);
            tokio::time::sleep(RETRY_INTERVAL).await;
        }
    }

    /// Checks that the repository is there and still the one we know.
    async fn check(&self, opened: &mut bool) -> Result<()> {
        let result = self.try_check(opened).await;
        let status = match &result {
            Ok(()) => Status::Online,
            Err(err) if is_refused(err) => Status::Offline(format!(
                "{err:#} (next attempt after a restart or in {} minutes)",
                REFUSED_INTERVAL.as_secs() / 60
            )),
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
        let client = self.pool.control().await?;
        let result = self.check_with(&client, opened).await;
        client.release();
        result
    }

    async fn check_with(&self, client: &Client, opened: &mut bool) -> Result<()> {
        if *opened {
            self.verify(client).await?;
        } else {
            self.open(client).await?;
            self.empty_tmp(client).await?;
        }
        // Whoever changes a backup holds `opened`, so these were interrupted.
        for (entry, state) in self.index.unsettled().await? {
            let snapshot = entry.snapshot.clone();
            if let Err(err) = self.settle(client, entry, state).await {
                if !client.is_alive() {
                    return Err(err);
                }
                // One bad directory must not block all other backups.
                warn!("{snapshot}: cannot complete an interrupted change: {err:#}");
            }
        }
        *opened = true;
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
                    Ok(_) => bail!(
                        "{} has chunks but no .proxy/repo.json; \
                         if it is the right directory, run `pbs-proxy reindex`",
                        self.root
                    ),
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
                 if it is the right one, run `pbs-proxy reindex`",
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
                 if it is gone for good, run `pbs-proxy reindex --take-over`"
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
                 replaced or restored from an older copy; run `pbs-proxy reindex`"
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
        // `read_repo_file` repairs an interruption.
        replace(client, &self.path(".proxy/repo.json"), &data).await?;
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
        let file: RepoFile = serde_json::from_slice(&data)
            .with_context(|| format!("{path} is damaged; run `pbs-proxy reindex`"))?;
        ensure!(
            file.format == FORMAT_VERSION,
            "{path} has the unknown format {}",
            file.format
        );
        Ok(Some(file))
    }

    /// Removes leftovers of interrupted backups. Only call this while no backup
    /// is running and `opened` is locked.
    async fn empty_tmp(&self, client: &Client) -> Result<()> {
        let tmp = self.path(".proxy/tmp");
        for entry in client.list(&tmp).await? {
            let path = format!("{tmp}/{}", entry.name);
            debug!("removing {path}");
            // Not every server tells which of them are directories.
            match client.remove(&path).await {
                Err(_) if client.is_alive() => remove_dir_with_files(client, &path).await?,
                result => result?,
            }
        }
        Ok(())
    }

    /// Ends a change to a backup, whether it worked or was interrupted: removes
    /// what is incomplete and records what the server has.
    async fn settle(&self, client: &Client, mut entry: Entry, state: State) -> Result<()> {
        let snapshot = entry.snapshot.clone();
        let dir = self.path(&snapshot.to_string());
        let path = format!("{dir}/{MANIFEST_NAME}");
        let mut names = list_names(client, &dir).await?;
        if state == State::Changing {
            recover_manifest(client, &dir, &mut names).await?;
        }
        let has = |name: &str| names.iter().any(|other| other == name);

        let is_there = match state {
            // Some servers move directories file by file.
            State::Announced => {
                let manifest: Manifest = serde_json::from_slice(&entry.manifest)?;
                has(MANIFEST_NAME) && manifest.files.iter().all(|file| has(&file.filename))
            }
            // The manifest is the first to go. If a protected backup has none,
            // something else happened to it.
            State::Deleting => has(MANIFEST_NAME) || has(PROTECTED_NAME),
            State::Changing | State::Complete => true,
        };
        if !is_there {
            if !names.is_empty() {
                remove_files(client, &dir, names).await?;
            }
            return self.index.forget_snapshot(snapshot).await;
        }

        if state == State::Announced {
            info!("{snapshot}: complete after all");
        }
        entry.protected = has(PROTECTED_NAME);
        entry.has_log = has(LOG_NAME);
        let raw = match client.get(&path, MAX_ENCODED_SIZE as u64).await {
            Err(err) if !client.is_alive() => return Err(err.into()),
            result => result.map_err(anyhow::Error::from),
        };
        match raw.and_then(|raw| Ok((raw.len(), Manifest::parse(&raw)?.1))) {
            Ok((size, manifest)) => {
                entry.manifest = manifest;
                entry.manifest_size = size as u64;
            }
            // Damaged by someone else. That must not block other backups.
            Err(err) => warn!("{snapshot}: {err:#}"),
        }
        self.index.save_snapshot(entry).await
    }

    fn ensure_not_offline(&self) -> Result<()> {
        match self.status() {
            Status::Offline(reason) => bail!("SFTP server is not available: {reason}"),
            _ => Ok(()),
        }
    }

    /// Prepares for writing. Fails at once if the server is known to be away,
    /// otherwise asks it.
    async fn prepare(&self) -> Result<MutexGuard<'_, bool>> {
        self.ensure_not_offline()?;
        let mut opened = self.opened.lock().await;
        // Another check may have found out while we were waiting.
        self.ensure_not_offline()?;
        self.check(&mut opened).await?;
        Ok(opened)
    }

    /// Waits until no job is running. A job has less priority and stops soon.
    async fn enter(&self) -> Result<Writer> {
        self.ensure_not_offline()?;
        if let Ok(writer) = self.writers.clone().try_read_owned() {
            return Ok(writer);
        }
        // `reindex` must not be stopped if nothing works without it.
        ensure!(
            self.status() == Status::Online,
            "`reindex` or another command is running, try again later"
        );
        let _waiting = Counted::new(&self.waiting);
        let writer = self.writers.clone().read_owned();
        tokio::time::timeout(JOB_STOP_TIMEOUT, writer)
            .await
            .context("`check`, `gc` or `reindex` is still running")
    }

    /// Prepares for a new backup. Also returns the previous one of the group.
    pub async fn begin(&self, snapshot: &Snapshot) -> Result<(Upload, Option<InUse>)> {
        let writer = self.enter().await?;
        // As long as this is held, nothing gets deleted.
        let _opened = self.prepare().await?;
        let group = snapshot.group.clone();
        let entries = self.index.snapshots(Some(group.kind), Some(group.id));
        let previous = entries.await?.pop().map(|entry| entry.snapshot);
        if let Some(previous) = &previous {
            ensure!(
                previous.time < snapshot.time,
                "{previous} is not older than this backup"
            );
        }
        let previous = previous.map(|previous| self.use_backup(&previous));
        let client = self.pool.control().await?;
        if self.active.load(Ordering::SeqCst) == 0 {
            self.empty_tmp(&client).await?;
        }
        // Uploaded chunks count even if the backup fails later, so this has to
        // come before them.
        let marker = self.index.marker().await?.context("no local marker")?;
        self.change_epoch(&client, marker).await?;
        let dir = self.path(&format!(".proxy/tmp/{}", random_id()?));
        client.create_dir(&dir).await?;
        client.release();

        let upload = Upload {
            dir,
            _active: Counted::new(&self.active),
            _writer: writer,
        };
        Ok((upload, previous))
    }

    /// Changes backups one after another, up to the first error. Do not cancel
    /// this, or the index is out of date until the next check.
    pub async fn change(&self, snapshots: &[Snapshot], change: &Change) -> Result<()> {
        let _writer = self.enter().await?;
        let _opened = self.prepare().await?;
        let client = self.pool.control().await?;
        let mut result = Ok(());
        for snapshot in snapshots {
            result = self.change_one(&client, snapshot, change).await;
            if result.is_err() {
                break;
            }
        }
        // This comes last because a full disk may have no room for it before
        // something is deleted.
        if client.is_alive() {
            let marker = self.index.marker().await?.context("no local marker")?;
            let changed = self.change_epoch(&client, marker).await;
            result = result.and(changed);
        }
        client.release();
        result
    }

    async fn change_one(
        &self,
        client: &Client,
        snapshot: &Snapshot,
        change: &Change,
    ) -> Result<()> {
        let entry = self.index.snapshot(snapshot).await?;
        let entry = entry.with_context(|| format!("no such backup {snapshot}"))?;
        ensure!(
            !matches!(change, Change::Delete) || !self.is_in_use(snapshot),
            "{snapshot} is in use by a running backup, restore or file browser"
        );
        let state = match change {
            Change::Delete => State::Deleting,
            _ => State::Changing,
        };
        self.index.set_state(snapshot.clone(), state).await?;
        let result = self.apply(client, snapshot, change).await;
        // If the connection broke, the next check does this.
        if client.is_alive() {
            let settled = self.settle(client, entry, state).await;
            return result.and(settled);
        }
        result
    }

    async fn apply(&self, client: &Client, snapshot: &Snapshot, change: &Change) -> Result<()> {
        let dir = self.path(&snapshot.to_string());
        match change {
            Change::Delete => {
                let names = list_names(client, &dir).await?;
                // The index knows that too, but the server has the last word.
                ensure!(
                    !names.iter().any(|name| name == PROTECTED_NAME),
                    "{snapshot} is protected"
                );
                // It may be gone already.
                if !names.is_empty() {
                    remove_files(client, &dir, names).await?;
                }
            }
            Change::Notes(notes) => {
                let path = format!("{dir}/{MANIFEST_NAME}");
                let old = client.get(&path, MAX_ENCODED_SIZE as u64).await?;
                replace(client, &path, &replace_notes(&old, notes)?).await?;
            }
            Change::Protect(true) => {
                client
                    .write(&format!("{dir}/{PROTECTED_NAME}"), b"")
                    .await?;
            }
            Change::Protect(false) => {
                match client.remove(&format!("{dir}/{PROTECTED_NAME}")).await {
                    Err(err) if err.is_not_found() => {}
                    result => result?,
                }
            }
            Change::Log(data) => {
                let path = format!("{dir}/{LOG_NAME}");
                match client.size(&path).await {
                    Err(err) if err.is_not_found() => {}
                    Err(err) => return Err(err.into()),
                    Ok(_) => bail!("{snapshot} already has a log"),
                }
                let temp = self.path(&format!(".proxy/tmp/{}", random_id()?));
                write_or_remove(client, &temp, data).await?;
                client.rename(&temp, &path).await?;
            }
        }
        Ok(())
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
        let client = self.pool.control().await?;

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
        // moved the directory. `settle` finds out during the next check.
        self.index.announce_snapshot(entry.clone()).await?;
        let path = self.path(&snapshot.to_string());
        client.rename(&upload.dir, &path).await?;
        client.size(&format!("{path}/{MANIFEST_NAME}")).await?;
        client.release();
        self.index.save_snapshot(entry).await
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
            let client = self.pool.control().await?;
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

/// Replaces a file. A server without atomic replacement may be left with only
/// `<path>.new` if this is interrupted.
async fn replace(client: &Client, path: &str, data: &[u8]) -> sftp::Result<()> {
    let new = format!("{path}.new");
    write_or_remove(client, &new, data).await?;
    if !client.features().posix_rename {
        match client.remove(path).await {
            Err(err) if !err.is_not_found() => return Err(err),
            _ => {}
        }
    }
    client.rename(&new, path).await
}

/// Writes a file and leaves nothing behind if that fails, e.g. for lack of space.
async fn write_or_remove(client: &Client, path: &str, data: &[u8]) -> sftp::Result<()> {
    let result = client.write(path, data).await;
    if result.is_err() && client.is_alive() {
        let _ = client.remove(path).await;
    }
    result
}

/// Completes the replacement of a manifest. Without atomic replacement there is a
/// moment with only the new one.
async fn recover_manifest(client: &Client, dir: &str, names: &mut Vec<String>) -> sftp::Result<()> {
    let path = format!("{dir}/{MANIFEST_NAME}");
    if !names.iter().any(|name| name == MANIFEST_NAME)
        && names.contains(&format!("{MANIFEST_NAME}.new"))
    {
        client.rename(&format!("{path}.new"), &path).await?;
        names.push(MANIFEST_NAME.into());
    }
    Ok(())
}

/// Names of the files in a directory, none if it does not exist.
async fn list_names(client: &Client, path: &str) -> sftp::Result<Vec<String>> {
    match client.list(path).await {
        Ok(entries) => Ok(entries.into_iter().map(|entry| entry.name).collect()),
        Err(err) if err.is_not_found() => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

/// Removes a directory that holds only files.
async fn remove_dir_with_files(client: &Client, path: &str) -> sftp::Result<()> {
    let entries = client.list(path).await?;
    let names = entries.into_iter().map(|entry| entry.name).collect();
    remove_files(client, path, names).await
}

/// Removes these files and then their directory. The manifest goes first, along
/// with its possible replacement: without it the rest cannot be mistaken for a
/// backup.
async fn remove_files(client: &Client, dir: &str, mut names: Vec<String>) -> sftp::Result<()> {
    names.sort_by_key(|name| match name.strip_prefix(MANIFEST_NAME) {
        Some("") => 1,
        Some(_) => 0,
        None => 2,
    });
    for name in names {
        client.remove(&format!("{dir}/{name}")).await?;
    }
    client.remove_dir(dir).await
}

fn random_id() -> Result<String> {
    Ok(hex::encode(random_uuid()?))
}

pub fn random_uuid() -> Result<[u8; 16]> {
    let mut uuid = [0; 16];
    rand::fill(&mut uuid).context("no random numbers")?;
    Ok(uuid)
}
