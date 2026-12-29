// SPDX-License-Identifier: Apache-2.0

//! Work on the whole repository: `check`, `reindex` and `gc`. They are started by
//! hand, `gc` also runs by itself.
//!
//! A job never runs along with a backup or a change to one, and there is only one
//! at a time. It is the least important: as soon as a backup starts, it ends.
//! That is safe at any point and it can simply be started again.

use std::collections::HashSet;
use std::ops::Range;
use std::sync::atomic::Ordering;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use futures_util::{StreamExt, stream};
use jiff::ZonedDateTime;
use serde::{Deserialize, Serialize};
use tokio::sync::OwnedRwLockWriteGuard;
use tokio::sync::mpsc::{self, UnboundedSender};
use tracing::{debug, info, warn};

use super::{
    MAX_META_FILE, RECONNECT_DELAY, Repo, RepoFile, Status, list_names, make_dir, random_id,
    recover_manifest, replace,
};
use crate::auth::now;
use crate::format::{
    Digest, LOG_NAME, MANIFEST_NAME, MAX_ENCODED_SIZE, MAX_INDEX_SIZE, MIN_ENCODED_SIZE, Manifest,
    PROTECTED_NAME, check_index, check_stored_chunk, index_chunks, is_index, parse_digest,
};
use crate::index::{Entry, Marker};
use crate::schedule::Schedule;
use crate::sftp::{self, Client};
use crate::snapshot::{Group, Snapshot};

/// `gc` keeps chunks that are younger. Nothing should depend on them, this is
/// for the case that something does.
pub const MIN_AGE: Duration = Duration::from_secs(24 * 3600);

/// Directories for chunks, one for each start of a digest.
const CHUNK_DIRS: u32 = 0x1_0000;
/// Directories to look at in one step.
const STEP: u32 = 128;
/// Requests at once, all on one connection. A restore can use the others.
const PIPELINE: usize = 32;
/// Chunks to delete in one step.
const DELETE_STEP: usize = 256;
/// Chunks to read at once.
const READS: usize = 4;
const PROGRESS_INTERVAL: Duration = Duration::from_secs(10);
/// How often to see whether it is time for `gc`. One long sleep would miss that
/// the clock was set.
const CLOCK_INTERVAL: Duration = Duration::from_secs(10);
/// Pause before `gc` tries again after something got in its way. Backups of many
/// machines come one after another, and each would have to stop it first.
const GC_RETRY_INTERVAL: Duration = Duration::from_secs(30 * 60);
/// Problems with single chunks to show, there may be millions.
const MAX_CHUNK_PROBLEMS: u64 = 20;

#[derive(Debug, Clone, Copy)]
pub enum Task {
    /// Compares the local index with the server and checks all backups.
    Check { read_data: bool },
    /// Builds the local index from what is on the server.
    Reindex { take_over: bool },
    /// Finds chunks that no backup needs.
    Gc { delete: bool, min_age: Duration },
}

/// What a job reports. It was completed only if the last one is `Done`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Message {
    Progress(String),
    Info(String),
    Problem(String),
    Done,
}

/// Nothing is wrong, the job just has to be started again.
#[derive(Debug, thiserror::Error)]
enum Interrupted {
    #[error("a backup, a change to one or another command is running")]
    Busy,
    #[error("stopped by a new backup or a change to one")]
    Stopped,
}

struct Job<'a> {
    repo: &'a Repo,
    output: UnboundedSender<Message>,
    shown: Mutex<Instant>,
    _alone: OwnedRwLockWriteGuard<()>,
}

/// A file in `.chunks`.
struct StoredChunk {
    digest: Digest,
    size: u64,
    modified: Option<u32>,
}

/// A directory of a backup.
struct Stored {
    snapshot: Snapshot,
    names: Vec<String>,
}

impl Stored {
    fn has(&self, name: &str) -> bool {
        self.names.iter().any(|other| other == name)
    }
}

/// A set of chunks that takes 20 to 40 MB for 10 TB. It knows only the start of
/// each digest. Should two ever be the same, `gc` keeps a chunk too many.
#[derive(Default)]
struct ChunkSet(HashSet<u64>);

impl ChunkSet {
    fn key(digest: &Digest) -> u64 {
        let mut key = [0; 8];
        key.copy_from_slice(&digest[..8]);
        u64::from_le_bytes(key)
    }

    fn insert(&mut self, digest: &Digest) {
        self.0.insert(Self::key(digest));
    }

    fn remove(&mut self, digest: &Digest) {
        self.0.remove(&Self::key(digest));
    }

    fn contains(&self, digest: &Digest) -> bool {
        self.0.contains(&Self::key(digest))
    }
}

impl Repo {
    /// Runs a job. It ends early if a backup starts or nobody listens to
    /// `output` any more.
    pub async fn run(&self, task: Task, owner: &str, output: UnboundedSender<Message>) {
        let last = match self.try_run(task, owner, &output).await {
            Ok(()) => Message::Done,
            Err(err) => Message::Problem(format!("not completed: {err:#}")),
        };
        let _ = output.send(last);
    }

    async fn try_run(
        &self,
        task: Task,
        owner: &str,
        output: &UnboundedSender<Message>,
    ) -> Result<()> {
        let name = match task {
            Task::Check { .. } => "check",
            Task::Reindex { .. } => "reindex",
            Task::Gc { .. } => "gc",
        };
        let result = async {
            let alone = self.writers.clone().try_write_owned();
            let job = Job {
                repo: self,
                output: output.clone(),
                shown: Mutex::new(Instant::now()),
                _alone: alone.map_err(|_| Interrupted::Busy)?,
            };
            info!("{name} started");
            match task {
                Task::Check { read_data } => job.check(read_data).await,
                Task::Reindex { take_over } => job.reindex(take_over, owner).await,
                Task::Gc { delete, min_age } => job.gc(delete, min_age).await,
            }
        };
        let result = result.await;
        match &result {
            Err(err) if err.is::<Interrupted>() => info!("{name} not completed: {err}"),
            Err(err) => warn!("{name} not completed: {err:#}"),
            Ok(()) => {}
        }
        result
    }

    /// Runs `gc` at these times, forever.
    pub async fn schedule_gc(&self, schedule: &Schedule) {
        loop {
            let next = schedule.next(&ZonedDateTime::now());
            info!("next gc: {}", next.strftime("%Y-%m-%d %H:%M %Z"));
            while ZonedDateTime::now() < next {
                tokio::time::sleep(CLOCK_INTERVAL).await;
            }
            self.gc_when_possible(MIN_AGE, GC_RETRY_INTERVAL).await;
        }
    }

    /// Runs `gc`. If a backup or an outage gets in the way, it is repeated after
    /// each `pause` until it was completed. Other errors need someone to look
    /// into them, so it gives up.
    pub async fn gc_when_possible(&self, min_age: Duration, pause: Duration) {
        let task = Task::Gc {
            delete: true,
            min_age,
        };
        loop {
            match self.status() {
                Status::Online => {
                    // Everything is in the log already, but a job stops if nobody listens.
                    let (output, _messages) = mpsc::unbounded_channel();
                    match self.try_run(task, "", &output).await {
                        Err(err) if self.is_temporary(&err) => {}
                        _ => return,
                    }
                }
                Status::Starting => {}
                Status::Offline(reason) => {
                    info!("gc waits for the SFTP server: {reason}");
                }
                Status::Blocked(reason) => {
                    warn!("gc not started: {reason}");
                    return;
                }
            }
            info!("gc tries again in {} minutes", pause.as_secs() / 60);
            tokio::time::sleep(pause).await;
        }
    }

    fn is_temporary(&self, err: &anyhow::Error) -> bool {
        err.is::<Interrupted>()
            || is_sftp_error(err, sftp::Error::is_outage)
            || matches!(self.status(), Status::Offline(_))
    }
}

impl Job<'_> {
    /// Call this between steps. Never interrupt a step: a request to delete a
    /// chunk might reach the server when a backup has just stored it again.
    fn ensure_wanted(&self) -> Result<()> {
        ensure!(!self.output.is_closed(), "interrupted");
        ensure!(
            self.repo.waiting.load(Ordering::SeqCst) == 0,
            Interrupted::Stopped
        );
        Ok(())
    }

    fn info(&self, text: String) {
        info!("{text}");
        let _ = self.output.send(Message::Info(text));
    }

    fn problem(&self, text: String) {
        warn!("{text}");
        let _ = self.output.send(Message::Problem(text));
    }

    /// Shows a sign of life every few seconds.
    fn progress(&self, text: impl FnOnce() -> String) {
        let mut shown = self.shown.lock().unwrap_or_else(PoisonError::into_inner);
        if shown.elapsed() >= PROGRESS_INTERVAL {
            *shown = Instant::now();
            let text = text();
            debug!("{text}");
            let _ = self.output.send(Message::Progress(text));
        }
    }

    /// Makes sure that the server is there and the local index belongs to it.
    async fn prepare(&self) -> Result<()> {
        self.repo.prepare().await.map(drop)
    }

    async fn check(&self, read_data: bool) -> Result<()> {
        self.prepare().await?;
        let mut stored = self.sync_chunks().await?;
        if read_data {
            self.read_chunks(&mut stored).await?;
        }

        let (backups, unexpected) = self.list_backups().await?;
        for path in unexpected {
            self.problem(format!("{path} does not belong here"));
        }
        for snapshot in self.missing_backups(&backups).await? {
            self.problem(format!("{snapshot} is missing, run `pbs-proxy reindex`"));
        }
        let mut damaged = 0;
        for (number, backup) in backups.iter().enumerate() {
            self.ensure_wanted()?;
            self.progress(|| format!("checked {number} of {} backups", backups.len()));
            let snapshot = &backup.snapshot;
            let mut problems = Vec::new();
            let mut look_up = |name: &str, raw: &[u8]| {
                let missing = index_chunks(raw).filter(|(digest, _)| !stored.contains(digest));
                match missing.count() {
                    0 => {}
                    count => problems.push(format!("{name}: {count} chunks are missing")),
                }
            };
            let result = self.read_backup(backup, true, &mut look_up).await;
            if let Err(err) = unless_outage(result)? {
                problems.push(format!("{err:#}"));
            }
            if !backup.has(MANIFEST_NAME) {
                problems.push("incomplete, it has no manifest".into());
            }
            damaged += usize::from(!problems.is_empty());
            for problem in problems {
                self.problem(format!("{snapshot}: {problem}"));
            }
        }
        self.info(match damaged {
            0 => format!("{} backups are complete", backups.len()),
            _ => format!(
                "{damaged} of {} backups are damaged. Missing chunks are uploaded again \
                 by the next backup if the machine still has the same data",
                backups.len()
            ),
        });
        Ok(())
    }

    async fn reindex(&self, take_over: bool, owner: &str) -> Result<()> {
        let before = self.claim(take_over).await?;
        self.sync_chunks().await?;

        let (backups, unexpected) = self.list_backups().await?;
        for path in unexpected {
            self.problem(format!("{path} does not belong here, ignored"));
        }
        let mut entries = Vec::new();
        for backup in backups {
            self.ensure_wanted()?;
            self.progress(|| format!("read {} backups", entries.len()));
            let snapshot = backup.snapshot.clone();
            match unless_outage(self.read_entry(backup, owner).await)? {
                Ok(entry) => entries.push(entry),
                Err(err) => self.problem(format!("{snapshot} is not listed: {err:#}")),
            }
        }
        let count = entries.len();
        self.adopt(before, entries).await?;
        self.info(format!("the local index is complete, with {count} backups"));
        Ok(())
    }

    async fn gc(&self, delete: bool, min_age: Duration) -> Result<()> {
        self.prepare().await?;
        let (backups, unexpected) = self.list_backups().await?;
        if let Some(path) = unexpected.first() {
            bail!("{path} may be a backup but does not belong here, move it elsewhere");
        }
        if let Some(snapshot) = self.missing_backups(&backups).await?.first() {
            bail!("{snapshot} is missing on the SFTP server, run `pbs-proxy reindex`");
        }

        // From here on, not a single index may be left out.
        let mut needed = ChunkSet::default();
        for (number, backup) in backups.iter().enumerate() {
            self.ensure_wanted()?;
            self.progress(|| format!("read {number} of {} backups", backups.len()));
            let snapshot = &backup.snapshot;
            let mut keep = |_: &str, raw: &[u8]| {
                index_chunks(raw).for_each(|(digest, _)| needed.insert(&digest));
            };
            self.read_backup(backup, false, &mut keep)
                .await
                .with_context(|| {
                    format!(
                        "nothing was deleted, because it is unknown what {snapshot} needs; \
                         delete that backup if it is of no use"
                    )
                })?;
            if !backup.has(MANIFEST_NAME) {
                // Left of an interrupted deletion, unless we know better.
                ensure!(
                    self.repo.index.snapshot(snapshot).await?.is_none(),
                    "nothing was deleted, because {snapshot} has lost its manifest; \
                     delete that backup if it is of no use"
                );
                self.problem(format!(
                    "{snapshot} is incomplete, but its chunks are kept until you delete \
                     its directory on the SFTP server"
                ));
            }
        }
        self.info(format!(
            "{} backups need {} chunks",
            backups.len(),
            needed.0.len()
        ));

        // A full disk may have no room for it before something is deleted.
        let mut epoch_is_new = false;
        if delete {
            match unless_outage(self.begin_deleting().await)? {
                Ok(()) => epoch_is_new = true,
                Err(err) if err.is::<sftp::Error>() => warn!("trying again later: {err:#}"),
                Err(err) => return Err(err),
            }
        }
        let newest = now() - min_age.as_secs() as i64;
        let (mut kept, mut young) = (Total::default(), Total::default());
        let mut unneeded = Total::default();
        let dirs = self.chunk_dirs().await?;
        for step in steps() {
            self.ensure_wanted()?;
            self.progress(|| progress_text(&step));
            let mut garbage = Vec::new();
            for chunk in self.list_chunks(&dirs, &step).await? {
                if needed.contains(&chunk.digest) {
                    kept.add(chunk.size);
                } else if chunk.modified.is_none_or(|time| i64::from(time) > newest) {
                    young.add(chunk.size);
                } else {
                    garbage.push(chunk);
                }
            }
            for garbage in garbage.chunks(DELETE_STEP) {
                if delete {
                    self.ensure_wanted()?;
                    self.delete_chunks(garbage).await?;
                }
                garbage.iter().for_each(|chunk| unneeded.add(chunk.size));
            }
        }
        if delete && !epoch_is_new {
            self.begin_deleting().await?;
        }

        self.info(format!("{kept} are needed"));
        if young.count > 0 {
            self.info(format!("{young} are not needed but too new to be deleted"));
        }
        self.info(match delete {
            true => format!("{unneeded} were deleted"),
            false => format!("{unneeded} are not needed; `gc --delete` would delete them"),
        });
        let lost = (needed.0.len() as u64).saturating_sub(kept.count);
        if lost > 0 {
            self.problem(format!(
                "{lost} needed chunks are missing, run `pbs-proxy check` to see where"
            ));
        }
        Ok(())
    }

    /// Backups that are listed but not on the server.
    async fn missing_backups(&self, stored: &[Stored]) -> Result<Vec<Snapshot>> {
        let stored: HashSet<_> = stored.iter().map(|backup| &backup.snapshot).collect();
        let listed = self.repo.index.snapshots(None, None).await?;
        Ok(listed
            .into_iter()
            .map(|entry| entry.snapshot)
            .filter(|snapshot| !stored.contains(snapshot))
            .collect())
    }

    /// Makes the local list of chunks match the server and returns it.
    async fn sync_chunks(&self) -> Result<ChunkSet> {
        let index = &self.repo.index;
        let mut stored = ChunkSet::default();
        let mut total = Total::default();
        let (mut damaged, mut lost, mut added) = (0, 0, 0);
        let dirs = self.chunk_dirs().await?;
        for step in steps() {
            self.ensure_wanted()?;
            self.progress(|| progress_text(&step));
            let mut known = index
                .chunks(first_digest(step.start), last_digest(&step))
                .await?;
            let mut add = Vec::new();
            for chunk in self.list_chunks(&dirs, &step).await? {
                let digest = chunk.digest;
                let mut size = chunk.size;
                match known.get(&digest) {
                    Some(known_size) if *known_size == size => {}
                    None if size >= MIN_ENCODED_SIZE as u64 => add.push((digest, size)),
                    // It was cut off, or the server does not tell sizes.
                    _ => match only_damage(self.repo.load_chunk(&digest).await)? {
                        Ok(data) => {
                            size = data.len() as u64;
                            add.push((digest, size));
                        }
                        Err(err) => {
                            damaged += 1;
                            self.chunk_problem(damaged, &err);
                            continue;
                        }
                    },
                }
                known.remove(&digest);
                stored.insert(&digest);
                total.add(size);
            }
            lost += known.len();
            added += add.len();
            index
                .update_chunks(known.into_keys().collect(), add)
                .await?;
        }
        self.info(format!("{total} are on the SFTP server"));
        if damaged > 0 {
            self.info(format!("{damaged} more are damaged"));
        }
        if lost > 0 {
            self.info(format!(
                "{lost} were gone or damaged and will be sent again"
            ));
        }
        if added > 0 {
            self.info(format!("{added} were missing in the local index"));
        }
        Ok(stored)
    }

    /// Reads all chunks and forgets the damaged ones.
    async fn read_chunks(&self, stored: &mut ChunkSet) -> Result<()> {
        let index = &self.repo.index;
        let (mut last, mut read, mut damaged) = (None, 0, 0);
        loop {
            let digests = index.next_chunks(last, PIPELINE as u32).await?;
            let Some(end) = digests.last() else { break };
            last = Some(*end);
            let mut chunks = stream::iter(digests)
                .map(async |digest| (digest, self.read_chunk(digest).await))
                .buffer_unordered(READS);
            let mut bad = Vec::new();
            while let Some((digest, result)) = chunks.next().await {
                read += 1;
                // Reading may take long, and stopping it does no harm.
                self.ensure_wanted()?;
                if let Err(err) = only_damage(result)? {
                    damaged += 1;
                    self.chunk_problem(damaged, &err);
                    stored.remove(&digest);
                    bad.push(digest);
                }
            }
            drop(chunks);
            index.update_chunks(bad, Vec::new()).await?;
            self.progress(|| format!("read {read} of {} chunks", stored.0.len()));
        }
        self.info(format!("{read} chunks read, {damaged} are damaged"));
        Ok(())
    }

    async fn read_chunk(&self, digest: Digest) -> Result<()> {
        let data = self.repo.load_chunk(&digest).await?;
        tokio::task::spawn_blocking(move || check_stored_chunk(&data, &digest))
            .await?
            .with_context(|| format!("chunk {} is damaged", hex::encode(digest)))
    }

    fn chunk_problem(&self, number: u64, err: &anyhow::Error) {
        if number <= MAX_CHUNK_PROBLEMS {
            self.problem(format!("{err:#}"));
        }
    }

    /// Existing directories for chunks.
    async fn chunk_dirs(&self) -> Result<HashSet<String>> {
        let entries = self.list_optional(".chunks").await?;
        Ok(entries.into_iter().map(|entry| entry.name).collect())
    }

    async fn list_chunks(
        &self,
        dirs: &HashSet<String>,
        step: &Range<u32>,
    ) -> Result<Vec<StoredChunk>> {
        let mut result = self.try_list_chunks(dirs, step).await;
        if matches!(&result, Err(err) if err.is_disconnected()) {
            tokio::time::sleep(RECONNECT_DELAY).await;
            result = self.try_list_chunks(dirs, step).await;
        }
        result.context("listing chunks")
    }

    async fn try_list_chunks(
        &self,
        dirs: &HashSet<String>,
        step: &Range<u32>,
    ) -> sftp::Result<Vec<StoredChunk>> {
        let lease = self.repo.pool.get().await?;
        let client: &Client = &lease;
        let names = step.clone().map(|number| format!("{number:04x}"));
        let mut listings = stream::iter(names.filter(|name| dirs.contains(name)))
            .map(async |name| {
                let path = self.repo.path(&format!(".chunks/{name}"));
                (client.list(&path).await, name)
            })
            .buffer_unordered(PIPELINE);
        let mut chunks = Vec::new();
        while let Some((entries, dir)) = listings.next().await {
            for entry in entries? {
                // Anything else is not from us and stays.
                if let Ok(digest) = parse_digest(&entry.name)
                    && hex::encode(digest) == entry.name
                    && entry.name.starts_with(&dir)
                {
                    chunks.push(StoredChunk {
                        digest,
                        size: entry.size,
                        modified: entry.modified,
                    });
                }
            }
        }
        drop(listings);
        lease.release();
        Ok(chunks)
    }

    /// Prepares the repository for deleting chunks. The new epoch makes sure
    /// that an older copy of the local index, which still has them, is not used
    /// again.
    async fn begin_deleting(&self) -> Result<()> {
        let repo = self.repo;
        let _opened = repo.prepare().await?;
        let client = repo.pool.control().await?;
        repo.empty_tmp(&client).await?;
        let marker = repo.index.marker().await?.context("no local marker")?;
        let result = repo.change_epoch(&client, marker).await;
        client.release();
        result
    }

    /// Deletes chunks. The local index must forget them first: if it had one
    /// that is gone, the next backup would be incomplete.
    async fn delete_chunks(&self, chunks: &[StoredChunk]) -> Result<()> {
        // Another installation may have taken over.
        if let Status::Blocked(reason) = self.repo.status() {
            bail!("{reason}");
        }
        let digests = chunks.iter().map(|chunk| chunk.digest).collect();
        self.repo.index.update_chunks(digests, Vec::new()).await?;
        let mut result = self.try_delete_chunks(chunks).await;
        if matches!(&result, Err(err) if err.is_disconnected()) {
            tokio::time::sleep(RECONNECT_DELAY).await;
            result = self.try_delete_chunks(chunks).await;
        }
        result.context("deleting chunks")
    }

    async fn try_delete_chunks(&self, chunks: &[StoredChunk]) -> sftp::Result<()> {
        let lease = self.repo.pool.get().await?;
        let client: &Client = &lease;
        let paths = chunks
            .iter()
            .map(|chunk| self.repo.chunk_path(&chunk.digest));
        let mut requests = stream::iter(paths.collect::<Vec<_>>())
            .map(async |path| client.remove(&path).await)
            .buffer_unordered(PIPELINE);
        // Wait for all of them, even if one fails.
        let mut result = Ok(());
        while let Some(removed) = requests.next().await {
            match removed {
                Err(err) if !err.is_not_found() => result = result.and(Err(err)),
                _ => {}
            }
        }
        drop(requests);
        lease.release();
        result
    }

    /// Finds all backups on the server. Also returns the paths of directories
    /// that are something else, or backups that this version cannot handle.
    async fn list_backups(&self) -> Result<(Vec<Stored>, Vec<String>)> {
        let (mut backups, mut unexpected) = (Vec::new(), Vec::new());
        // Proxmox Backup Server uses the last one for namespaces.
        for kind in ["vm", "ct", "host", "ns"] {
            for entry in self.list_optional(kind).await? {
                if entry.is_file {
                    continue;
                }
                let path = format!("{kind}/{}", entry.name);
                let Ok(group) = Group::new(kind, &entry.name) else {
                    unexpected.push(path);
                    continue;
                };
                for entry in self.list(&path).await? {
                    self.ensure_wanted()?;
                    self.progress(|| format!("found {} backups", backups.len()));
                    if entry.is_file {
                        continue;
                    }
                    let Some(snapshot) = group.snapshot(&entry.name) else {
                        unexpected.push(format!("{path}/{}", entry.name));
                        continue;
                    };
                    let files = self.list(&snapshot.to_string()).await?;
                    // An empty directory is left of an interrupted deletion.
                    if !files.is_empty() {
                        backups.push(Stored {
                            snapshot,
                            names: files.into_iter().map(|file| file.name).collect(),
                        });
                    }
                }
            }
        }
        backups.sort_by_key(|backup| backup.snapshot.to_string());
        Ok((backups, unexpected))
    }

    /// Lists a directory that may be missing.
    async fn list_optional(&self, path: &str) -> Result<Vec<sftp::Entry>> {
        match self.list(path).await {
            Err(err) if is_not_found(&err) => Ok(Vec::new()),
            result => result,
        }
    }

    async fn list(&self, path: &str) -> Result<Vec<sftp::Entry>> {
        let path = self.repo.path(path);
        let mut result = self.try_list(&path).await;
        if matches!(&result, Err(err) if err.is_disconnected()) {
            tokio::time::sleep(RECONNECT_DELAY).await;
            result = self.try_list(&path).await;
        }
        result.with_context(|| format!("listing {path}"))
    }

    async fn try_list(&self, path: &str) -> sftp::Result<Vec<sftp::Entry>> {
        let client = self.repo.pool.get().await?;
        let result = client.list(path).await;
        client.release();
        result
    }

    /// Reads the indexes of a backup, checks them and hands them over with their
    /// names. With `blobs` it checks the other files as well.
    async fn read_backup(
        &self,
        backup: &Stored,
        blobs: bool,
        use_index: &mut (dyn FnMut(&str, &[u8]) + Send),
    ) -> Result<()> {
        let snapshot = &backup.snapshot;
        let mut listed = Vec::new();
        if backup.has(MANIFEST_NAME) {
            let limit = MAX_ENCODED_SIZE as u64;
            let raw = self.repo.load_file(snapshot, MANIFEST_NAME, limit).await?;
            listed = Manifest::parse(&raw)?.0.files;
            for file in &listed {
                ensure!(backup.has(&file.filename), "{} is missing", file.filename);
            }
        }
        for name in &backup.names {
            let file = listed.iter().position(|file| file.filename == *name);
            let file = file.map(|position| listed.swap_remove(position));
            if !is_index(name) && !(blobs && file.is_some()) {
                continue;
            }
            let raw = self.repo.load_file(snapshot, name, MAX_INDEX_SIZE).await?;
            let checked = tokio::task::spawn_blocking({
                let name = name.clone();
                move || {
                    match file {
                        Some(file) => file.check(&raw)?,
                        None => check_index(&name, &raw)?,
                    }
                    Ok::<_, anyhow::Error>(raw)
                }
            });
            let raw = checked
                .await?
                .with_context(|| format!("{name} is damaged"))?;
            if is_index(name) {
                use_index(name, &raw);
            }
        }
        Ok(())
    }

    /// Makes this the installation that writes to the repository, and returns
    /// what identifies it.
    async fn claim(&self, take_over: bool) -> Result<Option<RepoFile>> {
        let repo = self.repo;
        let _opened = repo.opened.lock().await;
        let client = repo.pool.control().await?;
        let mut file = repo.read_repo_file(&client).await;
        if file
            .as_ref()
            .is_err_and(|err| err.is::<serde_json::Error>())
        {
            self.info("replacing the damaged .proxy/repo.json".into());
            client.remove(&repo.path(".proxy/repo.json")).await?;
            file = repo.read_repo_file(&client).await;
        }
        let file = file?;
        if file.is_none() {
            let chunks = list_names(&client, &repo.path(".chunks")).await?;
            ensure!(
                !chunks.is_empty(),
                "there is no repository in {}",
                repo.root
            );
            make_dir(&client, &repo.path(".proxy")).await?;
        }
        make_dir(&client, &repo.path(".proxy/tmp")).await?;
        if take_over {
            let instance = repo.index.instance(random_id()?).await?;
            let path = repo.path(".proxy/lock");
            let old = client.get(&path, MAX_META_FILE).await;
            if old.is_ok_and(|owner| owner != instance.as_bytes()) {
                self.info("this installation takes over the repository".into());
            }
            replace(&client, &path, instance.as_bytes()).await?;
        }
        repo.lock(&client).await?;
        client.release();
        Ok(file)
    }

    /// Reads what the local index has to know about a backup.
    async fn read_entry(&self, mut backup: Stored, owner: &str) -> Result<Entry> {
        let repo = self.repo;
        let snapshot = backup.snapshot.clone();
        if !backup.has(MANIFEST_NAME) {
            let client = repo.pool.get().await?;
            let dir = repo.path(&snapshot.to_string());
            recover_manifest(&client, &dir, &mut backup.names).await?;
            client.release();
        }
        ensure!(
            backup.has(MANIFEST_NAME),
            "it has no manifest, so it was not completed or is being deleted; \
             delete its directory on the SFTP server"
        );
        let limit = MAX_ENCODED_SIZE as u64;
        let raw = repo.load_file(&snapshot, MANIFEST_NAME, limit).await?;
        let (manifest, json) = Manifest::parse(&raw)?;
        let group = &snapshot.group;
        ensure!(
            manifest.backup_type == group.kind
                && manifest.backup_id == group.id
                && manifest.backup_time == snapshot.time,
            "the manifest belongs to another backup"
        );
        for file in &manifest.files {
            if !backup.has(&file.filename) {
                self.problem(format!("{snapshot}: {} is missing", file.filename));
            }
        }
        let path = repo.path(&format!("{group}/owner"));
        let owner = match repo.load(&path, MAX_META_FILE).await {
            Ok(data) => String::from_utf8_lossy(&data).trim().to_string(),
            Err(err) if is_not_found(&err) => owner.to_string(),
            Err(err) => return Err(err),
        };
        Ok(Entry {
            owner,
            manifest: json,
            manifest_size: raw.len() as u64,
            protected: backup.has(PROTECTED_NAME),
            has_log: backup.has(LOG_NAME),
            snapshot,
        })
    }

    /// Replaces the local index, provided that nobody changed the repository
    /// since `claim`.
    async fn adopt(&self, before: Option<RepoFile>, entries: Vec<Entry>) -> Result<()> {
        let repo = self.repo;
        let mut opened = repo.opened.lock().await;
        let client = repo.pool.control().await?;
        let instance = repo.index.instance(random_id()?).await?;
        repo.verify_lock(&client, &instance).await?;
        let file = repo.read_repo_file(&client).await?;
        client.release();
        ensure!(
            file == before,
            "the repository was changed in the meantime, run it again"
        );
        let marker = match file {
            Some(file) => Marker {
                repository: file.id,
                epoch: file.epoch,
                pending: String::new(),
            },
            // The check below creates the file.
            None => Marker {
                repository: random_id()?,
                ..Marker::default()
            },
        };
        repo.index.replace(entries, marker).await?;
        *opened = false;
        repo.check(&mut opened).await
    }
}

/// Number and size of chunks.
#[derive(Default)]
struct Total {
    count: u64,
    size: u64,
}

impl Total {
    fn add(&mut self, size: u64) {
        self.count += 1;
        self.size += size;
    }
}

impl std::fmt::Display for Total {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let size = self.size as f64 / (1 << 20) as f64;
        match size < 1024.0 {
            true => write!(f, "{} chunks ({size:.1} MiB)", self.count),
            false => write!(f, "{} chunks ({:.1} GiB)", self.count, size / 1024.0),
        }
    }
}

fn steps() -> impl Iterator<Item = Range<u32>> {
    (0..CHUNK_DIRS / STEP).map(|step| step * STEP..(step + 1) * STEP)
}

fn progress_text(step: &Range<u32>) -> String {
    format!("looked at {}% of the chunks", step.start * 100 / CHUNK_DIRS)
}

/// The first digest that belongs into a directory.
fn first_digest(dir: u32) -> Digest {
    let mut digest = [0; 32];
    digest[..2].copy_from_slice(&(dir as u16).to_be_bytes());
    digest
}

fn last_digest(step: &Range<u32>) -> Digest {
    let mut digest = [0xff; 32];
    digest[..2].copy_from_slice(&((step.end - 1) as u16).to_be_bytes());
    digest
}

fn is_not_found(err: &anyhow::Error) -> bool {
    is_sftp_error(err, sftp::Error::is_not_found)
}

/// Ends the job if the server is away. Other errors are left to the caller.
fn unless_outage<T>(result: Result<T>) -> Result<Result<T>> {
    match result {
        Err(err) if is_sftp_error(&err, sftp::Error::is_outage) => Err(err),
        result => Ok(result),
    }
}

/// Ends the job unless a chunk is certainly missing or damaged. If the server
/// just refuses to read it, it must not be forgotten.
fn only_damage<T>(result: Result<T>) -> Result<Result<T>> {
    let is_other = |err: &sftp::Error| {
        !err.is_not_found()
            && !matches!(err, sftp::Error::Size { .. } | sftp::Error::TooLarge { .. })
    };
    match result {
        Err(err) if is_sftp_error(&err, is_other) => Err(err),
        result => Ok(result),
    }
}

fn is_sftp_error(err: &anyhow::Error, test: impl Fn(&sftp::Error) -> bool) -> bool {
    err.downcast_ref().is_some_and(test)
}
