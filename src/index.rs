//! Local index in SQLite: which chunks and backups exist on the SFTP server.
//!
//! It answers lists and status while the server is away and tells which chunks
//! need no upload. The SFTP server remains the source of truth.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::format::Digest;
use crate::sftp::Space;
use crate::snapshot::{Group, Snapshot};

const SCHEMA_VERSION: i64 = 1;
const SCHEMA: &str = "
    CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
    CREATE TABLE chunks (digest BLOB PRIMARY KEY, size INTEGER NOT NULL) WITHOUT ROWID;
    CREATE TABLE snapshots (
        kind TEXT NOT NULL,
        id TEXT NOT NULL,
        time INTEGER NOT NULL,
        owner TEXT NOT NULL,
        manifest BLOB NOT NULL,
        manifest_size INTEGER NOT NULL,
        complete INTEGER NOT NULL,
        PRIMARY KEY (kind, id, time)
    ) WITHOUT ROWID;
    PRAGMA user_version = 1;
";

#[derive(Clone)]
pub struct Index {
    db: Arc<Mutex<Connection>>,
    /// Sum of all chunk sizes, too slow to compute on every status request.
    used: Arc<AtomicU64>,
}

/// What the local index knows about the repository on the SFTP server.
///
/// The epoch changes with every backup, on both sides. If they differ, one side
/// was restored from an older copy and the index cannot be trusted.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Marker {
    pub repository: String,
    pub epoch: String,
    /// Epoch being written to the server; it may or may not have arrived.
    pub pending: String,
}

#[derive(Debug, Clone)]
pub struct Entry {
    pub snapshot: Snapshot,
    pub owner: String,
    /// Content of `index.json`.
    pub manifest: Vec<u8>,
    /// Size of `index.json.blob`.
    pub manifest_size: u64,
}

impl Index {
    pub fn open(path: &Path) -> Result<Self> {
        let db = Connection::open(path).with_context(|| format!("opening {path:?}"))?;
        // Losing the last chunks in a power failure only means another upload.
        // Everything else goes through `durable`.
        db.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA journal_size_limit = 16777216;
             PRAGMA busy_timeout = 5000;",
        )?;
        let version: i64 = db.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        if version == 0 {
            db.execute_batch(&format!("BEGIN; {SCHEMA} COMMIT;"))?;
        } else {
            ensure!(
                version == SCHEMA_VERSION,
                "{path:?} was created by another version of pbs-proxy"
            );
        }
        let used: i64 = db.query_row("SELECT coalesce(sum(size), 0) FROM chunks", [], |row| {
            row.get(0)
        })?;
        Ok(Self {
            db: Arc::new(Mutex::new(db)),
            used: Arc::new(AtomicU64::new(used as u64)),
        })
    }

    /// Runs a query without blocking the async runtime.
    async fn call<T: Send + 'static>(
        &self,
        query: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            query(&mut db.lock().unwrap_or_else(PoisonError::into_inner))
        })
        .await
        .context("index query failed")?
        .context("local index")
    }

    /// Like `call`, with a transaction that survives a power failure.
    async fn durable<T: Send + 'static>(
        &self,
        update: impl FnOnce(&Transaction) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.call(move |db| {
            db.execute_batch("PRAGMA synchronous = FULL")?;
            let result = (|| {
                let transaction = db.transaction()?;
                let value = update(&transaction)?;
                transaction.commit()?;
                Ok(value)
            })();
            db.execute_batch("PRAGMA synchronous = NORMAL")?;
            result
        })
        .await
    }

    pub fn used(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }

    pub async fn has_chunk(&self, digest: Digest) -> Result<bool> {
        Ok(self.missing_chunk(vec![digest]).await?.is_none())
    }

    /// Returns one of `digests` that is not in the index, if there is any.
    pub async fn missing_chunk(&self, digests: Vec<Digest>) -> Result<Option<Digest>> {
        self.call(move |db| {
            let mut query = db.prepare_cached("SELECT 1 FROM chunks WHERE digest = ?")?;
            for digest in digests {
                if !query.exists([digest])? {
                    return Ok(Some(digest));
                }
            }
            Ok(None)
        })
        .await
    }

    /// Records a chunk that is safely stored on the SFTP server.
    pub async fn add_chunk(&self, digest: Digest, size: u64) -> Result<()> {
        let used = self.used.clone();
        self.call(move |db| {
            let added = db
                .prepare_cached("INSERT OR IGNORE INTO chunks VALUES (?, ?)")?
                .execute(params![digest, size as i64])?;
            if added > 0 {
                used.fetch_add(size, Ordering::Relaxed);
            }
            Ok(())
        })
        .await
    }

    pub async fn marker(&self) -> Result<Option<Marker>> {
        self.call(|db| {
            let Some(repository) = get(db, "repository")? else {
                return Ok(None);
            };
            Ok(Some(Marker {
                repository,
                epoch: get(db, "epoch")?.unwrap_or_default(),
                pending: get(db, "pending_epoch")?.unwrap_or_default(),
            }))
        })
        .await
    }

    pub async fn set_marker(&self, marker: Marker) -> Result<()> {
        self.durable(move |db| {
            set(db, "repository", &marker.repository)?;
            set(db, "epoch", &marker.epoch)?;
            set(db, "pending_epoch", &marker.pending)
        })
        .await
    }

    /// Returns the ID of this installation, storing `new` on first use.
    pub async fn instance(&self, new: String) -> Result<String> {
        self.durable(move |db| match get(db, "instance")? {
            Some(id) => Ok(id),
            None => set(db, "instance", &new).map(|()| new),
        })
        .await
    }

    /// Last known disk space of the SFTP server.
    pub async fn space(&self) -> Result<Option<Space>> {
        self.call(|db| {
            let number = |key| Ok::<_, anyhow::Error>(get(db, key)?.and_then(|v| v.parse().ok()));
            Ok(number("space_total")?
                .zip(number("space_available")?)
                .map(|(total, available)| Space { total, available }))
        })
        .await
    }

    pub async fn set_space(&self, space: Space) -> Result<()> {
        self.call(move |db| {
            set(db, "space_total", &space.total.to_string())?;
            set(db, "space_available", &space.available.to_string())
        })
        .await
    }

    /// Announces a backup that is about to appear on the server. It stays
    /// hidden until `complete_snapshot`.
    pub async fn announce_snapshot(&self, entry: Entry) -> Result<()> {
        self.durable(move |db| {
            db.execute(
                "INSERT INTO snapshots VALUES (?, ?, ?, ?, ?, ?, 0)",
                params![
                    entry.snapshot.group.kind,
                    entry.snapshot.group.id,
                    entry.snapshot.time,
                    entry.owner,
                    entry.manifest,
                    entry.manifest_size as i64,
                ],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn complete_snapshot(&self, snapshot: Snapshot) -> Result<()> {
        self.durable(move |db| {
            let changed = db.execute(
                "UPDATE snapshots SET complete = 1 WHERE kind = ? AND id = ? AND time = ?",
                params![snapshot.group.kind, snapshot.group.id, snapshot.time],
            )?;
            ensure!(changed == 1, "{snapshot} is missing");
            Ok(())
        })
        .await
    }

    /// Forgets an announced backup that never made it to the server.
    pub async fn drop_announced(&self, snapshot: Snapshot) -> Result<()> {
        self.durable(move |db| {
            db.execute(
                "DELETE FROM snapshots
                 WHERE kind = ? AND id = ? AND time = ? AND complete = 0",
                params![snapshot.group.kind, snapshot.group.id, snapshot.time],
            )?;
            Ok(())
        })
        .await
    }

    /// Backups whose `finish` was interrupted.
    pub async fn announced(&self) -> Result<Vec<Entry>> {
        self.entries(false, None, None).await
    }

    /// Complete backups, optionally of one type or ID.
    pub async fn snapshots(&self, kind: Option<String>, id: Option<String>) -> Result<Vec<Entry>> {
        self.entries(true, kind, id).await
    }

    async fn entries(
        &self,
        complete: bool,
        kind: Option<String>,
        id: Option<String>,
    ) -> Result<Vec<Entry>> {
        self.call(move |db| {
            let mut query = db.prepare_cached(
                "SELECT kind, id, time, owner, manifest, manifest_size FROM snapshots
                 WHERE complete = ?1 AND kind = coalesce(?2, kind) AND id = coalesce(?3, id)
                 ORDER BY kind, id, time",
            )?;
            let rows = query.query_map(params![complete, kind, id], |row| {
                Ok(Entry {
                    snapshot: Snapshot {
                        group: Group {
                            kind: row.get(0)?,
                            id: row.get(1)?,
                        },
                        time: row.get(2)?,
                    },
                    owner: row.get(3)?,
                    manifest: row.get(4)?,
                    manifest_size: row.get::<_, i64>(5)? as u64,
                })
            })?;
            Ok(rows.collect::<Result<_, _>>()?)
        })
        .await
    }
}

fn get(db: &Connection, key: &str) -> Result<Option<String>> {
    Ok(db
        .prepare_cached("SELECT value FROM meta WHERE key = ?")?
        .query_row([key], |row| row.get(0))
        .optional()?)
}

fn set(db: &Connection, key: &str, value: &str) -> Result<()> {
    db.prepare_cached("INSERT OR REPLACE INTO meta VALUES (?, ?)")?
        .execute([key, value])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, time: i64) -> Entry {
        Entry {
            snapshot: Snapshot {
                group: Group::new("vm", id).unwrap(),
                time,
            },
            owner: "backup@pbs".into(),
            manifest: b"{}".to_vec(),
            manifest_size: 14,
        }
    }

    #[tokio::test]
    async fn survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("index.db");
        let index = Index::open(&path).unwrap();
        assert_eq!(index.marker().await.unwrap(), None);
        assert_eq!(index.instance("a".into()).await.unwrap(), "a");
        index.add_chunk([1; 32], 100).await.unwrap();
        index.add_chunk([1; 32], 100).await.unwrap();
        let marker = Marker {
            repository: "r".into(),
            epoch: "1".into(),
            pending: "2".into(),
        };
        index.set_marker(marker.clone()).await.unwrap();
        index.announce_snapshot(entry("100", 1)).await.unwrap();
        index.announce_snapshot(entry("100", 2)).await.unwrap();
        index
            .complete_snapshot(entry("100", 1).snapshot)
            .await
            .unwrap();
        drop(index);

        let index = Index::open(&path).unwrap();
        assert_eq!(index.marker().await.unwrap(), Some(marker));
        assert_eq!(index.instance("b".into()).await.unwrap(), "a");
        assert_eq!(index.used(), 100);
        assert!(index.has_chunk([1; 32]).await.unwrap());
        assert!(!index.has_chunk([2; 32]).await.unwrap());

        let list = index.snapshots(None, None).await.unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].snapshot, entry("100", 1).snapshot);
        let none = index.snapshots(Some("ct".into()), None).await.unwrap();
        assert!(none.is_empty());
        let announced = index.announced().await.unwrap();
        assert_eq!(announced.len(), 1);
        assert_eq!(announced[0].snapshot, entry("100", 2).snapshot);
        // Complete backups are never dropped this way.
        for time in [1, 2] {
            index
                .drop_announced(entry("100", time).snapshot)
                .await
                .unwrap();
        }
        assert_eq!(index.snapshots(None, None).await.unwrap().len(), 1);
        assert!(index.announced().await.unwrap().is_empty());
    }
}
