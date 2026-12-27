// SPDX-License-Identifier: Apache-2.0

//! The regular API: login, status, lists and changes to finished backups.
//!
//! Only starting a backup and changing one talk to the SFTP server, so an
//! outage cannot slow down Proxmox VE.

use std::collections::{BTreeMap, HashSet};
use std::convert::Infallible;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use bytes::Bytes;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{HeaderMap, Method, Request, StatusCode};
use jiff::tz::TimeZone;
use serde_json::{Map, Value, json};
use tokio::sync::{Semaphore, mpsc};
use tracing::{info, warn};

use crate::auth::{Auth, now};
use crate::backup::{Backup, speedtest};
use crate::config::Config;
use crate::format::{Blob, LOG_NAME, MANIFEST_NAME, MAX_ENCODED_SIZE, Manifest, UNENCRYPTED_ERROR};
use crate::http::{
    ApiError, ApiResult, Params, flag, param, query_params, read_body, read_params, reply_data,
    reply_stream,
};
use crate::index::{Entry, Index};
use crate::pool::Pool;
use crate::prune::{self, Keep};
use crate::reader::Reader;
use crate::repo::{Change, MIN_AGE, Repo, Status, Task};
use crate::server::Reply;
use crate::session::{self, BACKUP_PROTOCOL, READER_PROTOCOL};
use crate::snapshot::{Group, Snapshot};

/// The version of Proxmox Backup Server whose API is imitated.
const VERSION: &str = "4.2";
/// Parallel requests per session. For a restore this limits the memory used for
/// chunks that the client has not taken yet.
const BACKUP_STREAMS: u32 = 16;
const READER_STREAMS: u32 = 8;
/// Slows down guessing.
const FAILED_LOGIN_DELAY: Duration = Duration::from_secs(3);

pub struct App {
    pub index: Index,
    pub repo: Repo,
    pub require_encryption: bool,
    /// Memory for chunks being uploaded, in KiB.
    pub chunk_memory: Semaphore,
    auth: Auth,
    datastore: String,
    capacity: Option<u64>,
    busy: Mutex<HashSet<Group>>,
}

/// Keeps other backups of the same group out.
pub struct GroupLock {
    app: Arc<App>,
    group: Group,
}

impl Drop for GroupLock {
    fn drop(&mut self) {
        let busy = self.app.busy.lock();
        busy.unwrap_or_else(PoisonError::into_inner)
            .remove(&self.group);
    }
}

impl App {
    pub fn new(config: &Config, auth: Auth) -> Result<Arc<Self>> {
        let index = Index::open(&config.data_dir.join("index.db"))?;
        let pool = Pool::new(config.sftp.client_config()?, config.sftp.connections);
        Ok(Arc::new(Self {
            repo: Repo::new(pool, &config.sftp.path, index.clone()),
            index,
            require_encryption: config.require_encryption,
            chunk_memory: Semaphore::new(config.chunk_memory_mib as usize * 1024),
            auth,
            datastore: config.datastore.clone(),
            capacity: config.capacity_bytes(),
            busy: Mutex::default(),
        }))
    }

    pub fn owner(&self) -> &str {
        self.auth.user()
    }

    pub fn lock_group(self: &Arc<Self>, group: &Group) -> Option<GroupLock> {
        let mut busy = self.busy.lock().unwrap_or_else(PoisonError::into_inner);
        busy.insert(group.clone()).then(|| GroupLock {
            app: self.clone(),
            group: group.clone(),
        })
    }

    pub async fn handle(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply, Infallible> {
        let method = req.method().clone();
        let path = req.uri().path().to_string();
        Ok(self.route(req).await.unwrap_or_else(|err| {
            info!("{method} {path}: {} {}", err.status.as_u16(), err.message);
            err.reply()
        }))
    }

    async fn route(self: Arc<Self>, req: Request<Incoming>) -> ApiResult {
        let path = req.uri().path().to_string();
        // Some clients send double slashes.
        let path: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
        let method = req.method().clone();

        // The only requests that need no login or another one.
        match (&method, &path[..]) {
            (&Method::GET, ["health"]) => return Ok(reply_data(self.health())),
            (&Method::POST, ["api2", "json", "access", "ticket"]) => return self.login(req).await,
            (&Method::POST, ["jobs", name]) => {
                return self
                    .clone()
                    .start_job(name, &query_params(&req), req.headers());
            }
            _ => {}
        }
        if !self.auth.check(req.headers(), method != Method::GET) {
            tokio::time::sleep(FAILED_LOGIN_DELAY).await;
            return Err(ApiError::new(
                StatusCode::UNAUTHORIZED,
                "authentication failed",
            ));
        }
        let ["api2", "json", path @ ..] = &path[..] else {
            return Err(ApiError::not_found("not found"));
        };

        match path {
            ["admin", "datastore", store, "upload-backup-log"] if method == Method::POST => {
                return self.upload_log(store, req).await;
            }
            ["admin", "datastore", store, action] if method != Method::GET => {
                let params = read_params(req).await?;
                self.check_location(Some(store), &params)?;
                return match (&method, *action) {
                    (&Method::DELETE, "snapshots") => self.delete(&params).await,
                    (&Method::POST, "prune") => self.prune(&params).await,
                    (&Method::PUT, "notes") => {
                        let notes = param(&params, "notes")?.to_string();
                        self.change(&params, Change::Notes(notes)).await
                    }
                    (&Method::PUT, "protected") => {
                        param(&params, "protected")?;
                        let protect = flag(&params, "protected")?;
                        self.change(&params, Change::Protect(protect)).await
                    }
                    _ => Err(not_supported(&method, action)),
                };
            }
            _ => {}
        }
        let params = query_params(&req);
        match (&method, path) {
            (&Method::GET, ["version"]) => Ok(reply_data(json!({
                "version": VERSION,
                "release": "0",
                "repoid": format!("pbs-proxy-{}", crate::VERSION),
            }))),
            (&Method::GET, ["admin", "datastore"]) => Ok(reply_data(json!([{
                "store": self.datastore,
                "comment": "pbs-proxy",
            }]))),
            (&Method::GET, ["admin", "datastore", store, action]) => {
                self.check_location(Some(store), &params)?;
                match *action {
                    "status" => self.datastore_status().await,
                    "snapshots" => self.snapshots(&params).await,
                    "groups" => self.groups().await,
                    "files" => self.files(&params).await,
                    "notes" => self.notes(&params).await,
                    "protected" => {
                        let entry = self.find(&Snapshot::from_params(&params)?).await?;
                        Ok(reply_data(entry.protected.into()))
                    }
                    _ => Err(not_supported(&method, action)),
                }
            }
            (&Method::GET, ["backup"]) => self.start_backup(req, params).await,
            (&Method::GET, ["reader"]) => self.start_reader(req, params).await,
            _ => Err(not_supported(&method, &path.join("/"))),
        }
    }

    fn health(&self) -> Value {
        let (sftp, reason) = match self.repo.status() {
            Status::Starting => ("starting", None),
            Status::Online => ("online", None),
            // Needs no login, so no details.
            Status::Offline(_) => ("offline", Some("SFTP server is not available, see the log")),
            Status::Blocked(_) => ("blocked", Some("backups are blocked, see the log")),
        };
        json!({ "sftp": sftp, "reason": reason })
    }

    /// Runs a job for a command on this machine. It ends early if the command
    /// does.
    fn start_job(self: Arc<Self>, name: &str, params: &Params, headers: &HeaderMap) -> ApiResult {
        if !self.auth.is_local(headers) {
            return Err(ApiError::new(
                StatusCode::UNAUTHORIZED,
                "authentication failed",
            ));
        }
        let task = match name {
            "check" => Task::Check {
                read_data: flag(params, "read-data")?,
            },
            "reindex" => Task::Reindex {
                take_over: flag(params, "take-over")?,
            },
            "gc" => Task::Gc {
                delete: flag(params, "delete")?,
                min_age: MIN_AGE,
            },
            _ => return Err(not_supported(&Method::POST, name)),
        };
        let (output, mut messages) = mpsc::unbounded_channel();
        tokio::spawn(async move { self.repo.run(task, self.owner(), output).await });
        let (mut sender, reply) = reply_stream();
        tokio::spawn(async move {
            while let Some(message) = messages.recv().await {
                let mut line = serde_json::to_vec(&message).unwrap_or_default();
                line.push(b'\n');
                if sender.send_data(Bytes::from(line)).await.is_err() {
                    break;
                }
            }
        });
        Ok(reply)
    }

    async fn login(&self, req: Request<Incoming>) -> ApiResult {
        let params = read_params(req).await?;
        let user = param(&params, "username")?;
        let password = param(&params, "password")?;
        match self.auth.login(user, password) {
            Some(ticket) => Ok(reply_data(json!({
                "username": user,
                "ticket": ticket.ticket,
                "CSRFPreventionToken": ticket.csrf_token,
            }))),
            None => {
                warn!("failed login");
                tokio::time::sleep(FAILED_LOGIN_DELAY).await;
                Err(ApiError::new(
                    StatusCode::UNAUTHORIZED,
                    "authentication failed",
                ))
            }
        }
    }

    /// There is one datastore and it has no namespaces.
    fn check_location(&self, store: Option<&str>, params: &Params) -> Result<(), ApiError> {
        let store = match store {
            Some(store) => store,
            None => param(params, "store")?,
        };
        if store != self.datastore {
            return Err(ApiError::not_found(format!("no such datastore {store:?}")));
        }
        if params.get("ns").is_some_and(|ns| !ns.is_empty()) {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "namespaces are not supported",
            ));
        }
        Ok(())
    }

    /// The last known numbers, so this works while the server is away.
    async fn datastore_status(&self) -> ApiResult {
        let (total, available) = match (self.capacity, self.repo.space().await?) {
            (Some(total), _) => (total, total.saturating_sub(self.index.used())),
            (None, Some(space)) => (space.total, space.available),
            (None, None) => (0, 0),
        };
        Ok(reply_data(json!({
            "total": total,
            "used": total.saturating_sub(available),
            "avail": available,
        })))
    }

    async fn snapshots(&self, params: &Params) -> ApiResult {
        let get = |name| params.get(name).cloned();
        let entries = self
            .index
            .snapshots(get("backup-type"), get("backup-id"))
            .await?;
        Ok(reply_data(entries.iter().map(describe).collect()))
    }

    async fn groups(&self) -> ApiResult {
        // Entries are sorted by time, so the last one wins.
        let mut groups = BTreeMap::new();
        for entry in self.index.snapshots(None, None).await? {
            let group = entry.snapshot.group.to_string();
            let count = groups.get(&group).map_or(0, |(count, _)| *count);
            groups.insert(group, (count + 1, entry));
        }
        let groups = groups.values().map(|(count, last)| {
            json!({
                "backup-type": last.snapshot.group.kind,
                "backup-id": last.snapshot.group.id,
                "last-backup": last.snapshot.time,
                "backup-count": count,
                "files": files(last).iter().map(|file| &file["filename"]).collect::<Vec<_>>(),
                "owner": last.owner,
            })
        });
        Ok(reply_data(groups.collect()))
    }

    async fn files(&self, params: &Params) -> ApiResult {
        let snapshot = Snapshot::from_params(params)?;
        let entry = self.find(&snapshot).await?;
        Ok(reply_data(files(&entry).into()))
    }

    async fn notes(&self, params: &Params) -> ApiResult {
        let entry = self.find(&Snapshot::from_params(params)?).await?;
        let notes = serde_json::from_slice(&entry.manifest)
            .ok()
            .and_then(|manifest: Manifest| manifest.unprotected.get("notes").cloned());
        Ok(reply_data(notes.unwrap_or_else(|| "".into())))
    }

    async fn find(&self, snapshot: &Snapshot) -> Result<Entry, ApiError> {
        self.index
            .snapshot(snapshot)
            .await?
            .ok_or_else(|| ApiError::not_found(format!("no such backup {snapshot}")))
    }

    /// Changes one backup.
    async fn change(self: &Arc<Self>, params: &Params, change: Change) -> ApiResult {
        let snapshot = Snapshot::from_params(params)?;
        self.find(&snapshot).await?;
        self.run_change(vec![snapshot], change).await?;
        Ok(reply_data(Value::Null))
    }

    /// Must not stop halfway if the client disconnects.
    async fn run_change(self: &Arc<Self>, snapshots: Vec<Snapshot>, change: Change) -> Result<()> {
        let app = self.clone();
        tokio::spawn(async move { app.repo.change(&snapshots, &change).await }).await?
    }

    async fn delete(self: &Arc<Self>, params: &Params) -> ApiResult {
        let snapshot = Snapshot::from_params(params)?;
        let entry = self.find(&snapshot).await?;
        if entry.protected {
            return Err(anyhow!("{snapshot} is protected").into());
        }
        self.run_change(vec![snapshot.clone()], Change::Delete)
            .await?;
        info!("{snapshot}: deleted");
        Ok(reply_data(Value::Null))
    }

    /// Applies the retention rules to one group.
    async fn prune(self: &Arc<Self>, params: &Params) -> ApiResult {
        let group = Group::new(param(params, "backup-type")?, param(params, "backup-id")?)?;
        let keep = Keep::from_params(params)?;
        let dry_run = flag(params, "dry-run")?;
        let entries = self
            .index
            .snapshots(Some(group.kind.clone()), Some(group.id.clone()))
            .await?;
        let backups: Vec<(i64, bool)> = entries
            .iter()
            .map(|entry| (entry.snapshot.time, entry.protected))
            .collect();
        let mut kept = prune::select(&backups, &keep, now(), &TimeZone::system())?;
        for (entry, keep) in entries.iter().zip(&mut kept) {
            *keep |= self.repo.is_in_use(&entry.snapshot);
        }

        let expired: Vec<Snapshot> = entries
            .iter()
            .zip(&kept)
            .filter(|(_, keep)| !**keep)
            .map(|(entry, _)| entry.snapshot.clone())
            .collect();
        if !dry_run && !expired.is_empty() {
            let count = expired.len();
            self.run_change(expired, Change::Delete).await?;
            info!("{group}: retention deleted {count} backups");
        }
        let result = entries.iter().zip(kept).map(|(entry, keep)| {
            json!({
                "backup-type": group.kind,
                "backup-id": group.id,
                "backup-time": entry.snapshot.time,
                "keep": keep,
                "protected": entry.protected,
            })
        });
        Ok(reply_data(result.collect()))
    }

    async fn upload_log(self: &Arc<Self>, store: &str, req: Request<Incoming>) -> ApiResult {
        let params = query_params(&req);
        self.check_location(Some(store), &params)?;
        let data = read_body(&mut req.into_body(), 0, MAX_ENCODED_SIZE).await?;
        let blob = Blob::parse(&data).context(LOG_NAME)?;
        if self.require_encryption && !blob.encrypted {
            return Err(anyhow!(UNENCRYPTED_ERROR).into());
        }
        self.change(&params, Change::Log(data)).await
    }

    async fn start_backup(self: Arc<Self>, req: Request<Incoming>, params: Params) -> ApiResult {
        self.check_location(None, &params)?;
        if flag(&params, "benchmark")? {
            let (reply, session) =
                session::accept(req, BACKUP_PROTOCOL, BACKUP_STREAMS, service_fn(speedtest))
                    .map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, err))?;
            tokio::spawn(session);
            return Ok(reply);
        }
        let backup = Backup::start(self, &params).await?;
        let service = {
            let backup = backup.clone();
            service_fn(move |req| backup.clone().handle(req))
        };
        match session::accept(req, BACKUP_PROTOCOL, BACKUP_STREAMS, service) {
            Ok((reply, session)) => {
                tokio::spawn(backup.run(session));
                Ok(reply)
            }
            Err(err) => {
                backup.end().await;
                Err(ApiError::new(StatusCode::BAD_REQUEST, err))
            }
        }
    }

    async fn start_reader(self: Arc<Self>, req: Request<Incoming>, params: Params) -> ApiResult {
        self.check_location(None, &params)?;
        let snapshot = Snapshot::from_params(&params)?;
        let reader = Arc::new(Reader::new(self.clone(), snapshot.clone()));
        self.find(&snapshot).await?;
        let service = service_fn(move |req| reader.clone().handle(req));
        let (reply, session) = session::accept(req, READER_PROTOCOL, READER_STREAMS, service)
            .map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, err))?;
        info!("{snapshot}: restore session started");
        tokio::spawn(async move {
            // Clients just hang up when they are done.
            let _ = session.await;
            info!("{snapshot}: restore session ended");
        });
        Ok(reply)
    }
}

fn not_supported(method: &Method, what: &str) -> ApiError {
    ApiError::not_found(format!("{method} {what} is not supported by pbs-proxy"))
}

/// A list item as Proxmox Backup Server formats it.
fn describe(entry: &Entry) -> Value {
    let files = files(entry);
    let size: u64 = files.iter().filter_map(|file| file["size"].as_u64()).sum();
    let mut item = Map::new();
    let mut add = |name: &str, value: Value| item.insert(name.to_string(), value);
    add("backup-type", json!(entry.snapshot.group.kind));
    add("backup-id", json!(entry.snapshot.group.id));
    add("backup-time", json!(entry.snapshot.time));
    add("owner", json!(entry.owner));
    add("protected", json!(entry.protected));
    add("files", json!(files));
    add("size", json!(size));
    if let Ok(manifest) = serde_json::from_slice::<Manifest>(&entry.manifest) {
        if let Some(fingerprint) = manifest.unprotected.get("key-fingerprint") {
            add("fingerprint", fingerprint.clone());
        }
        let notes = manifest.unprotected.get("notes").and_then(Value::as_str);
        if let Some(line) = notes.and_then(|notes| notes.lines().next()) {
            add("comment", json!(line));
        }
    }
    Value::Object(item)
}

/// The files of a backup, including the manifest itself.
fn files(entry: &Entry) -> Vec<Value> {
    // `finish` checked it, so this cannot fail unless the index is damaged.
    let Ok(manifest) = serde_json::from_slice::<Manifest>(&entry.manifest) else {
        return Vec::new();
    };
    let signed = match manifest.signature {
        Some(_) => "sign-only",
        None => "none",
    };
    let mut files: Vec<Value> = manifest
        .files
        .iter()
        .map(|file| {
            json!({
                "filename": file.filename,
                "crypt-mode": file.crypt_mode,
                "size": file.size,
            })
        })
        .collect();
    files.push(json!({
        "filename": MANIFEST_NAME,
        "crypt-mode": signed,
        "size": entry.manifest_size,
    }));
    if entry.has_log {
        files.push(json!({ "filename": LOG_NAME }));
    }
    files
}
