//! The regular API: login, status and lists.
//!
//! Nothing in here talks to the SFTP server except for starting a backup, so
//! an outage cannot slow down Proxmox VE.

use std::collections::{BTreeMap, HashSet};
use std::convert::Infallible;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, Result};
use hyper::body::Incoming;
use hyper::header::CONTENT_TYPE;
use hyper::service::service_fn;
use hyper::{Method, Request, StatusCode};
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;
use tracing::{info, warn};

use crate::auth::Auth;
use crate::backup::{Backup, speedtest};
use crate::config::Config;
use crate::format::{MANIFEST_NAME, Manifest};
use crate::http::{
    ApiError, ApiResult, Params, param, parse_form, query_params, read_body, reply_data,
};
use crate::index::{Entry, Index};
use crate::pool::Pool;
use crate::reader::Reader;
use crate::repo::{Repo, Status};
use crate::server::Reply;
use crate::session::{self, BACKUP_PROTOCOL, READER_PROTOCOL};
use crate::snapshot::{Group, Snapshot};

/// The version of Proxmox Backup Server whose API is imitated.
const VERSION: &str = "4.2";
/// Parallel requests per session. For a restore this limits the memory used for
/// chunks that the client has not taken yet.
const BACKUP_STREAMS: u32 = 16;
const READER_STREAMS: u32 = 8;
const MAX_LOGIN_BODY: usize = 64 * 1024;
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
            capacity: config.capacity_bytes,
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

        // The only two requests that need no login.
        match (&method, &path[..]) {
            (&Method::GET, ["health"]) => return Ok(reply_data(self.health())),
            (&Method::POST, ["api2", "json", "access", "ticket"]) => return self.login(req).await,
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

        let params = query_params(&req);
        match (&method, path) {
            (&Method::GET, ["version"]) => Ok(reply_data(json!({
                "version": VERSION,
                "release": "0",
                "repoid": concat!("pbs-proxy-", env!("CARGO_PKG_VERSION")),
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

    async fn login(&self, req: Request<Incoming>) -> ApiResult {
        let is_json = req
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("application/json"));
        let body = read_body(&mut req.into_body(), 0, MAX_LOGIN_BODY).await?;
        let (user, password) = if is_json {
            let body: Value = serde_json::from_slice(&body).context("login")?;
            let get = |name: &str| body[name].as_str().unwrap_or_default().to_string();
            (get("username"), get("password"))
        } else {
            let mut body = parse_form(&body);
            let mut get = |name| body.remove(name).unwrap_or_default();
            (get("username"), get("password"))
        };

        match self.auth.login(&user, &password) {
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

    pub async fn find(&self, snapshot: &Snapshot) -> Result<Entry, ApiError> {
        let group = snapshot.group.clone();
        self.index
            .snapshots(Some(group.kind), Some(group.id))
            .await?
            .into_iter()
            .find(|entry| entry.snapshot == *snapshot)
            .ok_or_else(|| ApiError::not_found(format!("no such backup {snapshot}")))
    }

    async fn start_backup(self: Arc<Self>, req: Request<Incoming>, params: Params) -> ApiResult {
        self.check_location(None, &params)?;
        if params
            .get("benchmark")
            .is_some_and(|value| value == "true" || value == "1")
        {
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
        self.find(&snapshot).await?;
        let reader = Arc::new(Reader::new(self, snapshot.clone()));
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
    ApiError::not_found(format!("{method} {what} is not supported by pbs-proxy yet"))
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
    add("protected", json!(false));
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
    files
}
