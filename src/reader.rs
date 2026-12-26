//! Restore session: hands out the files of one backup and their chunks.

use std::convert::Infallible;
use std::sync::Arc;

use anyhow::Context;
use hyper::body::Incoming;
use hyper::{Method, Request};
use tracing::warn;

use crate::api::{App, ReadGuard};
use crate::format::{MAX_INDEX_SIZE, check_index, parse_digest};
use crate::http::{ApiError, ApiResult, Params, param, query_params, reply_binary};
use crate::server::Reply;
use crate::snapshot::{Snapshot, check_file_name};

pub struct Reader {
    app: Arc<App>,
    snapshot: Snapshot,
    /// Keeps the backup from being deleted meanwhile.
    _guard: ReadGuard,
}

impl Reader {
    pub fn new(app: Arc<App>, snapshot: Snapshot) -> Self {
        Self {
            _guard: app.guard_reading(&snapshot),
            app,
            snapshot,
        }
    }

    pub async fn handle(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply, Infallible> {
        let params = query_params(&req);
        let result = match (req.method(), req.uri().path()) {
            (&Method::GET, "/download") => self.download(&params).await,
            (&Method::GET, "/chunk") => self.chunk(&params).await,
            (_, path) => Err(ApiError::not_found(format!("{path} is not supported"))),
        };
        Ok(result.unwrap_or_else(|err| {
            warn!("{}: restore: {}", self.snapshot, err.message);
            err.reply()
        }))
    }

    async fn download(&self, params: &Params) -> ApiResult {
        let name = param(params, "file-name")?;
        check_file_name(name)?;
        let repo = &self.app.repo;
        let data = repo.load_file(&self.snapshot, name, MAX_INDEX_SIZE).await?;
        if !name.ends_with(".blob") {
            check_index(name, &data).with_context(|| format!("{name} is damaged"))?;
        }
        Ok(reply_binary(data))
    }

    /// There is one account, which may read all backups, so unlike Proxmox Backup
    /// Server this does not check which backup the chunk belongs to.
    async fn chunk(&self, params: &Params) -> ApiResult {
        let digest = parse_digest(param(params, "digest")?)?;
        Ok(reply_binary(self.app.repo.load_chunk(&digest).await?))
    }
}
