// SPDX-License-Identifier: Apache-2.0

//! Speaks the Proxmox Backup Server protocol and stores backups on SFTP.

/// The one place for the version: a release is built with that of its tag, all
/// other builds say 0.0.0.
pub const VERSION: &str = match option_env!("PBS_PROXY_VERSION") {
    Some(version) => version,
    None => env!("CARGO_PKG_VERSION"),
};

pub mod api;
pub mod auth;
pub mod backup;
pub mod config;
pub mod format;
pub mod http;
pub mod index;
pub mod local;
pub mod password;
pub mod pool;
pub mod prune;
pub mod reader;
pub mod repo;
pub mod schedule;
pub mod server;
pub mod session;
pub mod sftp;
pub mod snapshot;
pub mod tls;
