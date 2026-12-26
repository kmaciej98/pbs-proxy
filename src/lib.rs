//! Speaks the Proxmox Backup Server protocol and stores backups on SFTP.

pub mod api;
pub mod auth;
pub mod backup;
pub mod config;
pub mod format;
pub mod health;
pub mod http;
pub mod index;
pub mod pool;
pub mod prune;
pub mod reader;
pub mod repo;
pub mod server;
pub mod session;
pub mod sftp;
pub mod snapshot;
pub mod tls;
