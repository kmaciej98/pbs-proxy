//! A few SFTP connections shared by everything that talks to the server.

use std::ops::Deref;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::{Semaphore, SemaphorePermit};

use crate::sftp::{Client, Config, Result};

/// Unused connections are closed after this time.
const MAX_IDLE: Duration = Duration::from_secs(60);

pub struct Pool {
    config: Config,
    permits: Semaphore,
    idle: Mutex<Vec<(Client, Instant)>>,
}

impl Pool {
    pub fn new(config: Config, connections: usize) -> Self {
        Self {
            config,
            permits: Semaphore::new(connections),
            idle: Mutex::new(Vec::new()),
        }
    }

    /// Waits for a free connection or opens one.
    ///
    /// The wait has no limit of its own: whoever holds a connection fails or
    /// makes progress within the request timeout.
    pub async fn get(&self) -> Result<Lease<'_>> {
        let permit = self.permits.acquire().await.expect("never closed");
        let client = match self.take_idle() {
            Some(client) => client,
            None => Client::connect(&self.config).await?,
        };
        Ok(Lease {
            pool: self,
            client: Some(client),
            _permit: permit,
        })
    }

    /// Closes connections that have not been used for a while, or all of them.
    pub fn close_idle(&self, all: bool) {
        self.idle()
            .retain(|(client, since)| !all && client.is_alive() && since.elapsed() < MAX_IDLE);
    }

    fn take_idle(&self) -> Option<Client> {
        let mut idle = self.idle();
        while let Some((client, since)) = idle.pop() {
            if client.is_alive() && since.elapsed() < MAX_IDLE {
                return Some(client);
            }
        }
        None
    }

    fn idle(&self) -> MutexGuard<'_, Vec<(Client, Instant)>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Exclusive use of one connection.
///
/// It goes back to the pool only through `release`. If it is dropped instead,
/// some operation was interrupted halfway and the connection is closed.
pub struct Lease<'a> {
    pool: &'a Pool,
    client: Option<Client>,
    _permit: SemaphorePermit<'a>,
}

impl Lease<'_> {
    pub fn release(mut self) {
        if let Some(client) = self.client.take()
            && client.is_alive()
        {
            self.pool.idle().push((client, Instant::now()));
        }
    }
}

impl Deref for Lease<'_> {
    type Target = Client;

    fn deref(&self) -> &Client {
        self.client.as_ref().expect("taken only by release")
    }
}
