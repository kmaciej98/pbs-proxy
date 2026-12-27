// SPDX-License-Identifier: Apache-2.0

//! Login with one account: either a user with a password or an API token.
//!
//! Users get a signed ticket, sent back as a cookie. Tokens are sent with every
//! request and never log in.

use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use aws_lc_rs::{hmac, rand};
use hyper::header::{AUTHORIZATION, COOKIE, HeaderMap};
use percent_encoding::percent_decode_str;

use crate::tls::write_new;

const COOKIE_NAME: &str = "PBSAuthCookie";
const CSRF_HEADER: &str = "CSRFPreventionToken";
/// Sent by commands that run next to the server.
pub const LOCAL_HEADER: &str = "PBS-Proxy-Local";
const TICKET_LIFETIME: i64 = 2 * 3600;
/// Tolerated if the clock was set back after a ticket was issued.
const CLOCK_SKEW: i64 = 300;

pub struct Auth {
    user: String,
    password: String,
    key: hmac::Key,
    /// Depends on the password, so that changing it ends all logins.
    ticket_key: hmac::Key,
}

pub struct Ticket {
    pub ticket: String,
    pub csrf_token: String,
}

impl Auth {
    /// Loads the signing secret from `dir`, creating it on first use, so that
    /// tickets survive a restart.
    pub fn new(user: &str, password: &str, dir: &Path) -> Result<Self> {
        let path = dir.join("ticket.key");
        if !path.exists() {
            let mut secret = [0; 32];
            rand::fill(&mut secret).context("generating the ticket secret")?;
            write_new(&path, &secret, 0o600)?;
        }
        let secret = fs::read(&path).with_context(|| format!("reading {path:?}"))?;
        ensure!(
            secret.len() == 32,
            "{path:?} is damaged, delete it to get a new one"
        );
        Ok(Self::with_secret(user, password, &secret))
    }

    fn with_secret(user: &str, password: &str, secret: &[u8]) -> Self {
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
        let ticket_secret = hmac::sign(&key, format!("TICKET:{password}").as_bytes());
        Self {
            user: user.to_string(),
            password: password.to_string(),
            ticket_key: hmac::Key::new(hmac::HMAC_SHA256, ticket_secret.as_ref()),
            key,
        }
    }

    pub fn user(&self) -> &str {
        &self.user
    }

    /// Checks a password, or a still valid ticket which is to be renewed.
    pub fn login(&self, user: &str, password: &str) -> Option<Ticket> {
        if self.is_token() || user != self.user {
            return None;
        }
        (self.same(password, &self.password) || self.is_valid_ticket(password)).then(|| {
            let time = format!("{:08X}", now());
            let ticket = self.ticket_text(&time);
            Ticket {
                ticket: format!("{ticket}::{}", sign(&self.ticket_key, &ticket)),
                csrf_token: format!("{time}:{}", sign(&self.ticket_key, &self.csrf_text(&time))),
            }
        })
    }

    /// Checks the credentials of a request. `writes` is true for everything but
    /// GET, which then also needs the CSRF token.
    pub fn check(&self, headers: &HeaderMap, writes: bool) -> bool {
        if self.is_token() {
            return headers
                .get(AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| self.is_valid_token(value));
        }
        let ticket = headers
            .get_all(COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(';'))
            .filter_map(|pair| pair.trim().split_once('='))
            .find(|(name, _)| *name == COOKIE_NAME)
            .map(|(_, value)| percent_decode_str(value).decode_utf8_lossy());
        if !ticket.is_some_and(|ticket| self.is_valid_ticket(&ticket)) {
            return false;
        }
        !writes
            || headers
                .get(CSRF_HEADER)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| self.is_valid_csrf_token(value))
    }

    /// Proves access to the data directory. The account used by Proxmox VE is not
    /// enough for commands that work on the whole repository.
    pub fn local_token(&self) -> String {
        let time = format!("{:08X}", now());
        format!("{time}:{}", sign(&self.key, &format!("LOCAL:{time}")))
    }

    pub fn is_local(&self, headers: &HeaderMap) -> bool {
        headers
            .get(LOCAL_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split_once(':'))
            .is_some_and(|(time, signature)| {
                is_signed(&self.key, &format!("LOCAL:{time}"), signature) && is_fresh(time)
            })
    }

    fn is_token(&self) -> bool {
        self.user.contains('!')
    }

    /// `PBSAPIToken <id>:<secret>` from the backup client, which escapes the
    /// secret, or `PBSAPIToken=<id>:<secret>` from Proxmox VE, which does not.
    fn is_valid_token(&self, header: &str) -> bool {
        let Some((user, secret)) = header
            .strip_prefix("PBSAPIToken")
            .and_then(|rest| rest.strip_prefix([' ', '=']))
            .and_then(|rest| rest.split_once(':'))
        else {
            return false;
        };
        let decode = |text| percent_decode_str(text).decode_utf8_lossy();
        (user == self.user || decode(user) == self.user)
            && (self.same(secret, &self.password) || self.same(&decode(secret), &self.password))
    }

    fn is_valid_ticket(&self, ticket: &str) -> bool {
        let Some((text, signature)) = ticket.rsplit_once("::") else {
            return false;
        };
        let Some((_, time)) = text.rsplit_once(':') else {
            return false;
        };
        text == self.ticket_text(time)
            && is_signed(&self.ticket_key, text, signature)
            && is_fresh(time)
    }

    fn is_valid_csrf_token(&self, token: &str) -> bool {
        token.split_once(':').is_some_and(|(time, signature)| {
            is_signed(&self.ticket_key, &self.csrf_text(time), signature) && is_fresh(time)
        })
    }

    fn ticket_text(&self, time: &str) -> String {
        format!("PBS:{}:{time}", self.user)
    }

    fn csrf_text(&self, time: &str) -> String {
        format!("CSRF:{}:{time}", self.user)
    }

    /// Compares secrets without revealing how much of them matches.
    fn same(&self, a: &str, b: &str) -> bool {
        let tag = hmac::sign(&self.key, a.as_bytes());
        hmac::verify(&self.key, b.as_bytes(), tag.as_ref()).is_ok()
    }
}

fn sign(key: &hmac::Key, text: &str) -> String {
    hex::encode(hmac::sign(key, text.as_bytes()))
}

fn is_signed(key: &hmac::Key, text: &str, signature: &str) -> bool {
    hex::decode(signature).is_ok_and(|tag| hmac::verify(key, text.as_bytes(), &tag).is_ok())
}

fn is_fresh(time: &str) -> bool {
    i64::from_str_radix(time, 16)
        .is_ok_and(|time| (-CLOCK_SKEW..=TICKET_LIFETIME).contains(&now().saturating_sub(time)))
}

pub fn now() -> i64 {
    let elapsed = SystemTime::now().duration_since(UNIX_EPOCH);
    elapsed.map_or(0, |elapsed| elapsed.as_secs() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn auth(user: &str) -> Auth {
        Auth::with_secret(user, "pass word%41", &[7; 32])
    }

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        pairs
            .iter()
            .map(|(name, value)| (name.parse().unwrap(), value.parse().unwrap()))
            .collect()
    }

    #[test]
    fn tickets() {
        let auth = auth("backup@pbs");
        assert!(auth.login("backup@pbs", "wrong").is_none());
        assert!(auth.login("root@pam", "pass word%41").is_none());
        let Ticket { ticket, csrf_token } = auth.login("backup@pbs", "pass word%41").unwrap();
        assert!(auth.login("backup@pbs", &ticket).is_some());

        let escaped = ticket.replace(':', "%3A").replace('@', "%40");
        // The API client of Proxmox VE sends attributes along.
        let cookie = format!("PBSAuthCookie={escaped}; path=/; secure; SameSite=Strict;");
        assert!(auth.check(&headers(&[("cookie", &cookie)]), false));
        assert!(!auth.check(&headers(&[("cookie", &cookie)]), true));
        let both = headers(&[("cookie", &cookie), ("CSRFPreventionToken", &csrf_token)]);
        assert!(auth.check(&both, true));
        let mixed_up = headers(&[("cookie", &cookie), ("CSRFPreventionToken", &ticket)]);
        assert!(!auth.check(&mixed_up, true));
        assert!(!auth.check(
            &headers(&[("cookie", &cookie.replace("PBS%3A", "PBX%3A"))]),
            false
        ));
        assert!(!auth.check(&HeaderMap::new(), false));

        assert!(auth.is_local(&headers(&[(LOCAL_HEADER, &auth.local_token())])));
        for wrong in [&ticket, &csrf_token, "", "0:"] {
            assert!(!auth.is_local(&headers(&[(LOCAL_HEADER, wrong)])));
        }
        assert!(!auth.is_local(&both));

        // A new password ends all logins, but not what runs next to the server.
        let changed = Auth::with_secret("backup@pbs", "other", &[7; 32]);
        assert!(changed.login("backup@pbs", &ticket).is_none());
        assert!(!changed.check(&both, false));
        assert!(changed.is_local(&headers(&[(LOCAL_HEADER, &auth.local_token())])));
    }

    #[test]
    fn old_tickets() {
        let auth = auth("backup@pbs");
        for (age, valid) in [(0, true), (7000, true), (7300, false), (-1000, false)] {
            let text = auth.ticket_text(&format!("{:08X}", now() - age));
            let ticket = format!("{text}::{}", sign(&auth.ticket_key, &text));
            assert_eq!(auth.is_valid_ticket(&ticket), valid, "{age}");
        }
    }

    #[test]
    fn tokens() {
        let auth = auth("backup@pbs!pve");
        assert!(auth.login("backup@pbs!pve", "pass word%41").is_none());
        for (value, valid) in [
            ("PBSAPIToken=backup@pbs!pve:pass word%41", true),
            ("PBSAPIToken backup@pbs!pve:pass%20word%2541", true),
            ("PBSAPIToken backup@pbs!pve:wrong", false),
            ("PBSAPIToken backup@pbs!other:pass%20word%2541", false),
            ("Bearer x", false),
        ] {
            let headers = headers(&[("authorization", value)]);
            assert_eq!(auth.check(&headers, true), valid, "{value}");
        }
    }
}
