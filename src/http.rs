// SPDX-License-Identifier: Apache-2.0

//! Requests and replies in the form used by the Proxmox Backup Server API.

use std::collections::HashMap;
use std::fmt::Display;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use http_body_util::channel::{Channel, Sender};
use http_body_util::{BodyExt, Either, Full};
use hyper::body::Incoming;
use hyper::header::{CONTENT_TYPE, HeaderValue};
use hyper::{Request, Response, StatusCode};
use serde_json::{Map, Value, json};

use crate::server::Reply;

/// Longest pause within a request body. A client that vanished must not hold
/// memory forever.
const BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Notes are the longest.
const MAX_PARAMS: usize = 256 * 1024;
/// Limit for all parameters together. Anyone can send some, so nobody may keep
/// a connection busy by sending them bit by bit.
const PARAMS_TIMEOUT: Duration = Duration::from_secs(30);

pub type Params = HashMap<String, String>;

/// An error for the client. Clients show the text to the user.
#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub message: String,
}

pub type ApiResult = Result<Reply, ApiError>;

impl ApiError {
    pub fn new(status: StatusCode, message: impl Display) -> Self {
        Self {
            status,
            message: message.to_string(),
        }
    }

    pub fn not_found(message: impl Display) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }

    pub fn reply(&self) -> Reply {
        reply(
            self.status,
            "text/plain; charset=utf-8",
            self.message.clone().into(),
        )
    }
}

/// Like Proxmox Backup Server, which has no finer distinction either.
impl From<anyhow::Error> for ApiError {
    fn from(err: anyhow::Error) -> Self {
        Self::new(StatusCode::BAD_REQUEST, format!("{err:#}"))
    }
}

pub fn reply_data(data: Value) -> Reply {
    let body = json!({ "data": data }).to_string();
    reply(
        StatusCode::OK,
        "application/json;charset=UTF-8",
        body.into(),
    )
}

pub fn reply_binary(data: Vec<u8>) -> Reply {
    reply(StatusCode::OK, "application/octet-stream", data.into())
}

/// A reply whose content follows through the returned sender.
pub fn reply_stream() -> (Sender<Bytes>, Reply) {
    let (sender, body) = Channel::new(1);
    (sender, Response::new(Either::Right(body)))
}

fn reply(status: StatusCode, content_type: &'static str, body: Bytes) -> Reply {
    let mut reply = Response::new(Either::Left(Full::new(body)));
    *reply.status_mut() = status;
    reply
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    reply
}

pub fn query_params<B>(req: &Request<B>) -> Params {
    parse_form(req.uri().query().unwrap_or_default().as_bytes())
}

fn parse_form(data: &[u8]) -> Params {
    form_urlencoded::parse(data).into_owned().collect()
}

pub fn param<'a>(params: &'a Params, name: &str) -> Result<&'a str> {
    params
        .get(name)
        .map(String::as_str)
        .with_context(|| format!("missing parameter {name:?}"))
}

pub fn number<T: std::str::FromStr>(params: &Params, name: &str) -> Result<T> {
    let value = param(params, name)?;
    match value.parse() {
        Ok(number) => Ok(number),
        Err(_) => bail!("invalid number {name}={value:?}"),
    }
}

/// Like other servers do.
pub fn flag(params: &Params, name: &str) -> Result<bool> {
    match params.get(name).map(String::as_str) {
        None | Some("0" | "false" | "no" | "off") => Ok(false),
        Some("1" | "true" | "yes" | "on") => Ok(true),
        Some(other) => bail!("invalid value {name}={other:?}"),
    }
}

/// Reads the parameters of a request from its address and its body, which holds
/// a form or a JSON object.
pub async fn read_params(mut req: Request<Incoming>) -> Result<Params> {
    let mut params = query_params(&req);
    let is_json = req
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("application/json"));
    let body = read_body(req.body_mut(), 0, MAX_PARAMS);
    let body = tokio::time::timeout(PARAMS_TIMEOUT, body)
        .await
        .context("the client is too slow")??;
    if is_json && !body.is_empty() {
        let body: Map<String, Value> = serde_json::from_slice(&body).context("invalid JSON")?;
        for (name, value) in body {
            let value = match value {
                Value::Null => continue,
                Value::String(text) => text,
                other => other.to_string(),
            };
            params.insert(name, value);
        }
    } else {
        params.extend(parse_form(&body));
    }
    Ok(params)
}

/// Reads a body of at most `limit` bytes. `expected` avoids copying it around
/// while it grows.
pub async fn read_body(body: &mut Incoming, expected: usize, limit: usize) -> Result<Vec<u8>> {
    let mut data = Vec::with_capacity(expected.min(limit));
    while let Some(part) = next_part(body).await? {
        ensure!(
            data.len() + part.len() <= limit,
            "request body larger than {limit} bytes"
        );
        data.extend_from_slice(&part);
    }
    Ok(data)
}

/// Reads a body to its end without keeping it and returns its size.
pub async fn discard_body(body: &mut Incoming) -> Result<usize> {
    let mut size = 0;
    while let Some(part) = next_part(body).await? {
        size += part.len();
    }
    Ok(size)
}

async fn next_part(body: &mut Incoming) -> Result<Option<Bytes>> {
    loop {
        let frame = tokio::time::timeout(BODY_IDLE_TIMEOUT, body.frame())
            .await
            .context("the client stopped sending")?;
        match frame {
            None => return Ok(None),
            Some(frame) => {
                if let Ok(data) = frame.context("reading the request")?.into_data() {
                    return Ok(Some(data));
                }
            }
        }
    }
}
