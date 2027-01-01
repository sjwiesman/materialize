// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Talks to the runtime's host. See [`mz_ddir_client`] for the protocol.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{Context, bail};
use mz_ddir_client::{Bytes, Hold, InputDesc, Manifest, Status};
use reqwest::header::CONTENT_TYPE;
use reqwest::{Method, StatusCode};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::value::{Answer, Query};

/// Longer than anything but a query that nobody should wait for.
const TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Debug)]
pub struct Host {
    client: reqwest::Client,
    url: String,
    token: String,
    /// Tells the holds of this process from those of others.
    holder: String,
}

/// A request that the host refused, or no answer at all.
#[derive(Debug)]
pub enum Failure {
    /// The time is no longer available.
    TooOld,
    /// The program has not reached the time, or has not started.
    NotReady(String),
    /// The host has more to do than it can take, for this reason.
    Busy(String),
    /// The query or its result is larger than the host allows.
    TooLarge(String),
    /// A function of the query has no result for one of the documents.
    Script,
    Other(anyhow::Error),
}

impl From<anyhow::Error> for Failure {
    fn from(e: anyhow::Error) -> Self {
        Failure::Other(e)
    }
}

impl From<Failure> for anyhow::Error {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::TooOld => anyhow::anyhow!("the time is no longer available"),
            Failure::NotReady(e) => anyhow::anyhow!("not ready: {e}"),
            Failure::Busy(e) => anyhow::anyhow!("the host is busy: {e}"),
            Failure::TooLarge(e) => anyhow::anyhow!("too large: {e}"),
            Failure::Script => anyhow::anyhow!("a script failed"),
            Failure::Other(e) => e,
        }
    }
}

fn json(body: &impl Serialize) -> Result<(&'static str, Vec<u8>), anyhow::Error> {
    Ok(("application/json", serde_json::to_vec(body)?))
}

impl Host {
    pub fn new(url: &str, token: String) -> Result<Self, anyhow::Error> {
        // A proxy must not see the token.
        let mut client = reqwest::Client::builder().no_proxy().timeout(TIMEOUT);
        let mut url = url.trim_end_matches('/');
        if let Some(path) = url.strip_prefix("unix:") {
            client = client.unix_socket(path);
            url = "http://localhost";
        }
        Ok(Host {
            client: client.build()?,
            url: url.into(),
            token,
            holder: format!("opensearch-{:032x}", rand::random::<u128>()),
        })
    }

    async fn send(
        &self,
        method: Method,
        path: &str,
        content: Option<(&'static str, Vec<u8>)>,
    ) -> Result<Bytes, Failure> {
        let request = self.client.request(method, format!("{}{path}", self.url));
        let mut request = request.bearer_auth(&self.token);
        if let Some((kind, body)) = content {
            request = request.header(CONTENT_TYPE, kind).body(body);
        }
        let response = request.send().await;
        let response = response.map_err(|e| Failure::NotReady(e.to_string()))?;
        let code = response.status();
        let body = response.bytes().await.context("reading a response")?;
        if code.is_success() {
            return Ok(body);
        }
        let error = String::from_utf8_lossy(&body).into_owned();
        Err(match code {
            StatusCode::GONE => Failure::TooOld,
            StatusCode::TOO_MANY_REQUESTS => Failure::Busy(error),
            StatusCode::PAYLOAD_TOO_LARGE => Failure::TooLarge(error),
            StatusCode::TOO_EARLY | StatusCode::SERVICE_UNAVAILABLE => Failure::NotReady(error),
            _ => Failure::Other(anyhow::anyhow!("{path}: {code}: {error}")),
        })
    }

    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, Failure> {
        let body = self.send(Method::GET, path, None).await?;
        Ok(serde_json::from_slice(&body).context("reading a response")?)
    }

    pub async fn inputs(&self) -> Result<BTreeMap<String, InputDesc>, Failure> {
        self.get("/inputs").await
    }

    pub async fn query(&self, query: &Query) -> Result<Answer, Failure> {
        let content = ("application/octet-stream", query.query.to_binary());
        let body = self.send(Method::POST, "/query", Some(content)).await?;
        let answer = mz_ddir_client::Answer::from_binary(&body).context("reading an answer")?;
        let answer = query.read(&answer)?;
        let failed = answer.outputs.get(crate::compile::FAILED);
        match failed.is_some_and(|rows| !rows.is_empty()) {
            true => Err(Failure::Script),
            false => Ok(answer),
        }
    }

    pub async fn hold(&self, at: u64) -> Result<(), Failure> {
        let holder = self.holder.clone();
        let hold = json(&Hold { at, holder })?;
        self.send(Method::POST, "/hold", Some(hold)).await?;
        Ok(())
    }

    /// A time no earlier than that of any write to Materialize that has finished by now.
    pub async fn now(&self) -> Result<u64, Failure> {
        let now: BTreeMap<String, u64> = self.get("/now").await?;
        Ok(*now.get("now").context("the host does not know the time")?)
    }

    /// The latest time that the program has completed.
    pub async fn latest(&self) -> Result<u64, Failure> {
        match self.get("/status").await? {
            Status::Running {
                upper: Some(upper), ..
            } if upper > 0 => Ok(upper - 1),
            Status::Running { upper: None, .. } => Ok(u64::MAX),
            _ => Err(Failure::NotReady("the runtime is starting".into())),
        }
    }

    /// Makes the runtime maintain these indexes, unless it already does.
    pub async fn install(&self, manifest: &Manifest) -> Result<(), anyhow::Error> {
        let refused = match self
            .send(Method::PUT, "/program", Some(json(manifest)?))
            .await
        {
            Ok(_) => return Ok(()),
            Err(failure) => anyhow::Error::from(failure),
        };
        let installed: Result<Manifest, _> = self.get("/program").await;
        match installed {
            Ok(installed) if installed == *manifest => Ok(()),
            Ok(_) => bail!(
                "the runtime maintains other indexes than its inputs and the config now ask for, \
                 and cannot change them. Create another runtime for the new ones"
            ),
            Err(_) => Err(refused),
        }
    }
}
