// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Errors as OpenSearch reports them.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::{Value as Json_, json};

use crate::host::Failure;

#[derive(Clone, Debug)]
pub struct Error {
    pub status: StatusCode,
    pub kind: &'static str,
    pub reason: String,
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    pub fn new(status: StatusCode, kind: &'static str, reason: impl Into<String>) -> Self {
        let reason = reason.into();
        Error {
            status,
            kind,
            reason,
        }
    }

    /// The request is not one that OpenSearch would understand either.
    pub fn parsing(reason: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "parsing_exception", reason)
    }

    pub fn illegal(reason: impl Into<String>) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            reason,
        )
    }

    /// OpenSearch can do this, but the gateway cannot. Leaving it out would give wrong results.
    pub fn unsupported(what: impl std::fmt::Display) -> Self {
        Self::illegal(format!("{what} is not supported by this server"))
    }

    pub fn body(&self) -> Json_ {
        let cause = json!({"type": self.kind, "reason": self.reason});
        let mut error = cause.clone();
        error["root_cause"] = json!([cause]);
        json!({"error": error, "status": self.status.as_u16()})
    }
}

impl From<Failure> for Error {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::TooOld => Error::new(
                StatusCode::NOT_FOUND,
                "search_context_missing_exception",
                "the point in time has expired",
            ),
            Failure::NotReady(e) => Error::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "no_shard_available_action_exception",
                format!("the index is not ready: {e}"),
            ),
            Failure::Busy(e) => Error::new(
                StatusCode::TOO_MANY_REQUESTS,
                "rejected_execution_exception",
                format!("the runtime is busy: {e}"),
            ),
            Failure::TooLarge(e) => Error::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "illegal_argument_exception",
                format!("the search is too large: {e}"),
            ),
            Failure::Script => Error::new(
                StatusCode::BAD_REQUEST,
                "script_exception",
                "runtime error: a function has no result for some of the documents",
            ),
            Failure::Other(e) => e.into(),
        }
    }
}

impl From<anyhow::Error> for Error {
    fn from(e: anyhow::Error) -> Self {
        tracing::error!("{e:#}");
        Error::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "exception",
            format!("{e:#}"),
        )
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        (self.status, Json(self.body())).into_response()
    }
}
