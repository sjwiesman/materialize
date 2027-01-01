// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! What the gateway makes of the answers of a host that has limits.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json as Body, Router};
use mz_ddir_client::Hold;
use mz_opensearch::error::Error;
use mz_opensearch::host::Host;
use mz_opensearch::value::Query;
use mz_ore::task;
use tokio::net::TcpListener;

async fn serve(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    task::spawn(|| "serve", async move {
        axum::serve(listener, router).await.unwrap();
    });
    url
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: sockets
async fn refusals_say_why() {
    for status in [StatusCode::TOO_MANY_REQUESTS, StatusCode::PAYLOAD_TOO_LARGE] {
        let refuse = move || async move { (status, "no memory is left") };
        let url = serve(Router::new().route("/query", post(refuse))).await;
        let host = Host::new(&url, "token".into()).unwrap();
        let query = Query {
            query: mz_ddir_client::Query {
                program: String::new(),
                inputs: BTreeMap::new(),
                params: BTreeMap::new(),
                at: None,
            },
            shapes: BTreeMap::new(),
        };
        let error = Error::from(host.query(&query).await.unwrap_err());
        let response = error.into_response();
        assert_eq!(response.status(), status);
        let body = axum::body::to_bytes(response.into_body(), 1 << 20).await;
        let body = String::from_utf8(body.unwrap().to_vec()).unwrap();
        assert!(body.contains("no memory is left"), "{body}");
    }
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: sockets
async fn gateways_hold_times_of_their_own() {
    let holds = Arc::new(Mutex::new(BTreeMap::new()));
    let seen = Arc::clone(&holds);
    let hold = post(move |Body(hold): Body<Hold>| async move {
        seen.lock().unwrap().insert(hold.holder, hold.at);
    });
    let url = serve(Router::new().route("/hold", hold)).await;
    let [one, two] = [(); 2].map(|()| Host::new(&url, "token".into()).unwrap());
    for (host, at) in [(&one, 3), (&two, 7), (&one, 5)] {
        host.hold(at).await.unwrap();
    }
    let holds = holds.lock().unwrap();
    let times: BTreeSet<_> = holds.values().copied().collect();
    assert_eq!(times, BTreeSet::from([5, 7]));
    assert!(holds.keys().all(|holder| (1..=256).contains(&holder.len())));
}
