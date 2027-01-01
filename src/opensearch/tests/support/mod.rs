// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! What tests share that run queries on a host of their own.

use mz_ddir_host::{Host, HostError};
use mz_opensearch::value::{Answer, Query};

/// Runs a query, after checking the shapes that it says its outputs have.
pub async fn ask(host: &Host, query: Query) -> Result<Answer, HostError> {
    let program = mz_ddir_host::program::parse(&query.query.program).unwrap();
    let valid = interactive::validate::validate(&program, &|_| None);
    // The host says what is wrong with others.
    if let Ok(valid) = valid {
        for (name, shape) in valid.outputs() {
            let declared = &query.shapes[name];
            let actual = shape
                .to_string()
                .replace("Int", "int")
                .replace("Float", "float");
            let actual = actual.replace('<', "(").replace('>', ")");
            assert_eq!(
                declared.to_string(),
                actual,
                "{name} of {}",
                query.query.program
            );
        }
    }
    let answer = host.asker().query(query.query.clone()).await?;
    Ok(query.read(&answer).unwrap())
}
