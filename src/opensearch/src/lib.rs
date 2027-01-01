// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Serves the search API of OpenSearch from the indexes of a DDIR runtime.

pub mod aggs;
pub mod compile;
pub mod config;
pub mod date_format;
pub mod dates;
pub mod error;
pub mod explain;
pub mod functions;
pub mod highlight;
pub mod host;
pub mod inner;
pub mod mapping;
pub mod metrics;
pub mod page;
pub mod pipeline;
pub mod positional;
pub mod program;
pub mod query;
pub mod rank;
pub mod reader;
pub mod rewrite;
pub mod search;
pub mod server;
pub mod sort;
pub mod source;
pub mod suggest;
pub mod syntax;
pub mod template;
pub mod value;
