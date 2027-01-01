// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The functions that searches call on terms, positions and values.
//!
//! The gateway builds a description of a function and sends it as JSON. The host calls the entry
//! points with it on every row. All of them are deterministic and bounded, whatever the input.

mod automaton;
mod cache;
pub mod compute;
pub mod digest;
pub mod evaluate;
mod fold;
mod geo;
mod heap;
pub mod pattern;
pub mod phrase;
pub mod positions;
mod regexp;
pub mod script;
