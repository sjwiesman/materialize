// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::durable::upgrade::MigrationAction;
use crate::durable::upgrade::objects_v96 as v96;
use crate::durable::upgrade::objects_v97 as v97;

/// No-op migration. v96->v97 only adds a `DdirRuntime` variant to `CatalogItemType`, `ObjectType`,
/// `CommentObject`, and the audit log's `ObjectType`, which nothing already stored can be using.
pub fn upgrade(
    _snapshot: Vec<v96::StateUpdateKind>,
) -> Vec<MigrationAction<v96::StateUpdateKind, v97::StateUpdateKind>> {
    Vec::new()
}

#[cfg(test)]
mod tests {
    use base64::Engine;
    use mz_persist_types::Codec;
    use mz_repr::{RelationDesc, SqlScalarType};
    use mz_storage_types::sources::SourceData;

    use crate::durable::objects::state_update::StateUpdateKindJson;

    use super::*;

    /// A migration that does nothing relies on this.
    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // too slow
    fn v96_objects_are_v97_objects() {
        let desc = RelationDesc::builder()
            .with_column("a", SqlScalarType::Jsonb.nullable(false))
            .finish();
        let mut decoded = 0;
        for line in include_str!("snapshots/objects_v96.txt").lines() {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(line)
                .expect("valid base64");
            let source_data = SourceData::decode(&bytes, &desc).expect("valid row");
            let stored = StateUpdateKindJson::from(source_data);
            let new: v97::StateUpdateKind = stored.to_serde();
            assert_eq!(StateUpdateKindJson::from_serde(new), stored);
            decoded += 1;
        }
        assert!(decoded > 0, "the snapshot is empty");
    }
}
