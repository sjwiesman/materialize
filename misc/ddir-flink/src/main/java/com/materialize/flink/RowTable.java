// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static com.materialize.flink.Queries.*;
import static com.materialize.flink.StateCache.*;

import com.materialize.flink.StateCache.*;
import java.util.*;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.state.*;
import org.apache.flink.runtime.state.heap.*;

final class RowTable extends StateTable<Object, Object, Object> {
  private final StateCache cache;
  private final Prefix prefix;
  private Set<Key> active = new LinkedHashSet<>();
  private Map<Integer, List<Bucket>> groups;
  private int nextGroup;
  private final boolean fresh;
  private boolean committed;

  RowTable(
      InternalKeyContext<Object> context,
      RegisteredKeyValueStateBackendMetaInfo<Object, Object> info,
      TypeSerializer<Object> serializer,
      StateCache cache,
      String uid,
      boolean fresh) {
    super(context, info, serializer);

    this.cache = cache;
    this.fresh = fresh;
    committed = !fresh;
    prefix = new Prefix(uid, "keyed:" + info.getName());
    if (fresh) cache.fresh(prefix);
  }

  protected RowMap createStateMap() {
    return new RowMap(this, getKeyGroupOffset() + nextGroup++);
  }

  public IterableStateSnapshot<Object, Object, Object> stateSnapshot() {
    throw new UnsupportedOperationException("Use a DDIR commit");
  }

  Key address(Bytes key) {
    return new Key(prefix, key);
  }

  boolean fullyCached() {
    return fresh && !cache.hasEvicted(prefix);
  }

  boolean mightExist(Key key) {
    return !fresh || !cache.absent(key);
  }

  Bucket bucket(Object key) {
    var id = address(new Bytes(encode(keySerializer, key, false)));
    if (active.add(id)) groups = null;
    return cache.bucket(id, !mightExist(id));
  }

  List<Bucket> scan(int group) {
    if (groups == null) {
      groups = new HashMap<>();
      if (committed) {
        var rows = cache.queries.read(SCAN, List.of(address(Bytes.EMPTY).prefix() + ")"));
        for (var row : rows) {
          active.add(row.key());
          cache.bucket(row.key(), true).load(row);
        }
      }
      for (Key key : active) {
        var bucket = cache.bucket(key, true);
        bucket.complete = true;
        Object decoded = decode(keySerializer, key.bytes(), false);
        int index =
            KeyGroupRangeAssignment.assignToKeyGroup(decoded, keyContext.getNumberOfKeyGroups());
        groups.computeIfAbsent(index, k -> new ArrayList<>()).add(bucket);
      }
    }
    return groups.getOrDefault(group, List.of());
  }

  void finish() {
    if (!active.isEmpty()) committed = true;
    active = new LinkedHashSet<>();
    groups = null;
  }
}
