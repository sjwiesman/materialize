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
  private List<Bucket> flight = List.of();
  private List<Bucket> active = new ArrayList<>();
  private final RowBackend owner;
  private Object lastKey;
  private Bucket lastBucket;
  private Map<Integer, List<Bucket>> groups;
  private int nextGroup;
  private final boolean fresh;
  private boolean committed;
  Bytes invalidNamespace;

  RowTable(
      InternalKeyContext<Object> context,
      RegisteredKeyValueStateBackendMetaInfo<Object, Object> info,
      TypeSerializer<Object> serializer,
      RowBackend owner,
      StateCache cache,
      String uid,
      boolean fresh) {
    super(context, info, serializer);

    this.owner = owner;
    this.cache = cache;
    this.fresh = fresh;
    committed = !fresh;
    prefix = cache.queries.prefix(uid, "keyed:" + info.getName());
    if (info.getStateType() == org.apache.flink.api.common.state.StateDescriptor.Type.MAP
        || !((Object) info.getNamespaceSerializer() instanceof VoidNamespaceSerializer))
      cache.entries.add(prefix);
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

  private Bucket track(Bucket bucket) {
    if (bucket.pin()) {
      if (invalidNamespace != null && bucket.find(invalidNamespace) != null)
        throw new IllegalStateException(
            "Shared evictor list under " + prefix + ". Rebuild from input.");
      active.add(bucket);
      groups = null;
    }
    return bucket;
  }

  Bucket bucket(Object key) {
    if (lastKey == key && lastBucket != null) return lastBucket;
    var id = address(owner.keyBytes(key));
    var bucket = track(cache.bucket(id, !mightExist(id)));
    if (keySerializer.isImmutableType()) {
      lastKey = key;
      lastBucket = bucket;
    }
    return bucket;
  }

  List<Bucket> scan(int group) {
    if (groups == null) {
      for (var bucket : flight) track(bucket);
      if (committed) {
        var rows = cache.queries.read(SCAN, List.of(prefix.encodedId()));
        for (var row : rows)
          if (keyContext.getKeyGroupRange().contains(row.key().key().group()))
            track(cache.bucket(row.key(), true)).load(row);
      }
      groups = new HashMap<>();
      for (var bucket : active) {
        var key = bucket.key;
        bucket.complete = true;
        int index = key.key().group();
        groups.computeIfAbsent(index, k -> new ArrayList<>()).add(bucket);
      }
    }
    return groups.getOrDefault(group, List.of());
  }

  void acknowledge() {
    if (!flight.isEmpty()) committed = true;
    flight = List.of();
    groups = null;
  }

  void submitted() {
    flight = active;
    active = new ArrayList<>();
    lastKey = null;
    lastBucket = null;
    groups = null;
  }
}
