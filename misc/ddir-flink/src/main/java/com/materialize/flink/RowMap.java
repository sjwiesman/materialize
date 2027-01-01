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
import java.util.stream.Stream;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.typeutils.base.MapSerializer;
import org.apache.flink.runtime.state.*;
import org.apache.flink.runtime.state.heap.*;
import org.apache.flink.runtime.state.internal.InternalKvState.StateIncrementalVisitor;

final class RowMap extends StateMap<Object, Object, Object> {
  private final RowTable table;
  private final int group;

  RowMap(RowTable table, int group) {
    this.table = table;
    this.group = group;
  }

  private boolean map() {
    return table.getMetaInfo().getStateType() == StateDescriptor.Type.MAP;
  }

  private Bytes encoded;
  private Object namespace;

  private Bytes prefix(Object ns) {
    var serializer = table.getNamespaceSerializer();
    if (!serializer.isImmutableType()) return new Bytes(encode(serializer, ns, false));
    if (!ns.equals(namespace)) {
      encoded = new Bytes(encode(serializer, ns, false));
      namespace = ns;
    }
    return encoded;
  }

  private Cell cell(Object key, Object ns) {
    return table.bucket(key).cell(prefix(ns), table.getStateSerializer(), false);
  }

  private EntryMap entries(Object key, Object ns) {
    return new EntryMap(
        table.bucket(key), prefix(ns), (MapSerializer<?, ?>) (Object) table.getStateSerializer());
  }

  public Object get(Object key, Object ns) {
    // HeapMapState inserts a plain HashMap on a null result, then mutates it directly.
    return map() ? entries(key, ns) : cell(key, ns).value;
  }

  public boolean containsKey(Object key, Object ns) {
    return map() ? !entries(key, ns).isEmpty() : cell(key, ns).present;
  }

  public void put(Object key, Object ns, Object value) {
    if (map()) {
      var dest = entries(key, ns);
      dest.clear();
      if (value != null) dest.putAll((Map<?, ?>) value);
    } else cell(key, ns).set(value, value != null);
  }

  public Object putAndGetOld(Object key, Object ns, Object value) {
    Object old = map() ? new HashMap<>(entries(key, ns)) : get(key, ns);
    put(key, ns, value);
    return old;
  }

  public void remove(Object key, Object ns) {
    put(key, ns, null);
  }

  public Object removeAndGetOld(Object key, Object ns) {
    return putAndGetOld(key, ns, null);
  }

  public <T> void transform(
      Object key, Object ns, T value, StateTransformationFunction<Object, T> f) throws Exception {
    put(key, ns, f.apply(get(key, ns), value));
  }

  private record Item(Object key, Object namespace, Object state)
      implements StateEntry<Object, Object, Object> {
    public Object getKey() {
      return key;
    }

    public Object getNamespace() {
      return namespace;
    }

    public Object getState() {
      return state;
    }
  }

  public Iterator<StateEntry<Object, Object, Object>> iterator() {
    var result = new ArrayList<StateEntry<Object, Object, Object>>();
    for (var bucket : table.scan(group)) {
      Object key = decode(table.getKeySerializer(), bucket.key.key().ungrouped(), false);
      Set<Object> seen = new HashSet<>();
      for (var cell : bucket.cells()) {
        if (!cell.present) continue;
        Object ns = decode(table.getNamespaceSerializer(), cell.sub.data, false);
        if (seen.add(ns)) result.add(new Item(key, ns, get(key, ns)));
      }
    }
    return result.iterator();
  }

  public Stream<Object> getKeys(Object ns) {
    var keys = new ArrayList<>();
    iterator()
        .forEachRemaining(
            e -> {
              if (ns.equals(e.getNamespace())) keys.add(e.getKey());
            });
    return keys.stream();
  }

  public int sizeOfNamespace(Object ns) {
    return (int) getKeys(ns).count();
  }

  public int size() {
    int n = 0;
    for (var entry : this) n++;
    return n;
  }

  public StateMapSnapshot<Object, Object, Object, RowMap> stateSnapshot() {
    throw new UnsupportedOperationException("Use a DDIR commit");
  }

  // Incremental TTL cleanup must never turn a point access into a remote scan.
  public StateIncrementalVisitor<Object, Object, Object> getStateIncrementalVisitor(int limit) {
    return new StateIncrementalVisitor<>() {
      public boolean hasNext() {
        return false;
      }

      public Collection<StateEntry<Object, Object, Object>> nextEntries() {
        return List.of();
      }

      public void remove(StateEntry<Object, Object, Object> e) {
        throw new UnsupportedOperationException();
      }

      public void update(StateEntry<Object, Object, Object> e, Object v) {
        throw new UnsupportedOperationException();
      }
    };
  }
}
