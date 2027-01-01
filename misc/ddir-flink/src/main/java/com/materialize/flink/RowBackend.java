// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshotReadersWriters.*;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.util.*;
import org.apache.flink.api.common.state.v2.StateDescriptor;
import org.apache.flink.api.common.typeutils.*;
import org.apache.flink.core.memory.*;
import org.apache.flink.runtime.state.*;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.runtime.state.heap.*;
import org.apache.flink.runtime.state.metainfo.*;
import org.apache.flink.runtime.state.v2.adaptor.AsyncKeyedStateBackendAdaptor;
import org.apache.flink.runtime.state.v2.internal.InternalKeyedState;
import org.apache.flink.streaming.api.windowing.assigners.*;

@SuppressWarnings({"rawtypes", "unchecked"})
final class RowBackend implements StateBackend {
  private final String uid;
  private StateRows old;
  private final HashMapStateBackend heap = new HashMapStateBackend();
  private Map<String, RowTable> tables = Map.of();
  private Map<String, HeapPriorityQueueSnapshotRestoreWrapper> timers = Map.of();
  private final OperatorStates operators;
  private byte[] keySchema;
  private TypeSerializer keySerializer;
  private int groups;
  private final StateCache cache;

  void checkEvictor(String name, WindowAssigner<?, ?> assigner) {
    // The default TimeWindow [0,1) is ambiguous for one-millisecond windows.
    // For wider fixed windows it proves the list was saved without a binding.
    if (List.of(
                TumblingEventTimeWindows.class,
                TumblingProcessingTimeWindows.class,
                SlidingEventTimeWindows.class,
                SlidingProcessingTimeWindows.class)
            .contains(assigner.getClass())
        && (long) FlinkInternals.get(assigner, "size") > 1) {
      var table = tables.get(name);
      var serializer = table.getNamespaceSerializer();
      table.invalidNamespace =
          new Bytes(StateCache.encode(serializer, serializer.createInstance(), false));
    }
  }

  void finishRestore() {
    old = null;
  }

  boolean hasOperatorState() {
    return operators.registered();
  }

  RowBackend(String uid, StateRows old, StateCache cache) {
    this.cache = cache;
    this.uid = uid;
    operators = new OperatorStates(uid);
    this.old = old;
  }

  @Override
  public boolean supportsAsyncKeyedStateBackend() {
    return true;
  }

  @Override
  public <K> AsyncKeyedStateBackend<K> createAsyncKeyedStateBackend(
      KeyedStateBackendParameters<K> p) throws Exception {
    return new AsyncKeyedStateBackendAdaptor<K>(createKeyedStateBackend(p)) {
      @Override
      public <N, S extends InternalKeyedState, V> S createStateInternal(
          N namespace, TypeSerializer<N> serializer, StateDescriptor<V> descriptor)
          throws Exception {
        // Flink 2.4 drops TTL when converting v2 descriptors to v1.
        if (descriptor.getTtlConfig().isEnabled())
          throw new UnsupportedOperationException(
              "TTL is unsupported for async state " + uid + "/" + descriptor.getStateId());
        return super.createStateInternal(namespace, serializer, descriptor);
      }
    };
  }

  @Override
  public <K> CheckpointableKeyedStateBackend<K> createKeyedStateBackend(
      KeyedStateBackendParameters<K> p) throws Exception {
    var backend = heap.createKeyedStateBackend(p);
    var serializer = p.getKeySerializer();
    var out = new DataOutputSerializer(64);
    TypeSerializerSnapshot.writeVersionedSnapshot(out, serializer.snapshotConfiguration());
    keySchema = out.getCopyOfBuffer();
    byte[] previous = old.get(uid, "key serializer");
    if (previous != null) {
      TypeSerializerSnapshot<K> snapshot =
          TypeSerializerSnapshot.readVersionedSnapshot(
              new DataInputDeserializer(previous), getClass().getClassLoader());
      if (!serializer
          .snapshotConfiguration()
          .resolveSchemaCompatibility(snapshot)
          .isCompatibleAsIs())
        throw new IllegalStateException("Incompatible key serializer for " + uid);
    }
    keySerializer = serializer;
    groups = backend.getNumberOfKeyGroups();
    tables = FlinkInternals.get(backend, "registeredKVStates");
    // StateTableFactory is package-private and is called even for lazily registered state.
    var factory = FlinkInternals.field(backend, "stateTableFactory");
    factory.set(
        backend,
        Proxy.newProxyInstance(
            getClass().getClassLoader(),
            new Class<?>[] {factory.getType()},
            (proxy, method, args) ->
                new RowTable(
                    (InternalKeyContext) backend.getKeyContext(),
                    (RegisteredKeyValueStateBackendMetaInfo) args[1],
                    (TypeSerializer) serializer,
                    this,
                    cache,
                    uid,
                    true)));
    Object manager = FlinkInternals.get(backend, "priorityQueuesManager");
    FlinkInternals.field(manager, "priorityQueueSetFactory")
        .set(manager, new TimerQueue.Factory(backend.getKeyContext()));
    timers = FlinkInternals.get(manager, "registeredPQStates");
    for (var meta : metadata()) {
      String name = meta.getName();
      switch (meta.getBackendStateType()) {
        case KEY_VALUE -> {
          var info =
              new RegisteredKeyValueStateBackendMetaInfo<Object, Object>(meta) {
                @Override
                public TypeSerializerSchemaCompatibility<Object> updateStateSerializer(
                    TypeSerializer<Object> next) {
                  var result = super.updateStateSerializer(next);
                  if (result.isCompatibleAfterMigration())
                    throw new IllegalStateException(
                        "State serializer migration required for " + uid + "/" + name);
                  return result;
                }
              };
          tables.put(
              name,
              new RowTable(
                  (InternalKeyContext) backend.getKeyContext(),
                  (RegisteredKeyValueStateBackendMetaInfo) info,
                  (TypeSerializer) serializer,
                  this,
                  cache,
                  uid,
                  false));
        }
        case PRIORITY_QUEUE -> {
          var info = new RegisteredPriorityQueueStateBackendMetaInfo(meta);
          TypeSerializer element = info.getElementSerializer();
          var queue = (TimerQueue) backend.create(name, element, true);
          queue.restore(cache.queries.buckets(uid, "timer:" + name, backend.getKeyGroupRange()));
        }
        default -> {}
      }
    }
    return backend;
  }

  @Override
  public OperatorStateBackend createOperatorStateBackend(OperatorStateBackendParameters p)
      throws Exception {
    var backend = heap.createOperatorStateBackend(p);
    return operators.restore(backend, old, metadata());
  }

  private Set<Map.Entry<Bytes, byte[]>> entries(String name) {
    return old.entries(uid, name).entrySet();
  }

  void due(
      boolean event,
      long time,
      Set<Queries.Key> wanted,
      Object operator,
      Queries.TimerReads reads) {
    if (timers.isEmpty()) return;
    var keys = new ArrayList<Object>();
    timers.forEach(
        (name, wrapper) -> {
          if (event == name.startsWith("_timer_state/event_"))
            ((TimerQueue<?>) wrapper.getPriorityQueue())
                .due(
                    time,
                    keys,
                    reads,
                    cache.queries.prefix(uid, "timer:" + name),
                    wrapper.getMetaInfo().getElementSerializer(),
                    event ? null : operator);
        });
    reads.then(
        () -> {
          if (!keys.isEmpty()) prefetch(keys.stream().map(this::prepare).toList(), wanted);
        });
  }

  private Object currentKey;
  private Bytes currentBytes;

  void hint(Object key, Bytes bytes) {
    currentKey = key;
    currentBytes = bytes;
  }

  Bytes keyBytes(Object key) {
    if (key == currentKey && currentBytes != null) return currentBytes;
    return Bytes.grouped(
        KeyGroupRangeAssignment.assignToKeyGroup(key, groups),
        StateCache.encode(keySerializer, key, false));
  }

  Bytes prepare(Object key) {
    return key == null || tables.isEmpty() ? null : keyBytes(key);
  }

  void prefetch(Collection<Bytes> keys, Set<Queries.Key> wanted) {
    if (keys.isEmpty()) return;
    for (var table : tables.values()) {
      if (table.fullyCached()) continue;
      for (Bytes bytes : keys) {
        if (bytes == null) continue;
        var id = table.address(bytes);
        if (table.mightExist(id)) wanted.add(id);
      }
    }
  }

  private List<StateMetaInfoSnapshot> metadata() throws IOException {
    List<StateMetaInfoSnapshot> result = new ArrayList<>();
    for (var entry : entries("serializer")) {
      var in = new DataInputDeserializer(entry.getValue());
      result.add(
          getReader(in.readInt()).readStateMetaInfoSnapshot(in, getClass().getClassLoader()));
    }
    return result;
  }

  void save(StateRows rows) throws Exception {
    if (keySchema != null) rows.put(uid, "key serializer", keySchema);
    for (var table : tables.values()) {
      var meta = table.getMetaInfo();
      String label = "keyed:" + meta.getName();
      rows.serializer(uid, label, meta.snapshot());
    }
    for (var wrapper : timers.values()) {
      var meta = wrapper.getMetaInfo();
      String label = "timer:" + meta.getName();
      cache.queries.prefix(uid, label);
      rows.serializer(uid, label, meta.snapshot());
    }
    operators.save(rows);
  }

  void submitted() {
    tables.values().forEach(RowTable::submitted);
    timers.values().forEach(w -> ((TimerQueue<?>) w.getPriorityQueue()).submitted());
  }

  void committed() {
    tables.values().forEach(RowTable::acknowledge);
    timers.values().forEach(w -> ((TimerQueue<?>) w.getPriorityQueue()).committed());
  }

  void saveTimers(List<Host.Event> events) {
    timers.forEach(
        (name, wrapper) ->
            ((TimerQueue<?>) wrapper.getPriorityQueue())
                .save(
                    uid,
                    "timer:" + name,
                    keySerializer,
                    wrapper.getMetaInfo().getElementSerializer(),
                    cache.queries,
                    events));
  }
}
