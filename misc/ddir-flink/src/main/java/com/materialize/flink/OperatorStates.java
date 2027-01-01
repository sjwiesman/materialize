// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.lang.reflect.*;
import java.util.*;
import org.apache.flink.runtime.state.*;
import org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot;

@SuppressWarnings({"rawtypes", "unchecked"})
final class OperatorStates {
  private final String uid;
  private final Map<String, Set<Object>> touched = new HashMap<>();
  private final Set<String> used = new HashSet<>();
  private Map<String, PartitionableListState> lists = Map.of();
  private Map<String, HeapBroadcastState> broadcasts = Map.of();

  OperatorStates(String uid) {
    this.uid = uid;
  }

  boolean registered() {
    return !lists.isEmpty() || !broadcasts.isEmpty();
  }

  OperatorStateBackend restore(
      OperatorStateBackend backend, StateRows old, List<StateMetaInfoSnapshot> metadata)
      throws Exception {
    lists = FlinkInternals.get(backend, "registeredOperatorStates");
    broadcasts = FlinkInternals.get(backend, "registeredBroadcastStates");
    for (var meta : metadata) {
      String name = meta.getName();
      switch (meta.getBackendStateType()) {
        case OPERATOR -> {
          var info = new RegisteredOperatorStateBackendMetaInfo<>(meta);
          var list = FlinkInternals.create(PartitionableListState.class, info);
          lists.put(name, list);
          if (old.get(uid, "redistributed") != null
              || info.getAssignmentMode() == OperatorStateHandle.Mode.UNION)
            used.add("list:" + name);
          for (var row : old.entries(uid, "list:" + name).entrySet())
            list.add(StateCache.decode(info.getPartitionStateSerializer(), row.getValue(), false));
        }
        case BROADCAST -> {
          var info = new RegisteredBroadcastStateBackendMetaInfo<>(meta);
          var map = FlinkInternals.create(HeapBroadcastState.class, info);
          broadcasts.put(name, map);
          for (var row : old.entries(uid, "broadcast:" + name).entrySet())
            map.put(
                StateCache.decode(info.getKeySerializer(), row.getKey().data, false),
                StateCache.decode(info.getValueSerializer(), row.getValue(), false));
        }
        default -> {}
      }
    }
    return trackAccess(backend);
  }

  private OperatorStateBackend trackAccess(OperatorStateBackend backend) {
    return (OperatorStateBackend)
        Proxy.newProxyInstance(
            getClass().getClassLoader(),
            new Class<?>[] {OperatorStateBackend.class},
            (proxy, method, args) -> {
              Object state = invoke(backend, method, args);
              String prefix =
                  switch (method.getName()) {
                    case "getListState", "getUnionListState" -> "list:";
                    case "getBroadcastState" -> "broadcast:";
                    default -> null;
                  };
              if (prefix == null) return state;
              String label =
                  prefix
                      + (args[0] instanceof org.apache.flink.api.common.state.StateDescriptor d
                          ? d.getName()
                          : ((org.apache.flink.api.common.state.v2.StateDescriptor) args[0])
                              .getStateId());
              return Proxy.newProxyInstance(
                  getClass().getClassLoader(),
                  new Class<?>[] {method.getReturnType()},
                  (p2, m, a) -> {
                    if (prefix.equals("list:")) used.add(label);
                    else
                      switch (m.getName()) {
                        case "contains", "isEmpty" -> {}
                        case "get", "put", "remove" ->
                            touched.computeIfAbsent(label, k -> new LinkedHashSet<>()).add(a[0]);
                        case "putAll" ->
                            touched
                                .computeIfAbsent(label, k -> new LinkedHashSet<>())
                                .addAll(((Map) a[0]).keySet());
                        default -> used.add(label);
                      }
                    return invoke(state, m, a);
                  });
            });
  }

  private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  void save(StateRows rows) throws Exception {
    for (var list : lists.values()) {
      var meta = list.getStateMetaInfo();
      String label = "list:" + meta.getName();
      rows.serializer(uid, label, meta.snapshot());
      if (meta.getAssignmentMode() == OperatorStateHandle.Mode.UNION)
        rows.put(uid, "union:" + label, StateRows.number(1));
      if (!used.remove(label)) continue;
      rows.data.put(new StateRows.Label(uid, label), new TreeMap<>());
      long index = 0;
      for (Object item : list.get())
        rows.put(
            uid,
            label,
            StateRows.number(index++),
            StateCache.encode(meta.getPartitionStateSerializer(), item, false));
    }
    for (var map : broadcasts.values()) {
      var meta = map.getStateMetaInfo();
      String label = "broadcast:" + meta.getName();
      rows.serializer(uid, label, meta.snapshot());
      var keys = touched.remove(label);
      if (!used.remove(label)) {
        if (keys != null)
          for (var key : keys) {
            rows.patch(
                uid,
                label,
                StateCache.encode(meta.getKeySerializer(), key, false),
                map.contains(key)
                    ? StateCache.encode(meta.getValueSerializer(), map.get(key), false)
                    : null);
          }
        continue;
      }
      rows.data.put(new StateRows.Label(uid, label), new TreeMap<>());
      for (Object item : map.entries()) {
        var entry = (Map.Entry) item;
        rows.put(
            uid,
            label,
            StateCache.encode(meta.getKeySerializer(), entry.getKey(), false),
            StateCache.encode(meta.getValueSerializer(), entry.getValue(), false));
      }
    }
  }
}
