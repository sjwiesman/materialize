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
import static org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshotReadersWriters.*;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.*;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot;

final class StateRows {
  record Label(String uid, String name) {}

  final Map<Label, Map<String, byte[]>> data = new LinkedHashMap<>();
  final List<Host.Event> events = new ArrayList<>();

  static StateRows read(Queries queries) {
    var rows = new StateRows();
    for (var row : queries.read(META, List.of())) {
      var k = row.key();
      var entries =
          rows.data.computeIfAbsent(new Label(k.uid(), k.name()), unused -> new TreeMap<>());
      String id = k.name().startsWith("timer:") ? row.sub() : k.key();
      if (entries.putIfAbsent(id, row.value()) != null)
        throw new IllegalStateException("Duplicate metadata " + k);
    }
    return rows;
  }

  Map<String, byte[]> entries(String uid, String name) {
    return data.getOrDefault(new Label(uid, name), Map.of());
  }

  void put(String uid, String name, byte[] key, byte[] value) {
    data.computeIfAbsent(new Label(uid, name), unused -> new TreeMap<>()).put(hex(key), value);
  }

  void put(String uid, String name, byte[] value) {
    put(uid, name, new byte[0], value);
  }

  byte[] get(String uid, String name) {
    return entries(uid, name).get("");
  }

  void serializer(String uid, String label, StateMetaInfoSnapshot meta) throws IOException {
    var out = new DataOutputSerializer(128);
    out.writeInt(CURRENT_STATE_META_INFO_SNAPSHOT_VERSION);
    getWriter().writeStateMetaInfoSnapshot(meta, out);
    put(
        uid,
        "serializer",
        label.getBytes(java.nio.charset.StandardCharsets.UTF_8),
        out.getCopyOfBuffer());
  }

  private void replace(
      String uid, String name, Map<String, byte[]> next, List<Host.Event> changes) {
    var old = entries(uid, name);
    old.forEach(
        (key, v) -> {
          if (!Arrays.equals(next.get(key), v))
            changes.add(new Row(new Key(uid, name, key), "", v).event("meta", -1));
        });
    next.forEach(
        (key, v) -> {
          if (!Arrays.equals(old.get(key), v))
            changes.add(new Row(new Key(uid, name, key), "", v).event("meta", 1));
        });
    data.put(new Label(uid, name), next);
  }

  void update(StateRows next, List<Host.Event> changes) {
    next.data.forEach((label, values) -> replace(label.uid, label.name, values, changes));
    changes.addAll(next.events);
  }

  static byte[] number(long n) {
    return ByteBuffer.allocate(8).putLong(n).array();
  }
}
