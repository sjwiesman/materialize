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

  final Map<Label, Map<Bytes, byte[]>> data = new LinkedHashMap<>();
  private final Set<Label> partial = new HashSet<>();

  static StateRows read(Queries queries) {
    var rows = new StateRows();
    for (var row : queries.read(META, List.of())) {
      var k = row.key();
      var entries =
          rows.data.computeIfAbsent(new Label(k.uid(), k.name()), unused -> new TreeMap<>());
      Bytes id = k.key();
      if (entries.putIfAbsent(id, row.value()) != null)
        throw new IllegalStateException("Duplicate metadata " + k);
    }
    queries.restoreIds(rows);
    return rows;
  }

  Map<Bytes, byte[]> entries(String uid, String name) {
    return data.getOrDefault(new Label(uid, name), Map.of());
  }

  void put(String uid, String name, byte[] key, byte[] value) {
    data.computeIfAbsent(new Label(uid, name), unused -> new TreeMap<>())
        .put(new Bytes(key), value);
  }

  void patch(String uid, String name, byte[] key, byte[] value) {
    partial.add(new Label(uid, name));
    put(uid, name, key, value);
  }

  void put(String uid, String name, byte[] value) {
    put(uid, name, new byte[0], value);
  }

  byte[] get(String uid, String name) {
    return entries(uid, name).get(Bytes.EMPTY);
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

  void update(StateRows next, List<Host.Event> changes) {
    next.data.forEach(
        (label, values) -> {
          var old = data.computeIfAbsent(label, k -> new TreeMap<>());
          if (!next.partial.contains(label)) {
            for (var key : old.keySet()) if (!values.containsKey(key)) values.put(key, null);
          }
          values.forEach(
              (key, value) -> {
                byte[] before = old.get(key);
                if (Arrays.equals(before, value)) return;
                var id = new Key(label.uid, label.name, key);
                if (before != null) changes.add(new Row(id, Bytes.EMPTY, before).event("meta", -1));
                if (value == null) old.remove(key);
                else {
                  changes.add(new Row(id, Bytes.EMPTY, value).event("meta", 1));
                  old.put(key, value);
                }
              });
        });
  }

  static byte[] number(long n) {
    return ByteBuffer.allocate(8).putLong(n).array();
  }
}
