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
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.runtime.state.RegisteredOperatorStateBackendMetaInfo;
import org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot;
import org.apache.flink.streaming.runtime.streamrecord.StreamElement;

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

  private static String scoped(int index, String name) {
    return index == 0 ? name : "@" + index + "/" + name;
  }

  private static boolean shared(String name) {
    return name.equals("serializer")
        || name.equals("key serializer")
        || name.startsWith("broadcast:")
        || name.startsWith("union:")
        || name.equals("max");
  }

  int width(String uid) {
    var value = get(uid, "width");
    return value == null ? 1 : Math.toIntExact(ByteBuffer.wrap(value).getLong());
  }

  private static final String ASYNC_QUEUE = "list:_async_wait_operator_state_";

  Map<String, List<byte[]>> asyncRecords(Plan plan) throws IOException {
    var result = new HashMap<String, List<byte[]>>();
    for (int id : plan.async) {
      var node = plan.graph.getStreamNode(id);
      var uid = node.getTransformationUID();
      int previous = width(uid);
      if (previous == node.getParallelism()) continue;
      var schema =
          entries(uid, "serializer")
              .get(new Bytes(ASYNC_QUEUE.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
      if (schema == null) continue;
      var in = new DataInputDeserializer(schema);
      var meta = getReader(in.readInt()).readStateMetaInfoSnapshot(in, getClass().getClassLoader());
      var serializer =
          new RegisteredOperatorStateBackendMetaInfo<>(meta).getPartitionStateSerializer();
      var records = new ArrayList<byte[]>();
      // A watermark belongs to its old channel. Stage queues the new minimum after replay.
      for (int i = 0; i < previous; i++)
        for (var value : entries(uid, scoped(i, ASYNC_QUEUE)).values())
          if (((StreamElement) StateCache.decode(serializer, value, false)).isRecord())
            records.add(value);
      result.put(uid, records);
    }
    return result;
  }

  StateRows restore(
      String uid, int index, int width, Exchange.Channel[] channels, List<byte[]> records) {
    var local = new StateRows();
    if (uid == null) return local;
    int previous = width(uid);
    var lists = new TreeSet<String>();
    for (var label : data.keySet()) {
      if (!label.uid.equals(uid)) continue;
      var raw = label.name;
      var name = raw.startsWith("@") ? raw.substring(raw.indexOf('/') + 1) : raw;
      if (name.startsWith("list:")) lists.add(name);
      if (shared(name) || raw.equals(scoped(index % previous, name)))
        local.data.put(new Label(uid, name), data.get(label));
    }
    for (var name : lists) {
      boolean union = get(uid, "union:" + name) != null;
      if (previous == width && !union) continue;
      var merged = new TreeMap<Bytes, byte[]>();
      if (records != null && name.equals(ASYNC_QUEUE)) {
        int first = (int) ((long) records.size() * index / width);
        int end = (int) ((long) records.size() * (index + 1) / width);
        for (var value : records.subList(first, end))
          merged.put(new Bytes(number(merged.size())), value);
        local.data.put(new Label(uid, name), merged);
        continue;
      }
      long n = 0;
      for (int i = 0; i < previous; i++)
        for (var value : entries(uid, scoped(i, name)).values())
          if (union || n++ % width == index) merged.put(new Bytes(number(merged.size())), value);
      local.data.put(new Label(uid, name), merged);
    }
    var savedChannels = local.get(uid, "channels");
    boolean changed =
        savedChannels != null && !Arrays.equals(savedChannels, Exchange.Channel.layout(channels));
    if ((changed || previous != width) && local.get(uid, "valves") != null) {
      var saved = new ArrayList<byte[]>();
      for (int i = 0; i < previous; i++) saved.add(get(uid, scoped(i, "valves")));
      local.data.remove(new Label(uid, "valves"));
      local.put(uid, "valves", WatermarkInputs.rescale(saved, channels.length));
      local.put(uid, "reset valves", number(1));
    }
    if (changed) {
      var minima = new HashMap<Integer, Long>();
      var marks = new HashMap<Exchange.Channel, Long>();
      for (int i = 0; i < previous; i++) {
        var edges = ByteBuffer.wrap(get(uid, scoped(i, "channels")));
        var times = ByteBuffer.wrap(get(uid, scoped(i, "watermarks")));
        while (edges.hasRemaining()) {
          var channel = Exchange.Channel.read(edges);
          long time = times.getLong();
          minima.merge(channel.edge(), time, Math::min);
          marks.merge(channel, time, Math::min);
        }
      }
      // A new producer can inherit rows from any old producer on its edge.
      var restored = ByteBuffer.allocate(channels.length * 8);
      for (var channel : channels) {
        if (!minima.containsKey(channel.edge()))
          throw new IllegalStateException("Changed inputs for " + uid);
        restored.putLong(marks.getOrDefault(channel, minima.get(channel.edge())));
      }
      local.data.remove(new Label(uid, "watermarks"));
      local.put(uid, "watermarks", restored.array());
    }
    if (previous != width) {
      local.put(uid, "redistributed", number(1));
      for (String field : List.of("generator", "emitted", "deadline")) {
        byte[] minimum = null;
        for (int i = 0; i < previous; i++) {
          byte[] value = get(uid, scoped(i, field));
          if (value == null) continue;
          if (field.equals("generator") && get(uid, "custom generator") != null) {
            if (minimum != null && !Arrays.equals(value, minimum))
              throw new IllegalStateException("Cannot redistribute custom generator for " + uid);
          } else if (minimum != null
              && ByteBuffer.wrap(value).getLong() >= ByteBuffer.wrap(minimum).getLong()) continue;
          minimum = value;
        }
        if (minimum != null) {
          local.data.remove(new Label(uid, field));
          local.put(uid, field, minimum);
        }
      }
    }
    return local;
  }

  void collect(StateRows part, int index) {
    part.data.forEach(
        (label, values) -> {
          var name = label.name;
          if (name.equals("serializer")) {
            var all = data.computeIfAbsent(label, k -> new TreeMap<>());
            values.forEach(
                (k, v) -> {
                  var before = all.putIfAbsent(k, v);
                  if (before != null && !Arrays.equals(before, v))
                    throw new IllegalStateException("Different serializers for " + label.uid);
                });
            return;
          }
          if (index > 0 && shared(name)) return;
          var target = new Label(label.uid, scoped(index, name));
          data.put(target, values);
          if (part.partial.contains(label)) partial.add(target);
        });
  }

  void retire(String uid, int width, StateRows next) {
    if (width >= width(uid)) return;
    for (var label : data.keySet()) {
      if (label.uid.equals(uid)
          && label.name.startsWith("@")
          && Integer.parseInt(label.name.substring(1, label.name.indexOf('/'))) >= width)
        next.data.put(label, new TreeMap<>());
    }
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
