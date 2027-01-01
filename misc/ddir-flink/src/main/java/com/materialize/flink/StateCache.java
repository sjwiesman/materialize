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

import java.io.*;
import java.util.*;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.cep.nfa.sharedbuffer.Lockable.LockableTypeSerializer;
import org.apache.flink.core.memory.*;

@SuppressWarnings({"rawtypes", "unchecked"})
final class StateCache {
  private static final int BATCH = 8192;
  private final LinkedHashMap<Key, Bucket> cache = new LinkedHashMap<>(BATCH, .75f, true);
  final Set<Prefix> entries = new HashSet<>();
  private final Set<Prefix> fresh = new HashSet<>();
  private final Set<Prefix> evicted = new HashSet<>();
  private Evictions filter;
  private final List<Cell> touched = new ArrayList<>();
  private Set<Cell> removed = new HashSet<>();
  private Set<Cell> submittedRemovals = Set.of();
  private long generation = 1;
  final Queries queries;
  private final long capacity;
  private long bytes;

  StateCache(Queries queries, long capacity) {
    this.queries = queries;
    this.capacity = capacity;
  }

  void fresh(Prefix prefix) {
    fresh.add(prefix);
  }

  boolean absent(Key key) {
    return filter == null || filter.absent(key);
  }

  boolean hasEvicted(Prefix prefix) {
    return evicted.contains(prefix);
  }

  private Runnable first;

  boolean startFirst(Collection<Key> keys) {
    if (first != null || keys.size() < BATCH) return false;
    first = readAhead(keys);
    return true;
  }

  private void finishFirst() {
    if (first == null) return;
    first.run();
    first = null;
  }

  void prefetch(Collection<Key> keys) {
    finishFirst();
    readAhead(keys).run();
  }

  Runnable readAhead(Collection<Key> keys) {
    var missing = new ArrayList<Key>(keys.size());
    for (var key : keys) if (cache.get(key) == null) missing.add(key);
    var pending = new ArrayDeque<Runnable>();
    int size = missing.stream().anyMatch(k -> entries.contains(k.label())) ? 1024 : BATCH;
    for (int i = 0; i < missing.size(); i += size) {
      if (pending.size() == PARALLELISM) pending.removeFirst().run();
      var batch = missing.subList(i, Math.min(i + size, missing.size()));
      var rows = queries.prefetch(batch);
      pending.add(
          () -> {
            var found = rows.join();
            // A running slice can reach one of these keys before its prefetch returns.
            for (var key : batch) bucket(key, true);
            for (var row : found) {
              Bucket bucket = cache.get(row.key());
              bucket.load(row);
              if (bucket.cells().size() == 257) bucket.complete = false;
            }
          });
    }
    return () -> pending.forEach(Runnable::run);
  }

  private Bucket create(Key key) {
    var bucket = new Bucket(key);
    bytes += bucket.weight;
    return bucket;
  }

  Bucket bucket(Key key, boolean empty) {
    if (empty) return cache.computeIfAbsent(key, this::create);
    var bucket = cache.get(key);
    if (bucket != null) return bucket;
    var rows = queries.read(PREFETCH, List.of(key.tuple()));
    bucket = create(key);
    rows.forEach(bucket::load);
    bucket.complete = rows.size() < 257;
    cache.put(key, bucket);
    return bucket;
  }

  void save(List<Host.Event> events) {
    finishFirst();
    for (Cell cell : touched) cell.save(events);
    touched.clear();
  }

  void submitted() {
    submittedRemovals = removed;
    removed = new HashSet<>();
    generation++;
  }

  void committed(long time) {
    // Retain tombstones until reads at the old position can no longer refill them.
    for (var cell : submittedRemovals)
      if (!cell.present && !removed.contains(cell)) {
        cell.bucket.remove(cell.sub);
        cell.bucket.adjust(-128L - cell.sub.data.length);
      }
    submittedRemovals = Set.of();
    queries.at = time;
    var it = cache.values().iterator();
    while (bytes > capacity && it.hasNext()) {
      var bucket = it.next();
      if (bucket.pin == generation) continue;
      if (fresh.contains(bucket.key.label()) && !bucket.cells().isEmpty()) {
        evicted.add(bucket.key.label());
        if (filter == null) filter = new Evictions();
        filter.add(bucket.key);
      }
      bytes -= bucket.weight;
      it.remove();
    }
  }

  final class Bucket {
    final Key key;
    private Cell single;
    private Cell recent;
    private NavigableMap<Bytes, Cell> rows;

    Collection<Cell> cells() {
      if (rows != null) return rows.values();
      return single == null ? List.of() : List.of(single);
    }

    Cell find(Bytes sub) {
      if (rows != null) {
        if (recent == null || !recent.sub.equals(sub)) recent = rows.get(sub);
        return recent;
      }
      return single != null && single.sub.equals(sub) ? single : null;
    }

    void insert(Cell cell) {
      if (rows == null) {
        if (single == null) {
          single = cell;
          return;
        }
        rows = new TreeMap<>();
        rows.put(single.sub, single);
        single = null;
      }
      rows.put(cell.sub, cell);
    }

    void remove(Bytes sub) {
      recent = null;
      if (rows == null) single = null;
      else {
        rows.remove(sub);
        if (rows.size() == 1) {
          single = rows.firstEntry().getValue();
          rows = null;
        }
      }
    }

    private long pin;

    boolean pin() {
      if (pin == generation) return false;
      pin = generation;
      return true;
    }

    boolean complete = true;
    private boolean expanded;
    long weight;

    Bucket(Key key) {
      this.key = key;
      weight = 192L + key.bytes().length;
    }

    void adjust(long amount) {
      weight += amount;
      bytes += amount;
    }

    void load(Row row) {
      // A full read can follow edits to individual entries, including deletions.
      if (find(row.sub()) == null) new Cell(this, row.sub(), row.value());
    }

    void fill() {
      if (complete) return;
      queries.read(KEY, List.of(key.tuple())).forEach(this::load);
      complete = true;
    }

    private Cell pointRead(Bytes sub, TypeSerializer serializer) {
      var found = queries.read(ENTRY, List.of(key.entry(sub)));
      if (found.size() > 1) throw new IllegalStateException("Duplicate entry under " + key);
      if (found.isEmpty()) return new Cell(this, sub, null);
      var cell = new Cell(this, sub, found.get(0).value());
      // A match can walk hundreds of shared buffer entries. Expand once on a
      // point hit, leaving probes for newly inserted events cheap.
      if (!expanded && serializer instanceof LockableTypeSerializer<?>) {
        expanded = true;
        var more = queries.read(CEP_PREFETCH, List.of(key.tuple()));
        more.forEach(this::load);
        complete = more.size() < CEP_LIMIT;
      }
      return cell;
    }

    Cell cell(Bytes sub, TypeSerializer serializer, boolean nullable) {
      var c = find(sub);
      if (c == null) c = complete ? new Cell(this, sub, null) : pointRead(sub, serializer);
      if (c.serializer == null) {
        touched.add(c);
        c.serializer = serializer;
        c.nullable = nullable;
        if (c.present) c.value = decode(serializer, c.before, nullable);
      }
      return c;
    }

    java.util.stream.Stream<Cell> namespace(Bytes prefix) {
      if (rows == null) return cells().stream().filter(c -> c.sub.startsWith(prefix));
      return rows.tailMap(prefix, true).values().stream().takeWhile(c -> c.sub.startsWith(prefix));
    }
  }

  final class Cell {
    final Bucket bucket;
    final Bytes sub;
    private byte[] before;
    private TypeSerializer serializer;
    private boolean nullable;
    boolean present;
    Object value;

    Cell(Bucket bucket, Bytes sub, byte[] before) {
      this.bucket = bucket;
      this.sub = sub;
      this.before = before;
      present = before != null;
      bucket.insert(this);
      bucket.adjust(128L + sub.data.length + (present ? before.length : 0));
    }

    Object set(Object next, boolean exists) {
      Object old = value;
      present = exists;
      value = next;
      return old;
    }

    void save(List<Host.Event> events) {
      finishFirst();
      byte[] next = present ? encode(serializer, value, nullable) : null;
      if (!Arrays.equals(before, next)) {
        String input = entries.contains(bucket.key.label()) ? "entry" : "state";
        if (before != null) events.add(new Row(bucket.key, sub, before).event(input, -1));
        if (next != null) events.add(new Row(bucket.key, sub, next).event(input, 1));
      }
      if (before != null) bucket.adjust(-before.length);
      if (next != null) bucket.adjust(next.length);
      else {
        removed.add(this);
      }
      before = next;
      value = null;
      serializer = null;
    }
  }

  static byte[] encode(TypeSerializer serializer, Object value, boolean nullable) {
    try {
      var out = new DataOutputSerializer(32);
      if (nullable) out.writeBoolean(value == null);
      if (!nullable || value != null) serializer.serialize(value, out);
      return out.getCopyOfBuffer();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static Object decode(TypeSerializer serializer, byte[] bytes, boolean nullable) {
    try {
      var in = new DataInputDeserializer(bytes);
      return nullable && in.readBoolean() ? null : serializer.deserialize(in);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
