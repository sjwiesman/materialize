// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;
import org.apache.flink.runtime.state.KeyGroupRange;

final class Queries implements AutoCloseable {
  private static final String INDEX = "input index : ((int, List(int)), (List(int), List(int))); ";
  static final String META =
      "input index : ((List(int), List(int), List(int)), (List(int), List(int))); output found ="
          + " index;";
  static final String ALL =
      INDEX
          + """
          input wanted : ((int, List(int)), ());
          output found = wanted | join(index, (k, (_, v)) -> (k, v))\
          """;
  static final String KEY = ALL + ";";
  static final String PREFETCH = ALL + " | reduce(limit 257, (_, vals) -> vals);";
  static final int CEP_LIMIT = 4097;
  static final String CEP_PREFETCH = ALL + " | reduce(limit " + CEP_LIMIT + ", (_, vals) -> vals);";
  static final String ENTRY =
      """
      input index : ((int, List(int), List(int)), List(int));
      input wanted : ((int, List(int), List(int)), ());
      output found = wanted | join(index, (k, (_, v)) -> (k, v));
      """;
  static final String SCAN =
      INDEX
          + """
          input wanted : (int, ());
          output found = index | map(((i, k), (s, v)) -> (i, (k, s, v)))
            | join(wanted, (i, ((k, s, v), _)) -> ((i, k), (s, v)));
          """;

  static final String TIMER_INDEX = "input index : ((int, List(int)), List(int)); ";
  static final String BUCKETS =
      TIMER_INDEX + "output found = index | map((k, _) -> (k, ())) | distinct;";
  static final String TIMERS =
      TIMER_INDEX
          + """
          input wanted : ((int, List(int)), ());
          output found = wanted | join(index, (k, (_, s)) -> (k, s));
          """;

  private final Map<StateRows.Label, Prefix> ids = new HashMap<>();
  private final List<StateRows.Label> assigned = new ArrayList<>();

  void restoreIds(StateRows state) {
    var seen = new HashSet<Integer>();
    for (var label : state.data.keySet()) {
      if (label.uid().isEmpty() || !label.name().startsWith("id:")) continue;
      var value = state.get(label.uid(), label.name());
      if (value == null || value.length != 8)
        throw new IllegalStateException("Invalid state ID for " + label);
      int id = Math.toIntExact(ByteBuffer.wrap(value).getLong());
      if (id <= 0 || !seen.add(id))
        throw new IllegalStateException("Invalid or duplicate state ID " + id);
      ids.put(label, new Prefix(id));
    }
    if (seen.stream().anyMatch(i -> i > ids.size()))
      throw new IllegalStateException("Incomplete state ID dictionary");
    for (var label : state.data.keySet()) {
      if (!label.name().equals("serializer")) continue;
      for (var key : state.data.get(label).keySet()) {
        String name = new String(key.data, UTF_8);
        if ((name.startsWith("keyed:") || name.startsWith("timer:"))
            && !ids.containsKey(new StateRows.Label(label.uid(), "id:" + name)))
          throw new IllegalStateException(
              "Missing state ID for "
                  + label.uid()
                  + "/"
                  + name
                  + ". Binary state requires a fresh runtime");
      }
    }
  }

  synchronized Prefix prefix(String uid, String name) {
    if (root != this) return root.prefix(uid, name);
    var label = new StateRows.Label(uid, "id:" + name);
    return ids.computeIfAbsent(
        label,
        k -> {
          assigned.add(k);
          return new Prefix(Math.incrementExact(ids.size()));
        });
  }

  void saveIds(StateRows next) {
    for (var label : assigned)
      next.put(label.uid(), label.name(), StateRows.number(ids.get(label).id()));
    assigned.clear();
  }

  private Map<Prefix, List<Bytes>> directory;

  synchronized NavigableMap<Long, Set<Integer>> buckets(
      String uid, String label, KeyGroupRange range) {
    if (root != this) return root.buckets(uid, label, range);
    if (directory == null) {
      directory = new HashMap<>();
      for (var row : read(BUCKETS, List.of())) {
        var key = row.key();
        directory.computeIfAbsent(key.label(), k -> new ArrayList<>()).add(key.key());
      }
    }
    var result = new TreeMap<Long, Set<Integer>>();
    for (var key : directory.getOrDefault(prefix(uid, label), List.of())) {
      if (range.contains(key.group()))
        result
            .computeIfAbsent(ByteBuffer.wrap(key.data, 2, 8).getLong(), k -> new TreeSet<>())
            .add(key.group());
    }
    return result;
  }

  private final Queries root;

  Queries(Queries root) {
    this.root = root;
    this.host = root.host;
    this.at = root.at;
  }

  private final Host host;
  long at;
  private volatile Exception failure;
  static final int PARALLELISM = 6;
  private final ExecutorService readers =
      Executors.newFixedThreadPool(
          PARALLELISM,
          r -> {
            var thread = new Thread(r, "ddir-read");
            thread.setDaemon(true);
            return thread;
          });

  public void close() {
    readers.shutdownNow();
    org.apache.flink.util.ExecutorUtils.gracefulShutdown(5, TimeUnit.SECONDS, readers);
  }

  CompletableFuture<List<Row>> prefetch(List<Key> keys) {
    long base = at;
    return CompletableFuture.supplyAsync(
        () -> {
          var wanted = new ArrayList<Bytes>(keys.size());
          for (var key : keys) wanted.add(key.tuple());
          return read(PREFETCH, wanted, base);
        },
        readers);
  }

  // Read in parallel, then mutate Flink heaps on the worker in registration order.
  final class TimerReads {
    private final Deque<Runnable> pending = new ArrayDeque<>();
    private int running;

    void read(List<Bytes> keys, Consumer<Row> apply) {
      long base = at;
      for (int i = 0; i < keys.size(); i += 2048) {
        while (running >= PARALLELISM) pending.removeFirst().run();
        var batch = keys.subList(i, Math.min(i + 2048, keys.size()));
        var rows =
            CompletableFuture.supplyAsync(() -> Queries.this.read(TIMERS, batch, base), readers);
        running++;
        pending.add(
            () -> {
              rows.join().forEach(apply);
              running--;
            });
      }
    }

    void then(Runnable action) {
      pending.add(action);
    }

    void finish() {
      while (!pending.isEmpty()) pending.removeFirst().run();
    }
  }

  void check() throws Exception {
    // An operator can catch a state access failure. Never commit that partial step.
    if (failure != null) throw failure;
  }

  Queries(Host host, long at) {
    this.root = this;
    this.host = host;
    this.at = at;
  }

  List<Row> read(String program, List<Bytes> keys) {
    return read(program, keys, at);
  }

  private static final int QUERY_BYTES = 64 << 20;

  private List<Row> read(String program, List<Bytes> keys, long at) {
    String index =
        switch (program) {
          case META -> "flink_meta";
          case TIMERS, BUCKETS -> "flink_timer";
          case ENTRY -> "flink_entry";
          default -> "flink_state";
        };
    try {
      // The fixed ASCII programs and index names leave at most 64 bytes of framing.
      // Each key adds a length (up to five bytes) and a length-prefixed unit.
      int budget = QUERY_BYTES - program.length() - index.length() - 64;
      int start = 0, remaining = budget;
      List<Row> rows = null;
      for (int i = 0; i < keys.size(); i++) {
        int size = Math.addExact(keys.get(i).data.length, 7);
        if (size > budget) throw new IllegalArgumentException("Query key exceeds host body limit");
        if (size > remaining) {
          if (rows == null) rows = new ArrayList<>();
          rows.addAll(host.query(new Host.Query(program, index, keys.subList(start, i), at)));
          start = i;
          remaining = budget;
        }
        remaining -= size;
      }
      var tail = host.query(new Host.Query(program, index, keys.subList(start, keys.size()), at));
      if (rows == null) return tail;
      rows.addAll(tail);
      return rows;
    } catch (Exception e) {
      if (failure == null) failure = e;
      throw new IllegalStateException("Reading " + index + " at " + at, e);
    }
  }

  record Prefix(int id, StateRows.Label meta) {
    Bytes encodedId() {
      var out = new Wire(5);
      out.integer(id);
      return out.finish();
    }

    Prefix(int id) {
      this(id, null);
    }
  }

  record Key(Prefix label, Bytes key) {
    Key(String uid, String name, Bytes key) {
      this(new Prefix(0, new StateRows.Label(uid, name)), key);
    }

    String uid() {
      return label.meta.uid();
    }

    String name() {
      return label.meta.name();
    }

    byte[] bytes() {
      return key.data;
    }

    private Wire fields(int extra) {
      var out = new Wire(2 + bytes().length + extra);
      if (label.meta == null) out.integer(label.id);
      else {
        out.list(uid().getBytes(UTF_8));
        out.list(name().getBytes(UTF_8));
      }
      out.list(bytes());
      return out;
    }

    Bytes tuple() {
      return fields(0).finish();
    }

    Bytes entry(Bytes sub) {
      var out = fields(1 + sub.data.length);
      out.list(sub.data);
      return out.finish();
    }
  }

  record Row(Key key, Bytes sub, byte[] value) {
    Host.Event event(String input, int diff) {
      boolean scalar = input.equals("state");
      var out = new Wire(value.length + 1 + (scalar ? 0 : sub.data.length + 1));
      if (!scalar) out.list(sub.data);
      out.list(value);
      return new Host.Event(input, key.tuple(), out.finish(), diff, 0);
    }

    public boolean equals(Object other) {
      return other instanceof Row r
          && key.equals(r.key)
          && sub.equals(r.sub)
          && Arrays.equals(value, r.value);
    }

    public int hashCode() {
      return Objects.hash(key, sub, Arrays.hashCode(value));
    }
  }

  static Row parse(Wire.Reader k, Wire.Reader v, String program) {
    Prefix prefix =
        program.equals(META)
            ? new Prefix(0, new StateRows.Label(k.string(), k.string()))
            : new Prefix(Math.toIntExact(k.integer()));
    var key = new Key(prefix, new Bytes(k.list()));
    Bytes sub =
        switch (program) {
          case ENTRY -> new Bytes(k.list());
          case BUCKETS, TIMERS -> Bytes.EMPTY;
          default -> new Bytes(v.list());
        };
    k.end();
    byte[] value;
    if (program.equals(BUCKETS)) {
      v.unit();
      value = Bytes.EMPTY.data;
    } else value = v.list();
    v.end();
    return new Row(key, sub, value);
  }
}
