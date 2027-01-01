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
                  + ". Packed state requires a fresh runtime");
      }
    }
  }

  Prefix prefix(String uid, String name) {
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

  private Map<Prefix, NavigableSet<Long>> directory;

  NavigableSet<Long> buckets(String uid, String label) {
    if (directory == null) {
      directory = new HashMap<>();
      for (var row : read(BUCKETS, List.of())) {
        var key = row.key();
        directory
            .computeIfAbsent(key.label(), k -> new TreeSet<>())
            .add(ByteBuffer.wrap(key.bytes()).getLong());
      }
    }
    return directory.getOrDefault(prefix(uid, label), new TreeSet<>());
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
  }

  CompletableFuture<List<Row>> prefetch(List<Key> keys) {
    long base = at;
    return CompletableFuture.supplyAsync(
        () -> {
          var wanted = new ArrayList<String>(keys.size());
          for (var key : keys) wanted.add(key.tuple());
          return read(PREFETCH, wanted, base);
        },
        readers);
  }

  // Read in parallel, then mutate Flink heaps on the worker in registration order.
  final class TimerReads {
    private final Deque<Runnable> pending = new ArrayDeque<>();
    private int running;

    void read(List<String> keys, Consumer<Row> apply) {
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
    this.host = host;
    this.at = at;
  }

  List<Row> read(String program, List<String> keys) {
    return read(program, keys, at);
  }

  private List<Row> read(String program, List<String> keys, long at) {
    String index =
        switch (program) {
          case META -> "flink_meta";
          case TIMERS, BUCKETS -> "flink_timer";
          case ENTRY -> "flink_entry";
          default -> "flink_state";
        };
    var query = new Host.Query(program, index, keys, at);
    try {
      var rows = new ArrayList<Row>();
      for (var row : host.query(query)) rows.add(parse(row, program));
      return rows;
    } catch (Exception e) {
      if (failure == null) failure = e;
      throw new IllegalStateException("Reading " + index + " at " + at, e);
    }
  }

  record Prefix(int id, StateRows.Label meta) {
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

    private void fields(Wire out) {
      out.ascii("tuple(");
      if (label.meta == null) out.number(label.id);
      else {
        out.list(uid().getBytes(UTF_8));
        out.write(',');
        out.list(name().getBytes(UTF_8));
      }
      out.write(',');
      out.packed(bytes());
    }

    void write(Wire out) {
      fields(out);
      out.write(')');
    }

    String tuple() {
      var out = new Wire(32 + 3 * bytes().length);
      write(out);
      return out.text();
    }

    String entry(Bytes sub) {
      var out = new Wire(64);
      fields(out);
      out.write(',');
      out.packed(sub.data);
      out.write(')');
      return out.text();
    }
  }

  record Row(Key key, Bytes sub, byte[] value) {
    void writeValue(Wire out, String input) {
      if (input.equals("state")) {
        out.packed(value);
      } else {
        out.ascii("tuple(");
        out.packed(sub.data);
        out.write(',');
        out.packed(value);
        out.write(')');
      }
    }

    String valueText(String input) {
      var out = new Wire(64);
      writeValue(out, input);
      return out.text();
    }

    Host.Event event(String input, int diff) {
      return new Host.Event(input, null, this, diff, 0);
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

  static Row parse(Host.Found row, String program) {
    boolean entry = program.equals(ENTRY);
    if (row.diff() != 1)
      throw new IllegalStateException("Invalid state multiplicity " + row.diff());
    Ddir k = new Ddir(row.key()), v = new Ddir(row.val());
    k.expect("tuple(");
    Prefix prefix;
    if (program.equals(META)) {
      String uid = k.string();
      k.expect(",");
      prefix = new Prefix(0, new StateRows.Label(uid, k.string()));
    } else prefix = new Prefix(k.integer());
    k.expect(",");
    var key = new Key(prefix, new Bytes(k.packed()));
    if (program.equals(TIMERS) || program.equals(BUCKETS)) {
      k.expect(")");
      k.end();
      var value = program.equals(TIMERS) ? v.packed() : new byte[0];
      if (program.equals(BUCKETS)) v.expect("tuple()");
      v.end();
      return new Row(key, Bytes.EMPTY, value);
    }
    Bytes sub;
    if (entry) {
      k.expect(",");
      sub = new Bytes(k.packed());
    } else {
      v.expect("tuple(");
      sub = new Bytes(v.packed());
      v.expect(",");
    }
    k.expect(")");
    k.end();
    byte[] value = v.packed();
    if (!entry) v.expect(")");
    v.end();
    return new Row(key, sub, value);
  }
}
