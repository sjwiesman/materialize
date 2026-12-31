// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.util.*;
import java.util.concurrent.*;

final class Queries implements AutoCloseable {
  private static final String INDEX =
      "input index : ((List(int), List(int), List(int)), (List(int), List(int))); ";
  static final String META = INDEX + "output found = index;";
  static final String ALL =
      INDEX
          + """
          input wanted : ((List(int), List(int), List(int)), ());
          output found = wanted | join(index, (k, (_, v)) -> (k, v))\
          """;
  static final String KEY = ALL + ";";
  static final String PREFETCH = ALL + " | reduce(limit 257, (_, vals) -> vals);";
  static final String ENTRY =
      """
      input index : ((List(int), List(int), List(int), List(int)), List(int));
      input wanted : ((List(int), List(int), List(int), List(int)), ());
      output found = wanted | join(index, (k, (_, v)) -> (k, v));
      """;
  static final String SCAN =
      INDEX
          + """
          input wanted : ((List(int), List(int)), ());
          output found = index | map(((o, n, k), (s, v)) -> ((o, n), (k, s, v)))
            | join(wanted, ((o, n), ((k, s, v), _)) -> ((o, n, k), (s, v)));
          """;

  static final String TIMER_INDEX =
      "input index : ((List(int), List(int), List(int)), List(int)); ";
  static final String BUCKETS =
      TIMER_INDEX + "output found = index | map((k, _) -> (k, ())) | distinct;";
  static final String TIMERS =
      TIMER_INDEX
          + """
          input wanted : ((List(int), List(int), List(int)), ());
          output found = wanted | join(index, (k, (_, s)) -> (k, s));
          """;

  private Map<StateRows.Label, NavigableSet<Long>> directory;

  NavigableSet<Long> buckets(String uid, String label) {
    if (directory == null) {
      directory = new HashMap<>();
      for (var row : read(BUCKETS, List.of())) {
        var key = row.key();
        directory
            .computeIfAbsent(new StateRows.Label(key.uid(), key.name()), k -> new TreeSet<>())
            .add(java.nio.ByteBuffer.wrap(key.bytes()).getLong());
      }
    }
    return directory.getOrDefault(new StateRows.Label(uid, label), new TreeSet<>());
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

  record Prefix(String uid, String name, String text) {
    Prefix(String uid, String name) {
      this(uid, name, "tuple(" + Ddir.string(uid) + "," + Ddir.string(name));
    }
  }

  record Key(Prefix label, Bytes key) {
    Key(String uid, String name, Bytes key) {
      this(new Prefix(uid, name), key);
    }

    String uid() {
      return label.uid;
    }

    String name() {
      return label.name;
    }

    String prefix() {
      return label.text;
    }

    byte[] bytes() {
      return key.data;
    }

    String fields() {
      return prefix() + "," + Ddir.bytes(bytes());
    }

    String tuple() {
      return Ddir.tuple(prefix(), bytes());
    }

    String entry(Bytes sub) {
      return fields() + "," + Ddir.bytes(sub.data) + ")";
    }
  }

  record Row(Key key, Bytes sub, byte[] value) {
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
    String uid = k.string();
    k.expect(",");
    String name = k.string();
    k.expect(",");
    var key = new Key(uid, name, new Bytes(k.bytes()));
    if (program.equals(TIMERS) || program.equals(BUCKETS)) {
      k.expect(")");
      k.end();
      var value = program.equals(TIMERS) ? v.bytes() : new byte[0];
      if (program.equals(BUCKETS)) v.expect("tuple()");
      v.end();
      return new Row(key, Bytes.EMPTY, value);
    }
    Bytes sub;
    if (entry) {
      k.expect(",");
      sub = new Bytes(k.bytes());
    } else {
      v.expect("tuple(");
      sub = new Bytes(v.bytes());
      v.expect(",");
    }
    k.expect(")");
    k.end();
    byte[] value = v.bytes();
    if (!entry) v.expect(")");
    v.end();
    return new Row(key, sub, value);
  }
}
