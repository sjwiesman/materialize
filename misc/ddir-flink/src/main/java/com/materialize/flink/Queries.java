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

final class Queries {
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

  private final Host host;
  long at;
  private Exception failure;

  void check() throws Exception {
    // An operator can catch a state access failure. Never commit that partial step.
    if (failure != null) throw failure;
  }

  Queries(Host host, long at) {
    this.host = host;
    this.at = at;
  }

  List<Row> read(String program, List<String> keys) {
    String index =
        switch (program) {
          case META -> "flink_meta";
          case ENTRY -> "flink_entry";
          default -> "flink_state";
        };
    var wanted = keys.stream().map(k -> List.of(k, "tuple()")).toList();
    var query =
        new Host.Query(
            program,
            Map.of("index", index),
            keys.isEmpty() ? Map.of() : Map.of("wanted", wanted),
            at);
    try {
      var rows = new ArrayList<Row>();
      for (var row : host.query(query)) rows.add(parse(row, program.equals(ENTRY)));
      return rows;
    } catch (Exception e) {
      if (failure == null) failure = e;
      throw new IllegalStateException("Reading " + index + " at " + at, e);
    }
  }

  record Key(String uid, String name, String key) {
    String prefix() {
      return "tuple(" + Ddir.string(uid) + "," + Ddir.string(name);
    }

    String fields() {
      return prefix() + "," + Ddir.bytes(bytes());
    }

    String tuple() {
      return fields() + ")";
    }

    String entry(String sub) {
      return fields() + "," + Ddir.bytes(unhex(sub)) + ")";
    }

    byte[] bytes() {
      return unhex(key);
    }
  }

  record Row(Key key, String sub, byte[] value) {
    Host.Event event(String input, int diff) {
      String pair = "tuple(" + Ddir.bytes(unhex(sub)) + "," + Ddir.bytes(value) + ")";
      return new Host.Event(input, key.tuple(), pair, diff);
    }
  }

  static Row parse(Host.Found row, boolean entry) {
    if (row.diff() != 1)
      throw new IllegalStateException("Invalid state multiplicity " + row.diff());
    Ddir k = new Ddir(row.key()), v = new Ddir(row.val());
    k.expect("tuple(");
    String uid = k.string();
    k.expect(",");
    String name = k.string();
    k.expect(",");
    var key = new Key(uid, name, hex(k.bytes()));
    String sub;
    if (entry) {
      k.expect(",");
      sub = hex(k.bytes());
    } else {
      v.expect("tuple(");
      sub = hex(v.bytes());
      v.expect(",");
    }
    k.expect(")");
    k.end();
    byte[] value = v.bytes();
    if (!entry) v.expect(")");
    v.end();
    return new Row(key, sub, value);
  }

  static String hex(byte[] bytes) {
    return HexFormat.of().formatHex(bytes);
  }

  static byte[] unhex(String hex) {
    return HexFormat.of().parseHex(hex);
  }
}
