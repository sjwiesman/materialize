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

import java.util.List;
import org.apache.flink.types.Row;

final class Ddir {
  static Host.Event event(MzSink sink, Row row) {
    long diff =
        switch (row.getKind()) {
          case DELETE, UPDATE_BEFORE -> -1;
          default -> 1;
        };
    return new Host.Event(sink.name, encode(sink.columns, row), Wire.UNIT, diff, 0);
  }

  static Bytes encode(List<Column> columns, Row row) {
    if (row.getArity() != columns.size()) throw new IllegalArgumentException("Wrong row arity");
    var out = new Wire(32);
    for (int i = 0; i < columns.size(); i++) {
      var column = columns.get(i);
      Object value =
          row.getFieldNames(false) == null ? row.getField(i) : row.getField(column.name());
      if (value == null) {
        out.uint(0);
        out.uint(0);
        continue;
      }
      out.uint(1);
      switch (column.type()) {
        case "text" -> out.list(((String) value).getBytes(UTF_8));
        case "bytea" -> out.list((byte[]) value);
        case "boolean" -> out.integer((boolean) value ? 1 : 0);
        case "integer" -> out.integer((Integer) value);
        case "bigint" -> out.integer((Long) value);
        case "double precision" -> out.floating((Double) value);
        default -> throw new IllegalArgumentException(column.type());
      }
    }
    return out.finish();
  }

  static Row row(Bytes key, List<Column> columns, boolean[] nullable) {
    var in = new Wire.Reader(key.data);
    Row row = new Row(columns.size());
    for (int i = 0; i < columns.size(); i++) {
      if ((nullable == null || nullable[i]) && !in.flag()) {
        in.unit();
        continue;
      }
      Object value =
          switch (columns.get(i).type()) {
            case "text" -> in.string();
            case "bytea" -> in.list();
            case "integer" -> Math.toIntExact(in.integer());
            case "bigint" -> in.integer();
            case "boolean" -> {
              long b = in.integer();
              if (b != 0 && b != 1) throw new IllegalArgumentException("Invalid boolean");
              yield b == 1;
            }
            case "double precision" -> in.floating();
            default -> throw new IllegalArgumentException("Unknown column type");
          };
      row.setField(i, value);
    }
    in.end();
    return row;
  }
}
