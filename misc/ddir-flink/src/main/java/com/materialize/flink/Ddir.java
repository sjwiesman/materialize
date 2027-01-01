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

import java.io.ByteArrayOutputStream;
import java.util.*;
import org.apache.flink.types.*;

final class Ddir {
  private final String text;
  private int pos;

  Ddir(String text) {
    this.text = text;
  }

  static String bytes(byte[] bytes) {
    return append(new StringBuilder(6 + 4 * bytes.length), bytes).toString();
  }

  static String packed(byte[] bytes) {
    var out = new Wire(16 + bytes.length * 3);
    out.packed(bytes);
    return out.text();
  }

  private static StringBuilder append(StringBuilder out, byte[] bytes) {
    out.append("list(");
    for (int i = 0; i < bytes.length; i++) {
      if (i > 0) out.append(',');
      out.append(bytes[i] & 255);
    }
    return out.append(')');
  }

  static String string(String s) {
    return bytes(s.getBytes(UTF_8));
  }

  static Host.Event event(MzSink sink, Row row) {
    if (row.getArity() != sink.columns.size())
      throw new IllegalArgumentException("Wrong arity for " + sink.name);
    var out = new Wire(128);
    out.ascii("tuple(");
    for (int i = 0; i < row.getArity(); i++) {
      if (i > 0) out.write(',');
      Column column = sink.columns.get(i);
      Object value =
          row.getFieldNames(false) == null ? row.getField(i) : row.getField(column.name());
      if (value == null) {
        out.ascii("inject(0,tuple())");
        continue;
      }
      out.ascii("inject(1,");
      switch (column.type()) {
        case "text" -> out.list(((String) value).getBytes(UTF_8));
        case "bytea" -> out.list((byte[]) value);
        case "boolean" -> out.write((boolean) value ? '1' : '0');
        case "integer" -> out.number((Integer) value);
        case "bigint" -> out.number((Long) value);
        case "double precision" ->
            out.ascii(((Double) value).toString().replace("Infinity", "inf"));
        default -> throw new IllegalArgumentException(column.type());
      }
      out.write(')');
    }
    out.write(')');
    long diff =
        switch (row.getKind()) {
          case DELETE, UPDATE_BEFORE -> -1;
          default -> 1;
        };
    return new Host.Event(sink.name, new Bytes(out.toByteArray()), null, diff, 0);
  }

  private boolean take(String token) {
    if (!text.startsWith(token, pos)) return false;
    pos += token.length();
    return true;
  }

  void expect(String token) {
    if (!take(token)) throw new IllegalArgumentException("Expected " + token + " at " + pos);
  }

  void end() {
    if (pos != text.length()) throw new IllegalArgumentException("Trailing data at " + pos);
  }

  private int token() {
    int start = pos;
    while (pos < text.length() && text.charAt(pos) != ',' && text.charAt(pos) != ')') pos++;
    return start;
  }

  int integer() {
    int start = token();
    return Integer.parseInt(text, start, pos, 10);
  }

  private long bigint() {
    int start = token();
    return Long.parseLong(text, start, pos, 10);
  }

  byte[] packed() {
    expect("list(");
    int length = integer();
    if (length < 0 || length > 7L * (text.length() - pos))
      throw new IllegalArgumentException("Invalid packed length");
    byte[] result = new byte[length];
    for (int i = 0; i < length; ) {
      expect(",");
      long word = bigint();
      int end = Wire.groupEnd(i, length);
      for (int j = end - 1; j >= i; j--) {
        result[j] = (byte) word;
        word >>>= 8;
      }
      if (word != 0) throw new IllegalArgumentException("Invalid packed word");
      i = end;
    }
    expect(")");
    return result;
  }

  byte[] bytes() {
    expect("list(");
    var out = new ByteArrayOutputStream();
    if (!take(")")) {
      do {
        int b = integer();
        if (b < 0 || b > 255) throw new IllegalArgumentException("Invalid byte " + b);
        out.write(b);
      } while (take(","));
      expect(")");
    }
    return out.toByteArray();
  }

  String string() {
    return new String(bytes(), UTF_8);
  }

  Row row(List<Column> columns) {
    expect("tuple(");
    Row row = new Row(columns.size());
    for (int i = 0; i < columns.size(); i++) {
      if (i > 0) expect(",");
      if (take("inject(0,tuple())")) continue;
      boolean some = take("inject(1,");
      Object v =
          switch (columns.get(i).type()) {
            case "text" -> string();
            case "bytea" -> bytes();
            case "integer" -> integer();
            case "bigint" -> bigint();
            case "boolean" -> integer() != 0;
            case "double precision" ->
                Double.valueOf(text.substring(token(), pos).replace("inf", "Infinity"));
            default -> throw new IllegalArgumentException("Unknown column type");
          };
      if (some) expect(")");
      row.setField(i, v);
    }
    expect(")");
    end();
    return row;
  }
}
