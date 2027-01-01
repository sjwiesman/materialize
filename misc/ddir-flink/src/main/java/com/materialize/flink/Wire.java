// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static java.nio.charset.StandardCharsets.US_ASCII;

import java.util.Arrays;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.io.NumberOutput;

final class Wire {
  private byte[] buf;
  private int count;

  Wire(int capacity) {
    buf = new byte[capacity];
  }

  int size() {
    return count;
  }

  void reset() {
    count = 0;
  }

  byte[] toByteArray() {
    return Arrays.copyOf(buf, count);
  }

  void write(int b) {
    reserve(1);
    buf[count++] = (byte) b;
  }

  void writeBytes(byte[] bytes) {
    reserve(bytes.length);
    System.arraycopy(bytes, 0, buf, count, bytes.length);
    count += bytes.length;
  }

  private void reserve(int extra) {
    if (extra > buf.length - count)
      buf = Arrays.copyOf(buf, Math.max(buf.length * 2, Math.addExact(count, extra)));
  }

  // Only grammar tokens and numbers go here. User strings are lists of UTF-8 bytes.
  void ascii(String token) {
    reserve(token.length());
    for (int i = 0; i < token.length(); i++) buf[count++] = (byte) token.charAt(i);
  }

  void number(long n) {
    reserve(20);
    count = NumberOutput.outputLong(n, buf, count);
  }

  static int groupEnd(int start, int length) {
    return start + 1 + (length - start - 1) % 7;
  }

  void packed(byte[] bytes) {
    ascii("list(");
    number(bytes.length);
    // Right-align the groups so a small big-endian long ends in one short word.
    for (int i = 0; i < bytes.length; ) {
      int end = groupEnd(i, bytes.length);
      long word = 0;
      while (i < end) word = (word << 8) | (bytes[i++] & 255);
      write(',');
      number(word);
    }
    write(')');
  }

  String text() {
    return new String(buf, 0, count, US_ASCII);
  }

  void list(byte[] bytes) {
    ascii("list(");
    reserve(Math.addExact(1, Math.multiplyExact(4, bytes.length)));
    for (int i = 0; i < bytes.length; i++) {
      if (i != 0) buf[count++] = ',';
      count = NumberOutput.outputInt(bytes[i] & 255, buf, count);
    }
    buf[count++] = ')';
  }
}
