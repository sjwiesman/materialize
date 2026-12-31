// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.io.NumberOutput;

final class Wire extends ByteArrayOutputStream {
  Wire(int capacity) {
    super(capacity);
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
