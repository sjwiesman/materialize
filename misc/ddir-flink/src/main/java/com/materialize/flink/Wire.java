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
import java.nio.charset.CharacterCodingException;
import java.util.Arrays;

final class Wire {
  static final Bytes UNIT = new Bytes(new byte[] {0});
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

  byte[] message() {
    return ByteBuffer.allocate(Math.addExact(4, count))
        .order(java.nio.ByteOrder.LITTLE_ENDIAN)
        .putInt(count)
        .put(buf, 0, count)
        .array();
  }

  Bytes finish() {
    return new Bytes(count == buf.length ? buf : toByteArray());
  }

  private void reserve(int extra) {
    if (extra > buf.length - count)
      buf = Arrays.copyOf(buf, Math.max(buf.length * 2, Math.addExact(count, extra)));
  }

  void uint(long x) {
    while ((x & ~127L) != 0) {
      reserve(1);
      buf[count++] = (byte) (x | 128);
      x >>>= 7;
    }
    reserve(1);
    buf[count++] = (byte) x;
  }

  void integer(long x) {
    uint((x << 1) ^ (x >> 63));
  }

  void some(long x) {
    uint(1);
    uint(x);
  }

  void floating(double value) {
    long bits = Double.doubleToLongBits(value);
    reserve(8);
    for (int i = 0; i < 64; i += 8) buf[count++] = (byte) (bits >>> i);
  }

  private void put(long tag, byte[] bytes) {
    uint(tag);
    reserve(bytes.length);
    System.arraycopy(bytes, 0, buf, count, bytes.length);
    count += bytes.length;
  }

  void bytes(byte[] bytes) {
    put(bytes.length, bytes);
  }

  void text(String text) {
    bytes(text.getBytes(UTF_8));
  }

  void list(byte[] bytes) {
    put(bytes.length == 0 ? 0 : 2L * bytes.length + 1, bytes);
  }

  static final class Reader {
    private final byte[] data;
    private int pos;
    private final int limit;

    Reader(byte[] data) {
      this(data, 0, data.length);
    }

    private Reader(byte[] data, int pos, int length) {
      this.data = data;
      this.pos = pos;
      limit = pos + length;
    }

    private int take(int n) {
      if (n < 0 || n > limit - pos) throw new IllegalArgumentException("Truncated binary value");
      pos += n;
      return pos - n;
    }

    void end() {
      if (pos != limit) throw new IllegalArgumentException("Trailing binary data");
    }

    long uint() {
      long result = 0;
      for (int shift = 0; ; shift += 7) {
        int b = data[take(1)] & 255;
        if ((shift == 63 && b > 1) || (shift > 0 && b == 0))
          throw new IllegalArgumentException("Invalid varint");
        result |= (long) (b & 127) << shift;
        if (b < 128) return result;
      }
    }

    long integer() {
      long x = uint();
      return (x >>> 1) ^ -(x & 1);
    }

    double floating() {
      int start = take(8);
      long bits = 0;
      for (int i = 0; i < 8; i++) bits |= (data[start + i] & 255L) << (8 * i);
      return Double.longBitsToDouble(bits);
    }

    boolean flag() {
      long tag = uint();
      if (tag != 0 && tag != 1) throw new IllegalArgumentException("Invalid lane");
      return tag == 1;
    }

    void unit() {
      if (uint() != 0) throw new IllegalArgumentException("Invalid unit");
    }

    private int length(long n) {
      if (n < 0 || n > limit - pos) throw new IllegalArgumentException("Invalid binary length");
      return (int) n;
    }

    int count() {
      return length(uint());
    }

    Reader section() {
      int n = count();
      return new Reader(data, take(n), n);
    }

    private byte[] copy(int n) {
      if (n == 0) return Bytes.EMPTY.data;
      int start = take(n);
      return Arrays.copyOfRange(data, start, pos);
    }

    byte[] bytes() {
      return copy(count());
    }

    private int listLength() {
      long tag = uint();
      if (tag == 0) return 0;
      if (tag == 1 || (tag & 1) == 0) throw new IllegalArgumentException("Invalid byte list");
      return length(tag >>> 1);
    }

    byte[] list() {
      return copy(listLength());
    }

    String string() {
      return utf8(listLength());
    }

    String text() {
      return utf8(count());
    }

    private String utf8(int n) {
      int start = take(n);
      for (int i = start; i < pos; i++) {
        if (data[i] < 0) {
          try {
            return UTF_8.newDecoder().decode(ByteBuffer.wrap(data, start, n)).toString();
          } catch (CharacterCodingException e) {
            throw new IllegalArgumentException("Invalid UTF-8", e);
          }
        }
      }
      return new String(data, start, n, UTF_8);
    }
  }
}
