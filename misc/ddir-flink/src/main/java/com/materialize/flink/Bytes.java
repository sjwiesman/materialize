// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.util.Arrays;

final class Bytes implements Comparable<Bytes> {
  static final Bytes EMPTY = new Bytes(new byte[0]);
  final byte[] data;
  private final int hash;

  Bytes(byte[] data) {
    this.data = data;
    // Arrays.hashCode maps neighboring serialized integers to the same few values.
    int h = 0x811c9dc5;
    for (byte b : data) h = (h ^ (b & 255)) * 0x01000193;
    h = (h ^ (h >>> 16)) * 0x85ebca6b;
    hash = h ^ (h >>> 13);
  }

  public boolean equals(Object other) {
    return other instanceof Bytes b && Arrays.equals(data, b.data);
  }

  public int hashCode() {
    return hash;
  }

  public int compareTo(Bytes b) {
    return Arrays.compareUnsigned(data, b.data);
  }

  boolean startsWith(Bytes prefix) {
    return data.length >= prefix.data.length
        && Arrays.equals(data, 0, prefix.data.length, prefix.data, 0, prefix.data.length);
  }

  Bytes append(byte[] suffix) {
    var joined = Arrays.copyOf(data, data.length + suffix.length);
    System.arraycopy(suffix, 0, joined, data.length, suffix.length);
    return new Bytes(joined);
  }

  byte[] after(Bytes prefix) {
    return Arrays.copyOfRange(data, prefix.data.length, data.length);
  }
}
