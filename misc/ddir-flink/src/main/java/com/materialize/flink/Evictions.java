// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.util.BitSet;

// Only evicted, nonempty buckets can be missing from a fresh table.
final class Evictions {
  private static final int MASK = (1 << 24) - 1;
  private final BitSet bits = new BitSet(MASK + 1);

  private long hash(Queries.Key key) {
    long h = key.label().hashCode();
    for (byte b : key.bytes()) h = (h ^ (b & 255)) * 0x100000001b3L;
    h = (h ^ (h >>> 33)) * 0xff51afd7ed558ccdL;
    h = (h ^ (h >>> 33)) * 0xc4ceb9fe1a85ec53L;
    return h ^ (h >>> 33);
  }

  void add(Queries.Key key) {
    long h = hash(key);
    int stride = (int) (h >>> 32) | 1;
    for (int i = 0; i < 7; i++, h += stride) bits.set((int) h & MASK);
  }

  boolean absent(Queries.Key key) {
    long h = hash(key);
    int stride = (int) (h >>> 32) | 1;
    for (int i = 0; i < 7; i++, h += stride) if (!bits.get((int) h & MASK)) return true;
    return false;
  }
}
