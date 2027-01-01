// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.nio.ByteBuffer;
import java.util.*;

record Progress(
    long input,
    long commit,
    long done,
    long size,
    long total,
    long clock,
    List<Integer> by,
    long[] offsets) {
  boolean partial() {
    return done < total;
  }

  static Progress complete(long time) {
    return new Progress(time, time, 0, 0, 0, time, List.of(), new long[0]);
  }

  byte[] bytes() {
    var b =
        ByteBuffer.allocate(52 + 4 * by.size() + 8 * offsets.length)
            .putLong(input)
            .putLong(commit)
            .putLong(done)
            .putLong(size)
            .putLong(total)
            .putLong(clock)
            .putInt(by.size());
    by.forEach(b::putInt);
    for (long n : offsets) b.putLong(n);
    return b.array();
  }

  static Progress read(byte[] saved, long last) {
    if (saved == null) return null;
    if (saved.length < 52)
      throw new IllegalStateException("Incompatible job state. Install a fresh runtime");
    var b = ByteBuffer.wrap(saved);
    long input = b.getLong(),
        commit = b.getLong(),
        done = b.getLong(),
        size = b.getLong(),
        total = b.getLong(),
        clock = b.getLong();
    int count = b.getInt();
    if (count < 0 || count > b.remaining() / 4 || (b.remaining() - 4 * count) % 8 != 0)
      throw new IllegalStateException("Invalid frame layout");
    var by = new ArrayList<Integer>(count);
    for (int i = 0; i < count; i++) by.add(b.getInt());
    var p =
        new Progress(
            input, commit, done, size, total, clock, List.copyOf(by), new long[b.remaining() / 8]);
    long sum = 0;
    for (int i = 0; i < p.offsets.length; i++) {
      p.offsets[i] = b.getLong();
      if (p.offsets[i] < 0) throw new IllegalStateException("Negative snapshot offset");
      sum = Math.addExact(sum, p.offsets[i]);
    }
    if (sum != p.done
        || p.commit != last
        || p.input > last
        || last - p.input > 100
        || p.done < 0
        || p.done > p.total
        || (p.partial() && (p.size <= 0 || p.done % p.size != 0)))
      throw new IllegalStateException("Invalid job position at " + last);
    return p;
  }
}
