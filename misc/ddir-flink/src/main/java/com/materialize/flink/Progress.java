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

record Progress(long input, long commit, long done, long size, long total, long clock) {
  boolean partial() {
    return done < total;
  }

  static Progress complete(long time) {
    return new Progress(time, time, 0, 0, 0, time);
  }

  byte[] bytes() {
    return ByteBuffer.allocate(48)
        .putLong(input)
        .putLong(commit)
        .putLong(done)
        .putLong(size)
        .putLong(total)
        .putLong(clock)
        .array();
  }

  static Progress read(byte[] saved, long last) {
    if (saved == null) return null;
    if (saved.length != 48)
      throw new IllegalStateException("Incompatible job state. Install a fresh runtime");
    var b = ByteBuffer.wrap(saved);
    var p =
        new Progress(b.getLong(), b.getLong(), b.getLong(), b.getLong(), b.getLong(), b.getLong());
    if (p.commit != last
        || p.input > last
        || last - p.input > 100
        || p.done < 0
        || p.done > p.total
        || (p.partial() && (p.size <= 0 || p.done % p.size != 0)))
      throw new IllegalStateException("Invalid job position at " + last);
    return p;
  }
}
