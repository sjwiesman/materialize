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
import org.apache.flink.types.Row;

record Input(long time, String name, Row row, Object order, String key, long diff) {
  static final Comparator<Input> ORDER =
      Comparator.comparingLong(Input::time)
          .thenComparing(Input::name)
          .thenComparing(Input::order, Comparator.nullsFirst(Input::compareOrder))
          .thenComparing(Input::key);

  static Input decode(Plan plan, long time, String name, String key, long diff) {
    var source = plan.sources.get(plan.inputs.get(name));
    Row row = new Ddir(key).row(source.columns);
    Object order = source.order < 0 ? null : row.getField(source.order);
    return new Input(time, name, row, order, key, diff);
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static int compareOrder(Object x, Object y) {
    if (x instanceof byte[] a && y instanceof byte[] b) return Arrays.compareUnsigned(a, b);
    return ((Comparable) x).compareTo(y);
  }
}
