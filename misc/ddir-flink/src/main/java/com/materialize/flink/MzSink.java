// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.util.List;
import org.apache.flink.api.connector.sink2.*;
import org.apache.flink.types.Row;

public final class MzSink implements Sink<Row> {
  final String name;
  final List<Column> columns;

  public MzSink(String name, Column... columns) {
    this.name = name;
    this.columns = List.of(columns);
    Column.rowType(this.columns);
  }

  public SinkWriter<Row> createWriter(WriterInitContext c) {
    throw new UnsupportedOperationException("Use Runner to write " + name);
  }
}
