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
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.types.Row;

public final class MzSource implements Source<Row, SourceSplit, Void> {
  final String name;
  final List<Column> columns;
  boolean deletes;
  int order = -1;
  int by;

  /** Route equal prefixes of this many columns to the same source subtask. */
  public MzSource by(int fields) {
    if (fields < 1 || fields > columns.size())
      throw new IllegalArgumentException("Invalid prefix length");
    by = fields;
    return this;
  }

  public MzSource(String name, Column... columns) {
    this.name = name;
    this.columns = List.of(columns);
  }

  public MzSource withDeletes() {
    deletes = true;
    return this;
  }

  public MzSource orderBy(String column) {
    for (int i = 0; i < columns.size(); i++)
      if (columns.get(i).name().equals(column)) {
        order = i;
        return this;
      }
    throw new IllegalArgumentException("No column " + column + " on " + name);
  }

  public DataStreamSource<Row> stream(StreamExecutionEnvironment env) {
    return env.fromSource(this, WatermarkStrategy.noWatermarks(), name, Column.rowType(columns));
  }

  public Boundedness getBoundedness() {
    return Boundedness.CONTINUOUS_UNBOUNDED;
  }

  private UnsupportedOperationException external() {
    return new UnsupportedOperationException("Use Runner to read " + name);
  }

  public SourceReader<Row, SourceSplit> createReader(SourceReaderContext context) {
    throw external();
  }

  public SplitEnumerator<SourceSplit, Void> createEnumerator(
      SplitEnumeratorContext<SourceSplit> c) {
    throw external();
  }

  public SplitEnumerator<SourceSplit, Void> restoreEnumerator(
      SplitEnumeratorContext<SourceSplit> c, Void v) {
    throw external();
  }

  public SimpleVersionedSerializer<SourceSplit> getSplitSerializer() {
    throw external();
  }

  public SimpleVersionedSerializer<Void> getEnumeratorCheckpointSerializer() {
    throw external();
  }
}
