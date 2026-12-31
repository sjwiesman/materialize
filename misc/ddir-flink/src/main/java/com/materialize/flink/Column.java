// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.io.Serializable;
import java.util.*;
import org.apache.flink.api.common.typeinfo.*;
import org.apache.flink.api.java.typeutils.RowTypeInfo;
import org.apache.flink.types.Row;

public record Column(String name, String type) implements Serializable {
  public Column {
    if (name.isBlank()) throw new IllegalArgumentException("Missing column name");
    info(type);
  }

  private static TypeInformation<?> info(String type) {
    return switch (type) {
      case "text" -> Types.STRING;
      case "boolean" -> Types.BOOLEAN;
      case "integer" -> Types.INT;
      case "bigint" -> Types.LONG;
      case "double precision" -> Types.DOUBLE;
      case "bytea" -> Types.PRIMITIVE_ARRAY(Types.BYTE);
      default -> throw new IllegalArgumentException("Unsupported SQL type " + type);
    };
  }

  static TypeInformation<Row> rowType(List<Column> columns) {
    if (columns.isEmpty()) throw new IllegalArgumentException("Missing columns");
    return new RowTypeInfo(
        columns.stream().map(c -> info(c.type)).toArray(TypeInformation[]::new),
        columns.stream().map(Column::name).toArray(String[]::new));
  }

  static List<List<String>> describe(List<Column> columns) {
    return columns.stream().map(c -> List.of(c.name, c.type)).toList();
  }
}
