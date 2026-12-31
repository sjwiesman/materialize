// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.lang.reflect.Field;

// Flink 2.4 exposes the heap state entries but keeps their registries and constructors private.
final class FlinkInternals {
  static Field field(Object object, String name) {
    for (Class<?> c = object.getClass(); c != null; c = c.getSuperclass()) {
      try {
        Field f = c.getDeclaredField(name);
        f.setAccessible(true);
        return f;
      } catch (NoSuchFieldException ignored) {
      }
    }
    throw new IllegalStateException("Missing Flink field " + object.getClass() + "." + name);
  }

  @SuppressWarnings("unchecked")
  static <T> T get(Object object, String name) {
    try {
      return (T) field(object, name).get(object);
    } catch (IllegalAccessException e) {
      throw new IllegalStateException(e);
    }
  }

  static <T> T create(Class<T> type, Object... args) throws ReflectiveOperationException {
    for (var ctor : type.getDeclaredConstructors()) {
      if (ctor.getParameterCount() != args.length) continue;
      boolean matches = true;
      for (int i = 0; i < args.length; i++)
        matches &= ctor.getParameterTypes()[i].isInstance(args[i]);
      if (matches) {
        ctor.setAccessible(true);
        return type.cast(ctor.newInstance(args));
      }
    }
    throw new NoSuchMethodException(type.getName());
  }
}
