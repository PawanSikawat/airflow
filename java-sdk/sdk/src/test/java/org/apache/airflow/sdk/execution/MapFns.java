/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.airflow.sdk.execution;

import org.apache.airflow.sdk.MapFn;

/** The callables a Java author writes, which Kotlin cannot compile into serializable lambdas. */
public final class MapFns {
  private MapFns() {}

  public static MapFn<String, String> methodReference() {
    return String::strip;
  }

  public static MapFn<String, String> lambda() {
    return s -> s.trim();
  }

  public static MapFn<String, String> capturing(String prefix) {
    return s -> prefix + s;
  }

  /** A named class has no lambda behind it, so it is named by its class. */
  public static final class Upper implements MapFn<String, String> {
    @Override
    public String apply(String value) {
      return value.toUpperCase();
    }
  }
}
