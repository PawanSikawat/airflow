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

package org.apache.airflow.sdk;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.airflow.sdk.provider.Operator;
import org.apache.airflow.sdk.provider.ProviderOperator;

/** Operators written the way a Java author writes them, for the tests of the operator interface. */
public final class OperatorFixtures {
  private OperatorFixtures() {}

  /** What the operators did, in order. */
  public static final List<String> EVENTS = Collections.synchronizedList(new ArrayList<>());

  /** What a {@link Scripted} operator does at each step: "ok", "throw", "error", "null" or "nonretry". */
  public static volatile String pre = "ok";

  public static volatile String execute = "ok";
  public static volatile String post = "ok";
  public static volatile int instances;
  public static final List<Object> CONTEXTS = Collections.synchronizedList(new ArrayList<>());
  public static final List<Object> CLIENTS = Collections.synchronizedList(new ArrayList<>());
  public static volatile Object seenResult;

  public static void reset() {
    EVENTS.clear();
    pre = "ok";
    execute = "ok";
    post = "ok";
    instances = 0;
    CONTEXTS.clear();
    CLIENTS.clear();
    seenResult = null;
  }

  /** The smallest operator: only {@code execute}, which compiles because the other three methods have bodies. */
  @ProviderOperator(module = "ops.minimal", name = "Minimal")
  public static class MinimalOperator implements Operator<String> {
    @Override
    public String execute(Context context, Client client) {
      return "done";
    }
  }

  /** An operator with an argument of each kind. */
  @ProviderOperator(module = "ops.echo", name = "Echo")
  public static class EchoOperator implements Operator<String> {
    @Airflow.Param(required = true, templated = true)
    public String text;

    @Airflow.Param public Duration wait;

    @Airflow.Param(name = "since_time")
    public Instant since;

    @Airflow.Param public OffsetDateTime until;

    @Airflow.Param(templated = true)
    public List<String> items;

    @Airflow.Param public Map<String, Object> labels = Map.of();
    @Airflow.Param public int count = 3;
    @Airflow.Param public String note = "initial";

    @Airflow.Param(templated = true)
    public Object anything;

    @Override
    public String execute(Context context, Client client) {
      return text;
    }
  }

  /** An operator that records and scripts each step. */
  @ProviderOperator(module = "ops.scripted", name = "Scripted")
  public static class Scripted implements Operator<String> {
    @Airflow.Param(templated = true)
    public String text = "unset";

    public Scripted() {
      instances++;
    }

    private static void act(String what, String step) throws Exception {
      EVENTS.add(step);
      switch (what) {
        case "throw":
          throw new IllegalStateException(step + " failed");
        case "error":
          throw new NoClassDefFoundError(step);
        case "nonretry":
          throw new org.apache.airflow.sdk.execution.NonRetryableForTest(step);
        default:
          break;
      }
    }

    @Override
    public void preExecute(Context context, Client client) throws Exception {
      CONTEXTS.add(context);
      CLIENTS.add(client);
      act(pre, "preExecute");
    }

    @Override
    public String execute(Context context, Client client) throws Exception {
      CONTEXTS.add(context);
      CLIENTS.add(client);
      act(execute, "execute");
      return execute.equals("null") ? null : "result";
    }

    @Override
    public void postExecute(Context context, Client client, String result) throws Exception {
      CONTEXTS.add(context);
      CLIENTS.add(client);
      seenResult = result;
      act(post, "postExecute");
    }
  }

  /** The same, with no hooks, so the runner has no step to take for them. */
  @ProviderOperator(module = "ops.plain", name = "Plain")
  public static class PlainOperator implements Operator<String> {
    @Override
    public String execute(Context context, Client client) {
      EVENTS.add("execute");
      return "plain";
    }
  }

  @ProviderOperator(module = "ops.nothing", name = "Nothing")
  public static class VoidOperator implements Operator<Void> {
    @Override
    public Void execute(Context context, Client client) {
      return null;
    }
  }

  @ProviderOperator(module = "ops.lists", name = "Listing")
  public static class ListOperator implements Operator<List<String>> {
    @Override
    public List<String> execute(Context context, Client client) {
      return List.of("a");
    }

    @Override
    public void postExecute(Context context, Client client, List<String> result) {
      seenResult = result;
    }
  }

  /** A base class that holds an argument, and a subclass that adds one. */
  public abstract static class Base {
    @Airflow.Param(required = true)
    public String baseArgument;
  }

  @ProviderOperator(module = "ops.derived", name = "Derived")
  public static class DerivedOperator extends Base implements Operator<String> {
    @Airflow.Param public String ownArgument = "own";

    @Override
    public String execute(Context context, Client client) {
      return baseArgument + ownArgument;
    }

    @Override
    public void onKill(Context context, Client client) {}
  }

  /** Inherits the override of {@code onKill} and of {@code preExecute}. */
  @ProviderOperator(module = "ops.inheriting", name = "Inheriting")
  public static class InheritingOperator extends DerivedOperator {}

  /** Each optional method has the wrong signature, so none overrides anything. */
  @ProviderOperator(module = "ops.mistyped", name = "Mistyped")
  public static class MistypedOperator implements Operator<String> {
    @Override
    public String execute(Context context, Client client) {
      return "m";
    }

    public void preExecute(Context context) {}

    public void postExecute(Context context, Client client, Integer result) {}

    public void onKill(Context context) {}
  }

  /** An operator with an argument that is a primitive and one that is a record. */
  public static class Point {
    public int x;
    public int y;
  }

  @ProviderOperator(module = "ops.shapes", name = "Shapes")
  public static class ShapesOperator implements Operator<Integer> {
    @Airflow.Param public long big;
    @Airflow.Param public boolean flag;
    @Airflow.Param public Point point;

    @Override
    public Integer execute(Context context, Client client) {
      return 1;
    }
  }

  @ProviderOperator(module = "ops.throws", name = "ConstructorThrows")
  public static class ConstructorThrows implements Operator<String> {
    public ConstructorThrows() {
      throw new IllegalStateException("constructor boom");
    }

    @Override
    public String execute(Context context, Client client) {
      return "x";
    }
  }

  /** An interface between Operator and the class, which overrides nothing, and one that overrides onKill. */
  public interface JavaMid extends Operator<String> {}

  public interface JavaMidKill extends Operator<String> {
    @Override
    default void onKill(Context context, Client client) {}
  }

  @ProviderOperator(module = "ops.mid", name = "JavaMidNothing")
  public static class JavaMidNothing implements JavaMid {
    @Override
    public String execute(Context context, Client client) {
      return "x";
    }
  }

  @ProviderOperator(module = "ops.mid", name = "JavaMidWithKill")
  public static class JavaMidWithKill implements JavaMidKill {
    @Override
    public String execute(Context context, Client client) {
      return "x";
    }
  }

  /** A generic base whose postExecute takes its own type variable, which erases to Object. */
  public abstract static class GenericBase<T> implements Operator<T> {
    @Override
    public void postExecute(Context context, Client client, T result) {
      seenResult = result;
    }
  }

  @ProviderOperator(module = "ops.generic", name = "FromGenericBase")
  public static class FromGenericBase extends GenericBase<String> {
    @Override
    public String execute(Context context, Client client) {
      return "generic";
    }
  }

  /** postExecute with a primitive parameter overrides nothing in Java: javac does not bridge it. */
  @ProviderOperator(module = "ops.primitive", name = "JavaIntPost")
  public static class JavaIntPost implements Operator<Integer> {
    @Override
    public Integer execute(Context context, Client client) {
      return 1;
    }

    public void postExecute(Context context, Client client, int result) {}
  }
}
