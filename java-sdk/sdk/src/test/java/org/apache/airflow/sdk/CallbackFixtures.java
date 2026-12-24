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

/** Callbacks of every shape an author can pass, for the tests that read the name of a method reference. */
public final class CallbackFixtures {
  private CallbackFixtures() {}

  /** What a callback method ought to be: static, with a name of its own. */
  public static void escalate(CallbackContext context, Client client) {}

  public static void over(CallbackContext context, Client client) {}

  public static void over(CallbackContext context, Client client, String extra) {}

  public void instance(CallbackContext context, Client client) {}

  /** What {@link #record} was last called with, for a test that runs a deadline alert's function. */
  public static volatile CallbackContext recorded;

  /** A static method with a name of its own that keeps its context, which an alert's callback can name. */
  public static void record(CallbackContext context, Client client) {
    recorded = context;
  }

  /** A reference to {@link #escalate}, made in Java, as an author declares an alert's callback. */
  public static Callback staticReference() {
    return CallbackFixtures::escalate;
  }

  /** A reference to {@link #record}, made in Java. */
  public static Callback recording() {
    return CallbackFixtures::record;
  }

  public static Callback lambda() {
    return (context, client) -> {};
  }

  /** A lambda that captures a value. */
  public static Callback capturingLambda(String captured) {
    return (context, client) -> captured.length();
  }

  public static Callback anonymous() {
    return new Callback() {
      @Override
      public void call(CallbackContext context, Client client) {}
    };
  }

  /** A reference to {@link #instance} of a particular object. */
  public static Callback bound() {
    return new CallbackFixtures()::instance;
  }

  /** A reference to a method of the first argument's class, which has no object to name. */
  public static Callback unbound() {
    return CallbackContext::equals;
  }

  /** A method reference that is static, with a name that has a dollar sign. */
  public static void dollar$name(CallbackContext context, Client client) {}

  public static final class Alerts {
    private Alerts() {}

    public static void escalate(CallbackContext context, Client client) {}
  }

  /** A static method that a subclass inherits, which a reference through the subclass names by its declaring class. */
  public static class Base {
    public static void inherited(CallbackContext context, Client client) {}
  }

  public static final class Sub extends Base {}
}
