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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import org.apache.airflow.sdk.python.Python;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** The Java spellings of Asset, which the ADR's example compiles against. */
class AssetJavaTest {
  private static String message(Runnable call) {
    return assertThrows(IllegalArgumentException.class, call::run).getMessage();
  }

  @Test
  @DisplayName("a null item of a condition is refused with its position")
  void nullItem() {
    Asset a = new Asset("a");

    assertEquals("Asset.all: item 2 is null", message(() -> Asset.all(a, null)));
    assertEquals("Asset.any: item 1 is null", message(() -> Asset.any((AssetExpression) null)));
    assertEquals("and: argument 2 is null", message(() -> a.and(new Asset("b"), null)));
    assertEquals("or: argument 1 is null", message(() -> a.or((AssetExpression) null)));
  }

  /** A task that does nothing, to hang assets on. */
  public static class Noop implements Task {
    @Override
    public void execute(Context context, Client client) {}
  }

  @Test
  @DisplayName("a null inlet or outlet is refused with its position")
  void nullInletOrOutlet() {
    Asset a = new Asset("a");
    TaskRef<Object> task = new DagDef("d").task("t", Noop.class);

    assertEquals("Task 't': inlets argument 2 is null", message(() -> task.inlets(a, null)));
    assertEquals(
        "Task 't': outlets argument 1 is null", message(() -> task.outlets((AssetLike) null)));
  }

  @Test
  @DisplayName("a null argument is refused with what it was for, and a null extra is an empty one")
  void nullArguments() {
    assertEquals("Asset: name cannot be null", message(() -> new Asset(null)));
    assertEquals("Asset: uri cannot be null", message(() -> new Asset("a", null)));
    assertEquals("Asset: name cannot be null", message(() -> new Asset(null, "u")));
    assertEquals("Asset: uri cannot be null", message(() -> Asset.fromUri(null)));
    assertEquals("Asset: options cannot be null", message(() -> new Asset("a", "u", null)));
    assertEquals("AssetRef: set name or uri", message(() -> AssetRef.byName(null)));
    assertEquals("AssetRef: set name or uri", message(() -> AssetRef.byUri(null)));
    assertEquals("AssetAlias: name cannot be null", message(() -> new AssetAlias(null)));
    assertEquals("AssetAlias: group cannot be null", message(() -> new AssetAlias("a", null)));
    assertEquals(
        "AssetAccessControl: producerTeams cannot be null",
        message(() -> new Asset("a").withAccessControl(c -> c.producerTeams(null))));
    assertEquals(
        "AssetAccessControl: each entry of consumerTeams must be a non-empty string",
        message(
            () ->
                new Asset("a")
                    .withAccessControl(c -> c.consumerTeams(java.util.Arrays.asList("t", null)))));

    Asset plain = new Asset("a", "u", o -> o.extra(null).group(null));

    assertEquals(
        java.util.Collections.emptyMap(), ((Map<?, ?>) AssetKt.formOf(plain)).get("extra"));
    assertEquals("asset", ((Map<?, ?>) AssetKt.formOf(plain)).get("group"));
  }

  /** A class of the caller's own that claims to be an asset, which Airflow has no form for. */
  static class OwnAsset implements AssetLike {
    @Override
    public AssetExpression and(AssetExpression... others) {
      return this;
    }

    @Override
    public AssetExpression or(AssetExpression... others) {
      return this;
    }
  }

  @Test
  @DisplayName(
      "a class that implements AssetLike itself is refused with a message, not a match error")
  void foreignAssetLike() {
    String refused =
        "org.apache.airflow.sdk.AssetJavaTest$OwnAsset is not an asset expression this SDK can send;"
            + " use Asset, AssetRef, AssetAlias, Asset.all, Asset.any, and, or";

    assertEquals("Asset.all: " + refused, message(() -> Asset.all(new OwnAsset())));
    assertEquals("or: " + refused, message(() -> new Asset("a").or(new OwnAsset())));
    assertEquals(refused, message(() -> AssetKt.formOf(new OwnAsset())));
    assertEquals(refused, message(() -> AssetKt.labelOf(new OwnAsset())));
  }

  @Test
  @DisplayName(
      "a class that implements AssetLike itself is refused as an argument of a Python reference")
  void foreignAssetLikeInKwargs() {
    assertEquals(
        "org.apache.airflow.sdk.AssetJavaTest$OwnAsset is not an asset expression this SDK can send;"
            + " use Asset, AssetRef, AssetAlias, Asset.all, Asset.any, and, or",
        message(() -> Python.timetableRef("a.b", Map.of("x", new OwnAsset()))));
  }

  @Test
  @DisplayName("the example of the ADR compiles from a Java source")
  void adrExample() {
    Asset orders =
        new Asset(
            "orders", "s3://lake/orders", o -> o.group("sales").extra(Map.of("owner", "sales")));
    AssetExpression either =
        Asset.any(orders, Asset.all(AssetRef.byName("customers"), AssetRef.byUri("s3://lake/raw")))
            .or(new Asset("invoices"));

    assertEquals("any", ((Map<?, ?>) AssetKt.formOf(either)).get("__type").toString().substring(6));
  }
}
