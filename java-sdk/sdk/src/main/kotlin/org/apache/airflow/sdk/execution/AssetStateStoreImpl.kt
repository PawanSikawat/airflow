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

package org.apache.airflow.sdk.execution

import org.apache.airflow.sdk.AssetStateStore
import org.apache.airflow.sdk.internal.copyJson
import org.apache.airflow.sdk.internal.requireEncodable

/** The state of one asset, which every call sends to [requests] for the asset that [target] addresses. */
internal class AssetStateStoreImpl(
  private val target: RunAssets.StateTarget,
  private val requests: Client,
) : AssetStateStore {
  override fun get(key: String): Any? = requests.getAssetStateStore(target.name, target.uri, encodable("get", key))

  override fun set(
    key: String,
    value: Any?,
  ) {
    encodable("set", key)
    requireNotNull(value) { "AssetStateStore.set: value cannot be null, which Airflow reads as no value" }
    val copy =
      try {
        copyJson("value", value)
      } catch (e: IllegalArgumentException) {
        throw IllegalArgumentException("AssetStateStore.set: ${e.message}", e)
      }
    require(copy !is Map<*, *> || RESERVED_KEY !in copy) {
      "AssetStateStore.set: '$RESERVED_KEY' is reserved and cannot be a top-level key of the value"
    }
    requests.setAssetStateStore(target.name, target.uri, key, copy!!)
  }

  override fun delete(key: String) = requests.deleteAssetStateStore(target.name, target.uri, encodable("delete", key))

  override fun clear() = requests.clearAssetStateStore(target.name, target.uri)

  /** [key], which must be a string UTF-8 can encode: Python fails to send any other. */
  private fun encodable(
    method: String,
    key: String,
  ): String {
    requireEncodable("AssetStateStore.$method: key", key)
    return key
  }

  private companion object {
    /** The key Airflow wraps a reference to a value kept outside its database in, so a value cannot carry it. */
    const val RESERVED_KEY = "__airflow_state_ref__"
  }
}
