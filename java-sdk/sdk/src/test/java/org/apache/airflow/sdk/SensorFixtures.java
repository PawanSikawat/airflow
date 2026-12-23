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
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.airflow.sdk.provider.BaseSensor;

/** Sensors written the way a Java author writes them, to show that the ADR's signatures work from Java. */
public final class SensorFixtures {
  private SensorFixtures() {}

  public static final AtomicInteger POKES = new AtomicInteger();

  /** Done at the third poke, with a value, and says in {@code settings()} how it waits. */
  public static class Waits extends BaseSensor<String> {
    @Override
    public PokeResult<String> poke(Context context, Client client) {
      return POKES.incrementAndGet() >= 3 ? PokeResult.done("ready") : PokeResult.notDone();
    }

    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults()
          .mode(SensorMode.POKE)
          .pokeInterval(Duration.ofMillis(5))
          .timeout(Duration.ofSeconds(30))
          .exponentialBackoff(false)
          .softFail(false);
    }
  }

  /** Done with no value, spelled as the ADR spells it. */
  public static class DoneWithNothing extends BaseSensor<Void> {
    @Override
    public PokeResult<Void> poke(Context context, Client client) {
      return PokeResult.done(null);
    }
  }

  /** A poke that returns {@code null}, which a Java author can write. */
  public static class ReturnsNull extends BaseSensor<String> {
    @Override
    public PokeResult<String> poke(Context context, Client client) {
      return null;
    }
  }
}
