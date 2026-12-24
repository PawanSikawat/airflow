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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** The Java spelling of a hook, as the ADR's example writes it. */
class HookJavaTest {
  /** The ADR's {@code JdbcHook}: {@code getConn} declares a checked exception, which only {@code @Throws} allows. */
  static class JdbcHook extends Hook<String> {
    JdbcHook(Client client, String connId) {
      super(client, connId, Set.of("jdbc"));
    }

    @Override
    public String getConn() throws SQLException {
      Connection connection = getConnection();
      if (connection.login == null) {
        throw new SQLException("no login on " + connection.id);
      }
      return connection.host + ":" + connection.id;
    }

    Connection read() {
      return getConnection();
    }
  }

  @Test
  @DisplayName(
      "a Java class extends Hook with Set.of, a checked exception and the protected connection")
  void javaSubclass() throws Exception {
    JavaHookClient fixture = new JavaHookClient();
    JdbcHook hook = new JdbcHook(fixture.getClient(), "warehouse");

    assertEquals("db.example.com:warehouse", hook.getConn());
    assertEquals(hook.read(), hook.read());
    assertEquals(1, fixture.reads());
    assertEquals("warehouse", hook.getConnId());
    assertEquals(Set.of("jdbc"), hook.getConnTypes());
  }

  @Test
  @DisplayName("a checked exception from getConn reaches the caller as it was thrown")
  void checkedException() {
    JavaHookClient fixture = new JavaHookClient();
    JdbcHook hook =
        new JdbcHook(fixture.getClient(), "warehouse") {
          @Override
          public String getConn() throws SQLException {
            throw new SQLException("refused");
          }
        };

    assertEquals("refused", assertThrows(SQLException.class, hook::getConn).getMessage());
  }

  @Test
  @DisplayName("a null client or connection ID is refused with the name of the parameter")
  void nullArguments() {
    JavaHookClient fixture = new JavaHookClient();

    String client =
        assertThrows(NullPointerException.class, () -> new JdbcHook(null, "warehouse"))
            .getMessage();
    String connId =
        assertThrows(NullPointerException.class, () -> new JdbcHook(fixture.getClient(), null))
            .getMessage();

    assertTrue(client.contains("client"), client);
    assertTrue(connId.contains("connId"), connId);
  }

  @Test
  @DisplayName("a null set of connection types is refused with the name of the parameter")
  void nullTypes() {
    JavaHookClient fixture = new JavaHookClient();

    String message =
        assertThrows(
                NullPointerException.class,
                () ->
                    new Hook<String>(fixture.getClient(), "warehouse", null) {
                      @Override
                      public String getConn() {
                        return "";
                      }
                    })
            .getMessage();

    assertTrue(message.contains("connTypes"), message);
  }
}
