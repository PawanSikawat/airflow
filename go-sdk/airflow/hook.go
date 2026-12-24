// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package airflow

import (
	"errors"
	"maps"
	"sync"

	"github.com/apache/airflow/go-sdk/sdk"
)

// Hook turns an Airflow connection into a client. A provider's hook embeds it, sets ConnID, and
// implements [ConnHook]:
//
//	type DBHook struct{ airflow.Hook }
//
//	func (h *DBHook) Conn(actx airflow.Context) (*sql.DB, error) {
//		conn, err := h.Connection(actx)
//		if err != nil {
//			return nil, err
//		}
//		return sql.Open("postgres", conn.GetURI().String())
//	}
//
// A Hook must not be copied after its first use, as it holds a lock. Its methods are safe for
// concurrent use.
type Hook struct {
	// ConnID names the connection, such as "kubernetes_default".
	ConnID string
	// ConnTypes lists the Python conn_type values the hook accepts. [Hook.Connection] does not read it.
	ConnTypes []string

	mu sync.Mutex
	// read is the connection that the last successful read returned, and readID the connection ID
	// it was read for. A failed read leaves both as they were.
	read   *sdk.Connection
	readID string
}

// ConnHook is what every hook implements.
type ConnHook[C any] interface {
	// Conn returns the library client of the hook's connection, as Python's get_conn() does.
	Conn(actx Context) (C, error)
}

// Connection reads the hook's connection with actx.Client().GetConnection. It reads once per
// hook, and later calls return the connection of the first read, as long as ConnID is the same.
// A failed read is not kept, so the next call reads again. The error is the client's own, so
// errors.Is(err, sdk.ConnectionNotFound) tells a missing connection from a failed request.
//
// The supervisor masks the password and the extra field of the connection, as one string, in the
// task log. A value that a hook derives from the extra field is not masked.
//
// The connection that Connection returns is a copy: changing its Login, Password or Extra does not
// change what the hook returns next.
//
// It returns an error when ConnID is empty.
func (h *Hook) Connection(actx Context) (sdk.Connection, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ConnID == "" {
		return sdk.Connection{}, errors.New(
			"airflow.Hook.Connection: ConnID is empty; set it when the hook is built",
		)
	}
	if h.read != nil && h.readID == h.ConnID {
		return copyConnection(*h.read), nil
	}
	conn, err := actx.Client().GetConnection(actx, h.ConnID)
	if err != nil {
		return sdk.Connection{}, err
	}
	kept := copyConnection(conn)
	h.read, h.readID = &kept, h.ConnID
	return copyConnection(conn), nil
}

// copyConnection returns a connection that shares nothing with conn: the pointers and the extra
// field are copied, down to the maps and slices an extra value holds.
func copyConnection(conn sdk.Connection) sdk.Connection {
	if conn.Login != nil {
		login := *conn.Login
		conn.Login = &login
	}
	if conn.Password != nil {
		password := *conn.Password
		conn.Password = &password
	}
	if conn.Extra != nil {
		conn.Extra = copyExtra(conn.Extra)
	}
	return conn
}

func copyExtra(extra map[string]any) map[string]any {
	copied := maps.Clone(extra)
	for key, value := range copied {
		copied[key] = copyExtraValue(value)
	}
	return copied
}

func copyExtraValue(value any) any {
	switch v := value.(type) {
	case map[string]any:
		return copyExtra(v)
	case []any:
		copied := make([]any, len(v))
		for i, item := range v {
			copied[i] = copyExtraValue(item)
		}
		return copied
	}
	return value
}
