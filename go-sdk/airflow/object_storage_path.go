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
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"
)

// ObjectStoragePathRef is a path in an object store, such as s3://aws_default@bucket/key, or a file
// on the machine the task runs on. [ObjectStoragePath] builds one.
//
// A path is a value: no method changes it, and Join and Parent return new paths. Building a path
// reads nothing from the store and needs no connection.
//
// The text of a path reads back as the same path, so a path whose text would read back as another
// one is refused when it is built. The text does not carry a connection in two cases: a path with
// no scheme, such as /tmp/x, and an empty connection ID. Only the envelope of the path has it.
//
// The zero value is not a path. A method that returns a path panics on it, and a method that reads
// or writes returns an error.
type ObjectStoragePathRef struct {
	valid bool
	// protocol is the scheme of the URL in lower case, and "" for a local path written without one.
	protocol string
	// connID is the Airflow connection that gives access. It is "" for none, and for an empty ID.
	connID string
	// hasConnID is true for a path with a connection, an empty one included: Python keeps the
	// connection "" apart from none, and only the envelope of the path can show it.
	hasConnID bool
	// container is the bucket or the account. It is "" for a file path.
	container string
	// key is the text after the container and its slash. For a file it never starts or ends with a
	// slash, except that a path with no scheme that begins with exactly two slashes keeps a slash
	// at the start of the key. For a store it keeps the slashes at the start, as Python's text of
	// the path does, and the slashes at the end except for the schemes that Python drops them for.
	// [Key] strips the slashes at the start, as Python's key does.
	key string
	// options is never nil in a valid path.
	options map[string]any
}

// ObjectStoragePathOption changes the path that [ObjectStoragePath] builds.
type ObjectStoragePathOption func(*ObjectStoragePathRef)

// WithConnID sets the connection that gives access to the path. It replaces the connection in the
// URL. An empty connID is a connection of its own, as in Python, where it is not the same as none:
// the text of the path has no "@" for it, and only the envelope of the path says so.
//
// It panics if connID has a "/", a tab, a carriage return or a line feed, and, for a store, a "?"
// or a "#", because the URL of the path would not read back as the same path.
func WithConnID(connID string) ObjectStoragePathOption {
	return func(p *ObjectStoragePathRef) {
		if err := checkConnID(connID, p.protocol); err != nil {
			panic(err.Error())
		}
		p.connID, p.hasConnID = connID, true
	}
}

// checkConnID returns the error for a connection ID that the URL of a path with this protocol
// cannot hold, which both WithConnID and the envelope of a path are held to.
func checkConnID(connID, protocol string) error {
	switch {
	case strings.Contains(connID, "/"):
		return fmt.Errorf(
			"airflow.ObjectStoragePath: the connection ID %q has a \"/\"", connID)
	case strings.ContainsAny(connID, "\t\r\n"):
		return fmt.Errorf(controlCharacterError, connID)
	case !utf8.ValidString(connID):
		return fmt.Errorf(invalidUTF8Error, connID)
	case isStoreScheme(protocol) && strings.ContainsAny(connID, "?#"):
		return fmt.Errorf("airflow.ObjectStoragePath: the connection ID %q has a \"?\" or \"#\", "+
			"which the URL of a store cannot hold", connID)
	}
	return nil
}

// invalidUTF8Error is the error for a text that is not valid UTF-8, which the JSON of the path
// would write as another text, so that the path would read back as another one.
const invalidUTF8Error = "airflow.ObjectStoragePath: %q is not valid UTF-8; the text of a path is UTF-8"

// controlCharacterError is the error for a text with a tab, a carriage return or a line feed, which
// Python drops from a path without a word, so that the path would read back as another one.
const controlCharacterError = "airflow.ObjectStoragePath: %q has a tab, a carriage return or a line feed, " +
	"which Python drops without a word; remove it"

// WithStorageOptions sets the options of the storage service for the path. The options must be
// JSON, as for [Literal]: a number must fit in 64 bits, and a float must not be NaN or infinite.
// The path holds a copy, so a later change to storageOptions does not reach it. It panics, naming
// the option, for a key or a string that is not valid UTF-8, which JSON would write as other text.
//
// A backend that cannot use an option fails on it, naming it. The file backend takes none.
func WithStorageOptions(storageOptions map[string]any) ObjectStoragePathOption {
	return func(p *ObjectStoragePathRef) {
		if reserved := reservedOption(storageOptions); reserved != "" {
			panic(fmt.Sprintf("airflow.ObjectStoragePath: the storage options have %q; %s",
				reserved, reservedOptionHints[reserved]))
		}
		if option := invalidUTF8Option(storageOptions); option != "" {
			panic(
				fmt.Sprintf("airflow.ObjectStoragePath: the storage option %q is not valid UTF-8; "+
					"its JSON would write other text", option),
			)
		}
		copied, err := copyStorageOptions(storageOptions)
		if err != nil {
			panic(fmt.Sprintf("airflow.ObjectStoragePath: storage options must be JSON: %v", err))
		}
		p.options = copied
	}
}

// reservedOptionHints names the keys that Python's ObjectStoragePath takes as arguments of its own,
// so that a path with one of them in its options is one Python cannot build: it raises a
// TypeError for conn_id and an error for protocol. Each value says what to write instead.
var reservedOptionHints = map[string]string{
	"conn_id":  "pass the connection with WithConnID",
	"protocol": "the protocol is the scheme of the URL",
}

// reservedOption returns the first key of options that is in reservedOptionHints, or "".
func reservedOption(options map[string]any) string {
	for _, key := range []string{"conn_id", "protocol"} {
		if _, found := options[key]; found {
			return key
		}
	}
	return ""
}

// invalidUTF8Option returns the first key of options, in order, that is not valid UTF-8 or has, at
// any depth, a key or a string that is not, or "". encoding/json writes such text as U+FFFD, so the
// path would read back with other options than the author gave. A walk is needed because the copy
// has already replaced the text.
func invalidUTF8Option(options map[string]any) string {
	keys := make([]string, 0, len(options))
	for key := range options {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		if !utf8.ValidString(key) ||
			hasInvalidUTF8(reflect.ValueOf(options[key]), map[uintptr]bool{}) {
			return key
		}
	}
	return ""
}

// hasInvalidUTF8 reports whether v holds a string or a map key that is not valid UTF-8. It looks at
// what encoding/json writes, as findTaskRef does: exported struct fields only. seen holds the
// pointers, maps and slices already walked, so that a value that points at itself ends the walk.
func hasInvalidUTF8(v reflect.Value, seen map[uintptr]bool) bool {
	if !v.IsValid() {
		return false
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice:
		if v.IsNil() || seen[v.Pointer()] {
			return false
		}
		seen[v.Pointer()] = true
	}
	switch v.Kind() {
	case reflect.String:
		return !utf8.ValidString(v.String())
	case reflect.Pointer, reflect.Interface:
		return hasInvalidUTF8(v.Elem(), seen)
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			if hasInvalidUTF8(v.Index(i), seen) {
				return true
			}
		}
	case reflect.Map:
		for _, key := range v.MapKeys() {
			if hasInvalidUTF8(key, seen) || hasInvalidUTF8(v.MapIndex(key), seen) {
				return true
			}
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() && hasInvalidUTF8(v.Field(i), seen) {
				return true
			}
		}
	}
	return false
}

// copyStorageOptions copies options by way of JSON, as [Literal] copies its value.
func copyStorageOptions(options map[string]any) (map[string]any, error) {
	if len(options) == 0 {
		return map[string]any{}, nil
	}
	copied, err := copyLiteral(options)
	if err != nil {
		return nil, err
	}
	return copied.(map[string]any), nil
}

// ObjectStoragePath returns the path for url, which is scheme://[conn_id@]container/key, such as
// s3://aws_default@bucket/key, or an absolute file path such as /tmp/x. The part before the last
// "@" of the authority is the connection, and a path without one names no connection.
//
// It reads like Python's ObjectStoragePath: the scheme is lower-cased, the container is not, the
// key keeps empty segments and "." and ".." segments as written, "%" is not decoded, and on a store
// the slashes at the start of the key stay in the text of the path, while a file or local URL keeps
// none: file:////tmp/x is file:///tmp/x. The slashes at the end of the key
// are dropped for s3, s3a, memory, file and local and kept for the other schemes, as Python's
// installed version does, so s3://bucket/dir/ is s3://bucket/dir and gs://bucket/dir/ is not
// changed. The text of a path that has a connection is the exception, see
// [ObjectStoragePathRef.String]. An absolute path with no scheme reads as pathlib reads it: empty
// and "." segments are dropped.
//
// It panics, as [Dag] does, on a URL it cannot read: one that is empty or relative, one with no
// container, one that holds a tab, a carriage return or a line feed, which Python drops without a
// word, one that is not valid UTF-8, a URL of a store with a "?" or a "#", a file URL with no path,
// and a file URL that names a host. A bad URL is a mistake in the Dag, and the panic of a task
// fails that try. A file path may hold "?" and "#", which are part of its name.
func ObjectStoragePath(url string, opts ...ObjectStoragePathOption) *ObjectStoragePathRef {
	p, _, err := parseObjectStoragePath(url)
	if err != nil {
		panic(err.Error())
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// parseObjectStoragePath reads a URL, or an absolute path, into a path with no storage options.
// hasUserinfo says whether the authority of the URL had an "@", even an empty connection before
// it. It returns the error that [ObjectStoragePath] panics with.
func parseObjectStoragePath(raw string) (p *ObjectStoragePathRef, hasUserinfo bool, err error) {
	notURL := fmt.Errorf(
		"airflow.ObjectStoragePath: %q is not an object storage URL; "+
			"use scheme://[conn_id@]container/key or an absolute path", raw)
	if raw == "" {
		return nil, false, notURL
	}
	if strings.ContainsAny(raw, "\t\r\n") {
		return nil, false, fmt.Errorf(controlCharacterError, raw)
	}
	if !utf8.ValidString(raw) {
		return nil, false, fmt.Errorf(invalidUTF8Error, raw)
	}
	p = &ObjectStoragePathRef{valid: true, options: map[string]any{}}
	if strings.HasPrefix(raw, "/") {
		p.key = bareKey(raw[1:])
		return p, false, nil
	}
	scheme, rest, found := strings.Cut(raw, "://")
	if !found || !isScheme(scheme) {
		return nil, false, notURL
	}
	p.protocol = strings.ToLower(scheme)
	if isStoreScheme(p.protocol) && strings.ContainsAny(raw, "?#") {
		return nil, false, fmt.Errorf(
			"airflow.ObjectStoragePath: %q has a \"?\" or \"#\"; an object key cannot hold them",
			raw,
		)
	}
	authority, path, hasPath := strings.Cut(rest, "/")
	if at := strings.LastIndex(authority, "@"); at >= 0 {
		p.connID, authority = authority[:at], authority[at+1:]
		p.hasConnID = p.connID != ""
		hasUserinfo = true
	}
	p.container = authority
	if p.protocol == "memory" && p.container == "" {
		// Python's text of a path in memory with a connection is memory://c@/bucket/key, and it
		// reads memory:///bucket/key as the same path as memory://bucket/key.
		p.container, path, _ = strings.Cut(path, "/")
	}
	switch {
	case isFileScheme(p.protocol) && p.container != "":
		return nil, false, fmt.Errorf(
			"airflow.ObjectStoragePath: %q names a host; write %s:///path for a file on this machine",
			raw,
			p.protocol,
		)
	case isFileScheme(p.protocol) && !hasPath:
		return nil, false, fmt.Errorf(
			"airflow.ObjectStoragePath: %q has no path; write %s:///path for a file on this machine",
			raw,
			p.protocol,
		)
	case !isFileScheme(p.protocol) && p.container == "":
		return nil, false, fmt.Errorf("airflow.ObjectStoragePath: %q has no container", raw)
	}
	p.key = p.cleanKey(path)
	return p, hasUserinfo, nil
}

// keepsTrailingSlash reports whether Python keeps the slashes at the end of the key of a URL with
// this scheme. It drops them for s3, s3a and memory, and for a file path, and keeps them for gs,
// gcs, abfs, abfss, az, http and https.
func keepsTrailingSlash(protocol string) bool {
	switch protocol {
	case "", "file", "local", "s3", "s3a", "memory":
		return false
	}
	return true
}

// cleanKey returns key as the path stores it. A file key has no slash at either end. The key of a
// store keeps the slashes at its start, and those at its end when the scheme keeps them.
func (p *ObjectStoragePathRef) cleanKey(key string) string {
	switch {
	case p.protocol == "":
		return bareKey(key)
	case isFileScheme(p.protocol):
		return trimKey(key)
	case keepsTrailingSlash(p.protocol):
		return key
	}
	return strings.TrimRight(key, "/")
}

// isScheme reports whether s is a URL scheme: a letter, then letters, digits and "+", "-", ".".
func isScheme(s string) bool {
	for i, r := range s {
		letter := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
		if !letter && (i == 0 || !(r >= '0' && r <= '9' || r == '+' || r == '-' || r == '.')) {
			return false
		}
	}
	return s != ""
}

// isFileScheme reports whether protocol names files on the machine of the task. Such a URL has
// no container.
func isFileScheme(protocol string) bool { return protocol == "file" || protocol == "local" }

// isStoreScheme reports whether protocol is a URL of a store, whose key ends at a "?" or a "#". A
// path with no scheme and a file URL hold both in their names.
func isStoreScheme(protocol string) bool { return protocol != "" && !isFileScheme(protocol) }

// trimKey drops the slashes at both ends of a key, as the path of a file has it.
func trimKey(key string) string { return strings.Trim(key, "/") }

// bareKey returns the key of an absolute path that is written without a scheme, from the text after
// its first slash, as pathlib reads it: the empty segments and the "." segments are dropped, ".."
// stays, and a path that starts with exactly two slashes keeps them, which the key shows as a slash
// at its start.
func bareKey(key string) string {
	doubled := strings.HasPrefix(key, "/") && !strings.HasPrefix(key, "//")
	segments := slices.DeleteFunc(strings.Split(key, "/"), func(s string) bool {
		return s == "" || s == "."
	})
	key = strings.Join(segments, "/")
	if doubled && key != "" {
		return "/" + key
	}
	return key
}

const zeroObjectStoragePath = "airflow.ObjectStoragePath: the zero value is not a path; " +
	"build one with airflow.ObjectStoragePath(url)"

// mustBeValid panics for the zero value, which no constructor made.
func (p *ObjectStoragePathRef) mustBeValid() {
	if !p.valid {
		panic(zeroObjectStoragePath)
	}
}

// Protocol returns the scheme of the path in lower case, such as "s3". It is "" for an absolute
// path written without a scheme.
func (p *ObjectStoragePathRef) Protocol() string { return p.protocol }

// ConnID returns the Airflow connection that gives access to the path, or "" when there is none. An
// empty connection ID, which is a connection in Python, reads as "" too.
func (p *ObjectStoragePathRef) ConnID() string { return p.connID }

// Container returns the bucket, or the account for a service that has one. It is "" for a file
// path.
func (p *ObjectStoragePathRef) Container() string { return p.container }

// Key returns the path inside the container, without the slashes at its start, as Python's key
// does. It keeps the slashes at its end for a scheme that keeps them, such as gs. It is "" for the
// root of a container.
func (p *ObjectStoragePathRef) Key() string { return strings.TrimLeft(p.key, "/") }

// StorageOptions returns a copy of the options of the storage service. It is empty when there
// are none.
func (p *ObjectStoragePathRef) StorageOptions() map[string]any {
	copied, err := copyStorageOptions(p.options)
	if err != nil {
		// The options were copied through JSON when they were set, so they copy again.
		panic(fmt.Sprintf("airflow.ObjectStoragePath: internal error: %v", err))
	}
	return copied
}

// Name returns the last segment of the key, as Python's name does. It is "" for the root of a
// container, except in memory, where the root of a bucket is named for the bucket, and for a key
// that ends in a slash on http and https, whose last segment is empty.
func (p *ObjectStoragePathRef) Name() string {
	if p.protocol == "memory" && p.key == "" {
		return p.container
	}
	_, name := splitKey(p.protocol, p.key)
	return name
}

// Parent returns the path of the directory that holds the path. The parent of the root of a
// container is the root, where Python's parent of the root of a bucket in memory is memory://,
// which has no bucket and is no path of this SDK.
func (p *ObjectStoragePathRef) Parent() *ObjectStoragePathRef {
	p.mustBeValid()
	parent, _ := splitKey(p.protocol, p.key)
	return p.withKey(p.cleanKey(parent))
}

// Join returns the path that appends parts, as Python's "/" does: an empty part adds nothing,
// except that it ends the key of a gs, gcs, abfs, abfss, az, http or https path in one slash, which
// the path keeps as it does for such a URL (s3://b/dir joined with "" is s3://b/dir, and gs://b/dir
// is gs://b/dir/). A part may hold several segments, and ".." and "." are segments like any other,
// because an object key is not a file tree. Nothing is checked against the store. On a file path,
// ".." reaches the parent directory, and the author owns that.
//
// A part that starts with a slash adds an empty segment on a store, as in Python: s3://bucket
// joined with "/x" is s3://bucket//x. On abfss and memory it replaces the path instead, as in
// Python: abfss://b/dir joined with "/x" is abfss://b/x, and memory://b/dir is memory://x, where
// the first segment is the bucket. A part that would leave a path in memory with no bucket, such as
// "/", is refused unless a later part gives one: memory://b joined with "/" and "x" is memory://x.
// On http and https a part is appended to the key as it is, so every slash is kept: http://h/a//
// joined with "b" is http://h/a//b. On a file path a part that starts with a slash does not replace
// the path.
//
// It panics for a part with a tab, a carriage return or a line feed, which Python drops from a
// path, for one that is not valid UTF-8, and on a store for a part with a "?" or a "#", which
// Python reads as the end of the key. A path that Join returns reads back from its text, as
// [ObjectStoragePathRef] says.
func (p *ObjectStoragePathRef) Join(parts ...string) *ObjectStoragePathRef {
	p.mustBeValid()
	joined, err := p.join(parts)
	if err != nil {
		panic(err.Error())
	}
	return joined
}

// join is Join with the error that Join panics with.
func (p *ObjectStoragePathRef) join(parts []string) (*ObjectStoragePathRef, error) {
	const method = "airflow.ObjectStoragePathRef.Join: "
	for _, part := range parts {
		if strings.ContainsAny(part, "\t\r\n") {
			return nil, errors.New(method + strings.TrimPrefix(
				fmt.Sprintf(controlCharacterError, part), "airflow.ObjectStoragePath: "))
		}
		if !utf8.ValidString(part) {
			return nil, errors.New(method + strings.TrimPrefix(
				fmt.Sprintf(invalidUTF8Error, part), "airflow.ObjectStoragePath: "))
		}
		if isStoreScheme(p.protocol) && strings.ContainsAny(part, "?#") {
			return nil, fmt.Errorf(method+"%q has a \"?\" or \"#\"; "+
				"an object key cannot hold them", part)
		}
	}
	container, key := p.container, p.key
	// noBucket is the part that left a path in memory with no bucket, which a later part may give.
	noBucket, leftNone := "", false
	for _, part := range parts {
		absolute := strings.HasPrefix(part, "/")
		if p.protocol == "memory" && (absolute || leftNone) {
			// Python reads the part as the whole path: its first segment is the bucket.
			rest := part
			if absolute {
				rest = strings.TrimLeft(part, "/")
			}
			switch {
			case rest != "":
				leftNone = false
				container, key, _ = strings.Cut(rest, "/")
			case absolute:
				noBucket, leftNone = part, true
				container, key = "", ""
			default:
				container, key = "", ""
			}
			continue
		}
		key = p.appendPart(key, part)
	}
	if leftNone {
		return nil, fmt.Errorf(method+"%q leaves the path in memory with no bucket, "+
			"which this SDK has no path for", noBucket)
	}
	joined := p.withKey(p.cleanKey(key))
	joined.container = container
	return joined, nil
}

// appendPart returns key with part appended, as Python does for the scheme of p.
func (p *ObjectStoragePathRef) appendPart(key, part string) string {
	switch {
	case p.protocol == "abfss" && strings.HasPrefix(part, "/"):
		return part[1:]
	case p.protocol == "http" || p.protocol == "https":
		// Python appends to the key as it is: one slash is added only when the key has none at its
		// end.
		if key == "" || strings.HasSuffix(key, "/") {
			return key + part
		}
		return key + "/" + part
	case part == "" && keepsTrailingSlash(p.protocol):
		// Python ends the key of such a path in one slash, and the root has none.
		if trimmed := strings.TrimRight(key, "/"); trimmed != "" {
			return trimmed + "/"
		}
		return ""
	case part == "":
		return key
	case strings.TrimRight(key, "/") == "":
		// A key of slashes only is the root, as in Python.
		return part
	}
	return strings.TrimRight(key, "/") + "/" + part
}

// splitKey returns the directory part of key and its last segment. On http and https the slash at
// the end of a key ends an empty segment, as in Python. Elsewhere the slashes at the end of key
// belong to neither, and the directory keeps any slashes before the segment, as Python's parent
// does for a scheme that keeps slashes at the end.
func splitKey(protocol, key string) (dir, name string) {
	if protocol != "http" && protocol != "https" {
		key = strings.TrimRight(key, "/")
	}
	slash := strings.LastIndex(key, "/")
	if slash < 0 {
		return "", key
	}
	return key[:slash], key[slash+1:]
}

// withKey returns a path with the connection and the options of p and the given key.
func (p *ObjectStoragePathRef) withKey(key string) *ObjectStoragePathRef {
	copied := *p
	copied.key = key
	copied.options = maps.Clone(p.options)
	return &copied
}

// String returns the URL of the path: scheme://[conn_id@]container/key, with a "/" after the
// container when the key is empty, as Python writes it. An absolute path written without a
// scheme is returned as an absolute path.
//
// Python writes a path that has a connection from the path of its file system, so there the slashes
// at the end of the key are dropped for every scheme but http and https, and a path in memory has
// a slash before the container. Python's text of an http path with a connection, such as
// http://c@http://h/a, does not read back as the same path, so the SDK writes http://c@h/a.
func (p *ObjectStoragePathRef) String() string {
	switch {
	case !p.valid:
		return ""
	case p.protocol == "":
		return "/" + p.key
	}
	var b strings.Builder
	b.WriteString(p.protocol + "://")
	key := p.key
	if p.connID != "" {
		b.WriteString(p.connID + "@")
		if p.protocol != "http" && p.protocol != "https" {
			key = strings.TrimRight(key, "/")
		}
	}
	switch {
	case p.protocol == "memory":
		// Python writes the root of a bucket in memory with no slash after it.
		if p.connID != "" {
			b.WriteString("/")
		}
		b.WriteString(p.container)
		if key != "" {
			b.WriteString("/" + key)
		}
	default:
		b.WriteString(p.container + "/" + key)
	}
	return b.String()
}
