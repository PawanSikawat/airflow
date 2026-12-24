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

package org.apache.airflow.sdk

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.math.BigInteger
import java.util.Optional

private fun refusal(url: String): String = assertThrows(IllegalArgumentException::class.java) { ObjectStoragePath.of(url) }.message!!

private fun refusal(block: () -> Unit): String = assertThrows(IllegalArgumentException::class.java, block).message!!

private fun table(text: String): List<List<String>> = text.trim().lines().map { line -> line.split(" | ").map { it.trim() } }

// Each row is `url | protocol | connection | container | key | name | text | parent | file system path`, the output of
// Python's ObjectStoragePath for the URL, run with universal-pathlib 0.3.11 and fsspec 2026.9.0. Python gives something
// else for these rows, and this SDK follows the rule in the class description:
//   http://h/a/ and https://h/a/: Python's path is the whole URL; this SDK's is h/a. The name and the parent are
//     Python's, see nameAndParentRows.
//   memory://b/a/ and memory://c@b/a/b/: Python's path has a slash before the container, this SDK's is container/key.
//   memory://c@b: Python's parent is memory://c@/ and its path is /b; the parent of a bucket's root is the root here.
//   //a: Python's parent is //, this SDK's is /.
//   file:////a: Python keeps the four slashes, this SDK writes file:///a.
private val parseRows =
  table(
    """
    s3://aws_default@bucket/key | s3 | aws_default | bucket | key | key | s3://aws_default@bucket/key | s3://aws_default@bucket/ | bucket/key
    s3://bucket | s3 |  | bucket |  |  | s3://bucket/ | s3://bucket/ | bucket/
    s3://bucket/ | s3 |  | bucket |  |  | s3://bucket/ | s3://bucket/ | bucket/
    s3://b/a/b/ | s3 |  | b | a/b | b | s3://b/a/b | s3://b/a | b/a/b
    s3://b/a/b// | s3 |  | b | a/b | b | s3://b/a/b | s3://b/a | b/a/b
    S3://B/K | s3 |  | B | K | K | s3://B/K | s3://B/ | B/K
    s3://@b/k | s3 |  | b | k | k | s3://b/k | s3://b/ | b/k
    s3://c@d@b/k | s3 | c@d | b | k | k | s3://c@d@b/k | s3://c@d@b/ | b/k
    s3://b/a//b | s3 |  | b | a//b | b | s3://b/a//b | s3://b/a | b/a//b
    s3://b//a//b | s3 |  | b | a//b | b | s3://b//a//b | s3://b//a | b//a//b
    s3://b/a b/ü | s3 |  | b | a b/ü | ü | s3://b/a b/ü | s3://b/a b | b/a b/ü
    s3://b/a%20b | s3 |  | b | a%20b | a%20b | s3://b/a%20b | s3://b/ | b/a%20b
    s3://b/a+b | s3 |  | b | a+b | a+b | s3://b/a+b | s3://b/ | b/a+b
    s3://b/a/../c | s3 |  | b | a/../c | c | s3://b/a/../c | s3://b/a/.. | b/a/../c
    s3a://c@b/k | s3a | c | b | k | k | s3a://c@b/k | s3a://c@b/ | b/k
    gs://c@b/a/b | gs | c | b | a/b | b | gs://c@b/a/b | gs://c@b/a | b/a/b
    abfs://c@acct/k | abfs | c | acct | k | k | abfs://c@acct/k | abfs://c@acct/ | acct/k
    file:///tmp/x | file |  |  | tmp/x | x | file:///tmp/x | file:///tmp | /tmp/x
    file:/// | file |  |  |  |  | file:/// | file:/// | /
    local:///tmp/x | local |  |  | tmp/x | x | local:///tmp/x | local:///tmp | /tmp/x
    /tmp/x |  |  |  | tmp/x | x | /tmp/x | /tmp | /tmp/x
    /tmp/x/ |  |  |  | tmp/x | x | /tmp/x | /tmp | /tmp/x
    / |  |  |  |  |  | / | / | /
    gs://b/a/b/ | gs |  | b | a/b/ | b | gs://b/a/b/ | gs://b/a | b/a/b
    gs://b/a/b// | gs |  | b | a/b// | b | gs://b/a/b// | gs://b/a | b/a/b
    gcs://b/a/ | gcs |  | b | a/ | a | gcs://b/a/ | gcs://b/ | b/a
    abfs://b/a/ | abfs |  | b | a/ | a | abfs://b/a/ | abfs://b/ | b/a
    abfss://b/a/ | abfss |  | b | a/ | a | abfss://b/a/ | abfss://b/ | b/a
    az://b/a/ | az |  | b | a/ | a | az://b/a/ | az://b/ | b/a
    http://h/a/ | http |  | h | a/ |  | http://h/a/ | http://h/a | h/a
    https://h/a/ | https |  | h | a/ |  | https://h/a/ | https://h/a | h/a
    memory://b/a/ | memory |  | b | a | a | memory://b/a | memory://b | b/a
    s3a://b/a/ | s3a |  | b | a | a | s3a://b/a | s3a://b/ | b/a
    s3://c@b/a/ | s3 | c | b | a | a | s3://c@b/a | s3://c@b/ | b/a
    gs://c@b/a/b/ | gs | c | b | a/b/ | b | gs://c@b/a/b | gs://c@b/a | b/a/b
    gs://c@b | gs | c | b |  |  | gs://c@b/ | gs://c@b/ | b/
    gs://c@b/ | gs | c | b |  |  | gs://c@b/ | gs://c@b/ | b/
    memory://c@b/a/b/ | memory | c | b | a/b | b | memory://c@/b/a/b | memory://c@/b/a | b/a/b
    memory://c@b | memory | c | b |  | b | memory://c@/b | memory://c@/b | b/
    file:///tmp/a#b | file |  |  | tmp/a#b | a#b | file:///tmp/a#b | file:///tmp | /tmp/a#b
    /tmp/a?b |  |  |  | tmp/a?b | a?b | /tmp/a?b | /tmp | /tmp/a?b
    /tmp/a#b |  |  |  | tmp/a#b | a#b | /tmp/a#b | /tmp | /tmp/a#b
    local:///tmp/a?b | local |  |  | tmp/a?b | a?b | local:///tmp/a?b | local:///tmp | /tmp/a?b
    /a/b/. |  |  |  | a/b | b | /a/b | /a | /a/b
    /a//b |  |  |  | a/b | b | /a/b | /a | /a/b
    /./a |  |  |  | a | a | /a | / | /a
    //a |  |  |  | a | a | //a | / | //a
    ///a |  |  |  | a | a | /a | / | /a
    //a//b |  |  |  | a/b | b | //a/b | //a | //a/b
    /.. |  |  |  | .. | .. | /.. | / | /..
    /a/.. |  |  |  | a/.. | .. | /a/.. | /a | /a/..
    file:////a | file |  |  | a | a | file:///a | file:/// | /a
    file:///a//b/ | file |  |  | a//b | b | file:///a//b | file:///a | /a//b
    """,
  )

// Each row is `base | parts | text`: the text of `base / part` for each part in turn, as Python gives it, with the parts
// separated by `;`. Python gives something else where a part starts with a slash and the base is a `file`, `local` or
// scheme-less path, which Python's `/` replaces and this SDK appends to. For `abfss` and `memory` a part that starts
// with a slash replaces the path, as in Python: abfss://b/dir / /x is abfss://b/x, and memory://b/dir / /x is memory://x.
// This SDK has no path with no bucket, so it refuses what leaves `memory` with none: `/` and `//`.
private val joinRows =
  table(
    """
    s3://b/dir |  | s3://b/dir
    s3://b/dir | a | s3://b/dir/a
    s3://b/dir | a/b | s3://b/dir/a/b
    s3://b/dir | /x | s3://b/dir//x
    s3://b/dir | .. | s3://b/dir/..
    s3://b/dir | ../x | s3://b/dir/../x
    s3://b/dir | a/ | s3://b/dir/a
    s3://b/dir | a; | s3://b/dir/a
    s3://b/dir | ;a | s3://b/dir/a
    s3://b/dir | .;a | s3://b/dir/./a
    s3://b/dir | a;b | s3://b/dir/a/b
    s3://b/dir | //x | s3://b/dir///x
    s3://b/dir | x// | s3://b/dir/x
    s3://b/dir | a;/x | s3://b/dir/a//x
    s3://b/dir | ; | s3://b/dir
    s3://b/dir | a;;b | s3://b/dir/a/b
    s3://b/dir | . | s3://b/dir/.
    s3://b/dir | a/. | s3://b/dir/a/.
    s3://b |  | s3://b/
    s3://b | a | s3://b/a
    s3://b | a/b | s3://b/a/b
    s3://b | /x | s3://b//x
    abfss://b/dir | /x | abfss://b/x
    abfss://b/dir | //x | abfss://b//x
    abfss://b/dir | ///x | abfss://b///x
    abfss://b/dir | /x/y | abfss://b/x/y
    abfss://b/dir | /x/ | abfss://b/x/
    abfss://b/dir | / | abfss://b/
    abfss://b/dir | // | abfss://b//
    abfss://b/dir | a;/x | abfss://b/x
    abfss://b/dir | /x;a | abfss://b/x/a
    abfss://b/dir | /x//y | abfss://b/x//y
    abfss://b/dir | /x/./y | abfss://b/x/./y
    abfss://b/dir | /.. | abfss://b/..
    abfss://b | /x | abfss://b/x
    abfss://b | //x | abfss://b//x
    abfss://b | ///x | abfss://b///x
    abfss://b | /x/y | abfss://b/x/y
    abfss://b | /x/ | abfss://b/x/
    abfss://b | / | abfss://b/
    abfss://b | // | abfss://b//
    abfss://b | a;/x | abfss://b/x
    abfss://b | /x;a | abfss://b/x/a
    abfss://b | /x//y | abfss://b/x//y
    abfss://b | /x/./y | abfss://b/x/./y
    abfss://b | /.. | abfss://b/..
    abfss://c@b/dir | /x | abfss://c@b/x
    abfss://c@b/dir | //x | abfss://c@b//x
    abfss://c@b/dir | ///x | abfss://c@b///x
    abfss://c@b/dir | /x/y | abfss://c@b/x/y
    abfss://c@b/dir | /x/ | abfss://c@b/x
    abfss://c@b/dir | / | abfss://c@b/
    abfss://c@b/dir | // | abfss://c@b/
    abfss://c@b/dir | a;/x | abfss://c@b/x
    abfss://c@b/dir | /x;a | abfss://c@b/x/a
    abfss://c@b/dir | /x//y | abfss://c@b/x//y
    abfss://c@b/dir | /x/./y | abfss://c@b/x/./y
    abfss://c@b/dir | /.. | abfss://c@b/..
    memory://b/dir | /x | memory://x
    memory://b/dir | //x | memory://x
    memory://b/dir | ///x | memory://x
    memory://b/dir | /x/y | memory://x/y
    memory://b/dir | /x/ | memory://x
    memory://b/dir | a;/x | memory://x
    memory://b/dir | /x;a | memory://x/a
    memory://b/dir | /x//y | memory://x//y
    memory://b/dir | /x/./y | memory://x/./y
    memory://b/dir | /.. | memory://..
    memory://b | /x | memory://x
    memory://b | //x | memory://x
    memory://b | ///x | memory://x
    memory://b | /x/y | memory://x/y
    memory://b | /x/ | memory://x
    memory://b | a;/x | memory://x
    memory://b | /x;a | memory://x/a
    memory://b | /x//y | memory://x//y
    memory://b | /x/./y | memory://x/./y
    memory://b | /.. | memory://..
    memory://c@/b/dir | /x | memory://c@/x
    memory://c@/b/dir | //x | memory://c@/x
    memory://c@/b/dir | ///x | memory://c@/x
    memory://c@/b/dir | /x/y | memory://c@/x/y
    memory://c@/b/dir | /x/ | memory://c@/x
    memory://c@/b/dir | a;/x | memory://c@/x
    memory://c@/b/dir | /x;a | memory://c@/x/a
    memory://c@/b/dir | /x//y | memory://c@/x//y
    memory://c@/b/dir | /x/./y | memory://c@/x/./y
    memory://c@/b/dir | /.. | memory://c@/..
    s3://b | .. | s3://b/..
    s3://b | ../x | s3://b/../x
    s3://b | a/ | s3://b/a
    s3://b | a; | s3://b/a
    s3://b | ;a | s3://b/a
    s3://b | .;a | s3://b/./a
    s3://b | a;b | s3://b/a/b
    s3://b | //x | s3://b///x
    s3://b | x// | s3://b/x
    s3://b | a;/x | s3://b/a//x
    s3://b | ; | s3://b/
    s3://b | a;;b | s3://b/a/b
    s3://b | . | s3://b/.
    s3://b | a/. | s3://b/a/.
    gs://b/dir |  | gs://b/dir/
    gs://b/dir | a | gs://b/dir/a
    gs://b/dir | a/b | gs://b/dir/a/b
    gs://b/dir | /x | gs://b/dir//x
    gs://b/dir | .. | gs://b/dir/..
    gs://b/dir | ../x | gs://b/dir/../x
    gs://b/dir | a/ | gs://b/dir/a/
    gs://b/dir | a; | gs://b/dir/a/
    gs://b/dir | ;a | gs://b/dir/a
    gs://b/dir | .;a | gs://b/dir/./a
    gs://b/dir | a;b | gs://b/dir/a/b
    gs://b/dir | //x | gs://b/dir///x
    gs://b/dir | x// | gs://b/dir/x//
    gs://b/dir | a;/x | gs://b/dir/a//x
    gs://b/dir | ; | gs://b/dir/
    gs://b/dir | a;;b | gs://b/dir/a/b
    gs://b/dir | . | gs://b/dir/.
    gs://b/dir | a/. | gs://b/dir/a/.
    gs://b |  | gs://b/
    gs://b | a | gs://b/a
    gs://b | a/b | gs://b/a/b
    gs://b | /x | gs://b//x
    gs://b | .. | gs://b/..
    gs://b | ../x | gs://b/../x
    gs://b | a/ | gs://b/a/
    gs://b | a; | gs://b/a/
    gs://b | ;a | gs://b/a
    gs://b | .;a | gs://b/./a
    gs://b | a;b | gs://b/a/b
    gs://b | //x | gs://b///x
    gs://b | x// | gs://b/x//
    gs://b | a;/x | gs://b/a//x
    gs://b | ; | gs://b/
    gs://b | a;;b | gs://b/a/b
    gs://b | . | gs://b/.
    gs://b | a/. | gs://b/a/.
    gs://b/dir/ |  | gs://b/dir/
    gs://b/dir/ | a | gs://b/dir/a
    gs://b/dir/ | a/b | gs://b/dir/a/b
    gs://b/dir/ | /x | gs://b/dir//x
    gs://b/dir/ | .. | gs://b/dir/..
    gs://b/dir/ | ../x | gs://b/dir/../x
    gs://b/dir/ | a/ | gs://b/dir/a/
    gs://b/dir/ | a; | gs://b/dir/a/
    gs://b/dir/ | ;a | gs://b/dir/a
    gs://b/dir/ | .;a | gs://b/dir/./a
    gs://b/dir/ | a;b | gs://b/dir/a/b
    gs://b/dir/ | //x | gs://b/dir///x
    gs://b/dir/ | x// | gs://b/dir/x//
    gs://b/dir/ | a;/x | gs://b/dir/a//x
    gs://b/dir/ | ; | gs://b/dir/
    gs://b/dir/ | a;;b | gs://b/dir/a/b
    gs://b/dir/ | . | gs://b/dir/.
    gs://b/dir/ | a/. | gs://b/dir/a/.
    http://h/a |  | http://h/a/
    http://h/a | a | http://h/a/a
    http://h/a | a/b | http://h/a/a/b
    http://h/a | /x | http://h/a//x
    http://h/a | .. | http://h/a/..
    http://h/a | ../x | http://h/a/../x
    http://h/a | a/ | http://h/a/a/
    http://h/a | a; | http://h/a/a/
    http://h/a | ;a | http://h/a/a
    http://h/a | .;a | http://h/a/./a
    http://h/a | a;b | http://h/a/a/b
    http://h/a | //x | http://h/a///x
    http://h/a | x// | http://h/a/x//
    http://h/a | a;/x | http://h/a/a//x
    http://h/a | ; | http://h/a/
    http://h/a | a;;b | http://h/a/a/b
    http://h/a | . | http://h/a/.
    http://h/a | a/. | http://h/a/a/.
    https://h |  | https://h/
    https://h | a | https://h/a
    https://h | a/b | https://h/a/b
    https://h | /x | https://h//x
    https://h | .. | https://h/..
    https://h | ../x | https://h/../x
    https://h | a/ | https://h/a/
    https://h | a; | https://h/a/
    https://h | ;a | https://h/a
    https://h | .;a | https://h/./a
    https://h | a;b | https://h/a/b
    https://h | //x | https://h///x
    https://h | x// | https://h/x//
    https://h | a;/x | https://h/a//x
    https://h | ; | https://h/
    https://h | a;;b | https://h/a/b
    https://h | . | https://h/.
    https://h | a/. | https://h/a/.
    abfss://b/dir |  | abfss://b/dir/
    abfss://b/dir | a | abfss://b/dir/a
    abfss://b/dir | a/b | abfss://b/dir/a/b
    abfss://b/dir | .. | abfss://b/dir/..
    abfss://b/dir | ../x | abfss://b/dir/../x
    abfss://b/dir | a/ | abfss://b/dir/a/
    abfss://b/dir | a; | abfss://b/dir/a/
    abfss://b/dir | ;a | abfss://b/dir/a
    abfss://b/dir | .;a | abfss://b/dir/./a
    abfss://b/dir | a;b | abfss://b/dir/a/b
    abfss://b/dir | x// | abfss://b/dir/x//
    abfss://b/dir | ; | abfss://b/dir/
    abfss://b/dir | a;;b | abfss://b/dir/a/b
    abfss://b/dir | . | abfss://b/dir/.
    abfss://b/dir | a/. | abfss://b/dir/a/.
    az://b/dir |  | az://b/dir/
    az://b/dir | a | az://b/dir/a
    az://b/dir | a/b | az://b/dir/a/b
    az://b/dir | /x | az://b/dir//x
    az://b/dir | .. | az://b/dir/..
    az://b/dir | ../x | az://b/dir/../x
    az://b/dir | a/ | az://b/dir/a/
    az://b/dir | a; | az://b/dir/a/
    az://b/dir | ;a | az://b/dir/a
    az://b/dir | .;a | az://b/dir/./a
    az://b/dir | a;b | az://b/dir/a/b
    az://b/dir | //x | az://b/dir///x
    az://b/dir | x// | az://b/dir/x//
    az://b/dir | a;/x | az://b/dir/a//x
    az://b/dir | ; | az://b/dir/
    az://b/dir | a;;b | az://b/dir/a/b
    az://b/dir | . | az://b/dir/.
    az://b/dir | a/. | az://b/dir/a/.
    s3://c@b/dir |  | s3://c@b/dir
    s3://c@b/dir | a | s3://c@b/dir/a
    s3://c@b/dir | a/b | s3://c@b/dir/a/b
    s3://c@b/dir | /x | s3://c@b/dir//x
    s3://c@b/dir | .. | s3://c@b/dir/..
    s3://c@b/dir | ../x | s3://c@b/dir/../x
    s3://c@b/dir | a/ | s3://c@b/dir/a
    s3://c@b/dir | a; | s3://c@b/dir/a
    s3://c@b/dir | ;a | s3://c@b/dir/a
    s3://c@b/dir | .;a | s3://c@b/dir/./a
    s3://c@b/dir | a;b | s3://c@b/dir/a/b
    s3://c@b/dir | //x | s3://c@b/dir///x
    s3://c@b/dir | x// | s3://c@b/dir/x
    s3://c@b/dir | a;/x | s3://c@b/dir/a//x
    s3://c@b/dir | ; | s3://c@b/dir
    s3://c@b/dir | a;;b | s3://c@b/dir/a/b
    s3://c@b/dir | . | s3://c@b/dir/.
    s3://c@b/dir | a/. | s3://c@b/dir/a/.
    gs://c@b/dir |  | gs://c@b/dir
    gs://c@b/dir | a | gs://c@b/dir/a
    gs://c@b/dir | a/b | gs://c@b/dir/a/b
    gs://c@b/dir | /x | gs://c@b/dir//x
    gs://c@b/dir | .. | gs://c@b/dir/..
    gs://c@b/dir | ../x | gs://c@b/dir/../x
    gs://c@b/dir | a/ | gs://c@b/dir/a
    gs://c@b/dir | a; | gs://c@b/dir/a
    gs://c@b/dir | ;a | gs://c@b/dir/a
    gs://c@b/dir | .;a | gs://c@b/dir/./a
    gs://c@b/dir | a;b | gs://c@b/dir/a/b
    gs://c@b/dir | //x | gs://c@b/dir///x
    gs://c@b/dir | x// | gs://c@b/dir/x
    gs://c@b/dir | a;/x | gs://c@b/dir/a//x
    gs://c@b/dir | ; | gs://c@b/dir
    gs://c@b/dir | a;;b | gs://c@b/dir/a/b
    gs://c@b/dir | . | gs://c@b/dir/.
    gs://c@b/dir | a/. | gs://c@b/dir/a/.
    memory://b/dir |  | memory://b/dir
    memory://b/dir | a | memory://b/dir/a
    memory://b/dir | a/b | memory://b/dir/a/b
    memory://b/dir | .. | memory://b/dir/..
    memory://b/dir | ../x | memory://b/dir/../x
    memory://b/dir | a/ | memory://b/dir/a
    memory://b/dir | a; | memory://b/dir/a
    memory://b/dir | ;a | memory://b/dir/a
    memory://b/dir | .;a | memory://b/dir/./a
    memory://b/dir | a;b | memory://b/dir/a/b
    memory://b/dir | x// | memory://b/dir/x
    memory://b/dir | ; | memory://b/dir
    memory://b/dir | a;;b | memory://b/dir/a/b
    memory://b/dir | . | memory://b/dir/.
    memory://b/dir | a/. | memory://b/dir/a/.
    /tmp |  | /tmp
    /tmp | a | /tmp/a
    /tmp | a/b | /tmp/a/b
    /tmp | /x | /tmp/x
    /tmp | .. | /tmp/..
    /tmp | ../x | /tmp/../x
    /tmp | a/ | /tmp/a
    /tmp | a; | /tmp/a
    /tmp | ;a | /tmp/a
    /tmp | .;a | /tmp/a
    /tmp | a;b | /tmp/a/b
    /tmp | //x | /tmp/x
    /tmp | x// | /tmp/x
    /tmp | a;/x | /tmp/a/x
    /tmp | ; | /tmp
    /tmp | a;;b | /tmp/a/b
    /tmp | . | /tmp
    /tmp | a/. | /tmp/a
    /tmp/x |  | /tmp/x
    /tmp/x | a | /tmp/x/a
    /tmp/x | a/b | /tmp/x/a/b
    /tmp/x | /x | /tmp/x/x
    /tmp/x | .. | /tmp/x/..
    /tmp/x | ../x | /tmp/x/../x
    /tmp/x | a/ | /tmp/x/a
    /tmp/x | a; | /tmp/x/a
    /tmp/x | ;a | /tmp/x/a
    /tmp/x | .;a | /tmp/x/a
    /tmp/x | a;b | /tmp/x/a/b
    /tmp/x | //x | /tmp/x/x
    /tmp/x | x// | /tmp/x/x
    /tmp/x | a;/x | /tmp/x/a/x
    /tmp/x | ; | /tmp/x
    /tmp/x | a;;b | /tmp/x/a/b
    /tmp/x | . | /tmp/x
    /tmp/x | a/. | /tmp/x/a
    file:///tmp |  | file:///tmp
    file:///tmp | a | file:///tmp/a
    file:///tmp | a/b | file:///tmp/a/b
    file:///tmp | /x | file:///tmp//x
    file:///tmp | .. | file:///tmp/..
    file:///tmp | ../x | file:///tmp/../x
    file:///tmp | a/ | file:///tmp/a
    file:///tmp | a; | file:///tmp/a
    file:///tmp | ;a | file:///tmp/a
    file:///tmp | .;a | file:///tmp/./a
    file:///tmp | a;b | file:///tmp/a/b
    file:///tmp | //x | file:///tmp///x
    file:///tmp | x// | file:///tmp/x
    file:///tmp | a;/x | file:///tmp/a//x
    file:///tmp | ; | file:///tmp
    file:///tmp | a;;b | file:///tmp/a/b
    file:///tmp | . | file:///tmp/.
    file:///tmp | a/. | file:///tmp/a/.
    local:///tmp |  | local:///tmp
    local:///tmp | a | local:///tmp/a
    local:///tmp | a/b | local:///tmp/a/b
    local:///tmp | /x | local:///tmp//x
    local:///tmp | .. | local:///tmp/..
    local:///tmp | ../x | local:///tmp/../x
    local:///tmp | a/ | local:///tmp/a
    local:///tmp | a; | local:///tmp/a
    local:///tmp | ;a | local:///tmp/a
    local:///tmp | .;a | local:///tmp/./a
    local:///tmp | a;b | local:///tmp/a/b
    local:///tmp | //x | local:///tmp///x
    local:///tmp | x// | local:///tmp/x
    local:///tmp | a;/x | local:///tmp/a//x
    local:///tmp | ; | local:///tmp
    local:///tmp | a;;b | local:///tmp/a/b
    local:///tmp | . | local:///tmp/.
    local:///tmp | a/. | local:///tmp/a/.
    file:/// |  | file:///
    file:/// | a | file:///a
    file:/// | a/b | file:///a/b
    file:/// | /x | file:///x
    file:/// | .. | file:///..
    file:/// | ../x | file:///../x
    file:/// | a/ | file:///a
    file:/// | a; | file:///a
    file:/// | ;a | file:///a
    file:/// | .;a | file:///./a
    file:/// | a;b | file:///a/b
    file:/// | //x | file:///x
    file:/// | x// | file:///x
    file:/// | a;/x | file:///a//x
    file:/// | ; | file:///
    file:/// | a;;b | file:///a/b
    file:/// | . | file:///.
    file:/// | a/. | file:///a/.
    / |  | /
    / | a | /a
    / | a/b | /a/b
    / | /x | //x
    / | .. | /..
    / | ../x | /../x
    / | a/ | /a
    / | a; | /a
    / | ;a | /a
    / | .;a | /a
    / | a;b | /a/b
    / | //x | /x
    / | x// | /x
    / | a;/x | /a/x
    / | ; | /
    / | a;;b | /a/b
    / | . | /
    / | a/. | /a
    """,
  )

// Each row is `base | parts | text | container | key | name | parent`, the output of Python's `base / part` for a part
// that starts with a slash on `abfss` and `memory`. Python's parent of the root of a bucket in `memory` is `memory://`,
// which has no bucket and so is no path of this SDK: here the root is its own parent.
private val absolutePartRows =
  table(
    """
    abfss://b/dir | /x/y | abfss://b/x/y | b | x/y | y | abfss://b/x
    abfss://b/dir | //x/y | abfss://b//x/y | b | x/y | y | abfss://b//x
    abfss://b/dir | /x//y | abfss://b/x//y | b | x//y | y | abfss://b/x/
    abfss://b/dir | /x/ | abfss://b/x/ | b | x/ | x | abfss://b/
    abfss://b/dir | /x/./y | abfss://b/x/./y | b | x/./y | y | abfss://b/x/.
    abfss://b/dir | /x | abfss://b/x | b | x | x | abfss://b/
    abfss://b/dir | // | abfss://b// | b |  |  | abfss://b/
    abfss://b/dir | /x/y/.. | abfss://b/x/y/.. | b | x/y/.. | .. | abfss://b/x/y
    abfss://c@b/dir | /x/y | abfss://c@b/x/y | b | x/y | y | abfss://c@b/x
    abfss://c@b/dir | //x/y | abfss://c@b//x/y | b | x/y | y | abfss://c@b//x
    abfss://c@b/dir | /x//y | abfss://c@b/x//y | b | x//y | y | abfss://c@b/x
    abfss://c@b/dir | /x/ | abfss://c@b/x | b | x/ | x | abfss://c@b/
    abfss://c@b/dir | /x/./y | abfss://c@b/x/./y | b | x/./y | y | abfss://c@b/x/.
    abfss://c@b/dir | /x | abfss://c@b/x | b | x | x | abfss://c@b/
    abfss://c@b/dir | // | abfss://c@b/ | b |  |  | abfss://c@b/
    abfss://c@b/dir | /x/y/.. | abfss://c@b/x/y/.. | b | x/y/.. | .. | abfss://c@b/x/y
    memory://b/dir | /x/y | memory://x/y | x | y | y | memory://x
    memory://b/dir | //x/y | memory://x/y | x | y | y | memory://x
    memory://b/dir | /x//y | memory://x//y | x | y | y | memory://x
    memory://b/dir | /x/ | memory://x | x |  | x | memory://x
    memory://b/dir | /x/./y | memory://x/./y | x | ./y | y | memory://x/.
    memory://b/dir | /x | memory://x | x |  | x | memory://x
    memory://b/dir | /x/y/.. | memory://x/y/.. | x | y/.. | .. | memory://x/y
    memory://c@/b/dir | /x/y | memory://c@/x/y | x | y | y | memory://c@/x
    memory://c@/b/dir | //x/y | memory://c@/x/y | x | y | y | memory://c@/x
    memory://c@/b/dir | /x//y | memory://c@/x//y | x | y | y | memory://c@/x
    memory://c@/b/dir | /x/ | memory://c@/x | x |  | x | memory://c@/x
    memory://c@/b/dir | /x/./y | memory://c@/x/./y | x | ./y | y | memory://c@/x/.
    memory://c@/b/dir | /x | memory://c@/x | x |  | x | memory://c@/x
    memory://c@/b/dir | /x/y/.. | memory://c@/x/y/.. | x | y/.. | .. | memory://c@/x/y
    """,
  )

// Each row is `URL | name | parent`, as Python gives them for a key that ends in a slash on `http` and `https`, and for
// the root of a bucket in `memory`, where the name is the bucket. The parent of that root is itself here, as above.
private val nameAndParentRows =
  table(
    """
    http://h |  | http://h/
    http://h/ |  | http://h/
    http://h// |  | http://h/
    http://h/a | a | http://h/
    http://h/a/ |  | http://h/a
    http://h/a// |  | http://h/a/
    http://h/a/b/ |  | http://h/a/b
    http://h/a//b/ |  | http://h/a//b
    http://h/a/b// |  | http://h/a/b/
    https://h/a/b/ |  | https://h/a/b
    https://h/a// |  | https://h/a/
    https://h/a/b | b | https://h/a
    memory://b | b | memory://b
    memory://b/a | a | memory://b
    memory://b/a/b | b | memory://b/a
    memory://c@/b | b | memory://c@/b
    memory://c@/b/a | a | memory://c@/b
    gs://b |  | gs://b/
    gs://b/a/ | a | gs://b/
    gs://b/a// | a | gs://b/
    gs://b/a/b/ | b | gs://b/a
    s3://b/a/ | a | s3://b/
    abfss://b/a/b/ | b | abfss://b/a
    """,
  )

/** The text of Python's (universal-pathlib 0.3.11) slash on an http or https path, which keeps every slash. */
private val httpJoinRows =
  listOf(
    Triple("http://h", "", "http://h/"),
    Triple("http://h", "/", "http://h//"),
    Triple("http://h", "//", "http://h///"),
    Triple("http://h", "b", "http://h/b"),
    Triple("http://h", "/b", "http://h//b"),
    Triple("http://h", "//b", "http://h///b"),
    Triple("http://h", "b/", "http://h/b/"),
    Triple("http://h", "b//", "http://h/b//"),
    Triple("http://h", "b//c", "http://h/b//c"),
    Triple("http://h", "/b/", "http://h//b/"),
    Triple("http://h", ".", "http://h/."),
    Triple("http://h/", "", "http://h/"),
    Triple("http://h/", "/", "http://h//"),
    Triple("http://h/", "//", "http://h///"),
    Triple("http://h/", "b", "http://h/b"),
    Triple("http://h/", "/b", "http://h//b"),
    Triple("http://h/", "//b", "http://h///b"),
    Triple("http://h/", "b/", "http://h/b/"),
    Triple("http://h/", "b//", "http://h/b//"),
    Triple("http://h/", "b//c", "http://h/b//c"),
    Triple("http://h/", "/b/", "http://h//b/"),
    Triple("http://h/", ".", "http://h/."),
    Triple("http://h//", "", "http://h//"),
    Triple("http://h//", "/", "http://h///"),
    Triple("http://h//", "//", "http://h////"),
    Triple("http://h//", "b", "http://h//b"),
    Triple("http://h//", "/b", "http://h///b"),
    Triple("http://h//", "//b", "http://h////b"),
    Triple("http://h//", "b/", "http://h//b/"),
    Triple("http://h//", "b//", "http://h//b//"),
    Triple("http://h//", "b//c", "http://h//b//c"),
    Triple("http://h//", "/b/", "http://h///b/"),
    Triple("http://h//", ".", "http://h//."),
    Triple("http://h///", "", "http://h///"),
    Triple("http://h///", "/", "http://h////"),
    Triple("http://h///", "//", "http://h/////"),
    Triple("http://h///", "b", "http://h///b"),
    Triple("http://h///", "/b", "http://h////b"),
    Triple("http://h///", "//b", "http://h/////b"),
    Triple("http://h///", "b/", "http://h///b/"),
    Triple("http://h///", "b//", "http://h///b//"),
    Triple("http://h///", "b//c", "http://h///b//c"),
    Triple("http://h///", "/b/", "http://h////b/"),
    Triple("http://h///", ".", "http://h///."),
    Triple("http://h/a", "", "http://h/a/"),
    Triple("http://h/a", "/", "http://h/a//"),
    Triple("http://h/a", "//", "http://h/a///"),
    Triple("http://h/a", "b", "http://h/a/b"),
    Triple("http://h/a", "/b", "http://h/a//b"),
    Triple("http://h/a", "//b", "http://h/a///b"),
    Triple("http://h/a", "b/", "http://h/a/b/"),
    Triple("http://h/a", "b//", "http://h/a/b//"),
    Triple("http://h/a", "b//c", "http://h/a/b//c"),
    Triple("http://h/a", "/b/", "http://h/a//b/"),
    Triple("http://h/a", ".", "http://h/a/."),
    Triple("http://h/a/", "", "http://h/a/"),
    Triple("http://h/a/", "/", "http://h/a//"),
    Triple("http://h/a/", "//", "http://h/a///"),
    Triple("http://h/a/", "b", "http://h/a/b"),
    Triple("http://h/a/", "/b", "http://h/a//b"),
    Triple("http://h/a/", "//b", "http://h/a///b"),
    Triple("http://h/a/", "b/", "http://h/a/b/"),
    Triple("http://h/a/", "b//", "http://h/a/b//"),
    Triple("http://h/a/", "b//c", "http://h/a/b//c"),
    Triple("http://h/a/", "/b/", "http://h/a//b/"),
    Triple("http://h/a/", ".", "http://h/a/."),
    Triple("http://h/a//", "", "http://h/a//"),
    Triple("http://h/a//", "/", "http://h/a///"),
    Triple("http://h/a//", "//", "http://h/a////"),
    Triple("http://h/a//", "b", "http://h/a//b"),
    Triple("http://h/a//", "/b", "http://h/a///b"),
    Triple("http://h/a//", "//b", "http://h/a////b"),
    Triple("http://h/a//", "b/", "http://h/a//b/"),
    Triple("http://h/a//", "b//", "http://h/a//b//"),
    Triple("http://h/a//", "b//c", "http://h/a//b//c"),
    Triple("http://h/a//", "/b/", "http://h/a///b/"),
    Triple("http://h/a//", ".", "http://h/a//."),
    Triple("https://h/a/b//", "", "https://h/a/b//"),
    Triple("https://h/a/b//", "/", "https://h/a/b///"),
    Triple("https://h/a/b//", "//", "https://h/a/b////"),
    Triple("https://h/a/b//", "b", "https://h/a/b//b"),
    Triple("https://h/a/b//", "/b", "https://h/a/b///b"),
    Triple("https://h/a/b//", "//b", "https://h/a/b////b"),
    Triple("https://h/a/b//", "b/", "https://h/a/b//b/"),
    Triple("https://h/a/b//", "b//", "https://h/a/b//b//"),
    Triple("https://h/a/b//", "b//c", "https://h/a/b//b//c"),
    Triple("https://h/a/b//", "/b/", "https://h/a/b///b/"),
    Triple("https://h/a/b//", ".", "https://h/a/b//."),
  )

/** Python's (universal-pathlib 0.3.11) text for a memory path whose first part leaves no bucket and a later one gives it. */
private val memoryLaterBucketRows =
  listOf(
    Triple("memory://b/dir", listOf("/", "x"), "memory://x"),
    Triple("memory://b/dir", listOf("/", "x", "y"), "memory://x/y"),
    Triple("memory://b/dir", listOf("/", "x/y"), "memory://x/y"),
    Triple("memory://b/dir", listOf("/", "/x"), "memory://x"),
    Triple("memory://b/dir", listOf("/", "", "x"), "memory://x"),
    Triple("memory://b/dir", listOf("/", "//", "x"), "memory://x"),
    Triple("memory://b/dir", listOf("//", "x"), "memory://x"),
    Triple("memory://b/dir", listOf("//", "x/y", "z"), "memory://x/y/z"),
    Triple("memory://b/dir", listOf("/", "x//y"), "memory://x//y"),
    Triple("memory://b/dir", listOf("/", "/x/y", "z"), "memory://x/y/z"),
    Triple("memory://b/dir", listOf("/", "x/"), "memory://x"),
    Triple("memory://c@/b/dir", listOf("/", "x"), "memory://c@/x"),
    Triple("memory://c@/b/dir", listOf("/", "x", "y"), "memory://c@/x/y"),
    Triple("memory://c@/b/dir", listOf("/", "x/y"), "memory://c@/x/y"),
    Triple("memory://c@/b/dir", listOf("/", "/x"), "memory://c@/x"),
    Triple("memory://c@/b/dir", listOf("/", "", "x"), "memory://c@/x"),
    Triple("memory://c@/b/dir", listOf("/", "//", "x"), "memory://c@/x"),
    Triple("memory://c@/b/dir", listOf("//", "x"), "memory://c@/x"),
    Triple("memory://c@/b/dir", listOf("//", "x/y", "z"), "memory://c@/x/y/z"),
    Triple("memory://c@/b/dir", listOf("/", "x//y"), "memory://c@/x//y"),
    Triple("memory://c@/b/dir", listOf("/", "/x/y", "z"), "memory://c@/x/y/z"),
    Triple("memory://c@/b/dir", listOf("/", "x/"), "memory://c@/x"),
  )

class ObjectStoragePathTest {
  @Test
  @DisplayName("a URL reads into the accessors, the text, the parent and the file system path that Python gives")
  fun parse() {
    for (row in parseRows) {
      val path = ObjectStoragePath.of(row[0])
      val got =
        listOf(
          row[0],
          path.protocol(),
          path.connId().orElse(""),
          path.container(),
          path.key(),
          path.name(),
          path.toString(),
          path.parent().toString(),
          path.fsPath(),
        )
      assertEquals(row, got)
    }
  }

  @Test
  @DisplayName("resolve on http and https keeps every slash of the key and of the part, as Python does")
  fun resolveOnHttpKeepsRepeatedSlashes() {
    for ((base, part, want) in httpJoinRows) {
      assertEquals(want, ObjectStoragePath.of(base).resolve(part).toString(), "$base / $part")
    }
    assertEquals("http://h/a//b/c", ObjectStoragePath.of("http://h/a//").resolve("b", "c").toString())
    assertEquals("http://h/a//c", ObjectStoragePath.of("http://h/a//").resolve("", "c").toString())
    assertEquals("http://h//c", ObjectStoragePath.of("http://h").resolve("/", "c").toString())
    assertEquals("http://c@h/a//b", ObjectStoragePath.of("http://c@h/a//").resolve("b").toString())
  }

  @Test
  @DisplayName("resolve gives the text Python's slash gives, one part at a time")
  fun resolve() {
    for ((base, parts, want) in joinRows) {
      assertEquals(want, ObjectStoragePath.of(base).resolve(*parts.split(";").toTypedArray()).toString(), "$base / $parts")
    }
  }

  @Test
  @DisplayName("an empty part on a scheme that keeps the slash gives one slash, and with a connection the text drops it")
  fun resolveEmptyPartWithAConnection() {
    val path = ObjectStoragePath.of("gs://b/dir", "d", null).resolve("")

    assertEquals("gs://d@b/dir", path.toString())
    assertEquals("dir/", path.key())
    assertEquals("gs://d@b/dir/a", path.resolve("a").toString())
  }

  @Test
  @DisplayName("resolve with no part gives an equal path, and leaves the base alone")
  fun resolveLeavesTheBaseAlone() {
    val base = ObjectStoragePath.of("s3://b/dir")
    assertEquals(base, base.resolve())
    base.resolve("a")
    assertEquals("s3://b/dir", base.toString())
  }

  @Test
  @DisplayName("resolve and parent keep the connection and the storage options")
  fun resolveAndParentKeepTheConnectionAndOptions() {
    val base = ObjectStoragePath.of("s3://c@b/dir", null, mapOf("a" to 1))
    for (path in listOf(base.resolve("x"), base.resolve("x").parent())) {
      assertEquals(Optional.of("c"), path.connId())
      assertEquals("b", path.container())
      assertEquals(mapOf("a" to 1), path.storageOptions())
    }
  }

  @Test
  @DisplayName("resolve refuses a null part, a tab, a carriage return, a line feed and a lone surrogate, which a path cannot hold")
  fun resolveRefuses() {
    val base = ObjectStoragePath.of("s3://b/dir")

    assertEquals("ObjectStoragePath.resolve: part 2 is null", refusal { base.resolve("a", null) })
    val control =
      "ObjectStoragePath.resolve: %s has a tab, a carriage return or a line feed, which Python drops without a word; remove it"
    assertEquals(control.format("\"a\\tb\""), refusal { base.resolve("a\tb") })
    assertEquals(control.format("\"a\\rb\""), refusal { base.resolve("a\rb") })
    assertEquals(control.format("\"a\\nb\""), refusal { base.resolve("a\nb") })
    assertEquals(
      "ObjectStoragePath.resolve: \"a\uD800\" holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`",
      refusal { base.resolve("a\uD800") },
    )
    // A pair is no lone surrogate.
    assertEquals("s3://b/dir/a\uD83D\uDE00", base.resolve("a\uD83D\uDE00").toString())
  }

  @Test
  @DisplayName("a part that starts with a slash replaces the path on abfss and memory, as in Python")
  fun resolveAbsolutePart() {
    for (row in absolutePartRows) {
      val path = ObjectStoragePath.of(row[0]).resolve(*row[1].split(";").toTypedArray())
      assertEquals(
        row.drop(2),
        listOf(path.toString(), path.container(), path.key(), path.name(), path.parent().toString()),
        row.take(2).toString(),
      )
    }
    // What follows the part that replaced the path is appended to the new path.
    assertEquals("x", ObjectStoragePath.of("memory://b/dir").resolve("/x/y", "z").container())
    assertEquals("memory://c@/x/y/z", ObjectStoragePath.of("memory://c@/b/dir").resolve("/x/y", "z").toString())
  }

  @Test
  @DisplayName("resolve refuses a part that would leave a path in memory with no bucket, which this SDK has no path for")
  fun resolveMemoryWithNoBucket() {
    val base = ObjectStoragePath.of("memory://b/dir")
    for (part in listOf("/", "//", "///")) {
      assertEquals(
        "ObjectStoragePath.resolve: \"$part\" leaves the path in memory with no bucket, which this SDK has no path for",
        refusal { base.resolve(part) },
        part,
      )
    }
  }

  @Test
  @DisplayName("a part that leaves no bucket in memory is allowed when a later part gives one, as in Python")
  fun resolveMemoryBucketFromALaterPart() {
    for ((base, parts, want) in memoryLaterBucketRows) {
      assertEquals(want, ObjectStoragePath.of(base).resolve(*parts.toTypedArray()).toString(), "$base / $parts")
    }
    val base = ObjectStoragePath.of("memory://b/dir")
    for (parts in listOf(listOf("/", "/"), listOf("/", ""), listOf("/", "", ""), listOf("//", "///"))) {
      assertEquals(
        "ObjectStoragePath.resolve: \"${parts.last { it.isNotEmpty() }}\" leaves the path in memory with no bucket, " +
          "which this SDK has no path for",
        refusal { base.resolve(*parts.toTypedArray()) },
        parts.toString(),
      )
    }
  }

  @Test
  @DisplayName("name and parent follow Python for a key that ends in a slash on http, and for the root of a bucket in memory")
  fun nameAndParent() {
    for ((url, name, parent) in nameAndParentRows) {
      val path = ObjectStoragePath.of(url)
      assertEquals(name, path.name(), url)
      assertEquals(parent, path.parent().toString(), url)
    }
  }

  @Test
  @DisplayName("resolve refuses a question mark or a number sign in a part on a store, because Python drops what follows it from the key")
  fun resolveRefusesQueryAndFragmentOnAStore() {
    val message = "ObjectStoragePath.resolve: %s has a \"?\" or \"#\"; an object key cannot hold them"
    for (url in listOf("s3://b/dir", "gs://b", "http://h/a", "memory://b", "abfss://c@b/d")) {
      val base = ObjectStoragePath.of(url)
      assertEquals(message.format("\"a?b\""), refusal { base.resolve("a?b") }, url)
      assertEquals(message.format("\"a#b\""), refusal { base.resolve("x", "a#b") }, url)
      assertEquals(message.format("\"/x?\""), refusal { base.resolve("/x?") }, url)
    }
    // In a file or a scheme-less path they are part of the name, as in Python.
    assertEquals("/tmp/a?b#c", ObjectStoragePath.of("/tmp").resolve("a?b#c").toString())
    assertEquals("file:///tmp/a?b", ObjectStoragePath.of("file:///tmp").resolve("a?b").toString())
  }

  @Test
  @DisplayName("a path that resolve returns reads back from its text as the same path")
  fun resolveReadsBackFromItsText() {
    val bases =
      listOf(
        "s3://b",
        "s3://c@b/dir",
        "s3://b//d/",
        "gs://b/dir/",
        "http://h/a/",
        "https://c@h",
        "abfss://b/dir",
        "abfss://c@b",
        "memory://b/dir",
        "memory://c@/b",
        "file:///tmp/d",
        "local:///tmp",
        "/tmp/a",
        "/",
        "//a",
      )
    val parts =
      listOf(
        "",
        ".",
        "..",
        "a",
        "a/b",
        "a/",
        "/",
        "//",
        "///",
        "/x",
        "//x",
        "/x/",
        "/x/y",
        "/x//y",
        "x//",
        "a b",
        "a%20b",
        "ü",
        "a?b",
        "a#b",
        "?",
        "#",
        "/?",
      )
    var resolved = 0
    for (base in bases) {
      for (length in 1..2) {
        for (combination in sequences(parts, length)) {
          val path =
            try {
              ObjectStoragePath.of(base).resolve(*combination.toTypedArray())
            } catch (e: IllegalArgumentException) {
              continue
            }
          resolved++
          val back = ObjectStoragePath.of(path.toString())
          val where = "$base / $combination = $path"
          assertEquals(path, back, where)
          assertEquals(path.container(), back.container(), where)
          // Python writes the text of a path with a connection without the slashes at the end of the key.
          val ends = if (path.connId().isPresent) "/" else ""
          assertEquals(path.key().trimEnd(*ends.toCharArray()), back.key().trimEnd(*ends.toCharArray()), where)
          assertEquals(path.name(), back.name(), where)
          assertEquals(path.parent(), back.parent(), where)
        }
      }
    }
    assertTrue(resolved > 1000, "$resolved paths")
  }

  private fun sequences(
    parts: List<String>,
    length: Int,
  ): List<List<String>> = if (length == 0) listOf(emptyList()) else sequences(parts, length - 1).flatMap { head -> parts.map { head + it } }

  @Test
  @DisplayName("parent of a path is the directory that holds it, and of a root it is the root")
  fun parent() {
    val rows =
      mapOf(
        "s3://b" to "s3://b/",
        "s3://b/" to "s3://b/",
        "s3://b/a" to "s3://b/",
        "s3://b/a/b/" to "s3://b/a",
        "gs://b/a/b/" to "gs://b/a",
        "/tmp/x" to "/tmp",
        "/tmp" to "/",
        "/" to "/",
      )
    for ((url, want) in rows) assertEquals(want, ObjectStoragePath.of(url).parent().toString(), url)
  }

  @Test
  @DisplayName("a URL that is not one is refused with the text that says what to write")
  fun refusals() {
    val notUrl = { url: String ->
      "ObjectStoragePath.of: \"$url\" is not an object storage URL; use scheme://[conn_id@]container/key or an absolute path"
    }
    val tabs = { shown: String ->
      "ObjectStoragePath.of: \"$shown\" has a tab, a carriage return or a line feed, which Python drops without a word; remove it"
    }
    val rows =
      listOf(
        "" to notUrl(""),
        "a/b" to notUrl("a/b"),
        "s3:b/k" to notUrl("s3:b/k"),
        "s3:/b/k" to notUrl("s3:/b/k"),
        "://b/k" to notUrl("://b/k"),
        "1s://b/k" to notUrl("1s://b/k"),
        "s3://b/a?x" to "ObjectStoragePath.of: \"s3://b/a?x\" has a \"?\" or \"#\"; an object key cannot hold them",
        "s3://b/a#f" to "ObjectStoragePath.of: \"s3://b/a#f\" has a \"?\" or \"#\"; an object key cannot hold them",
        "gs://b/a?x" to "ObjectStoragePath.of: \"gs://b/a?x\" has a \"?\" or \"#\"; an object key cannot hold them",
        "s3://b/a\tb" to tabs("s3://b/a\\tb"),
        "/tmp/a\rb" to tabs("/tmp/a\\rb"),
        "file:///tmp/a\nb" to tabs("file:///tmp/a\\nb"),
        "file://" to "ObjectStoragePath.of: \"file://\" has no path; write file:///path for a file on this machine",
        "local://" to "ObjectStoragePath.of: \"local://\" has no path; write local:///path for a file on this machine",
        "s3:///k" to "ObjectStoragePath.of: \"s3:///k\" has no container",
        "s3://" to "ObjectStoragePath.of: \"s3://\" has no container",
        "s3://c@/k" to "ObjectStoragePath.of: \"s3://c@/k\" has no container",
        "file://h/x" to "ObjectStoragePath.of: \"file://h/x\" names a host; write file:///path for a file on this machine",
        "local://h/x" to "ObjectStoragePath.of: \"local://h/x\" names a host; write local:///path for a file on this machine",
      )
    for ((url, want) in rows) assertEquals(want, refusal(url), url)
  }

  @Test
  @DisplayName("a lone surrogate in a URL, a connection ID or a storage option is refused, since it would be stored as a question mark")
  fun loneSurrogates() {
    val lone = "holds a lone surrogate, which has no UTF-8 encoding and would be stored as `?`"

    assertEquals("ObjectStoragePath.of: \"s3://b/a\uD800\" $lone", refusal("s3://b/a\uD800"))
    assertEquals("ObjectStoragePath.of: \"/tmp/\uDC00\" $lone", refusal("/tmp/\uDC00"))
    assertEquals(
      "ObjectStoragePath.of: the connection ID holds a lone surrogate, which has no UTF-8 encoding",
      refusal { ObjectStoragePath.of("s3://b/k", "c\uD800", null) },
    )
    assertEquals(
      "ObjectStoragePath.of: storage options must be JSON: storage options has a key that holds a lone surrogate, " +
        "which has no UTF-8 encoding and would be stored as `?`",
      refusal { ObjectStoragePath.of("s3://b/k", null, mapOf("k\uD800" to 1)) },
    )
    assertTrue(refusal { ObjectStoragePath.of("s3://b/k", null, mapOf("k" to "v\uDC00")) }.contains("lone surrogate"))
    // A pair is no lone surrogate.
    assertEquals("s3://b/\uD83D\uDE00", ObjectStoragePath.of("s3://b/\uD83D\uDE00").toString())
  }

  @Test
  @DisplayName("a null URL is refused with what it was for")
  fun nullUrl() {
    assertEquals("ObjectStoragePath.of: url cannot be null", refusal { ObjectStoragePath.of(null) })
  }

  @Test
  @DisplayName("a connection ID with a slash is refused")
  fun connIdWithASlash() {
    assertEquals(
      "ObjectStoragePath.of: the connection ID \"a/b\" has a \"/\"",
      refusal { ObjectStoragePath.of("s3://b/k", "a/b", null) },
    )
  }

  @Test
  @DisplayName("a connection ID gets the checks of the URL: no tab, carriage return or line feed, and no ? or # on a store")
  fun connIdChecks() {
    val control = "ObjectStoragePath.of: %s has a tab, a carriage return or a line feed, which Python drops without a word; remove it"
    assertEquals(control.format("\"a\\tb\""), refusal { ObjectStoragePath.of("s3://b/k", "a\tb", null) })
    assertEquals(control.format("\"a\\rb\""), refusal { ObjectStoragePath.of("/tmp/x", "a\rb", null) })
    assertEquals(control.format("\"a\\nb\""), refusal { ObjectStoragePath.of("file:///tmp/x", "a\nb", null) })
    val query = "ObjectStoragePath.of: the connection ID %s has a \"?\" or \"#\", which the URL of a store cannot hold"
    assertEquals(query.format("\"a?b\""), refusal { ObjectStoragePath.of("s3://b/k", "a?b", null) })
    assertEquals(query.format("\"a#b\""), refusal { ObjectStoragePath.of("memory://b/k", "a#b", null) })
    // The URL parser takes them in a file path, as in Python, where the text reads back as the same path.
    for (url in listOf("/tmp/x", "file:///tmp/x", "local:///tmp/x")) {
      val path = ObjectStoragePath.of(url, "a?b#c", null)
      assertEquals(Optional.of("a?b#c"), path.connId(), url)
    }
    // Whatever it takes reads back from its text, when the connection is not empty.
    for (connection in listOf("c", "a@b", "a b", "ü", "a:b", "a%20b", ".", "..", "a\\b")) {
      val path = ObjectStoragePath.of("s3://b/k", connection, null)
      assertEquals(Optional.of(connection), ObjectStoragePath.of(path.toString()).connId(), connection)
    }
  }

  @Test
  @DisplayName("the connection ID argument replaces the connection of the URL, an empty one is a connection of its own, and null keeps it")
  fun connIdArgument() {
    assertEquals("s3://d@b/k", ObjectStoragePath.of("s3://@b/k", "d", null).toString())
    assertEquals("s3://d@b/k", ObjectStoragePath.of("s3://c@b/k", "d", null).toString())
    assertEquals(Optional.of("c"), ObjectStoragePath.of("s3://c@b/k", null, null).connId())
    assertEquals(Optional.empty<String>(), ObjectStoragePath.of("s3://b/k").connId())
    // Python keeps conn_id="" as "", writes it so, and counts the path as another one than a path with no connection.
    val empty = ObjectStoragePath.of("s3://c@b/k", "", null)
    assertEquals(Optional.of(""), empty.connId())
    assertEquals("s3://b/k", empty.toString())
    assertEquals(Optional.of(""), ObjectStoragePath.of("/tmp/x", "", null).connId())
    assertNotEquals(ObjectStoragePath.of("s3://b/k"), ObjectStoragePath.of("s3://b/k", "", null))
    assertEquals(ObjectStoragePath.of("s3://b/k", "", null), ObjectStoragePath.of("s3://c@b/k", "", null))
    assertEquals(ObjectStoragePath.of("s3://b/k").hashCode(), ObjectStoragePath.of("s3://b/k", "", null).hashCode())
  }

  @Test
  @DisplayName("the storage options are copied as JSON, in key order, and kept as typed")
  fun storageOptions() {
    val nested = mapOf("b" to listOf(1, "x", null, true))
    val path = ObjectStoragePath.of("s3://b/k", null, mapOf("z" to 1L, "a" to nested, "f" to 1.5, "w" to 5.0, "big" to (1L shl 53) + 1))

    assertEquals(listOf("a", "big", "f", "w", "z"), path.storageOptions().keys.toList())
    assertEquals(
      mapOf("a" to nested, "big" to (1L shl 53) + 1, "f" to 1.5, "w" to 5.0, "z" to 1L),
      path.storageOptions(),
    )
    // A float stays a float, so the envelope writes 5.0, as Python does for 5.0.
    assertTrue(path.storageOptions()["w"] is Double)
    assertEquals(emptyMap<String, Any?>(), ObjectStoragePath.of("s3://b/k").storageOptions())
    assertEquals(emptyMap<String, Any?>(), ObjectStoragePath.of("s3://b/k", null, null).storageOptions())
    assertEquals(emptyMap<String, Any?>(), ObjectStoragePath.of("s3://b/k", null, emptyMap()).storageOptions())
  }

  @Test
  @DisplayName("options that are not JSON are refused, naming where")
  fun storageOptionsRefused() {
    val cyclic = HashMap<String, Any?>().also { it["self"] = it }
    val rows =
      mapOf<String, Pair<Map<String, Any?>, String>>(
        "NaN" to (mapOf("n" to Double.NaN) to "storage options[\"n\"] holds NaN, which JSON cannot hold"),
        "infinite" to (mapOf("n" to Float.POSITIVE_INFINITY) to "storage options[\"n\"] holds an infinite number, which JSON cannot hold"),
        "BigDecimal" to
          (
            mapOf("n" to BigDecimal("1.5")) to
              "storage options[\"n\"] holds a java.math.BigDecimal, which JSON cannot hold exactly; use an Int, a Long, a Double or a " +
              "BigInteger that fits a Long, or a String to keep the digits"
          ),
        "too big" to (mapOf("n" to BigInteger.TWO.pow(70)) to "storage options[\"n\"] holds a number MessagePack cannot hold"),
        "an object" to
          (
            mapOf("o" to Any()) to
              "storage options[\"o\"] holds java.lang.Object, which JSON cannot hold; use a String, a Number, a Boolean, null, a List " +
              "or a Map with String keys"
          ),
        "cyclic" to (cyclic to "storage options[\"self\"] refers back to itself, so it cannot be sent"),
      )
    for ((name, row) in rows) {
      assertEquals(
        "ObjectStoragePath.of: storage options must be JSON: ${row.second}",
        refusal {
          ObjectStoragePath.of("s3://b/k", null, row.first)
        },
        name,
      )
    }
  }

  @Test
  @DisplayName("the options conn_id and protocol are refused, since Python cannot read an envelope that has them")
  fun reservedOptions() {
    assertEquals(
      "ObjectStoragePath.of: the storage options have \"conn_id\"; pass the connection as connId",
      refusal { ObjectStoragePath.of("s3://b/k", null, mapOf("conn_id" to "x")) },
    )
    assertEquals(
      "ObjectStoragePath.of: the storage options have \"protocol\"; the protocol is the scheme of the URL",
      refusal { ObjectStoragePath.of("s3://b/k", null, mapOf("protocol" to "s3")) },
    )
    // Nested, they are options of the service.
    assertEquals(
      mapOf("a" to mapOf("conn_id" to "x")),
      ObjectStoragePath.of("s3://b/k", null, mapOf("a" to mapOf("conn_id" to "x"))).storageOptions(),
    )
  }

  @Test
  @DisplayName("a change to the options that were passed, or to those that were read, does not reach the path")
  fun storageOptionsAreCopied() {
    val inner = mutableMapOf<String, Any?>("b" to "x")
    val options = mutableMapOf<String, Any?>("a" to inner)
    val path = ObjectStoragePath.of("s3://b/k", null, options)

    inner["b"] = "changed"
    options["new"] = true
    assertEquals(mapOf("a" to mapOf("b" to "x")), path.storageOptions())
    @Suppress("UNCHECKED_CAST")
    assertThrows(UnsupportedOperationException::class.java) { (path.storageOptions() as MutableMap<String, Any?>)["new"] = true }
    @Suppress("UNCHECKED_CAST")
    assertThrows(UnsupportedOperationException::class.java) { ((path.storageOptions()["a"]) as MutableMap<String, Any?>)["b"] = "changed" }
  }

  @Test
  @DisplayName("two paths are equal when their protocol, connection and text are, and the storage options do not take part")
  fun equality() {
    val a = ObjectStoragePath.of("s3://c@b/k", null, mapOf("x" to 1))
    val b = ObjectStoragePath.of("s3://c@b/k")

    assertEquals(a, b)
    assertEquals(a.hashCode(), b.hashCode())
    assertEquals(ObjectStoragePath.of("s3://b/a/b/"), ObjectStoragePath.of("s3://b/a/b"))
    assertNotEquals(a, ObjectStoragePath.of("s3://d@b/k"))
    assertNotEquals(a, ObjectStoragePath.of("s3://b/k"))
    assertNotEquals(a, ObjectStoragePath.of("s3a://c@b/k"))
    assertNotEquals(ObjectStoragePath.of("gs://b/a/b/"), ObjectStoragePath.of("gs://b/a/b"))
    assertFalse(a.equals("s3://c@b/k"))
    assertFalse(a.equals(null))
  }
}
