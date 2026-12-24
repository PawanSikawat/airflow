#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
Rewrite ``go_native.json``, the Go SDK's output that the Airflow core tests load.

The core tests load each payload as it is, without the steps of the Dag processor that turn a schedule
string into a timetable and read assets and timetable arguments, so the file holds each Dag as the Dag
processor stores it. This script runs ``TestSerializeConformanceDags`` over the Dags of
``test_dags.yaml`` that the Go SDK supports, then:

* turns a schedule string into the timetable that Airflow builds from it, as a Python Dag stores it;
* leaves out a Dag whose timetable is built from arguments, or that has inlets, outlets, assets or
  deadline alerts, because Airflow reads those in steps that the core tests skip;
* keeps the entries that the file already has for a Dag that needs a feature the Go SDK does not have,
  such as ``retry_policy``, which the test cannot write.

Run from the repo root, after a change to the serializer or to ``test_dags.yaml``:

    uv run --project airflow-core python scripts/ci/lang_sdk_serialization/write_go_native.py

It writes the file in place, so ``git diff`` shows what changed, and a second run changes nothing.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import check_go_sdk  # noqa: E402
import compare  # noqa: E402

REPO_ROOT = compare.REPO_ROOT
GO_NATIVE = REPO_ROOT / "airflow-core/tests/unit/dag_processing/lang_sdk_fixtures/go_native.json"
# The features of test_dags.yaml that the Go SDK has not built, which check_go_sdk.py leaves out too.
UNSUPPORTED = tuple(token[1:] for token in check_go_sdk.SUPPORTS.split(",") if token.startswith("-"))


def has_assets(dag: dict[str, Any]) -> bool:
    for task in dag["tasks"]:
        # A mapped task keeps its inlets and outlets among the keywords it shares between instances.
        kwargs = task["__var"].get("partial_kwargs") or {}
        if any(task["__var"].get(key) or kwargs.get(key) for key in ("inlets", "outlets")):
            return True
    return False


def stored_timetable(timetable: Any) -> Any:
    """Return the form of *timetable* that the Dag processor stores, or None when it cannot be one."""
    from airflow.dag_processing.post_parse.builders.timetables import build_timetable
    from airflow.sdk import timezone
    from airflow.serialization.encoders import encode_timetable

    if isinstance(timetable, str):
        built = encode_timetable(
            build_timetable(
                timetable, dag_timezone=timezone.utc, mapper_at=lambda _: None, plugin_at=lambda _: None
            )
        )
        # Python writes the zero interval as 0.0, and the file keeps the 0 that Go writes.
        built["__var"] = {
            key: int(value) if isinstance(value, float) and value.is_integer() else value
            for key, value in built["__var"].items()
        }
        return built
    # A stored form, such as the NullTimetable of a Dag with no schedule, is written as it is stored.
    if isinstance(timetable, dict) and "__var" in timetable:
        return timetable
    return None


def main() -> int:
    text = compare.TEST_DAGS.read_text()
    supported = compare.FEATURES - set(UNSUPPORTED)
    filtered, ids = compare.filter_cases(text, supported)
    with tempfile.TemporaryDirectory() as directory:
        cases, output = Path(directory, "test_dags.yaml"), Path(directory, "go.json")
        cases.write_text(filtered)
        subprocess.run(
            ["go", "-C", "go-sdk", "test", "./airflow", "-count=1", "-run", "^TestSerializeConformanceDags$"]
            + ["-args", str(cases), str(output)],
            cwd=REPO_ROOT,
            check=True,
        )
        written = json.loads(output.read_text())
    if sorted(written) != sorted(ids):
        raise SystemExit("the test has to write exactly the Dags of the copy")

    existing = json.loads(GO_NATIVE.read_text())
    result: dict[str, Any] = {}
    for dag_id, payload in written.items():
        dag = payload["dag"]
        timetable = stored_timetable(dag.get("timetable"))
        if timetable is None or has_assets(dag) or dag.get("deadline"):
            continue
        dag["timetable"] = timetable
        result[dag_id] = payload
    # A Dag that needs a feature the Go SDK lacks keeps the entry the file has.
    _, all_ids = compare.filter_cases(text, compare.FEATURES)
    kept = set(all_ids) - set(ids)
    result.update({dag_id: payload for dag_id, payload in existing.items() if dag_id in kept})
    GO_NATIVE.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(f"wrote {len(result)} Dags to {GO_NATIVE.relative_to(REPO_ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
