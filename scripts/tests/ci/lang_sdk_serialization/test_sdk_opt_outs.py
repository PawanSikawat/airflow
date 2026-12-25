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
Tie the features that each SDK's conformance check leaves out to the SDK's ``capabilities.yaml``.

``check_<sdk>.py`` passes ``--supports`` to compare.py, and a feature it takes out is not compared with
Airflow. Each branch of a Lang SDK carries the checks of the other SDKs too, so a wrong conflict
resolution at merge time can switch a feature off for an SDK that has built it, and CI stays green. This
test fails then: a feature that the capabilities mark as supported cannot be left out, and a feature that
the check compares must be one that the capabilities mark as supported.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
import yaml
from ci.lang_sdk_serialization.compare import FEATURES, REPO_ROOT, parse_features

CHECKS = {
    "go": REPO_ROOT / "scripts" / "ci" / "lang_sdk_serialization" / "check_go_sdk.py",
    "java": REPO_ROOT / "scripts" / "ci" / "lang_sdk_serialization" / "check_java_sdk.py",
}

# The capabilities that say an SDK has built what a feature of test_dags.yaml tests. A feature with
# several capabilities is built when all of them are. A capability with a ``dag-definition`` entry is
# read there, since the Dags of test_dags.yaml are Dag definitions.
CAPABILITIES_OF_FEATURE = {
    "branch": ["if-else-branching"],
    "switch": ["switch-case-branching"],
    "edge_labels": ["edge-labels"],
    "trigger_dag_run": ["trigger-dag-run"],
    "loops": ["task-loops"],
    "setup_teardown": ["setup-teardown"],
    "params": ["dag-params"],
    "retry_policy": ["retry-policy"],
    "sensors": ["sensors"],
    "provider_operators": ["provider-operators"],
    "assets": ["asset-definition", "asset-inlets-outlets"],
    "timetables": ["timetable"],
    "callbacks": ["dag-callbacks", "task-callbacks"],
}

# The features that no capability of capabilities.yaml names: a detail of how a Dag is written, which
# an SDK either takes or leaves out of its own check.
FEATURES_WITHOUT_A_CAPABILITY = frozenset(
    {"group_options", "literal_inputs", "derived_gate_names", "map_index_template", "asset_watchers"}
)


def supports_of(check: Path) -> frozenset[str]:
    """Return the features that ``check`` passes to compare.py, which is the one ``all,...`` string in it."""
    literals = [
        node.value
        for node in ast.walk(ast.parse(check.read_text()))
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and (node.value == "all" or node.value.startswith("all,"))
    ]
    assert len(literals) == 1, f"{check.name} has {len(literals)} --supports values: {literals}"
    return parse_features(literals[0])


def is_built(sdk: str, capability: str) -> bool:
    capabilities = yaml.safe_load((REPO_ROOT / f"{sdk}-sdk" / "capabilities.yaml").read_text())["capabilities"]
    entry = capabilities[capability]
    return bool(entry.get("dag-definition", entry)["supported"])


def test_every_feature_of_compare_has_a_capability_or_says_it_has_none():
    mapped = set(CAPABILITIES_OF_FEATURE) | FEATURES_WITHOUT_A_CAPABILITY

    assert FEATURES == mapped, (
        f"Map each new feature of compare.py to its capabilities in {Path(__file__).name}: "
        f"missing {sorted(FEATURES - mapped)}, unknown {sorted(mapped - FEATURES)}"
    )
    assert not set(CAPABILITIES_OF_FEATURE) & FEATURES_WITHOUT_A_CAPABILITY


@pytest.mark.parametrize("sdk", sorted(CHECKS))
def test_a_check_leaves_out_no_feature_that_its_sdk_has_built(sdk):
    supported = supports_of(CHECKS[sdk])

    left_out_but_built = {
        feature: capabilities
        for feature, capabilities in CAPABILITIES_OF_FEATURE.items()
        if feature not in supported and all(is_built(sdk, capability) for capability in capabilities)
    }

    assert not left_out_but_built, (
        f"{CHECKS[sdk].name} leaves out features that {sdk}-sdk/capabilities.yaml marks as supported, "
        f"so conformance never compares them: {left_out_but_built}"
    )


@pytest.mark.parametrize("sdk", sorted(CHECKS))
def test_a_check_compares_no_feature_that_its_sdk_has_not_built(sdk):
    supported = supports_of(CHECKS[sdk])

    compared_but_not_built = {
        feature: capabilities
        for feature, capabilities in CAPABILITIES_OF_FEATURE.items()
        if feature in supported and not all(is_built(sdk, capability) for capability in capabilities)
    }

    assert not compared_but_not_built, (
        f"{CHECKS[sdk].name} compares features that {sdk}-sdk/capabilities.yaml does not mark as "
        f"supported: {compared_but_not_built}"
    )
