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

"""Check an exported task dependency map for cycles without loading Airflow."""

from __future__ import annotations

import argparse
import json
import sys
from graphlib import CycleError, TopologicalSorter
from pathlib import Path


def unique_keys(pairs):
    tasks = {}
    for task, dependencies in pairs:
        if task in tasks:
            raise ValueError(f"duplicate task ID {task!r}")
        tasks[task] = dependencies
    return tasks


def find_cycle(source: str) -> list[str]:
    """Return a closed path in upstream-to-downstream order, or an empty list."""
    tasks = json.loads(source, object_pairs_hook=unique_keys)
    if not isinstance(tasks, dict):
        raise ValueError("expected a JSON object mapping task IDs to upstream IDs")

    graph = TopologicalSorter()
    for task, upstream in tasks.items():
        if not task.strip():
            raise ValueError("task IDs cannot be blank")
        if not isinstance(upstream, list) or not all(isinstance(item, str) for item in upstream):
            raise ValueError(f"{task!r} requires an array of upstream task IDs")
        for parent in upstream:
            if parent not in tasks:
                raise ValueError(f"{task!r} references unknown upstream task {parent!r}")
        graph.add(task, *upstream)

    try:
        graph.prepare()
    except CycleError as error:
        return error.args[1]
    return []


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path, help="JSON file mapping each task to its upstream IDs")
    parser.add_argument("--quiet", action="store_true", help="Suppress stdout while preserving exit codes")
    args = parser.parse_args(argv)
    try:
        cycle = find_cycle(args.path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        print(f"{args.path}: {error}", file=sys.stderr)
        return 2
    if args.quiet:
        return 0
    if cycle:
        print("Cycle detected: " + " -> ".join(cycle))
        return 1
    print("No cycles detected")
    return 0


if __name__ == "__main__":
    sys.exit(main())
