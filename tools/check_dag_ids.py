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

"""Report repeated literal DAG IDs without importing user code."""

from __future__ import annotations

import argparse
import ast
import sys
import tokenize
from collections import defaultdict
from pathlib import Path


def declarations(tree: ast.Module):
    constructors = set()
    decorators = set()
    for stmt in tree.body:
        if isinstance(stmt, ast.ImportFrom) and not stmt.level and stmt.module in {
            "airflow", "airflow.sdk", "airflow.models", "airflow.models.dag", "airflow.decorators"
        }:
            for alias in stmt.names:
                if alias.name == "DAG":
                    constructors.add(alias.asname or alias.name)
                elif alias.name == "dag":
                    decorators.add(alias.asname or alias.name)

    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in constructors:
            call = node
            value = call.args[0] if call.args else None
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            call = next(
                (
                    dec for dec in node.decorator_list
                    if isinstance(dec, ast.Call) and isinstance(dec.func, ast.Name) and dec.func.id in decorators
                ),
                None,
            )
            if call is None:
                continue
            value = None
        else:
            continue
        value = next((kw.value for kw in call.keywords if kw.arg == "dag_id"), value)
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            yield value.value, call.lineno


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    root = parser.parse_args(argv).directory
    if not root.is_dir():
        parser.error(f"Expected a directory: {root}")

    locations = defaultdict(list)
    failed = False
    for path in sorted(root.rglob("*.py")):
        name = path.relative_to(root).as_posix()
        try:
            with tokenize.open(path) as source:
                tree = ast.parse(source.read(), filename=name)
        except (OSError, SyntaxError, UnicodeError) as error:
            print(f"{name}: {error}", file=sys.stderr)
            failed = True
            continue
        for dag_id, line in declarations(tree):
            locations[dag_id].append((name, line))

    duplicates = False
    for dag_id, sites in sorted(locations.items()):
        if len(sites) > 1:
            duplicates = True
            print(f"Repeated DAG ID {dag_id!r}")
            for name, line in sorted(sites):
                print(f"  {name}:{line}")
    return 2 if failed else int(duplicates)


if __name__ == "__main__":
    sys.exit(main())
