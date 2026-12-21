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

"""Inspect potential DAG import costs without importing Airflow or DAG modules."""

from __future__ import annotations

import argparse
import ast
import json
import sys
from dataclasses import asdict, dataclass
from pathlib import Path

RULES = {
    "time.sleep": "blocking delay",
    "urllib.request.urlopen": "network request",
    "subprocess.run": "external process",
    "subprocess.check_output": "external process",
    "subprocess.Popen": "external process",
    "airflow.sdk.Variable.get": "variable lookup",
    "airflow.models.Variable.get": "variable lookup",
    "airflow.models.variable.Variable.get": "variable lookup",
    "airflow.sdk.Connection.get": "connection lookup",
    "airflow.sdk.BaseHook.get_connection": "connection lookup",
    "airflow.providers.common.compat.sdk.BaseHook.get_connection": "connection lookup",
    "airflow.hooks.base.BaseHook.get_connection": "connection lookup",
}
for client in ("requests", "httpx"):
    for method in ("get", "post", "put", "patch", "delete", "head", "request"):
        RULES[f"{client}.{method}"] = "network request"


@dataclass(frozen=True)
class Finding:
    path: str
    line: int
    call: str
    reason: str


class ImportVisitor(ast.NodeVisitor):
    def __init__(self, path: str):
        self.path = path
        self.names: dict[str, str] = {}
        self.findings: list[Finding] = []

    def visit_Import(self, node: ast.Import):
        for alias in node.names:
            root = alias.name.split(".")[0]
            self.names[alias.asname or root] = alias.name if alias.asname else root

    def visit_ImportFrom(self, node: ast.ImportFrom):
        if node.level or not node.module:
            return
        for alias in node.names:
            self.names[alias.asname or alias.name] = f"{node.module}.{alias.name}"

    def visit_Name(self, node: ast.Name):
        if isinstance(node.ctx, (ast.Store, ast.Del)):
            self.names.pop(node.id, None)

    def visit_Assign(self, node: ast.Assign):
        # The right side runs before any of the targets are rebound.
        self.visit(node.value)
        for target in node.targets:
            self.visit(target)

    def visit_Call(self, node: ast.Call):
        parts = []
        expr = node.func
        while isinstance(expr, ast.Attribute):
            parts.append(expr.attr)
            expr = expr.value
        if isinstance(expr, ast.Name) and expr.id in self.names:
            call = ".".join([self.names[expr.id], *reversed(parts)])
            if call in RULES:
                self.findings.append(Finding(self.path, node.lineno, call, RULES[call]))
        self.generic_visit(node)

    def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef):
        # Task bodies are deferred, but decorators and defaults execute immediately.
        for decorator in node.decorator_list:
            self.visit(decorator)
        self.visit(node.args)
        self.names.pop(node.name, None)

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_Lambda(self, node: ast.Lambda):
        self.visit(node.args)

    def visit_GeneratorExp(self, node: ast.GeneratorExp):
        self.visit(node.generators[0].iter)

    def visit_ClassDef(self, node: ast.ClassDef):
        outer = self.names
        self.names = outer.copy()
        self.generic_visit(node)
        self.names = outer
        self.names.pop(node.name, None)

    def visit_If(self, node: ast.If):
        test = node.test
        if (
            isinstance(test, ast.Compare)
            and isinstance(test.left, ast.Name)
            and test.left.id == "__name__"
            and len(test.ops) == 1
            and isinstance(test.ops[0], ast.Eq)
            and isinstance(test.comparators[0], ast.Constant)
            and test.comparators[0].value == "__main__"
        ):
            for statement in node.orelse:
                self.visit(statement)
            return
        self.generic_visit(node)


def inspect_source(source: bytes, path: str) -> list[Finding]:
    visitor = ImportVisitor(path)
    visitor.visit(ast.parse(source, filename=path))
    return sorted(visitor.findings, key=lambda item: item.line)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path, help="Python file or directory to scan recursively")
    parser.add_argument("--json", action="store_true", help="Emit machine-readable findings")
    args = parser.parse_args(argv)
    root = args.path
    if root.is_dir():
        files = sorted(p for p in root.rglob("*.py") if p.is_file())
    else:
        files = [root]
    if not files:
        parser.error("No Python files found")
    findings = []
    errors = False
    for path in files:
        try:
            findings.extend(inspect_source(path.read_bytes(), path.as_posix()))
        except (OSError, SyntaxError, ValueError) as exc:
            print(f"{path}: {exc}", file=sys.stderr)
            errors = True
    if args.json:
        print(json.dumps([asdict(item) for item in findings], indent=2))
    else:
        for item in findings:
            print(f"{item.path}:{item.line}: {item.call} ({item.reason})")
    return 2 if errors else int(bool(findings))


if __name__ == "__main__":
    sys.exit(main())
