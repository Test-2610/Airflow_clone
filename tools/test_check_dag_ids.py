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

import io
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory

from check_dag_ids import main


class TestDagIds(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def scan(self):
        output = io.StringIO()
        errors = io.StringIO()
        with redirect_stdout(output), redirect_stderr(errors):
            code = main([str(self.root)])
        return code, output.getvalue(), errors.getvalue()

    def test_nested_alias_and_decorator(self):
        (self.root / "sub").mkdir()
        (self.root / "sub/b.py").write_text(
            "from airflow.sdk import dag as workflow\n@workflow(dag_id='daily')\ndef run(): pass\n"
        )
        (self.root / "a.py").write_text(
            "from airflow import DAG as Flow\nraise RuntimeError()\nFlow('daily')\n"
        )
        self.assertEqual(self.scan(), (1, "Repeated DAG ID 'daily'\n  a.py:3\n  sub/b.py:2\n", ""))

    def test_skip_dynamic_and_unrelated_calls(self):
        (self.root / "dag.py").write_text(
            "from airflow.sdk import DAG\nDAG(dag_id='daily')\nDAG(name)\nother(dag_id='daily')\n"
        )
        self.assertEqual(self.scan(), (0, "", ""))

    def test_parse_failure_still_reports_duplicates(self):
        (self.root / "bad.py").write_text("if")
        (self.root / "good.py").write_text("from airflow.models import DAG\nDAG('x')\nDAG(dag_id='x')")
        code, output, errors = self.scan()
        self.assertEqual(code, 2)
        self.assertIn("bad.py", errors)
        self.assertIn("good.py:2\n  good.py:3", output)
