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

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from audit import inspect_source, main


class TestImportCosts(unittest.TestCase):
    def calls(self, source):
        return [item.call for item in inspect_source(source.encode(), "sample.py")]

    def test_imports_and_aliases(self):
        source = """
from airflow.sdk import Variable as V
import requests as r
import urllib.request
from subprocess import run
from airflow.sdk import BaseHook
with DAG("example"):
    run(["echo", V.get("key")])
    r.get("https://example.org")
    urllib.request.urlopen("https://example.org")
    BaseHook.get_connection("default")
"""
        self.assertEqual(self.calls(source), [
            "subprocess.run", "airflow.sdk.Variable.get", "requests.get",
            "urllib.request.urlopen", "airflow.sdk.BaseHook.get_connection",
        ])

    def test_definition_time_only(self):
        source = """
import time
@decorate(time.sleep(1))
async def job(x=time.sleep(2)):
    time.sleep(3)
callback = lambda: time.sleep(4)
stream = (time.sleep(i) for i in range(10))
if __name__ == "__main__":
    time.sleep(5)
else:
    time.sleep(6)
"""
        hits = inspect_source(source.encode(), "example.py")
        self.assertEqual([hit.line for hit in hits], [3, 4, 11])

    def test_class_rebinding_is_local(self):
        source = """
import requests
class Job:
    requests = cache
    value = requests.get("key")
requests = requests.get("url")
requests.get("key")
"""
        self.assertEqual(self.calls(source), ["requests.get"])

    def test_no_execution(self):
        self.assertEqual(self.calls("raise RuntimeError('should never run')"), [])

    def test_json_and_partial_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "bad.py").write_text("if :")
            (root / "good.py").write_text("import time; time.sleep(1)")
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                self.assertEqual(main([tmp, "--json"]), 2)
            self.assertIn("bad.py", err.getvalue())
            self.assertEqual(json.loads(out.getvalue())[0]["call"], "time.sleep")

    def test_exit_codes(self):
        with tempfile.TemporaryDirectory() as tmp:
            file = Path(tmp) / "job.py"
            file.write_text("import time")
            self.assertEqual(main([tmp]), 0)
            file.write_text("import time; time.sleep(1)")
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(main([str(file)]), 1)

    def test_examples_with_injected_lookup(self):
        files = sorted(Path(__file__).with_name("fixtures").rglob("*.py"))
        self.assertEqual(len(files), 145)
        for file in files:
            with self.subTest(file=file):
                source = file.read_bytes()
                before = inspect_source(source, file.name)
                changed = source + b"\nfrom airflow.sdk import Variable as _audit_var\n_audit_var.get('key')\n"
                after = inspect_source(changed, file.name)
                self.assertEqual(after[:-1], before)
                self.assertEqual(after[-1].call, "airflow.sdk.Variable.get")
