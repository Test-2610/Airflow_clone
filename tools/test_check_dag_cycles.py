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

"""Regression tests for the standalone dependency checker."""

from __future__ import annotations

import io
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory

from check_dag_cycles import find_cycle, main


class TestDependencies(unittest.TestCase):
    def test_acyclic_fan_in(self):
        self.assertEqual(find_cycle('{"join":["a","b"],"a":["start"],"b":["start"],"start":[]}'), [])

    def test_disconnected_cycle(self):
        cycle = find_cycle('{"start":[],"a":["c"],"b":["a"],"c":["b"]}')
        self.assertEqual(len(cycle), 4)
        self.assertEqual(cycle[0], cycle[-1])
        self.assertEqual(set(zip(cycle, cycle[1:])), {("a", "b"), ("b", "c"), ("c", "a")})

    def test_self_reference(self):
        self.assertEqual(find_cycle('{"a":["a"]}'), ["a", "a"])

    def test_invalid_input(self):
        for source in ('{', '[]', '{" ":[]}', '{"a":"b"}', '{"a":[1]}', '{"a":["b"]}', '{"a":[],"a":[]}'):
            with self.subTest(source=source), self.assertRaises(ValueError):
                find_cycle(source)

    def test_cli(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "tasks.json"
            for source, status, message in (
                (None, 2, "tasks.json"),
                ("{}", 0, "No cycles detected"),
                ('{"a":["a"]}', 1, "a -> a"),
                ('{"a":["b"]}', 2, "unknown upstream task"),
            ):
                if source is not None:
                    path.write_text(source, encoding="utf-8")
                out, err = io.StringIO(), io.StringIO()
                with redirect_stdout(out), redirect_stderr(err):
                    self.assertEqual(main([str(path)]), status)
                self.assertIn(message, err.getvalue() if status == 2 else out.getvalue())


if __name__ == "__main__":
    unittest.main()
