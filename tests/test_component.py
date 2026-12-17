import csv
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from freezegun import freeze_time

from component import Component


class TestComponent(unittest.TestCase):
    @freeze_time("2010-10-10")
    @mock.patch.dict(os.environ, {"KBC_DATADIR": "./non-existing-dir"})
    def test_run_no_cfg_fails(self):
        with self.assertRaises(ValueError):
            comp = Component()
            comp.run()

    def test_export_view_uses_session_state(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dir = Path(tmpdir)
            (data_dir / "in" / "tables").mkdir(parents=True)
            (data_dir / "in" / "files").mkdir(parents=True)
            (data_dir / "out" / "tables").mkdir(parents=True)
            (data_dir / "out" / "files").mkdir(parents=True)
            config = {
                "parameters": {
                    "blocks": [
                        {
                            "name": "Block 1",
                            "codes": [
                                {
                                    "name": "Code 1",
                                    "script": [
                                        "SET VARIABLE greeting = 'hello'",
                                        "CREATE VIEW out_view AS SELECT getvariable('greeting') AS msg",
                                    ],
                                }
                            ],
                        }
                    ]
                },
                "storage": {
                    "output": {
                        "tables": [
                            {
                                "source": "out_view",
                                "destination": "out.c-main.out_view",
                            }
                        ]
                    }
                },
            }
            (data_dir / "config.json").write_text(json.dumps(config))
            with mock.patch.dict(os.environ, {"KBC_DATADIR": str(data_dir)}):
                comp = Component()
                comp.run()
            with open(data_dir / "out" / "tables" / "out_view", newline="") as f:
                rows = list(csv.reader(f))
            self.assertEqual(rows, [["msg"], ["hello"]])

    def test_export_tables_does_not_overwrite_query_profile(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dir = Path(tmpdir)
            (data_dir / "in" / "tables").mkdir(parents=True)
            (data_dir / "in" / "files").mkdir(parents=True)
            (data_dir / "out" / "tables").mkdir(parents=True)
            (data_dir / "out" / "files").mkdir(parents=True)
            config = {
                "parameters": {
                    "blocks": [
                        {
                            "name": "Block 1",
                            "codes": [
                                {
                                    "name": "Code 1",
                                    "script": [
                                        "SET enable_profiling = 'json'",
                                        "SET profiling_output = 'out/files/query.json'",
                                        "CREATE TABLE result AS SELECT 1 AS id",
                                    ],
                                }
                            ],
                        }
                    ]
                },
                "storage": {
                    "output": {
                        "tables": [
                            {
                                "source": "result",
                                "destination": "out.c-main.result",
                            }
                        ]
                    }
                },
            }
            (data_dir / "config.json").write_text(json.dumps(config))
            with mock.patch.dict(os.environ, {"KBC_DATADIR": str(data_dir)}):
                comp = Component()
                comp.run()
            profile = json.loads((data_dir / "out" / "files" / "query.json").read_text())
            self.assertIn("CREATE TABLE result", profile["query_name"])

    def test_single_script_profiling_is_preserved_during_capture(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dir = Path(tmpdir)
            (data_dir / "in" / "tables").mkdir(parents=True)
            (data_dir / "in" / "files").mkdir(parents=True)
            (data_dir / "out" / "tables").mkdir(parents=True)
            (data_dir / "out" / "files").mkdir(parents=True)
            config = {
                "parameters": {
                    "blocks": [
                        {
                            "name": "Block 1",
                            "codes": [
                                {
                                    "name": "Code 1",
                                    "script": [
                                        "SET enable_profiling = 'json'; "
                                        "SET profiling_output = 'out/files/query.json'; "
                                        "CREATE TABLE result AS SELECT 1 AS id",
                                    ],
                                }
                            ],
                        }
                    ]
                },
                "storage": {
                    "output": {
                        "tables": [
                            {
                                "source": "result",
                                "destination": "out.c-main.result",
                            }
                        ]
                    }
                },
            }
            (data_dir / "config.json").write_text(json.dumps(config))
            with mock.patch.dict(os.environ, {"KBC_DATADIR": str(data_dir)}):
                comp = Component()
                comp.run()
            profile = json.loads((data_dir / "out" / "files" / "query.json").read_text())
            self.assertIn("CREATE TABLE result", profile["query_name"])

    def test_single_script_profiling_settings_still_propagate(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dir = Path(tmpdir)
            (data_dir / "in" / "tables").mkdir(parents=True)
            (data_dir / "in" / "files").mkdir(parents=True)
            (data_dir / "out" / "tables").mkdir(parents=True)
            (data_dir / "out" / "files").mkdir(parents=True)
            config = {
                "parameters": {
                    "blocks": [
                        {
                            "name": "Block 1",
                            "codes": [
                                {
                                    "name": "Code 1",
                                    "script": [
                                        "SET enable_profiling = 'json'; "
                                        "SET profiling_output = 'out/files/query.json'; "
                                        "CREATE TABLE first_result AS SELECT 1 AS id",
                                        "CREATE TABLE second_result AS SELECT 2 AS id",
                                    ],
                                }
                            ],
                        }
                    ]
                },
                "storage": {
                    "output": {
                        "tables": [
                            {
                                "source": "second_result",
                                "destination": "out.c-main.second_result",
                            }
                        ]
                    }
                },
            }
            (data_dir / "config.json").write_text(json.dumps(config))
            with mock.patch.dict(os.environ, {"KBC_DATADIR": str(data_dir)}):
                comp = Component()
                comp.run()
            profile = json.loads((data_dir / "out" / "files" / "query.json").read_text())
            self.assertIn("CREATE TABLE second_result", profile["query_name"])

    def test_single_script_profiling_file_uri_is_preserved(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dir = Path(tmpdir)
            (data_dir / "in" / "tables").mkdir(parents=True)
            (data_dir / "in" / "files").mkdir(parents=True)
            (data_dir / "out" / "tables").mkdir(parents=True)
            (data_dir / "out" / "files").mkdir(parents=True)
            profile_path = data_dir / "out" / "files" / "query.json"
            config = {
                "parameters": {
                    "blocks": [
                        {
                            "name": "Block 1",
                            "codes": [
                                {
                                    "name": "Code 1",
                                    "script": [
                                        "SET enable_profiling = 'json'; "
                                        f"SET profiling_output = 'file://{profile_path}'; "
                                        "CREATE TABLE result AS SELECT 1 AS id",
                                    ],
                                }
                            ],
                        }
                    ]
                },
                "storage": {
                    "output": {
                        "tables": [
                            {
                                "source": "result",
                                "destination": "out.c-main.result",
                            }
                        ]
                    }
                },
            }
            (data_dir / "config.json").write_text(json.dumps(config))
            with mock.patch.dict(os.environ, {"KBC_DATADIR": str(data_dir)}):
                comp = Component()
                comp.run()
            profile = json.loads(profile_path.read_text())
            self.assertIn("CREATE TABLE result", profile["query_name"])

    def test_single_script_profiling_with_variable_is_preserved(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dir = Path(tmpdir)
            (data_dir / "in" / "tables").mkdir(parents=True)
            (data_dir / "in" / "files").mkdir(parents=True)
            (data_dir / "out" / "tables").mkdir(parents=True)
            (data_dir / "out" / "files").mkdir(parents=True)
            config = {
                "parameters": {
                    "blocks": [
                        {
                            "name": "Block 1",
                            "codes": [
                                {
                                    "name": "Code 1",
                                    "script": [
                                        "SET enable_profiling = 'json'; "
                                        "SET profiling_output = 'out/files/query.json'; "
                                        "SET VARIABLE v = 42; "
                                        "CREATE TABLE result AS SELECT getvariable('v') AS id",
                                    ],
                                }
                            ],
                        }
                    ]
                },
                "storage": {
                    "output": {
                        "tables": [
                            {
                                "source": "result",
                                "destination": "out.c-main.result",
                            }
                        ]
                    }
                },
            }
            (data_dir / "config.json").write_text(json.dumps(config))
            with mock.patch.dict(os.environ, {"KBC_DATADIR": str(data_dir)}):
                comp = Component()
                comp.run()
            profile = json.loads((data_dir / "out" / "files" / "query.json").read_text())
            self.assertIn("CREATE TABLE result", profile["query_name"])

    def test_set_variable_named_profiling_mode_with_temp_table_is_not_replayed(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dir = Path(tmpdir)
            (data_dir / "in" / "tables").mkdir(parents=True)
            (data_dir / "in" / "files").mkdir(parents=True)
            (data_dir / "out" / "tables").mkdir(parents=True)
            (data_dir / "out" / "files").mkdir(parents=True)
            config = {
                "parameters": {
                    "blocks": [
                        {
                            "name": "Block 1",
                            "codes": [
                                {
                                    "name": "Code 1",
                                    "script": [
                                        "CREATE TEMP TABLE t AS SELECT 1 AS x; "
                                        "SET VARIABLE profiling_mode = (SELECT x FROM t); "
                                        "CREATE TABLE result AS SELECT getvariable('profiling_mode') AS x",
                                    ],
                                }
                            ],
                        }
                    ]
                },
                "storage": {
                    "output": {
                        "tables": [
                            {
                                "source": "result",
                                "destination": "out.c-main.result",
                            }
                        ]
                    }
                },
            }
            (data_dir / "config.json").write_text(json.dumps(config))
            with mock.patch.dict(os.environ, {"KBC_DATADIR": str(data_dir)}):
                comp = Component()
                comp.run()
            output_csv = (data_dir / "out" / "tables" / "result").read_text().strip().splitlines()
            self.assertEqual(output_csv, ['"x"', '"1"'])
            self.assertEqual(comp._session_state.settings, {})

    def test_reset_session_enable_profiling_clears_old_format(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dir = Path(tmpdir)
            (data_dir / "in" / "tables").mkdir(parents=True)
            (data_dir / "in" / "files").mkdir(parents=True)
            (data_dir / "out" / "tables").mkdir(parents=True)
            (data_dir / "out" / "files").mkdir(parents=True)
            config = {
                "parameters": {
                    "blocks": [
                        {
                            "name": "Block 1",
                            "codes": [
                                {
                                    "name": "Code 1",
                                    "script": [
                                        "SET enable_profiling = 'json'",
                                        "RESET SESSION enable_profiling; SET profiling_output = 'out/files/report.txt'",
                                        "CREATE TABLE result AS SELECT 1 AS id",
                                    ],
                                }
                            ],
                        }
                    ]
                },
                "storage": {
                    "output": {
                        "tables": [
                            {
                                "source": "result",
                                "destination": "out.c-main.result",
                            }
                        ]
                    }
                },
            }
            (data_dir / "config.json").write_text(json.dumps(config))
            with mock.patch.dict(os.environ, {"KBC_DATADIR": str(data_dir)}):
                comp = Component()
                comp.run()
            self.assertNotIn("enable_profiling", comp._session_state.settings)
