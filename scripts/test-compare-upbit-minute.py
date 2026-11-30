#!/usr/bin/env python3
"""Test that the comparison reads through a parameterized, in-process connection."""

import os
from datetime import datetime, timezone
from pathlib import Path
import runpy
import sys
from types import ModuleType
import unittest
from unittest.mock import MagicMock, call, patch


class CompareUpbitMinuteTest(unittest.TestCase):
    def setUp(self):
        path = Path(__file__).with_name("compare-upbit-minute.py")
        self.python_rows = staticmethod(runpy.run_path(str(path))["python_rows"])
        self.start = datetime(2026, 11, 30, 4, 17, tzinfo=timezone.utc)
        self.end = self.start.replace(minute=18)
        self.dsn = "postgresql://fixture:example@db.invalid/charts?sslmode=verify-full"
        self.driver = ModuleType("psycopg")
        self.driver.Error = type("PsycopgError", (Exception,), {})
        self.driver.connect = MagicMock()
        self.rows = ModuleType("psycopg.rows")
        self.rows.dict_row = object()

    def test_passes_dsn_to_driver_and_binds_query(self):
        conn = self.driver.connect.return_value.__enter__.return_value
        expected = [{"market": "KRW-BTC"}]
        conn.execute.return_value.fetchall.return_value = expected
        with patch.dict(sys.modules, {"psycopg": self.driver, "psycopg.rows": self.rows}), patch.dict(
            os.environ, {"UPBIT_MINUTE_COMPARE_DSN": self.dsn}
        ), patch("subprocess.run", side_effect=AssertionError("comparison spawned a subprocess")):
            got = self.python_rows(self.start, self.end, ["KRW-BTC"])
        self.assertEqual(got, expected)
        self.driver.connect.assert_called_once_with(self.dsn, connect_timeout=10, row_factory=self.rows.dict_row)
        self.assertIs(conn.read_only, True)
        self.assertEqual(conn.execute.call_args_list[:2], [
            call("SET LOCAL statement_timeout = '60s'"),
            call("SET LOCAL DateStyle = 'ISO, YMD'"),
        ])
        statement, params = conn.execute.call_args.args
        self.assertIn("i.venue_symbol = ANY(%s)", statement)
        self.assertEqual(params, (["KRW-BTC"], self.start, self.end))

    def test_connection_failure_suppresses_driver_dsn_detail(self):
        self.driver.connect.side_effect = self.driver.Error(self.dsn)
        with patch.dict(sys.modules, {"psycopg": self.driver, "psycopg.rows": self.rows}), patch.dict(
            os.environ, {"UPBIT_MINUTE_COMPARE_DSN": self.dsn}
        ):
            with self.assertRaisesRegex(ValueError, "^Python candle query failed$") as failure:
                self.python_rows(self.start, self.end, ["KRW-BTC"])
        self.assertTrue(failure.exception.__suppress_context__)


if __name__ == "__main__":
    unittest.main()
