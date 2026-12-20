"""End-to-end tests for the CLI using real producer processes."""

import json
import pathlib
import subprocess
import sys
import time
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
PY = sys.executable
PRODUCERS = ROOT / "examples" / "producers"


def run_cli(args, stdin_data=None, timeout=30):
    return subprocess.run(
        [PY, "-m", "stream_liveness", *args],
        input=stdin_data,
        capture_output=True,
        timeout=timeout,
        cwd=str(ROOT),
    )


def start_producer(name):
    producer = subprocess.Popen(
        [PY, str(PRODUCERS / name)],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        cwd=str(ROOT),
    )
    if producer.stdout is None:
        producer.kill()
        raise RuntimeError("producer stdout was not captured")
    return producer, producer.stdout


class CliTests(unittest.TestCase):
    def test_steady_stream_exits_zero(self):
        proc = run_cli([], b"data: 1\n\ndata: 2\n\n[DONE]\n")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        report = json.loads(proc.stdout)
        self.assertTrue(report["ok"])
        self.assertEqual(report["code"], "stream_complete")
        self.assertTrue(report["finish_marker_seen"])

    def test_require_finish_without_marker_exits_4(self):
        proc = run_cli(["--require-finish"], b"data: 1\n\n")
        self.assertEqual(proc.returncode, 4)
        report = json.loads(proc.stdout)
        self.assertFalse(report["ok"])
        self.assertEqual(report["code"], "stream_incomplete")

    def test_blocked_producer_exits_3(self):
        producer, pipe = start_producer("stall.py")
        try:
            cli = subprocess.run(
                [PY, "-m", "stream_liveness", "--idle", "1"],
                stdin=pipe,
                capture_output=True,
                timeout=30,
                cwd=str(ROOT),
            )
        finally:
            pipe.close()
        self.assertEqual(cli.returncode, 3, cli.stderr)
        report = json.loads(cli.stdout)
        self.assertFalse(report["ok"])
        self.assertEqual(report["code"], "stream_stalled")
        producer.wait(timeout=10)

    def test_silent_producer_exits_6(self):
        producer, pipe = start_producer("silent.py")
        started = time.monotonic()
        try:
            cli = subprocess.run(
                [PY, "-m", "stream_liveness", "--ttfb", "0.5", "--idle", "2"],
                stdin=pipe,
                capture_output=True,
                timeout=30,
                cwd=str(ROOT),
            )
        finally:
            pipe.close()
        self.assertEqual(cli.returncode, 6, cli.stderr)
        self.assertLess(time.monotonic() - started, 8)
        producer.wait(timeout=10)

    def test_cli_ceiling_exits_5(self):
        producer, pipe = start_producer("slow.py")
        try:
            cli = subprocess.run(
                [PY, "-m", "stream_liveness", "--ceiling", "1", "--idle", "30"],
                stdin=pipe,
                capture_output=True,
                timeout=30,
                cwd=str(ROOT),
            )
        finally:
            pipe.close()
        self.assertEqual(cli.returncode, 5, cli.stderr)
        producer.wait(timeout=10)

    def test_cli_allow_keepalive_only(self):
        proc = run_cli(["--allow-keepalive-only"], b": ping\n\n" * 50)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        report = json.loads(proc.stdout)
        self.assertTrue(report["ok"])

    def test_cli_open_writer_exits_6_without_waiting_for_eof(self):
        # F1: a blocked read must not delay process exit until EOF.
        producer, pipe = start_producer("open_sleep.py")
        started = time.monotonic()
        try:
            cli = subprocess.run(
                [PY, "-m", "stream_liveness", "--ttfb", "0.5", "--idle", "1"],
                stdin=pipe,
                capture_output=True,
                timeout=15,
                cwd=str(ROOT),
            )
        finally:
            pipe.close()
        self.assertEqual(cli.returncode, 6, cli.stderr)
        self.assertLess(time.monotonic() - started, 8)
        producer.kill()
        producer.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()