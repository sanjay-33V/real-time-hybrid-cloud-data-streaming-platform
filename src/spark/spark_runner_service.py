import json
import os
import re
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from hmac import compare_digest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
TOKEN_FILE = PROJECT_ROOT / ".env.spark-runner"
SPARK_SCRIPT = PROJECT_ROOT / "src/spark/airflow_spark_job.py"
PYTHON_EXECUTABLE = PROJECT_ROOT / ".venv-spark/bin/python"

HOST = "0.0.0.0"
PORT = 8765
MAX_REQUEST_SIZE = 1024
JOB_TIMEOUT_SECONDS = 1800


def load_token():
    if not TOKEN_FILE.is_file():
        raise RuntimeError("Spark runner token file is missing")

    for line in TOKEN_FILE.read_text(encoding="utf-8").splitlines():
        if line.startswith("SPARK_RUNNER_TOKEN="):
            token = line.split("=", 1)[1].strip()
            if len(token) >= 32:
                return token

    raise RuntimeError("A valid SPARK_RUNNER_TOKEN was not found")


TOKEN = load_token()


class SparkRunnerHandler(BaseHTTPRequestHandler):

    def send_json(self, status, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self.send_json(200, {
                "status": "healthy",
                "service": "spark-runner",
            })
        else:
            self.send_json(404, {"error": "Not found"})

    def do_POST(self):
        if self.path != "/run":
            self.send_json(404, {"error": "Not found"})
            return

        supplied_token = self.headers.get("X-Runner-Token", "")

        if not compare_digest(supplied_token, TOKEN):
            self.send_json(401, {"error": "Unauthorized"})
            return

        try:
            content_length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self.send_json(400, {"error": "Invalid content length"})
            return

        if content_length <= 0 or content_length > MAX_REQUEST_SIZE:
            self.send_json(413, {"error": "Invalid request size"})
            return

        try:
            payload = json.loads(self.rfile.read(content_length))
        except (json.JSONDecodeError, UnicodeDecodeError):
            self.send_json(400, {"error": "Invalid JSON"})
            return

        run_key = payload.get("run_key") if isinstance(payload, dict) else None

        if not isinstance(run_key, str) or not re.fullmatch(
            r"[a-f0-9]{12}", run_key
        ):
            self.send_json(400, {"error": "Invalid run key"})
            return

        input_file = (
            PROJECT_ROOT / "data" / "silver" /
            f"airflow_{run_key}.jsonl"
        )

        if not input_file.is_file():
            self.send_json(404, {
                "error": "Run-specific Silver input file not found"
            })
            return

        if not SPARK_SCRIPT.is_file() or not PYTHON_EXECUTABLE.is_file():
            self.send_json(500, {
                "error": "Spark script or virtual environment is missing"
            })
            return

        command = [
            str(PYTHON_EXECUTABLE),
            str(SPARK_SCRIPT),
            "--run-key", run_key,
            "--input", str(input_file),
        ]

        print(f"Starting Spark validation for run {run_key}", flush=True)

        try:
            result = subprocess.run(
                command,
                cwd=PROJECT_ROOT,
                capture_output=True,
                text=True,
                timeout=JOB_TIMEOUT_SECONDS,
                check=False,
            )

            report_file = (
                PROJECT_ROOT / "data" / "spark" / "airflow_runs" /
                run_key / "quality" / "quality_report.json"
            )

            report = None
            if report_file.is_file():
                report = json.loads(
                    report_file.read_text(encoding="utf-8")
                )

            success = (
                result.returncode == 0
                and report is not None
                and report.get("overall_status") == "PASS"
            )

            response = {
                "run_key": run_key,
                "status": "PASS" if success else "FAIL",
                "return_code": result.returncode,
                "quality_report": str(report_file),
                "checks_passed": (
                    report.get("checks_passed") if report else None
                ),
                "checks_failed": (
                    report.get("checks_failed") if report else None
                ),
                "stdout": result.stdout[-12000:],
                "stderr": result.stderr[-6000:],
            }

            self.send_json(200 if success else 500, response)

        except subprocess.TimeoutExpired:
            self.send_json(504, {
                "run_key": run_key,
                "status": "TIMEOUT",
                "error": "Spark job exceeded the execution timeout",
            })

        except Exception as exc:
            print(f"Spark runner error: {exc}", flush=True)
            self.send_json(500, {
                "run_key": run_key,
                "status": "ERROR",
                "error": "Spark runner execution failed",
            })

    def log_message(self, format, *args):
        print(
            f"[SparkRunner] {self.client_address[0]} - {format % args}",
            flush=True,
        )


if __name__ == "__main__":
    server = HTTPServer((HOST, PORT), SparkRunnerHandler)
    print(f"Spark runner listening on {HOST}:{PORT}", flush=True)
    server.serve_forever()
