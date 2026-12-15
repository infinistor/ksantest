"""Generate HTML report from pytest JUnit XML output."""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser(description="Run pytest and generate HTML report")
    parser.add_argument("--config", default="config.ini", help="INI config path")
    parser.add_argument("--results-dir", default="results", help="JUnit XML output directory")
    args = parser.parse_args()

    root = Path(__file__).resolve().parents[1]
    repo_root = root.parent
    results_dir = root / args.results_dir
    results_dir.mkdir(exist_ok=True)
    junit_xml = results_dir / "junit.xml"

    subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-v",
            f"--s3tests-ini={root / args.config}",
            f"--junitxml={junit_xml}",
            "s3tests/tests",
        ],
        cwd=root,
        check=True,
    )

    if not junit_xml.is_file():
        print(f"Error: expected JUnit XML at {junit_xml}", file=sys.stderr)
        return 1

    report_html = repo_root / "reports" / "Result_python.html"
    subprocess.run(
        [
            sys.executable,
            str(repo_root / "scripts" / "junit_to_html.py"),
            "-o",
            str(report_html),
            "--name",
            "python",
            "--known-failures",
            str(root / "known-failures.txt"),
            str(junit_xml),
        ],
        check=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
