#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

# Config base name without .ini (e.g. config, awstests, 11.151). .ini is appended when missing.
INI_FILE="${1:-config}"
if [[ "${INI_FILE}" != *.ini ]]; then
  INI_FILE="${INI_FILE}.ini"
fi
if [[ "${INI_FILE}" != /* ]]; then
  INI_FILE="${PWD}/${INI_FILE}"
fi
if [[ ! -f "${INI_FILE}" ]]; then
  echo "Config file not found: ${INI_FILE}" >&2
  exit 1
fi
if ! command -v go >/dev/null 2>&1; then
  echo "Go was not found on PATH. Go 1.25 or later is required." >&2
  exit 1
fi

export S3TESTS_INI="${INI_FILE}"
GO_TEST_PARALLEL="${GO_TEST_PARALLEL:-4}"
REPO_ROOT="$(cd .. && pwd)"
REPORT_SCRIPT="${REPO_ROOT}/scripts/junit_to_html.py"
XML_PATH="${REPO_ROOT}/reports/Result_go.xml"
HTML_PATH="${REPO_ROOT}/reports/Result_go.html"

PYTHON_BIN="$(command -v python3 || command -v python || true)"
[[ -n "${PYTHON_BIN}" ]] || { echo "Python not found. Python 3 is required for HTML report generation." >&2; exit 1; }
mkdir -p "${REPO_ROOT}/reports"
rm -f test-results.json "${XML_PATH}" "${HTML_PATH}"

echo "Config : ${S3TESTS_INI}"
echo "Parallel: ${GO_TEST_PARALLEL} classes"
go version
echo
echo "=== Running Go tests ==="
set +e
go test -parallel "${GO_TEST_PARALLEL}" -json -count=1 . | tee test-results.json
TEST_EXIT=${PIPESTATUS[0]}
set -e

if [[ ! -f test-results.json ]]; then
  echo "go test produced no JSON output" >&2
  exit "${TEST_EXIT}"
fi

echo
echo "=== Generating HTML report ==="
set +e
go run ./cmd/junit-report -output "${XML_PATH}" < test-results.json
REPORT_EXIT=$?
rm -f test-results.json
set -e
if [[ "${REPORT_EXIT}" -ne 0 ]]; then
  echo "JUnit XML generation failed with exit code ${REPORT_EXIT}" >&2
  exit "${REPORT_EXIT}"
fi
"${PYTHON_BIN}" "${REPORT_SCRIPT}" -o "${HTML_PATH}" --name go \
  --known-failures known-failures.txt "${XML_PATH}"

if command -v xdg-open >/dev/null 2>&1; then
  xdg-open "${HTML_PATH}" >/dev/null 2>&1 || true
elif command -v open >/dev/null 2>&1; then
  open "${HTML_PATH}" >/dev/null 2>&1 || true
fi

exit "${TEST_EXIT}"
