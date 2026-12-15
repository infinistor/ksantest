#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

resolve_python312() {
  if [[ -x .venv/bin/python ]]; then
    local ver
    ver="$(.venv/bin/python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
    if [[ "${ver}" == "3.12" ]]; then
      echo .venv/bin/python
      return 0
    fi
    echo ".venv exists but is Python ${ver} (need 3.12); falling back to system Python" >&2
  fi
  if command -v python3.12 >/dev/null 2>&1; then
    command -v python3.12
    return 0
  fi
  # Rocky Linux 10.1: system python3 is 3.12
  if command -v python3 >/dev/null 2>&1; then
    local ver
    ver="$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")' 2>/dev/null || true)"
    if [[ "${ver}" == "3.12" ]]; then
      command -v python3
      return 0
    fi
  fi
  echo "Python 3.12 not found. Run ./setup.sh first (or: python3 -m venv .venv)." >&2
  return 1
}

PYTHON="$(resolve_python312)"

INI_FILE="${1:-config.ini}"
if [[ "${INI_FILE}" != *.ini ]]; then
  INI_FILE="${INI_FILE}.ini"
fi
mkdir -p results
REPORT_HTML=../reports/Result_python.html
rm -f results/*.xml "${REPORT_HTML}"

echo "Python : ${PYTHON}"
echo "Config : ${INI_FILE}"
"${PYTHON}" -c 'import sys; print("Version:", sys.version)'

set +e
echo "=== Running pytest (parallel) ==="
"${PYTHON}" -m pytest -v -n auto "--s3tests-ini=${INI_FILE}" --junitxml=results/junit.xml s3tests/tests
PYTEST_EXIT=$?
set -e

if [[ ! -f results/junit.xml ]]; then
  echo "pytest produced no JUnit XML" >&2
  exit "${PYTEST_EXIT}"
fi

"${PYTHON}" ../scripts/junit_to_html.py -o "${REPORT_HTML}" --name python \
  --known-failures known-failures.txt results/junit.xml
if command -v xdg-open >/dev/null 2>&1; then
  xdg-open "${REPORT_HTML}" || true
elif command -v open >/dev/null 2>&1; then
  open "${REPORT_HTML}" || true
fi

exit "${PYTEST_EXIT}"
