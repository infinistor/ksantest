#!/bin/bash

if [ -z "$3" ]; then
	echo "Usage: start-function.sh <config-file> <test-class> <test-method>"
	exit 1
fi

clear
export S3TESTS_INI="$1"
cd "$(dirname "$0")" || exit 1
PYTHON_BIN="$(command -v python3 || command -v python)"
REPORT=../reports/Result_java.html
rm -f "$REPORT"
mvn clean
mvn test surefire-report:report -Dtest="$2#$3"
"$PYTHON_BIN" ../scripts/junit_to_html.py -o "$REPORT" --name java     --known-failures known-failures.txt ./target/results/*.xml
xdg-open "$REPORT" 2>/dev/null || open "$REPORT" 2>/dev/null || echo "Report: $REPORT"

