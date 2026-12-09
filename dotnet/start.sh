#!/bin/bash
clear

cd "$(dirname "$0")" || exit 1

if [ "$1" != "" ]; then
    INI_FILE="$1.ini"
else
    INI_FILE="config.ini"
fi

if [ ! -f "$INI_FILE" ]; then
    echo "Config not found: $INI_FILE"
    exit 1
fi

export S3TESTS_INI="$PWD/$INI_FILE"

PYTHON_BIN="$(command -v python3 || command -v python)" || { echo "Python 3 is required for the HTML report."; exit 1; }
rm -f TestResults/junit.xml ../reports/Result_dotnet.html

dotnet build s3tests.csproj -clp:ErrorsOnly
if [ $? -ne 0 ]; then
    echo "Build failed - fix the compile errors above before running tests."
    exit 1
fi

mkdir -p TestResults
# JunitXml.TestLogger resolves LogFilePath relative to the project dir, not --results-directory.
dotnet test s3tests.csproj --no-build --logger "junit;LogFilePath=$PWD/TestResults/junit.xml"
TEST_EXIT=$?

if [ ! -f TestResults/junit.xml ]; then
    echo "dotnet test produced no JUnit XML (exit code $TEST_EXIT)"
    exit $TEST_EXIT
fi

"$PYTHON_BIN" ../scripts/junit_to_html.py -o ../reports/Result_dotnet.html --name dotnet \
    --known-failures known-failures.txt TestResults/junit.xml

exit $TEST_EXIT
