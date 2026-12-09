clear

if [ "$1" != "" ]; then
    INI_FILE="$1.ini"
else
    INI_FILE="config.ini"
fi

cd "$(dirname "$0")" || exit 1
PYTHON_BIN="$(command -v python3 || command -v python)"
rm -f ../reports/Result_java.html

mvn clean
mvn test surefire-report:report "-Ds3tests.ini=$INI_FILE"
TEST_EXIT=$?

"$PYTHON_BIN" ../scripts/junit_to_html.py -o ../reports/Result_java.html --name java     --known-failures known-failures.txt ./target/results/*.xml

exit $TEST_EXIT
