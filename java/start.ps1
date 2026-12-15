#Requires -Version 5.1
param(
    [Parameter(Position = 0)]
    [string]$Config = "config",

    [switch]$NoOpen
)

Set-Location $PSScriptRoot

if (-not $Config.EndsWith(".ini", [StringComparison]::OrdinalIgnoreCase)) {
    $Config = "$Config.ini"
}
if (-not (Test-Path $Config)) {
    throw "Config not found: $Config"
}

$RepoRoot = Split-Path $PSScriptRoot -Parent
$ReportScript = Join-Path $RepoRoot "scripts\junit_to_html.py"
$ReportHtml = Join-Path $RepoRoot "reports\Result_java.html"

Remove-Item $ReportHtml -ErrorAction SilentlyContinue

mvn clean
mvn test surefire-report:report "-Ds3tests.ini=$Config"
$mvnExit = $LASTEXITCODE

python $ReportScript -o $ReportHtml --name java --known-failures known-failures.txt "target\results\*.xml"
if ($LASTEXITCODE -ne 0 -or -not (Test-Path $ReportHtml)) {
    throw "Failed to create $ReportHtml"
}
if (-not $NoOpen) { Start-Process $ReportHtml }

exit $mvnExit
