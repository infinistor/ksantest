# S3 compatibility test for .NET

아마존 S3 API를 사용해 S3 호환 구현의 기능을 점검하는 테스트입니다.
`scripts/junit_to_html.py` 로 HTML 리포트를 생성합니다.

## 구동환경

- **.NET 9** 이상 (`s3tests.csproj` `TargetFramework` 참고)
- HTML 리포트용: Python 3

## 환경 구성 (Windows)

Windows에서 `start.ps1` / `start-function.ps1` 실행이 막히면, PowerShell을 한 번 열어 실행 정책을 설정합니다.

```powershell
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
```

### .NET SDK 설치

- 다운로드: [.NET 9](https://dotnet.microsoft.com/download/dotnet/9.0)

Linux(예: RHEL/CentOS 계열) 패키지 설치 예:

```bash
sudo rpm -Uvh https://packages.microsoft.com/config/centos/7/packages-microsoft-prod.rpm
sudo yum install -y dotnet-sdk-9.0
```

배포판별 최신 안내는 [Microsoft 문서](https://learn.microsoft.com/dotnet/core/install/linux)를 참고하세요.

## 설정 파일

우선순위:

1. 환경 변수 `S3TESTS_INI` (스크립트가 설정)
2. 기본값: `MainConfig.STR_DEF_FILENAME` (현재 `config.ini`)

표준 섹션: `[S3]`, `[Fixtures]`, `[Main User]`, `[Alt User]`, `[Backend User]`

스크립트 기본값은 `config.ini`입니다. (`.\start.ps1` → `config.ini`)

## How to Build

```powershell
dotnet build s3tests.csproj -c Release
```

## 테스트 실행

### 스크립트 (권장)

```powershell
cd dotnet
.\start.ps1
.\start.ps1 awstests
.\start.ps1 11.151 -NoOpen
```

Linux:

```bash
cd dotnet
./start.sh
./start.sh awstests
./start.sh 11.151
```

리포트: `../reports/Result_dotnet.html`

### 단일 테스트 (클래스/메서드)

HTML 리포트 없이 콘솔로만 실행합니다.

```powershell
.\start-function.ps1 11.151 ACL TestBucketPermissionAltUserReadAcp
```

```bash
./start-function.sh 11.151 ACL TestBucketPermissionAltUserReadAcp
```

### dotnet으로 직접 실행

#### Windows

```powershell
cd dotnet
$env:S3TESTS_INI = "$PWD\config.ini"
dotnet build s3tests.csproj -clp:ErrorsOnly
dotnet test s3tests.csproj --no-build --logger "junit;LogFilePath=$PWD\TestResults\junit.xml"
python ..\scripts\junit_to_html.py -o ..\reports\Result_dotnet.html --name dotnet TestResults\junit.xml
```

#### Linux

```bash
cd dotnet
export S3TESTS_INI="$PWD/config.ini"
dotnet build s3tests.csproj -clp:ErrorsOnly
dotnet test s3tests.csproj --no-build --logger "junit;LogFilePath=$PWD/TestResults/junit.xml"
python3 ../scripts/junit_to_html.py -o ../reports/Result_dotnet.html --name dotnet TestResults/junit.xml
```

## 테스트 결과 레포트

- 결과 파일: `../reports/Result_dotnet.html`
- 생성기: `scripts/junit_to_html.py` (Python 3 표준 라이브러리만 사용)
- CSS·JS 가 HTML 안에 들어 있어 외부 네트워크 없이도 그대로 열립니다.
- 알려진 실패: 이 폴더에 `known-failures.txt` 를 두면(한 줄에 테스트 하나, `#` 주석 가능) 해당 실패는 "Known failure" 로 따로 표시됩니다. 파일이 없으면 무시합니다.
