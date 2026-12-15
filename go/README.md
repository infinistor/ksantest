# S3 compatibility test for Go

Java `testV2`와 Python 포트를 기준으로 AWS SDK for Go v2로 작성한 S3 호환성 테스트 스위트입니다. Java/Python과 동일한 INI 및 `scripts/junit_to_html.py` 리포트 흐름을 사용합니다.

## 구동환경

- Go 1.25 이상
- HTML 리포트용 Python 3

## 설정

`config.ini`에서 서버 주소와 자격 증명을 설정합니다. S3 호환 서버는 `URL`과 포트를 입력하며 path-style 요청을 사용합니다. AWS S3는 `URL`을 비워 둡니다. Go SDK v2는 Signature V4만 지원하므로 `SignatureVersion = 4`로 설정해야 합니다.

## 테스트 실행

### 전체 실행 및 HTML 리포트

Windows PowerShell:

```powershell
cd go
.\start.ps1
.\start.ps1 awstests
.\start.ps1 awstests -NoOpen
.\start.ps1 awstests -Parallel 8
```

설정 인자는 `.ini` 없이 기본 이름만 넘깁니다 (`config` → `config.ini`, `11.151` → `11.151.ini`).

```powershell
.\start.ps1 11.151
```

Linux/macOS:

```sh
cd go
./start.sh
./start.sh awstests
```

기본적으로 최대 4개 테스트를 병렬 실행합니다 (`go test -parallel`). Linux/macOS에서는 `GO_TEST_PARALLEL`로 동시성을 변경합니다.

```bash
GO_TEST_PARALLEL=8 ./start.sh awstests
```

결과 파일:

- JUnit XML: `reports/Result_go.xml`
- HTML: `reports/Result_go.html`

(`test-results.json`은 리포트 생성용 임시 파일이며, 종료 시 삭제됩니다.)

`-NoOpen`을 지정하지 않으면 PowerShell 스크립트가 HTML을 자동으로 엽니다.

## 단일 테스트 실행

Python 및 Java 실행 스크립트와 동일하게 설정, 테스트 클래스, 테스트 메서드 순서로 지정합니다. 설정은 `.ini` 없이 기본 이름만 넘기고, 메서드는 Java camelCase와 Python snake_case를 모두 허용합니다.

```powershell
.\start-function.ps1 config PutBucket testBucketCreateNamingBadIp
.\start-function.ps1 config PutBucket test_bucket_create_naming_bad_ip
.\start-function.ps1 11.151 Multipart testPutObjectOverwriteMultipartUpload
```

```bash
./start-function.sh config PutBucket testBucketCreateNamingBadIp
./start-function.sh awstests Versioning testVersioningObjMixPutAndMultipart
```

Go는 Java와 같이 **클래스(파일)당 시나리오=최상위 `TestXxx` 함수 1:1**입니다. 위 명령은 `TestBucketCreateNamingBadIp` 같은 `go test -run` 대상으로 변환됩니다. 패키지 전역 이름 충돌이 있는 일부 케이스만 충돌한 쪽에 클래스 접두사를 붙입니다(예: `ListObjectsVersions`의 `TestListObjectsVersionsVersioningObjListMarker`, `DeleteObjects`의 `TestDeleteObjectsVersioningMultiObjectDeleteWithMarker`).

## HTML 리포트

- 생성기: `scripts/junit_to_html.py` (Python 3 표준 라이브러리만 사용)
- CSS·JS 가 HTML 안에 들어 있어 외부 네트워크 없이도 그대로 열립니다.
- 알려진 실패: 이 폴더에 `known-failures.txt` 를 두면(한 줄에 테스트 하나, `#` 주석 가능) 해당 실패는 "Known failure" 로 따로 표시됩니다. 파일이 없으면 무시합니다.

## 프로젝트 구조

```text
go/
├── *_test.go                # 클래스별 Go 테스트 (시나리오=Test 함수)
├── internal/testconfig/     # INI 설정
├── cmd/resolve-test/        # 클래스·메서드 대상 해석
├── cmd/junit-report/        # go test JSON → JUnit XML
├── start.ps1 / start.sh
├── start-function.ps1 / start-function.sh
└── MIGRATION.md
```

## Java/Python 결과와 비교

동일한 INI로 세 스위트를 실행한 뒤 공용 HTML 리포트를 비교합니다.

- Java: `java/start.ps1` → `reports/Result_java.html`
- Python: `python/start.ps1` → `reports/Result_python.html`
- Go: `go/start.ps1` → `reports/Result_go.html`
