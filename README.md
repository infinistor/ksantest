# KSAN TEST

KSAN 시스템의 기능 및 성능을 검증하는 도구를 제공합니다.

## HTML 리포트

각 언어의 `start` 스크립트가 JUnit XML 결과를 `scripts/junit_to_html.py` 로 변환해 `reports/Result_<언어>.html` 을 만듭니다.

- Python 3 표준 라이브러리만 사용하므로 Java·Saxon·추가 패키지가 필요 없습니다.
- CSS·JS 가 HTML 안에 들어 있어 외부 CDN 접속 없이 열립니다.
- 각 언어 폴더의 `known-failures.txt` (한 줄에 테스트 하나, `#` 주석 가능)에 적은 실패는 "Known failure" 로 따로 표시됩니다.

직접 실행:

```powershell
python scripts/junit_to_html.py -o reports/Result_java.html --name java java/target/results/*.xml
```

## [S3 compatibility test for Java](https://github.com/infinistor/ksantest/tree/master/java)

## [S3 compatibility test for Python](https://github.com/infinistor/ksantest/tree/master/python)

> 이전 ceph/s3-tests 기반 코드는 `python-legacy/`에 보관되어 있습니다.

## [S3 compatibility test for .Net Core](https://github.com/infinistor/ksantest/tree/master/C%23/Core)

## [S3 compatibility test for .Net Framework](https://github.com/infinistor/ksantest/tree/master/C%23/Framework)

## KSAN·InfiniStor 제품 기능 테스트 (jenkins 저장소로 이동)

S3 호환성이 아닌 포털·GW 제품 기능 테스트는 Jenkins 잡과 함께 [jenkins 저장소](https://github.com/infinistor/jenkins)에서 관리한다.

- [복제·bucket usage](https://github.com/infinistor/jenkins/tree/master/jenkins_s3backend/replication-usage) (예전 `Utils/ReplicationUsageTest`)
- [Access IP](https://github.com/infinistor/jenkins/tree/master/jenkins_s3backend/access-ip) (예전 `Utils/AccessIpTest`)
- [버킷 QoS](https://github.com/infinistor/jenkins/tree/master/jenkins_s3backend/bucket-qos) (예전 `Utils/AccessIpTest --mode qos`)
