"""Transfer tests ported from Java testV2/Transfer.java.

고수준 전송 도구(s3transfer classic)의 자동 멀티파트 업로드·병렬 다운로드를 검증한다.
Java 는 S3TransferManager + Java 멀티파트 클라이언트, .NET 은 TransferUtility, Go 는 transfermanager 다.
기준값·파트 크기·동시 수는 언어별 기본값이 달라서 모든 테스트에서 직접 지정한다.
준비와 검증은 일반 클라이언트로 하고, 검증 대상 호출만 전송 도구로 한다.
"""

from __future__ import annotations

import io
import os
import tempfile
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import pytest
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import ClientError
from s3transfer.manager import TransferManager

from s3tests.data import main_data as md
from s3tests.test_base import SSE_CUSTOMER_ALGORITHM, SSE_KEY, SSE_KEY_MD5, S3TestBase
from s3tests.utils import checksum, utils

# 멀티파트 시작 기준값
THRESHOLD = 8 * md.MB
# 파트 크기. KSAN·AWS 의 최소 파트 크기
PART_SIZE = 5 * md.MB
# 동시에 보내는 파트 요청 수
CONCURRENCY = 4
# 5 + 5 + 2 MiB 로 나뉘어 마지막 파트가 짧은 크기
MULTIPART_SIZE = 12 * md.MB

# 고수준 전송 도구가 계산할 수 있는 체크섬 알고리즘 (Java Crt.CRT_ALGORITHMS 와 같음)
TRANSFER_ALGORITHMS = ["CRC32", "CRC32C", "CRC64NVME", "SHA1", "SHA256"]

SSE_C_ARGS = {
    "SSECustomerAlgorithm": SSE_CUSTOMER_ALGORITHM,
    "SSECustomerKey": SSE_KEY,
    "SSECustomerKeyMD5": SSE_KEY_MD5,
}

# CRT 최적화 인스턴스에서 CRT 로 바뀌지 않도록 classic 으로 고정한다
TRANSFER_CONFIG = TransferConfig(
    multipart_threshold=THRESHOLD,
    multipart_chunksize=PART_SIZE,
    max_concurrency=CONCURRENCY,
    preferred_transfer_client="classic",
)


def random_bytes(size: int) -> bytes:
    return utils.random_text_to_long(size).encode("ascii")


def etag_parts(etag: str) -> int:
    """ETag 의 "-N" 접미사로 파트 수를 얻는다. 단일 PUT 이면 0"""
    value = etag.replace('"', "")
    index = value.rfind("-")
    return 0 if index < 0 else int(value[index + 1:])


def checksum_of(algorithm: str, data: bytes) -> str:
    return checksum.calculate_checksum(algorithm, data.decode("ascii"))


def composite_checksum(algorithm: str, data: bytes, part_size: int) -> str:
    """파트별 체크섬을 이어 붙여 다시 체크섬을 낸 COMPOSITE 값 ("값-N")"""
    parts = [checksum_of(algorithm, data[offset:offset + part_size]) for offset in range(0, len(data), part_size)]
    return checksum.calculate_checksum_by_base64(algorithm, parts)


class UnknownLengthStream(io.RawIOBase):
    """길이를 알려 주지 않는(탐색 불가) 스트림"""

    def __init__(self, data: bytes) -> None:
        self._inner = io.BytesIO(data)

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return False

    def readinto(self, buffer) -> int:
        chunk = self._inner.read(len(buffer))
        buffer[:len(chunk)] = chunk
        return len(chunk)


class FailingStream(io.BytesIO):
    """정해진 위치까지 읽으면 IOError 를 던지는 스트림"""

    def __init__(self, data: bytes, fail_at: int) -> None:
        super().__init__(data)
        self._fail_at = fail_at

    def read(self, size: Optional[int] = -1) -> bytes:
        position = self.tell()
        if position >= self._fail_at:
            raise IOError(f"upload source failed at {position}")
        if size is None or size < 0:
            size = self._fail_at - position
        return super().read(min(size, self._fail_at - position))


class HookStream(io.BytesIO):
    """정해진 위치를 걸치는 읽기가 처음 올 때 hook 을 실행하고, 그 뒤로는 그대로 읽히는 스트림"""

    def __init__(self, data: bytes, at: int, hook) -> None:
        super().__init__(data)
        self._at = at
        self._hook = hook
        self._fired = False

    def read(self, size: Optional[int] = -1) -> bytes:
        position = self.tell()
        end = len(self.getbuffer()) if size is None or size < 0 else position + size
        if not self._fired and end > self._at:
            self._fired = True
            self._hook()
        return super().read(size)


def wait_upload_id(client: Any, bucket_name: str, key: str) -> str:
    """key 의 멀티파트 업로드가 보일 때까지 기다려 업로드 ID 를 돌려준다 (최대 10초)"""
    for _ in range(100):
        uploads = client.list_multipart_uploads(Bucket=bucket_name, Prefix=key).get("Uploads", [])
        if uploads:
            return uploads[0]["UploadId"]
        time.sleep(0.1)
    raise AssertionError(f"multipart upload not found: {key}")


def wait_parts(client: Any, bucket_name: str, key: str, upload_id: str, count: int) -> None:
    """업로드에 파트가 count 개 올라갈 때까지 기다린다 (최대 30초)"""
    for _ in range(300):
        parts = client.list_parts(Bucket=bucket_name, Key=key, UploadId=upload_id).get("Parts", [])
        if len(parts) >= count:
            return
        time.sleep(0.1)
    raise AssertionError(f"parts not uploaded: {key}")


def remaining_uploads(client: Any, bucket_name: str, expected: int) -> int:
    """남은 멀티파트 업로드 수. 비동기로 정리하는 SDK 가 있어 기대값이 될 때까지 잠시 기다리며 센다"""
    count = 0
    for _ in range(20):
        count = len(client.list_multipart_uploads(Bucket=bucket_name).get("Uploads", []))
        if count == expected:
            break
        time.sleep(0.5)
    return count


class TestTransfer(S3TestBase):
    # region helpers

    def get_transfer_client(self, is_secure: Optional[bool] = None) -> Any:
        """전송 도구를 부를 클라이언트. 체크섬은 다른 언어와 같이 WHEN_SUPPORTED 로 둔다"""
        return self.create_client(
            self.config.is_secure if is_secure is None else is_secure,
            self.config.main_user,
            False,
            request_checksum_calculation="when_supported",
            response_checksum_validation="when_supported",
        )

    @staticmethod
    def upload(tm: Any, bucket_name: str, key: str, body: Any, extra_args: Optional[Dict[str, Any]] = None) -> None:
        if isinstance(body, bytes):
            body = io.BytesIO(body)
        tm.upload_fileobj(body, bucket_name, key, ExtraArgs=extra_args or {}, Config=TRANSFER_CONFIG)

    @staticmethod
    def download(tm: Any, bucket_name: str, key: str, extra_args: Optional[Dict[str, Any]] = None) -> bytes:
        """전송 도구로 임시 파일에 받아 내용을 돌려준다"""
        handle, path = tempfile.mkstemp(prefix="transfer", suffix=".bin")
        os.close(handle)
        try:
            tm.download_file(bucket_name, key, path, ExtraArgs=extra_args or {}, Config=TRANSFER_CONFIG)
            with open(path, "rb") as file:
                return file.read()
        finally:
            os.remove(path)

    @staticmethod
    def check_content(client: Any, bucket_name: str, key: str, data: bytes) -> None:
        assert client.get_object(Bucket=bucket_name, Key=key)["Body"].read() == data, key

    @staticmethod
    def check_parts(client: Any, bucket_name: str, key: str, part_sizes: List[int]) -> None:
        """업로드가 기대한 파트 수·파트 크기로 나뉘었는지 확인한다. 파트 크기가 비어 있으면 단일 PUT 이다.
        s3transfer 는 업로드 응답을 돌려주지 않으므로 HeadObject 의 ETag 로 본다"""
        head = client.head_object(Bucket=bucket_name, Key=key)
        assert etag_parts(head["ETag"]) == len(part_sizes), key
        sizes = [
            client.head_object(Bucket=bucket_name, Key=key, PartNumber=i)["ContentLength"]
            for i in range(1, len(part_sizes) + 1)
        ]
        assert sizes == part_sizes, key

    @staticmethod
    def assert_s3_error(status_code: int, error_code: Optional[str], func) -> ClientError:
        with pytest.raises(ClientError) as exc:
            func()
        response = exc.value.response
        assert response["ResponseMetadata"]["HTTPStatusCode"] == status_code
        if error_code is not None:
            assert response["Error"]["Code"] == error_code
        return exc.value

    @staticmethod
    def put_multipart(client: Any, bucket_name: str, key: str, data: bytes, sse_c: bool) -> None:
        """일반 클라이언트로 파트 크기대로 멀티파트 업로드한다 (다운로드 테스트 준비용)"""
        extra = SSE_C_ARGS if sse_c else {}
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=key, **extra)["UploadId"]
        parts = []
        for offset in range(0, len(data), PART_SIZE):
            part_number = len(parts) + 1
            response = client.upload_part(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_id,
                PartNumber=part_number,
                Body=data[offset:offset + PART_SIZE],
                **extra,
            )
            parts.append({"PartNumber": part_number, "ETag": response["ETag"]})
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_id,
            MultipartUpload={"Parts": parts},
            **extra,
        )

    @staticmethod
    def unlock_all(client: Any, bucket_name: str) -> None:
        """모든 버전의 Legal Hold 를 풀고 GOVERNANCE 를 우회해 지운다"""
        for version in client.list_object_versions(Bucket=bucket_name).get("Versions", []):
            try:
                client.put_object_legal_hold(
                    Bucket=bucket_name,
                    Key=version["Key"],
                    VersionId=version["VersionId"],
                    LegalHold={"Status": "OFF"},
                )
            except ClientError:
                pass  # Legal Hold 를 건 적이 없으면 무시한다
            client.delete_object(
                Bucket=bucket_name,
                Key=version["Key"],
                VersionId=version["VersionId"],
                BypassGovernanceRetention=True,
            )

    # endregion

    # region 멀티파트 시작 기준·파트 분할

    @pytest.mark.tag("AutoMultipart")
    def test_transfer_upload_below_threshold(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 1)
        key = "below"
        data = random_bytes(THRESHOLD - 1)

        # 기준값보다 작으면 단일 PutObject 로 올라간다
        self.upload(self.get_transfer_client(), bucket_name, key, data)
        self.check_parts(client, bucket_name, key, [])
        self.check_content(client, bucket_name, key, data)

    @pytest.mark.tag("AutoMultipart")
    def test_transfer_upload_at_threshold(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 2)
        key = "at"
        data = random_bytes(THRESHOLD)

        # s3transfer 는 기준값과 같으면 멀티파트(5 + 3 MiB)로 올린다 (size >= multipart_threshold).
        # Java 멀티파트 클라이언트는 단일 PutObject 로 올린다
        self.upload(self.get_transfer_client(), bucket_name, key, data)
        self.check_parts(client, bucket_name, key, [PART_SIZE, THRESHOLD - PART_SIZE])
        self.check_content(client, bucket_name, key, data)

    @pytest.mark.tag("AutoMultipart")
    def test_transfer_upload_above_threshold(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 3)
        key = "above"
        data = random_bytes(THRESHOLD + 1)

        self.upload(self.get_transfer_client(), bucket_name, key, data)
        self.check_parts(client, bucket_name, key, [PART_SIZE, THRESHOLD + 1 - PART_SIZE])
        self.check_content(client, bucket_name, key, data)

    @pytest.mark.tag("AutoMultipart")
    def test_transfer_upload_last_part_short(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 4)
        key = "short"
        data = random_bytes(MULTIPART_SIZE)

        # 파트 크기의 배수가 아니면 마지막 파트만 짧다
        self.upload(self.get_transfer_client(), bucket_name, key, data)
        self.check_parts(client, bucket_name, key, [PART_SIZE, PART_SIZE, MULTIPART_SIZE - 2 * PART_SIZE])
        self.check_content(client, bucket_name, key, data)

    @pytest.mark.tag("AutoMultipart")
    def test_transfer_upload_part_size_multiple(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 5)
        key = "multiple"
        data = random_bytes(3 * PART_SIZE)

        # 파트 크기의 배수면 모든 파트 크기가 같다
        self.upload(self.get_transfer_client(), bucket_name, key, data)
        self.check_parts(client, bucket_name, key, [PART_SIZE, PART_SIZE, PART_SIZE])
        self.check_content(client, bucket_name, key, data)

    @pytest.mark.tag("AutoMultipart")
    def test_transfer_upload_empty(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 6)
        key = "empty"

        self.upload(self.get_transfer_client(), bucket_name, key, b"")
        self.check_parts(client, bucket_name, key, [])
        assert client.head_object(Bucket=bucket_name, Key=key)["ContentLength"] == 0

    @pytest.mark.tag("ERROR")
    def test_transfer_upload_no_such_bucket(self):
        bucket_name = self.get_new_bucket_name_only(7)
        tm = self.get_transfer_client()

        # 단일 PutObject 와 멀티파트(CreateMultipartUpload) 모두 404 NoSuchBucket
        self.assert_s3_error(404, md.NO_SUCH_BUCKET, lambda: self.upload(tm, bucket_name, "single", random_bytes(100)))
        self.assert_s3_error(
            404, md.NO_SUCH_BUCKET, lambda: self.upload(tm, bucket_name, "multipart", random_bytes(THRESHOLD + 1))
        )

    @pytest.mark.tag("AutoMultipart")
    def test_transfer_upload_stream(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 8)
        key = "stream"
        data = random_bytes(MULTIPART_SIZE)

        # 길이를 모르는 본문도 파트 크기로 나눠 올린다
        self.upload(self.get_transfer_client(), bucket_name, key, UnknownLengthStream(data))
        self.check_parts(client, bucket_name, key, [PART_SIZE, PART_SIZE, MULTIPART_SIZE - 2 * PART_SIZE])
        self.check_content(client, bucket_name, key, data)

    # endregion

    # region 헤더 전달

    @pytest.mark.tag("Header")
    def test_transfer_upload_metadata(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 9)
        key = "metadata"
        metadata = {"x-test-a": "value-a", "x-test-b": "value-b"}

        self.upload(
            self.get_transfer_client(),
            bucket_name,
            key,
            random_bytes(MULTIPART_SIZE),
            {
                "Metadata": metadata,
                "ContentType": "text/x-transfer",
                "CacheControl": "max-age=60",
                "ContentDisposition": "attachment",
            },
        )

        # CreateMultipartUpload 로 넘어간 헤더가 최종 오브젝트에 남는다
        head = client.head_object(Bucket=bucket_name, Key=key)
        assert etag_parts(head["ETag"]) == 3
        assert head["Metadata"] == metadata
        assert head["ContentType"] == "text/x-transfer"
        assert head["CacheControl"] == "max-age=60"
        assert head["ContentDisposition"] == "attachment"

    @pytest.mark.tag("Header")
    def test_transfer_upload_tagging(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 10)
        key = "tagging"

        self.upload(self.get_transfer_client(), bucket_name, key, random_bytes(MULTIPART_SIZE), {"Tagging": "a=1&b=2"})
        assert etag_parts(client.head_object(Bucket=bucket_name, Key=key)["ETag"]) == 3

        tags = client.get_object_tagging(Bucket=bucket_name, Key=key)["TagSet"]
        assert {tag["Key"]: tag["Value"] for tag in tags} == {"a": "1", "b": "2"}

    @pytest.mark.tag("Header")
    def test_transfer_upload_acl(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 11, "ObjectWriter", None)
        key = "acl"
        data = random_bytes(MULTIPART_SIZE)

        self.upload(self.get_transfer_client(), bucket_name, key, data, {"ACL": "public-read"})
        assert etag_parts(client.head_object(Bucket=bucket_name, Key=key)["ETag"]) == 3

        # public-read 가 CreateMultipartUpload 로 넘어가 AllUsers READ 가 붙는다
        grants = client.get_object_acl(Bucket=bucket_name, Key=key)["Grants"]
        assert any(
            grant["Grantee"].get("Type") == "Group"
            and grant["Grantee"].get("URI") == md.ALL_USERS
            and grant["Permission"] == "READ"
            for grant in grants
        ), grants
        self.check_content(self.get_public_client(), bucket_name, key, data)

    @pytest.mark.tag("Header")
    def test_transfer_upload_sse_s3(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 12)
        key = "sse-s3"
        data = random_bytes(MULTIPART_SIZE)

        self.upload(self.get_transfer_client(), bucket_name, key, data, {"ServerSideEncryption": "AES256"})

        head = client.head_object(Bucket=bucket_name, Key=key)
        assert etag_parts(head["ETag"]) == 3
        assert head["ServerSideEncryption"] == "AES256"
        self.check_content(client, bucket_name, key, data)

    @pytest.mark.tag("Header")
    def test_transfer_upload_sse_c(self):
        client = self.get_client_https()
        bucket_name = self.create_bucket(client, 13)
        self.unblock_sse_c(bucket_name)
        key = "sse-c"
        data = random_bytes(MULTIPART_SIZE)

        # SSE-C 헤더는 CreateMultipartUpload 뿐 아니라 UploadPart·CompleteMultipartUpload 에도 붙어야 한다
        self.upload(self.get_transfer_client(True), bucket_name, key, data, dict(SSE_C_ARGS))

        response = client.get_object(Bucket=bucket_name, Key=key, **SSE_C_ARGS)
        assert etag_parts(response["ETag"]) == 3
        assert response["SSECustomerAlgorithm"] == SSE_CUSTOMER_ALGORITHM
        assert response["Body"].read() == data

        # 키 없이 받으면 400
        self.assert_s3_error(400, md.INVALID_REQUEST, lambda: client.get_object(Bucket=bucket_name, Key=key))

    @pytest.mark.tag("Header")
    def test_transfer_upload_object_lock(self):
        client = self.get_client()
        bucket_name = self.get_new_bucket_name(14)
        client.create_bucket(Bucket=bucket_name, ObjectLockEnabledForBucket=True)
        key = "lock"
        retain_until = (datetime.now(timezone.utc) + timedelta(days=1)).replace(microsecond=0)

        try:
            self.upload(
                self.get_transfer_client(),
                bucket_name,
                key,
                random_bytes(MULTIPART_SIZE),
                {
                    "ObjectLockMode": "GOVERNANCE",
                    "ObjectLockRetainUntilDate": retain_until,
                    "ObjectLockLegalHoldStatus": "ON",
                },
            )
            assert etag_parts(client.head_object(Bucket=bucket_name, Key=key)["ETag"]) == 3

            retention = client.get_object_retention(Bucket=bucket_name, Key=key)["Retention"]
            assert retention["Mode"] == "GOVERNANCE"
            assert retention["RetainUntilDate"] == retain_until
            assert client.get_object_legal_hold(Bucket=bucket_name, Key=key)["LegalHold"]["Status"] == "ON"
        finally:
            self.unlock_all(client, bucket_name)

    # endregion

    # region 체크섬

    @pytest.mark.tag("Checksum")
    def test_transfer_upload_checksum_default(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 16)
        single = random_bytes(THRESHOLD - 1)
        multipart = random_bytes(MULTIPART_SIZE)
        tm = self.get_transfer_client()

        # 알고리즘을 주지 않아도 CRC32 로 올라간다
        self.upload(tm, bucket_name, "single", single)
        head = client.head_object(Bucket=bucket_name, Key="single", ChecksumMode="ENABLED")
        assert head["ChecksumCRC32"] == checksum_of("CRC32", single)
        assert head["ChecksumType"] == "FULL_OBJECT"

        # 멀티파트는 파트별 CRC32 를 모아 COMPOSITE 로 완료한다
        self.upload(tm, bucket_name, "multipart", multipart)
        head = client.head_object(Bucket=bucket_name, Key="multipart", ChecksumMode="ENABLED")
        assert head["ChecksumType"] == "COMPOSITE"
        assert head["ChecksumCRC32"] == composite_checksum("CRC32", multipart, PART_SIZE)

    @pytest.mark.tag("Checksum")
    def test_transfer_upload_checksum_algorithm(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 17)
        data = random_bytes(MULTIPART_SIZE)
        tm = self.get_transfer_client()

        for algorithm in TRANSFER_ALGORITHMS:
            key = f"multipart/{algorithm}"
            self.upload(tm, bucket_name, key, data, {"ChecksumAlgorithm": algorithm})

            # COMPOSITE 를 지원하지 않는 CRC64NVME 만 FULL_OBJECT 로 완료한다
            head = client.head_object(Bucket=bucket_name, Key=key, ChecksumMode="ENABLED")
            assert etag_parts(head["ETag"]) == 3, key
            if algorithm == "CRC64NVME":
                assert head["ChecksumType"] == "FULL_OBJECT", key
                assert checksum.get_checksum(head, algorithm) == checksum_of(algorithm, data), key
            else:
                assert head["ChecksumType"] == "COMPOSITE", key
                assert checksum.get_checksum(head, algorithm) == composite_checksum(algorithm, data, PART_SIZE), key

    # endregion

    # region 다운로드

    @pytest.mark.tag("Download")
    def test_transfer_download_sizes(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 18)
        tm = self.get_transfer_client()

        # 단일 PutObject 로 올린 오브젝트를 크기별로 받는다
        for size in [0, 1, PART_SIZE - 1, PART_SIZE, PART_SIZE + 1, MULTIPART_SIZE]:
            key = f"size-{size}"
            data = random_bytes(size)
            client.put_object(Bucket=bucket_name, Key=key, Body=data)
            assert self.download(tm, bucket_name, key) == data, key

    @pytest.mark.tag("Download")
    def test_transfer_download_multipart_object(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 19)
        key = "multipart"
        data = random_bytes(MULTIPART_SIZE)
        self.put_multipart(client, bucket_name, key, data, False)
        assert client.head_object(Bucket=bucket_name, Key=key, PartNumber=1)["PartsCount"] == 3

        # s3transfer 는 멀티파트 오브젝트도 파트 크기 단위 Range 요청으로 나눠 받는다
        assert self.download(self.get_transfer_client(), bucket_name, key) == data

    @pytest.mark.tag("Download")
    def test_transfer_download_range_parallel(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 20)
        key = "range"
        data = random_bytes(MULTIPART_SIZE)
        client.put_object(Bucket=bucket_name, Key=key, Body=data)

        # 단일 PutObject 로 올린 오브젝트를 파트 크기 단위 Range 요청으로 나눠 받는다
        assert self.download(self.get_transfer_client(), bucket_name, key) == data

    @pytest.mark.tag("ERROR")
    def test_transfer_download_not_found(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 21)

        # s3transfer 는 HeadObject 로 크기를 먼저 보므로 본문 없는 404 다 (에러 코드 없음)
        self.assert_s3_error(404, None, lambda: self.download(self.get_transfer_client(), bucket_name, "missing"))

    @pytest.mark.tag("Download")
    def test_transfer_download_sse_c(self):
        client = self.get_client_https()
        bucket_name = self.create_bucket(client, 22)
        self.unblock_sse_c(bucket_name)
        key = "sse-c"
        data = random_bytes(MULTIPART_SIZE)
        self.put_multipart(client, bucket_name, key, data, True)

        # Range 요청마다 SSE-C 헤더를 붙여야 받을 수 있다
        assert self.download(self.get_transfer_client(True), bucket_name, key, dict(SSE_C_ARGS)) == data

    # endregion

    # region 실패 정리

    @pytest.mark.tag("Abort")
    def test_transfer_upload_abort_on_failure(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 23)
        key = "abort"
        data = random_bytes(MULTIPART_SIZE)

        # 7 MiB 지점에서 읽기가 실패하는 본문. 두 번째 파트를 만드는 중에 실패한다
        with pytest.raises(Exception):
            self.upload(self.get_transfer_client(), bucket_name, key, FailingStream(data, 7 * md.MB))

        # 실패하면 AbortMultipartUpload 로 진행 중인 업로드를 지운다
        assert client.list_multipart_uploads(Bucket=bucket_name).get("Uploads", []) == []
        self.assert_s3_error(404, None, lambda: client.head_object(Bucket=bucket_name, Key=key))

    # endregion

    # region 조건부 쓰기

    @pytest.mark.tag("Conditional")
    @pytest.mark.skip(reason="s3transfer 0.19.0 은 업로드 ExtraArgs 에 IfNoneMatch 를 허용하지 않는다")
    def test_transfer_upload_if_none_match(self):
        pass

    @pytest.mark.tag("Conditional")
    @pytest.mark.skip(reason="s3transfer 0.19.0 은 업로드 ExtraArgs 에 IfMatch 를 허용하지 않는다")
    def test_transfer_upload_if_match(self):
        pass

    @pytest.mark.tag("Conditional")
    @pytest.mark.skip(reason="s3transfer 0.19.0 은 업로드 ExtraArgs 에 IfNoneMatch 를 허용하지 않는다")
    def test_transfer_upload_if_none_match_single(self):
        pass

    # endregion

    # region 전체 객체 체크섬

    @pytest.mark.tag("Checksum")
    def test_transfer_upload_checksum_full_object(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 27)
        key = "full-object"
        data = random_bytes(MULTIPART_SIZE)
        crc32 = checksum_of("CRC32", data)

        # 미리 계산한 전체 CRC32 를 주면 FULL_OBJECT 로 완료한다 (s3transfer 가 ChecksumType 을 붙인다)
        self.upload(self.get_transfer_client(), bucket_name, key, data, {"ChecksumCRC32": crc32})

        head = client.head_object(Bucket=bucket_name, Key=key, ChecksumMode="ENABLED")
        assert etag_parts(head["ETag"]) == 3
        assert head["ChecksumType"] == "FULL_OBJECT"
        assert head["ChecksumCRC32"] == crc32

    @pytest.mark.tag("Checksum")
    def test_transfer_upload_checksum_mismatch(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 28)
        key = "mismatch"
        data = random_bytes(MULTIPART_SIZE)
        wrong = checksum_of("CRC32", random_bytes(100))

        # 틀린 전체 CRC32 는 CompleteMultipartUpload 에서 400 이고 오브젝트가 생기지 않는다
        self.assert_s3_error(
            400,
            None,
            lambda: self.upload(self.get_transfer_client(), bucket_name, key, data, {"ChecksumCRC32": wrong}),
        )
        self.assert_s3_error(404, None, lambda: client.head_object(Bucket=bucket_name, Key=key))

    # endregion

    # region 다운로드 옵션

    @pytest.mark.tag("Download")
    @pytest.mark.skip(reason="s3transfer 0.19.0 은 다운로드 ExtraArgs 에 IfMatch 를 허용하지 않는다")
    def test_transfer_download_if_match(self):
        pass

    @pytest.mark.tag("Download")
    def test_transfer_download_version(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 30)
        client.put_bucket_versioning(Bucket=bucket_name, VersioningConfiguration={"Status": "Enabled"})
        key = "version"
        first = random_bytes(MULTIPART_SIZE)
        self.put_multipart(client, bucket_name, key, first, False)
        version_id = client.head_object(Bucket=bucket_name, Key=key)["VersionId"]
        second = random_bytes(PART_SIZE + 1)
        client.put_object(Bucket=bucket_name, Key=key, Body=second)
        tm = self.get_transfer_client()

        # 버전을 지정하면 이전 버전(멀티파트)을, 안 하면 최신 버전을 받는다
        assert self.download(tm, bucket_name, key, {"VersionId": version_id}) == first
        assert self.download(tm, bucket_name, key) == second

    @pytest.mark.tag("Download")
    @pytest.mark.skip(reason="s3transfer 0.19.0 다운로드는 전체 오브젝트만 받고 Range 를 허용하지 않는다")
    def test_transfer_download_user_range(self):
        pass

    @pytest.mark.tag("Download")
    def test_transfer_download_checksum_validation(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 32)
        single = random_bytes(THRESHOLD - 1)
        multipart = random_bytes(MULTIPART_SIZE)
        tm = self.get_transfer_client()

        # CRC32 로 올린 단일·멀티파트 오브젝트를 응답 체크섬 검증을 켜고 받는다
        self.upload(tm, bucket_name, "single", single, {"ChecksumAlgorithm": "CRC32"})
        self.upload(tm, bucket_name, "multipart", multipart, {"ChecksumAlgorithm": "CRC32"})
        assert self.download(tm, bucket_name, "single", {"ChecksumMode": "ENABLED"}) == single
        assert self.download(tm, bucket_name, "multipart", {"ChecksumMode": "ENABLED"}) == multipart

    # endregion

    # region 취소·외부 중단

    @pytest.mark.tag("Abort")
    def test_transfer_upload_cancel(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 33)
        key = "cancel"
        data = random_bytes(MULTIPART_SIZE)
        future_box: List[Any] = []

        def cancel() -> None:
            wait_upload_id(client, bucket_name, key)
            while not future_box:
                time.sleep(0.01)
            future_box[0].cancel()

        # 두 번째 파트를 읽을 때(7 MiB 를 걸친 읽기) 사용자가 업로드를 취소한다
        with TransferManager(self.get_transfer_client(), TRANSFER_CONFIG) as manager:
            future = manager.upload(HookStream(data, 7 * md.MB, cancel), bucket_name, key)
            future_box.append(future)
            with pytest.raises(Exception):
                future.result()

        # 취소하면 오브젝트는 생기지 않고 진행 중인 멀티파트 업로드도 지운다
        assert remaining_uploads(client, bucket_name, 0) == 0
        self.assert_s3_error(404, None, lambda: client.head_object(Bucket=bucket_name, Key=key))

    @pytest.mark.tag("Abort")
    def test_transfer_upload_aborted_externally(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 34)
        key = "aborted"
        data = random_bytes(MULTIPART_SIZE)

        def abort() -> None:
            upload_id = wait_upload_id(client, bucket_name, key)
            wait_parts(client, bucket_name, key, upload_id, 2)
            client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id)

        # 세 번째 파트를 읽기 전(10 MiB)에 앞의 두 파트가 다 올라가기를 기다렸다가 다른 클라이언트가 업로드를 중단한다.
        # 보내는 중인 파트가 없어야 연결이 끊기지 않고, 세 번째 UploadPart 가 404 NoSuchUpload 로 실패한다
        self.assert_s3_error(
            404,
            md.NO_SUCH_UPLOAD,
            lambda: self.upload(self.get_transfer_client(), bucket_name, key, HookStream(data, 2 * PART_SIZE, abort)),
        )

        assert remaining_uploads(client, bucket_name, 0) == 0
        self.assert_s3_error(404, None, lambda: client.head_object(Bucket=bucket_name, Key=key))

    # endregion
