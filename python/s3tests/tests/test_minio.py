"""MinIO Python SDK 로 보는 호환성 테스트.

MinIO SDK 는 Last-Modified 를 IMF-fixdate(29자, 두 자리 일자)로만 읽는다. 한 자리 일자("Sun, 1 Nov 2026 ...")를
받으면 stat_object / fget_object 가 ValueError 로 실패한다. boto3 는 느슨하게 읽어서 이 문제를 드러내지 못한다.
"""

from __future__ import annotations

import io
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

import pytest
import requests
from minio import Minio
from minio.commonconfig import CopySource
from minio.error import S3Error

from s3tests.data import backend_headers as bh
from s3tests.test_base import S3TestBase

# 일자가 한 자리인 시각
SINGLE_DIGIT_DAY = datetime(2026, 11, 1, 0, 35, 33, tzinfo=timezone.utc)
PART_SIZE = 5 * 1024 * 1024


class TestMinio(S3TestBase):
    def get_minio_client(self) -> Minio:
        endpoint = urlsplit(self._endpoint_url(self.config.is_secure))
        user = self.config.main_user
        return Minio(
            endpoint.netloc,
            access_key=user.access_key,
            secret_key=user.secret_key,
            secure=endpoint.scheme == "https",
            region=self.config.region_name or "us-east-1",
        )

    @staticmethod
    def _put(client: Minio, bucket_name: str, key: str, body: bytes) -> None:
        client.put_object(bucket_name, key, io.BytesIO(body), len(body))

    @staticmethod
    def _read(client: Minio, bucket_name: str, key: str, **kwargs) -> bytes:
        response = client.get_object(bucket_name, key, **kwargs)
        try:
            return response.read()
        finally:
            response.close()
            response.release_conn()

    def _create_single_digit_day_object(self, key: str, body: bytes) -> str:
        """Backend 복제 Copy 로 수정 시각이 1일인 오브젝트를 만든다. 언제 돌려도 한 자리 일자를 확인할 수 있다."""
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client)
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        source_key = key + "-source"
        version_id = client.put_object(Bucket=bucket_name, Key=source_key, Body=body)["VersionId"]

        nano = int(SINGLE_DIGIT_DAY.timestamp()) * 1_000_000_000
        headers = {
            bh.IFS_VERSION_ID: version_id,
            # InfiniStor 정렬 키: 2^63 - 나노초
            "x-ifs-timestamp": str(2**63 - nano),
        }
        self.backend_call_with_headers(
            backend_client,
            "CopyObject",
            headers,
            lambda: backend_client.copy_object(
                CopySource={"Bucket": bucket_name, "Key": source_key, "VersionId": version_id},
                Bucket=bucket_name,
                Key=key,
            ),
        )
        if client.head_object(Bucket=bucket_name, Key=key)["LastModified"] != SINGLE_DIGIT_DAY:
            pytest.skip("x-ifs-timestamp 로 수정 시각을 지정할 수 없는 서버")
        return bucket_name

    @pytest.mark.tag("RFC7231")
    def test_minio_stat_object_single_digit_day(self):
        """수정일이 1일인 오브젝트의 Last-Modified 를 MinIO SDK 가 읽을 수 있다"""
        self.skip_if_aws()
        key = "test_minio_stat_object_single_digit_day"
        bucket_name = self._create_single_digit_day_object(key, b"bar")

        assert self.get_minio_client().stat_object(bucket_name, key).last_modified == SINGLE_DIGIT_DAY

    @pytest.mark.tag("RFC7231")
    def test_minio_fget_object_single_digit_day(self, tmp_path):
        """수정일이 1일인 오브젝트를 fget_object 로 받을 수 있다 (안에서 stat_object 를 부른다)"""
        self.skip_if_aws()
        key = "test_minio_fget_object_single_digit_day"
        bucket_name = self._create_single_digit_day_object(key, b"bar")

        target = tmp_path / "object"
        self.get_minio_client().fget_object(bucket_name, key, str(target))
        assert target.read_bytes() == b"bar"

    @pytest.mark.tag("Object")
    def test_minio_put_get_object(self):
        """MinIO SDK 로 올린 오브젝트의 본문·크기·메타데이터가 그대로다"""
        bucket_name = self.create_bucket()
        client = self.get_minio_client()
        key = "한글 폴더/put get+object.txt"
        body = "가나다 utf-8".encode("utf-8")

        result = client.put_object(
            bucket_name, key, io.BytesIO(body), len(body), content_type="text/plain", metadata={"foo": "bar"}
        )
        stat = client.stat_object(bucket_name, key)
        assert stat.size == len(body)
        assert stat.etag == result.etag
        assert stat.content_type == "text/plain"
        assert stat.metadata["x-amz-meta-foo"] == "bar"
        assert self._read(client, bucket_name, key) == body

    @pytest.mark.tag("Object")
    def test_minio_get_object_range(self):
        """offset·length 로 일부만 읽는다"""
        bucket_name = self.create_bucket()
        client = self.get_minio_client()
        key = "test_minio_get_object_range"
        self._put(client, bucket_name, key, b"0123456789")

        assert self._read(client, bucket_name, key, offset=2, length=4) == b"2345"

    @pytest.mark.tag("Multipart")
    def test_minio_multipart_fput_fget_object(self, tmp_path):
        """파트 크기를 넘는 파일을 멀티파트로 올리고 그대로 내려받는다"""
        bucket_name = self.create_bucket()
        client = self.get_minio_client()
        key = "test_minio_multipart_fput_fget_object"
        body = bytes(range(256)) * ((2 * PART_SIZE + 1024) // 256)
        source, target = tmp_path / "source", tmp_path / "target"
        source.write_bytes(body)

        result = client.fput_object(bucket_name, key, str(source), part_size=PART_SIZE)
        assert result.etag.endswith("-3")
        client.fget_object(bucket_name, key, str(target))
        assert target.read_bytes() == body

    @pytest.mark.tag("List")
    def test_minio_list_objects(self):
        """prefix 와 재귀 여부에 따라 목록이 나온다"""
        bucket_name = self.create_bucket()
        client = self.get_minio_client()
        for key in ("a/1", "a/b/2", "c"):
            self._put(client, bucket_name, key, b"bar")

        # SDK 는 한 페이지에서 오브젝트를 먼저, 공통 접두사를 나중에 준다
        assert {o.object_name for o in client.list_objects(bucket_name)} == {"a/", "c"}
        objects = list(client.list_objects(bucket_name, prefix="a/", recursive=True))
        assert [o.object_name for o in objects] == ["a/1", "a/b/2"]
        assert all(o.size == 3 and o.last_modified is not None for o in objects)

    @pytest.mark.tag("Copy")
    def test_minio_copy_object(self):
        """서버 쪽 복사 뒤 본문이 같다"""
        bucket_name = self.create_bucket()
        client = self.get_minio_client()
        self._put(client, bucket_name, "source", b"bar")

        client.copy_object(bucket_name, "target", CopySource(bucket_name, "source"))
        assert self._read(client, bucket_name, "target") == b"bar"

    @pytest.mark.tag("Presigned")
    def test_minio_presigned_get_put_object(self):
        """MinIO SDK 가 만든 presigned URL 로 올리고 내려받는다"""
        bucket_name = self.create_bucket()
        client = self.get_minio_client()
        key = "test_minio_presigned_get_put_object"
        expires = timedelta(minutes=5)

        put_url = client.presigned_put_object(bucket_name, key, expires=expires)
        assert requests.put(put_url, data=b"bar", timeout=60).status_code == 200
        response = requests.get(client.presigned_get_object(bucket_name, key, expires=expires), timeout=60)
        assert response.status_code == 200
        assert response.content == b"bar"

    @pytest.mark.tag("ERROR")
    def test_minio_remove_object_no_such_key(self):
        """지운 오브젝트를 읽으면 NoSuchKey 가 난다"""
        bucket_name = self.create_bucket()
        client = self.get_minio_client()
        key = "test_minio_remove_object_no_such_key"
        self._put(client, bucket_name, key, b"bar")
        client.remove_object(bucket_name, key)

        with pytest.raises(S3Error) as exc_info:
            self._read(client, bucket_name, key)
        assert exc_info.value.code == "NoSuchKey"
