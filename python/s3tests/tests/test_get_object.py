"""GetObject tests ported from Java testV2/GetObject.java."""

from __future__ import annotations

import gzip
import hashlib
import re
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

import pytest
from botocore.exceptions import ClientError

from s3tests.data import main_data as md
from s3tests.test_base import S3TestBase
from s3tests.utils import checksum, utils

PAST_DATE = datetime(1994, 9, 29, 19, 43, 31, tzinfo=timezone.utc)
FUTURE_DATE = datetime(2100, 9, 29, 19, 43, 31, tzinfo=timezone.utc)


class TestGetObject(S3TestBase):
    @pytest.mark.tag("ERROR")
    def test_object_read_not_exist(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 1)
        with pytest.raises(ClientError) as exc_info:
            client.get_object(Bucket=bucket_name, Key="test_object_read_not_exist")
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
        assert exc_info.value.response["Error"]["Code"] == md.NO_SUCH_KEY

    @pytest.mark.tag("IfMatch")
    def test_get_object_if_match_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 2)
        key = "test_get_object_if_match_good"
        etag = client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")["ETag"]
        response = client.get_object(Bucket=bucket_name, Key=key, IfMatch=etag)
        assert self.get_body(response) == "bar"

    @pytest.mark.tag("IfMatch")
    def test_get_object_if_match_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 3)
        key = "test_get_object_if_match_failed"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        with pytest.raises(ClientError) as exc_info:
            client.get_object(Bucket=bucket_name, Key=key, IfMatch="ABCDEFGHIJKLMNOPQRSTUVWXYZ")
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412
        assert exc_info.value.response["Error"]["Code"] == md.PRECONDITION_FAILED

    @pytest.mark.tag("IfNoneMatch")
    def test_get_object_if_none_match_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 4)
        key = "test_get_object_if_none_match_good"
        etag = client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")["ETag"]
        with pytest.raises(ClientError) as exc_info:
            client.get_object(Bucket=bucket_name, Key=key, IfNoneMatch=etag)
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 304
        assert exc_info.value.response.get("Error", {}).get("Code") in (None, "", "304")

    @pytest.mark.tag("IfNoneMatch")
    def test_get_object_if_none_match_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 5)
        key = "test_get_object_if_none_match_failed"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        response = client.get_object(Bucket=bucket_name, Key=key, IfNoneMatch="ABCDEFGHIJKLMNOPQRSTUVWXYZ")
        assert self.get_body(response) == "bar"

    @pytest.mark.tag("IfModifiedSince")
    def test_get_object_if_modified_since_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 6)
        key = "test_get_object_if_modified_since_good"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        response = client.get_object(Bucket=bucket_name, Key=key, IfModifiedSince=PAST_DATE)
        assert self.get_body(response) == "bar"

    @pytest.mark.tag("IfModifiedSince")
    def test_get_object_if_modified_since_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 7)
        key = "test_get_object_if_modified_since_failed"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        response = client.get_object(Bucket=bucket_name, Key=key)
        after = response["LastModified"] + timedelta(seconds=1)
        self.delay(1000)
        with pytest.raises(ClientError) as exc_info:
            client.get_object(Bucket=bucket_name, Key=key, IfModifiedSince=after)
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 304
        assert exc_info.value.response.get("Error", {}).get("Code") in (None, "", "304")

    @pytest.mark.tag("ifUnmodifiedSince")
    def test_get_object_if_unmodified_since_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 8)
        key = "test_get_object_if_unmodified_since_good"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        with pytest.raises(ClientError) as exc_info:
            client.get_object(Bucket=bucket_name, Key=key, IfUnmodifiedSince=PAST_DATE)
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412
        assert exc_info.value.response["Error"]["Code"] == md.PRECONDITION_FAILED

    @pytest.mark.tag("ifUnmodifiedSince")
    def test_get_object_if_unmodified_since_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 9)
        key = "test_get_object_if_unmodified_since_failed"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        response = client.get_object(Bucket=bucket_name, Key=key, IfUnmodifiedSince=FUTURE_DATE)
        assert self.get_body(response) == "bar"

    @pytest.mark.tag("IfMatch")
    def test_get_object_if_match_with_if_unmodified_since(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 10)
        key = "test_get_object_if_match_with_if_unmodified_since"
        etag = client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")["ETag"]
        response = client.get_object(
            Bucket=bucket_name,
            Key=key,
            IfMatch=etag,
            IfUnmodifiedSince=PAST_DATE,
        )
        assert self.get_body(response) == "bar"

    @pytest.mark.tag("IfNoneMatch")
    def test_get_object_if_none_match_with_if_modified_since(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 11)
        key = "test_get_object_if_none_match_with_if_modified_since"
        etag = client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")["ETag"]
        with pytest.raises(ClientError) as exc_info:
            client.get_object(
                Bucket=bucket_name,
                Key=key,
                IfNoneMatch=etag,
                IfModifiedSince=PAST_DATE,
            )
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 304

    @pytest.mark.tag("IfMatch")
    @pytest.mark.tag("IfNoneMatch")
    def test_get_object_if_match_and_if_none_match(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 12)
        key = "test_get_object_if_match_and_if_none_match"
        etag = client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")["ETag"]
        with pytest.raises(ClientError) as exc_info:
            client.get_object(Bucket=bucket_name, Key=key, IfMatch=etag, IfNoneMatch=etag)
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 304
        assert exc_info.value.response.get("Error", {}).get("Code") in (None, "", "304")

    @pytest.mark.tag("IfMatch")
    @pytest.mark.tag("IfNoneMatch")
    def test_get_object_if_match_and_if_none_match_any(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 13)
        key = "test_get_object_if_match_and_if_none_match_any"
        etag = client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")["ETag"]
        with pytest.raises(ClientError) as exc_info:
            client.get_object(Bucket=bucket_name, Key=key, IfMatch=etag, IfNoneMatch="*")
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 304
        assert exc_info.value.response.get("Error", {}).get("Code") in (None, "", "304")

    @pytest.mark.tag("IfMatch")
    def test_head_object_if_match_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 14)
        key = "test_head_object_if_match_good"
        etag = client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")["ETag"]
        response = client.head_object(Bucket=bucket_name, Key=key, IfMatch=etag)
        assert response["ETag"] == etag

    @pytest.mark.tag("IfMatch")
    def test_head_object_if_match_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 15)
        key = "test_head_object_if_match_failed"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        with pytest.raises(ClientError) as exc_info:
            client.head_object(Bucket=bucket_name, Key=key, IfMatch="ABCDEFGHIJKLMNOPQRSTUVWXYZ")
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412

    @pytest.mark.tag("IfNoneMatch")
    def test_head_object_if_none_match_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 16)
        key = "test_head_object_if_none_match_good"
        etag = client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")["ETag"]
        with pytest.raises(ClientError) as exc_info:
            client.head_object(Bucket=bucket_name, Key=key, IfNoneMatch=etag)
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 304

    @pytest.mark.tag("IfNoneMatch")
    def test_head_object_if_none_match_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 17)
        key = "test_head_object_if_none_match_failed"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        response = client.head_object(Bucket=bucket_name, Key=key, IfNoneMatch="ABCDEFGHIJKLMNOPQRSTUVWXYZ")
        assert response["ContentLength"] == 3

    @pytest.mark.tag("IfModifiedSince")
    def test_head_object_if_modified_since_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 18)
        key = "test_head_object_if_modified_since_good"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        response = client.head_object(Bucket=bucket_name, Key=key, IfModifiedSince=PAST_DATE)
        assert response["ContentLength"] == 3

    @pytest.mark.tag("IfModifiedSince")
    def test_head_object_if_modified_since_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 19)
        key = "test_head_object_if_modified_since_failed"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        response = client.head_object(Bucket=bucket_name, Key=key)
        after = response["LastModified"] + timedelta(seconds=1)
        self.delay(1000)
        with pytest.raises(ClientError) as exc_info:
            client.head_object(Bucket=bucket_name, Key=key, IfModifiedSince=after)
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 304

    @pytest.mark.tag("ifUnmodifiedSince")
    def test_head_object_if_unmodified_since_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 20)
        key = "test_head_object_if_unmodified_since_good"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        with pytest.raises(ClientError) as exc_info:
            client.head_object(Bucket=bucket_name, Key=key, IfUnmodifiedSince=PAST_DATE)
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412

    @pytest.mark.tag("ifUnmodifiedSince")
    def test_head_object_if_unmodified_since_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 21)
        key = "test_head_object_if_unmodified_since_failed"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        response = client.head_object(Bucket=bucket_name, Key=key, IfUnmodifiedSince=FUTURE_DATE)
        assert response["ContentLength"] == 3

    @pytest.mark.tag("Range")
    def test_ranged_request_response_code(self):
        key = "test_ranged_request_response_code"
        content = "contentData"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 22)
        client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))
        response = client.get_object(Bucket=bucket_name, Key=key, Range="bytes=4-7")
        assert self.get_body(response) == content[4:8]
        assert response["ContentRange"] == "bytes 4-7/11"

    @pytest.mark.tag("Range")
    def test_ranged_big_request_response_code(self):
        key = "test_ranged_big_request_response_code"
        content = utils.random_text_to_long(8 * md.MB)
        client = self.get_client()
        bucket_name = self.create_bucket(client, 23)
        client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))
        response = client.get_object(Bucket=bucket_name, Key=key, Range="bytes=3145728-5242880")
        assert self.get_body(response) == content[3145728:5242881]
        assert response["ContentRange"] == "bytes 3145728-5242880/8388608"

    @pytest.mark.tag("Range")
    def test_ranged_request_skip_leading_bytes_response_code(self):
        key = "test_ranged_request_skip_leading_bytes_response_code"
        content = "contentData"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 24)
        client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))
        response = client.get_object(Bucket=bucket_name, Key=key, Range="bytes=4-")
        assert self.get_body(response) == content[4:]
        assert response["ContentRange"] == "bytes 4-10/11"

    @pytest.mark.tag("Range")
    def test_ranged_request_return_trailing_bytes_response_code(self):
        key = "test_ranged_request_return_trailing_bytes_response_code"
        content = "contentData"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 25)
        client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))
        response = client.get_object(Bucket=bucket_name, Key=key, Range="bytes=-7")
        assert self.get_body(response) == content[-7:]
        assert response["ContentRange"] == "bytes 4-10/11"

    @pytest.mark.tag("Range")
    def test_ranged_request_invalid_range(self):
        key = "test_ranged_request_invalid_range"
        content = "contentData"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 26)
        client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))
        with pytest.raises(ClientError) as exc_info:
            client.get_object(Bucket=bucket_name, Key=key, Range="bytes=40-50")
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 416
        assert exc_info.value.response["Error"]["Code"] == md.INVALID_RANGE

    @pytest.mark.tag("Range")
    def test_ranged_request_empty_object(self):
        key = "test_ranged_request_empty_object"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 27)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"")
        with pytest.raises(ClientError) as exc_info:
            client.get_object(Bucket=bucket_name, Key=key, Range="bytes=40-50")
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 416
        assert exc_info.value.response["Error"]["Code"] == md.INVALID_RANGE

    @pytest.mark.tag("Get")
    def test_get_object_many(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 28)
        key = "test_get_object_many"
        data = utils.random_text_to_long(15 * md.MB)
        client.put_object(Bucket=bucket_name, Key=key, Body=data.encode("utf-8"))
        self.check_content(bucket_name, key, data, 50)

    @pytest.mark.tag("Get")
    def test_range_object_many(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 29)
        key = "test_range_object_many"
        data = utils.random_text_to_long(15 * md.MB)
        client.put_object(Bucket=bucket_name, Key=key, Body=data.encode("utf-8"))
        self.check_content_using_random_range(bucket_name, key, data, 50)

    @pytest.mark.tag("Range")
    @pytest.mark.tag("checksum")
    def test_range_get_checksum(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 36)
        data = utils.random_text_to_long(5 * md.MB)

        for algorithm in checksum.ALL_ALGORITHMS:
            key = f"test_range_get_checksum/{algorithm}"
            params = {"Bucket": bucket_name, "Key": key, "Body": data.encode("utf-8")}
            checksum.apply_put_checksum_params(params, algorithm, data)
            response = client.put_object(**params)

            checksum.checksum_compare(algorithm, data, response)
            self.check_content_using_random_range(bucket_name, key, data, 50)

    @pytest.mark.tag("Header")
    def test_object_response_headers(self):
        key = "test_object_response_headers"
        client = self.get_client()
        bucket_name = self.create_objects_keys(client, 30, [key])
        response = client.get_object(
            Bucket=bucket_name,
            Key=key,
            ResponseCacheControl="no-cache",
            ResponseContentDisposition="bla",
            ResponseContentEncoding="aaa",
            ResponseContentLanguage="esperanto",
            ResponseContentType="foo/bar",
            ResponseExpires=datetime.now(timezone.utc),
        )
        assert response["CacheControl"] == "no-cache"
        assert response["ContentDisposition"] == "bla"
        assert response["ContentEncoding"] == "aaa"
        assert response["ContentLanguage"] == "esperanto"
        assert response["ContentType"] == "foo/bar"

    @pytest.mark.tag("Range")
    def test_multipart_object_range(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 31)
        key = "test_multipart_object_range"
        multipart_upload_data = self.complete_multipart_upload_data(client, bucket_name, key, 5 * md.MB, 5 * md.MB)
        response = client.get_object(Bucket=bucket_name, Key=key, PartNumber=1)
        body = self.get_body(response)
        assert body == multipart_upload_data.get_body()[: 5 * md.MB]

    @pytest.mark.tag("Get")
    def test_get_object_ignore(self):
        key = "test_get_object_ignore"
        client = self.get_client()
        bucket_name = self.create_objects_keys(client, 32, [key])
        response = client.get_object(Bucket=bucket_name, Key=key)
        assert response["ContentLength"] == len(key)

    @pytest.mark.tag("ERROR")
    def test_get_object_after_delete(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 33)
        key = "test_get_object_after_delete"
        body = "testContent"
        client.put_object(Bucket=bucket_name, Key=key, Body=body.encode("utf-8"))
        get_response = client.get_object(Bucket=bucket_name, Key=key)
        assert self.get_body(get_response) == body
        assert get_response["ContentLength"] == len(body)
        client.delete_object(Bucket=bucket_name, Key=key)
        with pytest.raises(ClientError) as exc_info:
            client.get_object(Bucket=bucket_name, Key=key)
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
        assert exc_info.value.response["Error"]["Code"] == md.NO_SUCH_KEY

    @pytest.mark.tag("ERROR")
    def test_get_object_after_delete_versioning(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 34)
        key = "test_get_object_after_delete_versioning"
        body = "testContent"
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        client.put_object(Bucket=bucket_name, Key=key, Body=body.encode("utf-8"))
        get_response = client.get_object(Bucket=bucket_name, Key=key)
        assert self.get_body(get_response) == body
        assert get_response["ContentLength"] == len(body)
        client.delete_object(Bucket=bucket_name, Key=key)
        with pytest.raises(ClientError) as exc_info:
            client.get_object(Bucket=bucket_name, Key=key)
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
        assert exc_info.value.response["Error"]["Code"] == md.NO_SUCH_KEY

    @pytest.mark.tag("Versioning")
    def test_get_object_delete_marker(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 35)
        key = "test_get_object_delete_marker"
        body = "testContent"
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        client.put_object(Bucket=bucket_name, Key=key, Body=body.encode("utf-8"))
        get_response = client.get_object(Bucket=bucket_name, Key=key)
        assert self.get_body(get_response) == body
        client.delete_object(Bucket=bucket_name, Key=key)
        list_response = client.list_object_versions(Bucket=bucket_name)
        versions = list_response.get("Versions", [])
        delete_markers = list_response.get("DeleteMarkers", [])
        assert len(delete_markers) == 1
        assert len(versions) == 1
        delete_marker = delete_markers[0]
        with pytest.raises(ClientError) as exc_info:
            client.get_object(Bucket=bucket_name, Key=key, VersionId=delete_marker["VersionId"])
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 405
        assert exc_info.value.response["Error"]["Code"] == md.METHOD_NOT_ALLOWED
        version = versions[0]
        response = client.get_object(Bucket=bucket_name, Key=key, VersionId=version["VersionId"])
        assert self.get_body(response) == body

    def _put_digits(self, client, test_id: int, key: str) -> str:
        """10바이트(0123456789) 오브젝트를 하나 넣은 버킷을 만든다."""
        bucket_name = self.create_bucket(client, test_id)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"0123456789")
        return bucket_name

    @pytest.mark.tag("ERROR")
    def test_get_object_bucket_not_exist(self):
        client = self.get_client()
        bucket_name = self.get_new_bucket_name_only(37)
        self.assert_client_error(lambda: client.get_object(Bucket=bucket_name, Key="key"), 404, md.NO_SUCH_BUCKET)
        # HEAD 는 본문이 없어 상태 코드만 온다
        self.assert_client_error(lambda: client.head_object(Bucket=bucket_name, Key="key"), 404, "404")

    @pytest.mark.tag("ERROR")
    def test_head_object_not_exist(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 38)
        self.assert_client_error(lambda: client.head_object(Bucket=bucket_name, Key="key"), 404, "404")

    @pytest.mark.tag("Access")
    def test_get_object_access_denied(self):
        key = "test_get_object_access_denied"
        client = self.get_client()
        bucket_name = self._put_digits(client, 39, key)
        for other_client in (self.get_alt_client(), self.get_public_client()):
            self.assert_client_error(
                lambda other_client=other_client: other_client.get_object(Bucket=bucket_name, Key=key),
                403,
                md.ACCESS_DENIED,
            )
            # 목록 권한이 없으면 없는 키도 404 가 아니라 403 이다
            self.assert_client_error(
                lambda other_client=other_client: other_client.get_object(Bucket=bucket_name, Key="not_exist"),
                403,
                md.ACCESS_DENIED,
            )
            self.assert_client_error(
                lambda other_client=other_client: other_client.head_object(Bucket=bucket_name, Key=key), 403, "403"
            )

    @pytest.mark.tag("Range")
    def test_ranged_request_ignored(self):
        key = "test_ranged_request_ignored"
        client = self.get_client()
        bucket_name = self._put_digits(client, 40, key)
        # 여러 구간, 잘못된 형식, 다른 단위, 뒤집힌 구간은 무시하고 전체를 200 으로 돌려준다
        for value in ("bytes=0-1,3-4", "bytes=abc", "items=0-1", "bytes=5-2"):
            response = client.get_object(Bucket=bucket_name, Key=key, Range=value)
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 200
            assert "ContentRange" not in response
            assert self.get_body(response) == "0123456789"

    @pytest.mark.tag("Range")
    def test_ranged_request_beyond_end(self):
        key = "test_ranged_request_beyond_end"
        client = self.get_client()
        bucket_name = self._put_digits(client, 41, key)
        # 끝이 크기를 넘으면 마지막 바이트까지로 잘린다
        response = client.get_object(Bucket=bucket_name, Key=key, Range="bytes=5-100")
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert response["ContentRange"] == "bytes 5-9/10"
        assert self.get_body(response) == "56789"

        # 뒤에서부터의 길이가 크기를 넘으면 전체를 206 으로 돌려준다
        response = client.get_object(Bucket=bucket_name, Key=key, Range="bytes=-100")
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert response["ContentRange"] == "bytes 0-9/10"
        assert self.get_body(response) == "0123456789"

        # 시작이 크기와 같거나, 뒤에서 0바이트를 요청하면 416
        for value in ("bytes=10-20", "bytes=-0"):
            self.assert_client_error(
                lambda value=value: client.get_object(Bucket=bucket_name, Key=key, Range=value),
                416,
                md.INVALID_RANGE,
            )

    @pytest.mark.tag("Range")
    def test_head_object_range(self):
        key = "test_head_object_range"
        client = self.get_client()
        bucket_name = self._put_digits(client, 42, key)
        response = client.head_object(Bucket=bucket_name, Key=key, Range="bytes=0-4")
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert response["ContentLength"] == 5
        assert response["ContentRange"] == "bytes 0-4/10"

    @pytest.mark.tag("PartNumber")
    def test_get_object_part_number(self):
        key = "test_get_object_part_number"
        client = self.get_client()
        bucket_name = self._put_digits(client, 43, key)
        # 멀티파트가 아닌 오브젝트는 1번 파트가 전체다
        response = client.get_object(Bucket=bucket_name, Key=key, PartNumber=1)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert response["ContentRange"] == "bytes 0-9/10"
        assert "PartsCount" not in response
        assert self.get_body(response) == "0123456789"

        response = client.head_object(Bucket=bucket_name, Key=key, PartNumber=1)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert response["ContentLength"] == 10

        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, PartNumber=2), 416, md.INVALID_PART_NUMBER
        )

    @pytest.mark.tag("PartNumber")
    def test_get_object_part_number_invalid(self):
        key = "test_get_object_part_number_invalid"
        client = self.get_client()
        bucket_name = self._put_digits(client, 44, key)
        # 파트 번호는 1~10000
        for part_number in (0, 10001):
            self.assert_client_error(
                lambda part_number=part_number: client.get_object(
                    Bucket=bucket_name, Key=key, PartNumber=part_number
                ),
                400,
                md.INVALID_ARGUMENT,
            )
        # Range 와 partNumber 는 함께 쓸 수 없다
        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, PartNumber=1, Range="bytes=0-1"),
            400,
            md.INVALID_REQUEST,
        )

    @pytest.mark.tag("Version")
    def test_get_object_version_id_unversioned(self):
        key = "test_get_object_version_id_unversioned"
        client = self.get_client()
        bucket_name = self._put_digits(client, 45, key)
        # 버저닝을 쓰지 않는 버킷의 오브젝트는 null 버전이다
        assert self.get_body(client.get_object(Bucket=bucket_name, Key=key, VersionId="null")) == "0123456789"
        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, VersionId="invalid"), 400, md.INVALID_ARGUMENT
        )
        self.assert_client_error(
            lambda: client.head_object(Bucket=bucket_name, Key=key, VersionId="invalid"), 400, "400"
        )

    @pytest.mark.tag("Version")
    def test_get_object_null_version_not_exist(self):
        key = "test_get_object_null_version_not_exist"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 46)
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        # 버저닝을 켠 뒤에 만든 오브젝트에는 null 버전이 없다
        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, VersionId="null"), 404, md.NO_SUCH_VERSION
        )
        self.assert_client_error(
            lambda: client.head_object(Bucket=bucket_name, Key=key, VersionId="null"), 404, "404"
        )

    @pytest.mark.tag("Header")
    def test_get_object_response_headers_anonymous(self):
        key = "test_get_object_response_headers_anonymous"
        client = self.get_client()
        bucket_name = self._put_digits(client, 47, key)
        # 익명 요청에는 response-* 재정의를 쓸 수 없다
        self.assert_client_error(
            lambda: self.get_public_client().get_object(
                Bucket=bucket_name, Key=key, ResponseContentType="text/html"
            ),
            400,
            md.INVALID_REQUEST,
        )

    @pytest.mark.tag("Header")
    def test_head_object_response_headers(self):
        key = "test_head_object_response_headers"
        client = self.get_client()
        bucket_name = self._put_digits(client, 48, key)
        response = client.head_object(
            Bucket=bucket_name,
            Key=key,
            ResponseContentType="text/html",
            ResponseContentDisposition="inline",
            ResponseCacheControl="max-age=1",
            ResponseContentEncoding="identity",
            ResponseContentLanguage="en",
        )
        assert response["ContentType"] == "text/html"
        assert response["ContentDisposition"] == "inline"
        assert response["CacheControl"] == "max-age=1"
        assert response["ContentEncoding"] == "identity"
        assert response["ContentLanguage"] == "en"

    @pytest.mark.tag("Header")
    def test_get_object_default_headers(self):
        key = "test_get_object_default_headers"
        client = self.get_client()
        bucket_name = self._put_digits(client, 49, key)
        for response in (client.get_object(Bucket=bucket_name, Key=key), client.head_object(Bucket=bucket_name, Key=key)):
            assert response["AcceptRanges"] == "bytes"
            assert response["ContentType"] == "binary/octet-stream"
            assert response["ContentLength"] == 10
            assert response["ETag"] == '"781e5e245d69b566979b86e28d23f2c7"'
            assert response["LastModified"] is not None

    @pytest.mark.tag("IfMatch")
    def test_get_object_if_match_wildcard(self):
        key = "test_get_object_if_match_wildcard"
        client = self.get_client()
        bucket_name = self._put_digits(client, 50, key)
        # If-Match: * 는 오브젝트가 있으면 통과, If-None-Match: * 는 304
        assert self.get_body(client.get_object(Bucket=bucket_name, Key=key, IfMatch="*")) == "0123456789"
        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, IfNoneMatch="*"), 304, "304"
        )

    # partNumber 테스트용 멀티파트 파트 크기: 5MB, 5MB, 1MB 로 고르지 않게 나눈다
    PART_SIZES = (5 * md.MB, 5 * md.MB, md.MB)
    PART_TOTAL = 11 * md.MB

    @classmethod
    def _part_start(cls, part_number: int) -> int:
        return sum(cls.PART_SIZES[: part_number - 1])

    @classmethod
    def _part_content_range(cls, part_number: int) -> str:
        """partNumber 번 파트의 "bytes 시작-끝/전체" """
        start = cls._part_start(part_number)
        return f"bytes {start}-{start + cls.PART_SIZES[part_number - 1] - 1}/{cls.PART_TOTAL}"

    @classmethod
    def _part_body(cls, body: str, part_number: int) -> str:
        start = cls._part_start(part_number)
        return body[start : start + cls.PART_SIZES[part_number - 1]]

    @pytest.mark.tag("PartNumber")
    def test_get_object_part_number_multipart(self):
        key = "test_get_object_part_number_multipart"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 51)
        upload_data = self.complete_multipart_upload_data(client, bucket_name, key, self.PART_TOTAL, 5 * md.MB)
        etag = client.head_object(Bucket=bucket_name, Key=key)["ETag"]

        # 파트마다 그 파트만 206 으로 오고, ETag 는 오브젝트 전체 ETag, 파트 수는 3 이다
        for part_number in range(1, len(self.PART_SIZES) + 1):
            for response in (
                client.get_object(Bucket=bucket_name, Key=key, PartNumber=part_number),
                client.head_object(Bucket=bucket_name, Key=key, PartNumber=part_number),
            ):
                assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
                assert response["ContentRange"] == self._part_content_range(part_number)
                assert response["ContentLength"] == self.PART_SIZES[part_number - 1]
                assert response["PartsCount"] == len(self.PART_SIZES)
                assert response["ETag"] == etag
                if "Body" in response:
                    assert self.get_body(response) == self._part_body(upload_data.get_body(), part_number)

        # 파트 수를 넘는 번호는 416 InvalidPartNumber
        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, PartNumber=4), 416, md.INVALID_PART_NUMBER
        )
        self.assert_client_error(lambda: client.head_object(Bucket=bucket_name, Key=key, PartNumber=4), 416, "416")

    @pytest.mark.tag("PartNumber")
    def test_get_object_part_number_version_id(self):
        key = "test_get_object_part_number_version_id"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 52)
        self.check_configure_versioning_retry(bucket_name, "Enabled")

        # 이전 버전은 멀티파트, 최신 버전은 단일 PUT
        upload_data = self.complete_multipart_upload_data(client, bucket_name, key, self.PART_TOTAL, 5 * md.MB)
        old_version_id = client.head_object(Bucket=bucket_name, Key=key)["VersionId"]
        new_version_id = client.put_object(Bucket=bucket_name, Key=key, Body=b"0123456789")["VersionId"]

        # versionId 를 주면 그 버전의 파트를 받는다
        response = client.get_object(Bucket=bucket_name, Key=key, VersionId=old_version_id, PartNumber=2)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert response["VersionId"] == old_version_id
        assert response["ContentRange"] == self._part_content_range(2)
        assert response["PartsCount"] == len(self.PART_SIZES)
        assert self.get_body(response) == self._part_body(upload_data.get_body(), 2)

        head = client.head_object(Bucket=bucket_name, Key=key, VersionId=old_version_id, PartNumber=3)
        assert head["VersionId"] == old_version_id
        assert head["ContentLength"] == self.PART_SIZES[2]
        assert head["PartsCount"] == len(self.PART_SIZES)

        # versionId 가 없으면 최신 버전(단일 PUT)이라 1번 파트가 전체이고 2번은 없다
        latest = client.get_object(Bucket=bucket_name, Key=key, PartNumber=1)
        assert latest["VersionId"] == new_version_id
        assert latest["ContentRange"] == "bytes 0-9/10"
        assert "PartsCount" not in latest
        assert self.get_body(latest) == "0123456789"
        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, PartNumber=2), 416, md.INVALID_PART_NUMBER
        )
        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, VersionId=new_version_id, PartNumber=2),
            416,
            md.INVALID_PART_NUMBER,
        )

    @pytest.mark.tag("PartNumber")
    def test_get_object_part_number_sse_c(self):
        key = "test_get_object_part_number_sse_c"
        client = self.get_client_https()
        bucket_name = self.create_bucket(client, 53)
        self.unblock_sse_c(bucket_name)
        upload_data = self.setup_sse_c_multipart_upload(client, bucket_name, key, self.PART_TOTAL)
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_data.upload_id,
            MultipartUpload=upload_data.completed_multipart_upload(),
        )

        # 키를 주면 그 파트를 복호화해 받는다
        response = client.get_object(Bucket=bucket_name, Key=key, PartNumber=2, **self.sse_c_extra_args())
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert response["ContentRange"] == self._part_content_range(2)
        assert response["PartsCount"] == len(self.PART_SIZES)
        assert response["SSECustomerKeyMD5"] == self.sse_c_extra_args()["SSECustomerKeyMD5"]
        assert self.get_body(response) == self._part_body(upload_data.get_body(), 2)

        head = client.head_object(Bucket=bucket_name, Key=key, PartNumber=3, **self.sse_c_extra_args())
        assert head["ContentLength"] == self.PART_SIZES[2]
        assert head["PartsCount"] == len(self.PART_SIZES)

        # 키가 없으면 partNumber 로도 받을 수 없다
        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, PartNumber=2), 400, md.INVALID_REQUEST
        )
        self.assert_client_error(lambda: client.head_object(Bucket=bucket_name, Key=key, PartNumber=2), 400, "400")

    @pytest.mark.tag("PartNumber")
    def test_get_object_part_number_conditional(self):
        key = "test_get_object_part_number_conditional"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 54)
        upload_data = self.complete_multipart_upload_data(client, bucket_name, key, self.PART_TOTAL, 5 * md.MB)
        etag = client.head_object(Bucket=bucket_name, Key=key)["ETag"]
        part_etag = upload_data.parts[1]["ETag"]
        part2 = self._part_body(upload_data.get_body(), 2)

        # 조건은 파트 ETag 가 아니라 오브젝트 전체 ETag 와 비교한다
        response = client.get_object(Bucket=bucket_name, Key=key, PartNumber=2, IfMatch=etag)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert self.get_body(response) == part2
        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, PartNumber=2, IfMatch=part_etag),
            412,
            md.PRECONDITION_FAILED,
        )

        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, PartNumber=2, IfNoneMatch=etag), 304, "304"
        )
        response = client.get_object(Bucket=bucket_name, Key=key, PartNumber=2, IfNoneMatch=part_etag)
        assert self.get_body(response) == part2

    @pytest.mark.tag("checksum")
    def test_get_object_checksum_mode(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 55)
        data = utils.random_text_to_long(md.KB)

        for algorithm in checksum.ALL_ALGORITHMS:
            key = f"test_get_object_checksum_mode/{algorithm}"
            client.put_object(
                **checksum.apply_put_checksum_params(
                    {"Bucket": bucket_name, "Key": key, "Body": data.encode("utf-8")}, algorithm, data
                )
            )

            # 체크섬 모드를 켜면 저장한 체크섬과 FULL_OBJECT 타입이 온다
            response = client.get_object(Bucket=bucket_name, Key=key, ChecksumMode="ENABLED")
            assert checksum.get_checksum(response, algorithm) == checksum.calculate_checksum(algorithm, data), algorithm
            assert response.get("ChecksumType") == "FULL_OBJECT", algorithm
            assert self.get_body(response) == data

            # 체크섬 모드가 없으면 체크섬 헤더가 오지 않는다
            plain = client.get_object(Bucket=bucket_name, Key=key)
            assert checksum.get_checksum(plain, algorithm) is None, algorithm
            assert plain.get("ChecksumType") is None, algorithm
            assert self.get_body(plain) == data

    @pytest.mark.tag("checksum")
    def test_get_object_checksum_mode_range(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 56)
        data = utils.random_text_to_long(md.KB)

        for algorithm in ("CRC32", "CRC64NVME", "SHA256"):
            key = f"test_get_object_checksum_mode_range/{algorithm}"
            client.put_object(
                **checksum.apply_put_checksum_params(
                    {"Bucket": bucket_name, "Key": key, "Body": data.encode("utf-8")}, algorithm, data
                )
            )

            # Range 로 일부만 받으면 체크섬 모드를 켜도 오브젝트 체크섬을 주지 않는다
            response = client.get_object(Bucket=bucket_name, Key=key, Range="bytes=0-99", ChecksumMode="ENABLED")
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
            assert checksum.get_checksum(response, algorithm) is None, algorithm
            assert response.get("ChecksumType") is None, algorithm
            assert self.get_body(response) == data[:100]

    def _upload_checksum_parts(self, client, bucket_name, key, checksum_type):
        """PART_SIZES 3파트를 CRC32 COMPOSITE 또는 CRC64NVME FULL_OBJECT 로 올리고 완료한다.

        본문, 완료 응답의 객체 체크섬, UploadPart 응답의 파트 체크섬을 돌려준다.
        """
        composite = checksum_type == "COMPOSITE"
        algorithm = "CRC32" if composite else "CRC64NVME"
        field = "ChecksumCRC32" if composite else "ChecksumCRC64NVME"
        upload_id = client.create_multipart_upload(
            Bucket=bucket_name, Key=key, ChecksumAlgorithm=algorithm, ChecksumType=checksum_type
        )["UploadId"]
        body = ""
        parts = []
        part_checksums = []
        for index, size in enumerate(self.PART_SIZES):
            part_number = index + 1
            content = utils.random_text_to_long(size)
            body += content
            params = checksum.apply_put_checksum_params(
                {
                    "Bucket": bucket_name,
                    "Key": key,
                    "UploadId": upload_id,
                    "PartNumber": part_number,
                    "Body": content.encode("utf-8"),
                },
                algorithm,
                content,
            )
            response = client.upload_part(**params)
            part_checksums.append(response[field])
            part = {"PartNumber": part_number, "ETag": response["ETag"]}
            if composite:
                part[field] = response[field]
            parts.append(part)
        complete = client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_id,
            ChecksumType=checksum_type,
            MultipartUpload={"Parts": parts},
        )
        return body, complete[field], part_checksums

    @pytest.mark.tag("checksum")
    def test_get_object_checksum_mode_multipart(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 57)

        # COMPOSITE 는 전체 GET 에 "체크섬-파트수", partNumber GET 에 그 파트의 체크섬이 온다
        body, object_checksum, part_checksums = self._upload_checksum_parts(
            client, bucket_name, "composite", "COMPOSITE"
        )
        response = client.get_object(Bucket=bucket_name, Key="composite", ChecksumMode="ENABLED")
        assert response.get("ChecksumCRC32") == object_checksum
        assert object_checksum.endswith(f"-{len(self.PART_SIZES)}")
        assert response.get("ChecksumType") == "COMPOSITE"
        assert self.get_body(response) == body
        for part_number in range(1, len(self.PART_SIZES) + 1):
            part = client.get_object(
                Bucket=bucket_name, Key="composite", PartNumber=part_number, ChecksumMode="ENABLED"
            )
            assert part.get("ChecksumCRC32") == part_checksums[part_number - 1], part_number
            assert part.get("ChecksumType") == "COMPOSITE", part_number
            assert self.get_body(part) == self._part_body(body, part_number)

        # FULL_OBJECT 는 전체 GET 에 결합한 체크섬이 오고, partNumber GET 에는 체크섬이 없다
        body, object_checksum, _ = self._upload_checksum_parts(client, bucket_name, "full-object", "FULL_OBJECT")
        response = client.get_object(Bucket=bucket_name, Key="full-object", ChecksumMode="ENABLED")
        assert response.get("ChecksumCRC64NVME") == object_checksum
        assert response.get("ChecksumType") == "FULL_OBJECT"
        assert self.get_body(response) == body
        part = client.get_object(Bucket=bucket_name, Key="full-object", PartNumber=2, ChecksumMode="ENABLED")
        assert part.get("ChecksumCRC64NVME") is None
        assert self.get_body(part) == self._part_body(body, 2)

    @pytest.mark.tag("Range")
    def test_get_object_range_conditional(self):
        key = "test_get_object_range_conditional"
        client = self.get_client()
        bucket_name = self._put_digits(client, 58, key)
        head = client.head_object(Bucket=bucket_name, Key=key)
        etag = head["ETag"]
        last_modified = head["LastModified"]
        before = last_modified - timedelta(days=1)

        # 조건을 통과하면 Range 대로 206 이다
        for condition in (
            {"IfMatch": etag},
            {"IfNoneMatch": '"wrong"'},
            {"IfModifiedSince": before},
            {"IfUnmodifiedSince": last_modified},
        ):
            response = client.get_object(Bucket=bucket_name, Key=key, Range="bytes=0-4", **condition)
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 206, condition
            assert response["ContentRange"] == "bytes 0-4/10", condition
            assert self.get_body(response) == "01234", condition

        # 조건에 걸리면 Range 와 상관없이 412·304 다
        for condition, status, code in (
            ({"IfMatch": '"wrong"'}, 412, md.PRECONDITION_FAILED),
            ({"IfUnmodifiedSince": before}, 412, md.PRECONDITION_FAILED),
            ({"IfNoneMatch": etag}, 304, "304"),
            ({"IfModifiedSince": last_modified}, 304, "304"),
        ):
            self.assert_client_error(
                lambda: client.get_object(Bucket=bucket_name, Key=key, Range="bytes=0-4", **condition), status, code
            )

    @pytest.mark.tag("IfModifiedSince")
    def test_get_object_if_modified_since_ignored(self):
        key = "test_get_object_if_modified_since_ignored"
        client = self.get_client()
        bucket_name = self._put_digits(client, 59, key)
        future = datetime.now(timezone.utc) + timedelta(days=1)

        # 미래 날짜의 If-Modified-Since 는 무시하고 200 으로 준다
        response = client.get_object(Bucket=bucket_name, Key=key, IfModifiedSince=future)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200
        assert self.get_body(response) == "0123456789"
        head = client.head_object(Bucket=bucket_name, Key=key, IfModifiedSince=future)
        assert head["ResponseMetadata"]["HTTPStatusCode"] == 200

        # 날짜 형식이 아닌 If-Modified-Since·If-Unmodified-Since 도 무시한다
        for header in ("If-Modified-Since", "If-Unmodified-Since"):
            header_client = self.get_client()

            def _inject(request, header=header, **_):
                request.headers[header] = "invalid-date"

            header_client.meta.events.register("before-sign.s3.GetObject", _inject)
            response = header_client.get_object(Bucket=bucket_name, Key=key)
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 200, header
            assert self.get_body(response) == "0123456789", header

    @pytest.mark.tag("Lock")
    def test_get_object_object_lock_headers(self):
        key = "test_get_object_object_lock_headers"
        client = self.get_client()
        bucket_name = self.create_bucket_object_lock(client, 60)
        version_id = client.put_object(Bucket=bucket_name, Key=key, Body=b"0123456789")["VersionId"]

        # 잠금을 걸지 않은 오브젝트는 잠금 헤더가 없다
        plain = client.get_object(Bucket=bucket_name, Key=key)
        assert "ObjectLockMode" not in plain
        assert "ObjectLockRetainUntilDate" not in plain
        assert "ObjectLockLegalHoldStatus" not in plain
        assert self.get_body(plain) == "0123456789"

        retain_until = datetime(2030, 2, 1, tzinfo=timezone.utc)
        try:
            client.put_object_retention(
                Bucket=bucket_name, Key=key, Retention={"Mode": "GOVERNANCE", "RetainUntilDate": retain_until}
            )
            client.put_object_legal_hold(Bucket=bucket_name, Key=key, LegalHold={"Status": "ON"})

            # GET 응답에 보존 모드·보존 기한·법적 보존 상태가 온다
            response = client.get_object(Bucket=bucket_name, Key=key)
            assert response["ObjectLockMode"] == "GOVERNANCE"
            assert response["ObjectLockRetainUntilDate"] == retain_until
            assert response["ObjectLockLegalHoldStatus"] == "ON"
            assert self.get_body(response) == "0123456789"
        finally:
            client.put_object_legal_hold(Bucket=bucket_name, Key=key, LegalHold={"Status": "OFF"})
            client.delete_object(Bucket=bucket_name, Key=key, VersionId=version_id, BypassGovernanceRetention=True)

    @staticmethod
    def _assert_delete_marker_error(func, status: int, code: str, marker_id: str) -> None:
        """오류 응답이 status·code 이고 x-amz-delete-marker: true 와 마커의 버전 ID 가 붙었는지 확인한다."""
        with pytest.raises(ClientError) as exc_info:
            func()
        response = exc_info.value.response
        assert response["ResponseMetadata"]["HTTPStatusCode"] == status
        assert response["Error"]["Code"] in (code, str(status))
        headers = response["ResponseMetadata"]["HTTPHeaders"]
        assert headers.get("x-amz-delete-marker") == "true"
        assert headers.get("x-amz-version-id") == marker_id

    @pytest.mark.tag("Versioning")
    def test_get_object_delete_marker_headers(self):
        key = "test_get_object_delete_marker_headers"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 61)
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        version_id = client.put_object(Bucket=bucket_name, Key=key, Body=b"0123456789")["VersionId"]
        marker_id = client.delete_object(Bucket=bucket_name, Key=key)["VersionId"]

        # 최신 버전이 삭제 마커면 404 에 x-amz-delete-marker: true 와 마커의 버전 ID 가 붙는다
        self._assert_delete_marker_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key), 404, md.NO_SUCH_KEY, marker_id
        )
        self._assert_delete_marker_error(lambda: client.head_object(Bucket=bucket_name, Key=key), 404, "404", marker_id)

        # 삭제 마커의 버전 ID 를 지정하면 405 에 같은 헤더가 붙는다
        self._assert_delete_marker_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, VersionId=marker_id),
            405,
            md.METHOD_NOT_ALLOWED,
            marker_id,
        )
        self._assert_delete_marker_error(
            lambda: client.head_object(Bucket=bucket_name, Key=key, VersionId=marker_id), 405, "405", marker_id
        )

        # 이전 버전은 버전 ID 로 그대로 받고 삭제 마커 헤더가 없다
        response = client.get_object(Bucket=bucket_name, Key=key, VersionId=version_id)
        assert response["VersionId"] == version_id
        assert "DeleteMarker" not in response
        assert self.get_body(response) == "0123456789"

    @pytest.mark.tag("Header")
    def test_get_object_stored_headers(self):
        key = "test_get_object_stored_headers"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 62)
        client.put_object(
            Bucket=bucket_name,
            Key=key,
            Body=b"0123456789",
            ContentType="text/plain",
            ContentDisposition='attachment; filename="digits.txt"',
            CacheControl="no-cache",
            ContentLanguage="ko",
            Expires=datetime(2037, 1, 1, tzinfo=timezone.utc),
            WebsiteRedirectLocation="/redirect",
        )

        # 올릴 때 지정한 헤더가 GET·HEAD 에 그대로 온다
        for response in (
            client.get_object(Bucket=bucket_name, Key=key),
            client.head_object(Bucket=bucket_name, Key=key),
        ):
            assert response["ContentType"] == "text/plain"
            assert response["ContentDisposition"] == 'attachment; filename="digits.txt"'
            assert response["CacheControl"] == "no-cache"
            assert response["ContentLanguage"] == "ko"
            assert response["ExpiresString"] == "Thu, 01 Jan 2037 00:00:00 GMT"
            assert response["WebsiteRedirectLocation"] == "/redirect"
            if "Body" in response:
                assert self.get_body(response) == "0123456789"

        # response-* 는 저장된 값을 덮어쓰고, 나머지 저장된 헤더는 그대로 온다
        response = client.get_object(
            Bucket=bucket_name,
            Key=key,
            ResponseContentType="application/json",
            ResponseContentDisposition="inline",
            ResponseCacheControl="max-age=60",
            ResponseContentLanguage="en",
            ResponseExpires=datetime(2038, 1, 1, tzinfo=timezone.utc),
        )
        assert response["ContentType"] == "application/json"
        assert response["ContentDisposition"] == "inline"
        assert response["CacheControl"] == "max-age=60"
        assert response["ContentLanguage"] == "en"
        assert response["ExpiresString"] == "Fri, 01 Jan 2038 00:00:00 GMT"
        assert response["WebsiteRedirectLocation"] == "/redirect"
        assert self.get_body(response) == "0123456789"

    @staticmethod
    def _http_get(url: str):
        """URL 을 그대로 GET 해 (상태 코드, 헤더, 본문) 을 돌려준다(presigned URL 확인용)."""
        try:
            with urllib.request.urlopen(url) as response:
                return response.status, response.headers, response.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            return e.code, e.headers, e.read().decode("utf-8")

    @staticmethod
    def _error_code(body: str):
        match = re.search(r"<Code>(.*?)</Code>", body)
        return match.group(1) if match else None

    @pytest.mark.tag("Presigned")
    def test_get_object_presigned_response_headers(self):
        key = "test_get_object_presigned_response_headers"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 63)
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        old_version_id = client.put_object(Bucket=bucket_name, Key=key, Body=b"old")["VersionId"]
        client.put_object(Bucket=bucket_name, Key=key, Body=b"0123456789")

        # 서명한 URL 에는 response-* 를 쓸 수 있다(익명 요청은 400)
        url = client.generate_presigned_url(
            "get_object",
            Params={
                "Bucket": bucket_name,
                "Key": key,
                "ResponseContentType": "text/html",
                "ResponseContentDisposition": "inline",
            },
            ExpiresIn=600,
        )
        status, headers, body = self._http_get(url)
        assert status == 200, body
        assert headers.get("Content-Type") == "text/html"
        assert headers.get("Content-Disposition") == "inline"
        assert body == "0123456789"

        # versionId 를 넣어 서명하면 그 버전을 받는다
        url = client.generate_presigned_url(
            "get_object",
            Params={"Bucket": bucket_name, "Key": key, "VersionId": old_version_id, "ResponseContentType": "text/html"},
            ExpiresIn=600,
        )
        status, headers, body = self._http_get(url)
        assert status == 200, body
        assert headers.get("x-amz-version-id") == old_version_id
        assert headers.get("Content-Type") == "text/html"
        assert body == "old"

    @pytest.mark.tag("Presigned")
    def test_get_object_presigned_invalid(self):
        key = "test_get_object_presigned_invalid"
        client = self.get_client()
        bucket_name = self._put_digits(client, 64, key)
        client.put_object(Bucket=bucket_name, Key="other", Body=b"0123456789")
        url = client.generate_presigned_url("get_object", Params={"Bucket": bucket_name, "Key": key}, ExpiresIn=600)
        assert self._http_get(url)[2] == "0123456789"

        # 서명을 바꾸면 403 SignatureDoesNotMatch
        signature = re.search(r"X-Amz-Signature=([0-9a-f]+)", url).group(1)
        tampered = signature[:-1] + ("1" if signature.endswith("0") else "0")
        status, _, body = self._http_get(url.replace(signature, tampered))
        assert status == 403, body
        assert self._error_code(body) == md.SIGNATURE_DOES_NOT_MATCH

        # 같은 서명으로 다른 키를 받으면 403 SignatureDoesNotMatch
        status, _, body = self._http_get(url.replace(f"/{key}?", "/other?"))
        assert status == 403, body
        assert self._error_code(body) == md.SIGNATURE_DOES_NOT_MATCH

        # 만료된 URL 은 403 AccessDenied
        expired = client.generate_presigned_url("get_object", Params={"Bucket": bucket_name, "Key": key}, ExpiresIn=1)
        time.sleep(3)
        status, _, body = self._http_get(expired)
        assert status == 403, body
        assert self._error_code(body) == md.ACCESS_DENIED

    @pytest.mark.tag("Versioning")
    def test_get_object_conditional_version_id(self):
        key = "test_get_object_conditional_version_id"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 65)
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        old = client.put_object(Bucket=bucket_name, Key=key, Body=b"old")
        latest_etag = client.put_object(Bucket=bucket_name, Key=key, Body=b"0123456789")["ETag"]
        old_version_id = old["VersionId"]

        # versionId 를 주면 그 버전의 ETag 와 비교한다
        response = client.get_object(Bucket=bucket_name, Key=key, VersionId=old_version_id, IfMatch=old["ETag"])
        assert self.get_body(response) == "old"
        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, VersionId=old_version_id, IfMatch=latest_etag),
            412,
            md.PRECONDITION_FAILED,
        )
        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, VersionId=old_version_id, IfNoneMatch=old["ETag"]),
            304,
            "304",
        )
        response = client.get_object(Bucket=bucket_name, Key=key, VersionId=old_version_id, IfNoneMatch=latest_etag)
        assert self.get_body(response) == "old"

        # versionId 가 없으면 최신 버전의 ETag 와 비교한다
        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, IfMatch=old["ETag"]), 412, md.PRECONDITION_FAILED
        )
        assert self.get_body(client.get_object(Bucket=bucket_name, Key=key, IfMatch=latest_etag)) == "0123456789"

    @pytest.mark.tag("Multipart")
    def test_get_object_multipart_in_progress(self):
        key = "test_get_object_multipart_in_progress"
        client = self.get_client()
        bucket_name = self._put_digits(client, 66, key)
        etag = client.head_object(Bucket=bucket_name, Key=key)["ETag"]
        part = utils.random_text_to_long(5 * md.MB)

        # 같은 키의 멀티파트 업로드가 끝나지 않았으면 기존 오브젝트를 그대로 받는다
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=key)["UploadId"]
        client.upload_part(Bucket=bucket_name, Key=key, UploadId=upload_id, PartNumber=1, Body=part.encode("utf-8"))
        response = client.get_object(Bucket=bucket_name, Key=key)
        assert response["ETag"] == etag
        assert self.get_body(response) == "0123456789"

        # 업로드만 있고 오브젝트가 없는 키는 404 다
        pending_id = client.create_multipart_upload(Bucket=bucket_name, Key="pending")["UploadId"]
        pending_part = client.upload_part(
            Bucket=bucket_name, Key="pending", UploadId=pending_id, PartNumber=1, Body=part.encode("utf-8")
        )
        self.assert_client_error(lambda: client.get_object(Bucket=bucket_name, Key="pending"), 404, md.NO_SUCH_KEY)
        self.assert_client_error(lambda: client.head_object(Bucket=bucket_name, Key="pending"), 404, "404")

        # 중단하면 기존 오브젝트가 그대로이고, 완료하면 그때부터 새 내용을 받는다
        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id)
        assert self.get_body(client.get_object(Bucket=bucket_name, Key=key)) == "0123456789"
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key="pending",
            UploadId=pending_id,
            MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": pending_part["ETag"]}]},
        )
        assert self.get_body(client.get_object(Bucket=bucket_name, Key="pending")) == part

    @pytest.mark.tag("Header")
    def test_get_object_stored_content_encoding(self):
        key = "test_get_object_stored_content_encoding"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 67)
        body = gzip.compress(b"0123456789")
        client.put_object(Bucket=bucket_name, Key=key, Body=body, ContentEncoding="gzip", ContentType="text/plain")

        # 저장한 Content-Encoding 이 GET·HEAD 에 그대로 오고, 본문은 압축된 바이트 그대로다
        response = client.get_object(Bucket=bucket_name, Key=key)
        assert response["ContentEncoding"] == "gzip"
        assert response["ContentLength"] == len(body)
        assert response["Body"].read() == body
        assert client.head_object(Bucket=bucket_name, Key=key)["ContentEncoding"] == "gzip"

        # response-content-encoding 은 헤더만 덮어쓰고 본문은 바꾸지 않는다
        response = client.get_object(Bucket=bucket_name, Key=key, ResponseContentEncoding="identity")
        assert response["ContentEncoding"] == "identity"
        assert response["Body"].read() == body

    @pytest.mark.tag("metadata")
    def test_get_object_user_metadata(self):
        key = "test_get_object_user_metadata"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 68)
        client.put_object(
            Bucket=bucket_name, Key=key, Body=b"0123456789", Metadata={"meta1": "my", "Mixed-Case": "Value Two"}
        )
        client.put_object(Bucket=bucket_name, Key="plain", Body=b"0123456789")

        # 사용자 메타데이터가 GET·HEAD 에 오고, 키는 소문자로 바뀐다
        expected = {"meta1": "my", "mixed-case": "Value Two"}
        response = client.get_object(Bucket=bucket_name, Key=key)
        assert response["Metadata"] == expected
        assert self.get_body(response) == "0123456789"
        assert client.head_object(Bucket=bucket_name, Key=key)["Metadata"] == expected

        # 메타데이터 없이 올린 오브젝트는 비어 있다
        plain = client.get_object(Bucket=bucket_name, Key="plain")
        assert plain["Metadata"] == {}
        self.get_body(plain)

    @pytest.mark.tag("Tagging")
    def test_get_object_tag_count(self):
        key = "test_get_object_tag_count"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 69)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"0123456789", Tagging="a=1&b=2")
        client.put_object(Bucket=bucket_name, Key="plain", Body=b"0123456789")

        # 태그 수가 GET·HEAD 에 x-amz-tagging-count 로 온다
        response = client.get_object(Bucket=bucket_name, Key=key)
        assert response["TagCount"] == 2
        self.get_body(response)
        assert client.head_object(Bucket=bucket_name, Key=key)["TagCount"] == 2

        # 태그를 바꾸면 수가 따라 바뀌고, 지우면 헤더가 없다
        client.put_object_tagging(
            Bucket=bucket_name,
            Key=key,
            Tagging={"TagSet": [{"Key": "a", "Value": "1"}, {"Key": "b", "Value": "2"}, {"Key": "c", "Value": "3"}]},
        )
        response = client.get_object(Bucket=bucket_name, Key=key)
        assert response["TagCount"] == 3
        self.get_body(response)
        client.delete_object_tagging(Bucket=bucket_name, Key=key)
        response = client.get_object(Bucket=bucket_name, Key=key)
        assert "TagCount" not in response
        self.get_body(response)

        # 태그 없이 올린 오브젝트도 헤더가 없다
        plain = client.get_object(Bucket=bucket_name, Key="plain")
        assert "TagCount" not in plain
        self.get_body(plain)

    @staticmethod
    def _multipart_etag(part_etags) -> str:
        """파트 ETag 들로 멀티파트 오브젝트의 ETag("파트 MD5 를 이은 값의 MD5-파트수")를 만든다."""
        digest = hashlib.md5(b"".join(bytes.fromhex(etag.strip('"')) for etag in part_etags)).hexdigest()
        return f'"{digest}-{len(part_etags)}"'

    @pytest.mark.tag("Multipart")
    def test_get_object_multipart_parts_count(self):
        key = "test_get_object_multipart_parts_count"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 70)
        upload_data = self.complete_multipart_upload_data(client, bucket_name, key, self.PART_TOTAL, 5 * md.MB)
        etag = self._multipart_etag([part["ETag"] for part in upload_data.parts])

        # partNumber 없이 받으면 전체가 200 으로 오고, ETag 는 "MD5-3" 이며 파트 수 헤더는 없다
        response = client.get_object(Bucket=bucket_name, Key=key)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200
        assert response["ETag"] == etag
        assert response["ContentLength"] == self.PART_TOTAL
        assert "PartsCount" not in response
        assert self.get_body(response) == upload_data.get_body()

        head = client.head_object(Bucket=bucket_name, Key=key)
        assert head["ETag"] == etag
        assert head["ContentLength"] == self.PART_TOTAL
        assert "PartsCount" not in head

    def _get_with_header(self, bucket_name: str, key: str, header: str, value: str, **kwargs):
        """헤더 하나를 서명 전에 넣어 GetObject 를 보낸다."""
        client = self.get_client()

        def _inject(request, **_):
            request.headers[header] = value

        client.meta.events.register("before-sign.s3.GetObject", _inject)
        return client.get_object(Bucket=bucket_name, Key=key, **kwargs)

    @pytest.mark.tag("IfMatch")
    def test_get_object_if_match_etag_list(self):
        key = "test_get_object_if_match_etag_list"
        client = self.get_client()
        bucket_name = self._put_digits(client, 71, key)
        etag = client.head_object(Bucket=bucket_name, Key=key)["ETag"]
        hit = f'"wrong", {etag}'
        miss = '"wrong1", "wrong2"'

        # If-Match 는 쉼표로 이은 ETag 중 하나라도 같으면(* 포함) 200, 모두 다르면 412 다
        for value in (hit, '"wrong", *'):
            assert self.get_body(client.get_object(Bucket=bucket_name, Key=key, IfMatch=value)) == "0123456789", value
        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, IfMatch=miss), 412, md.PRECONDITION_FAILED
        )

        # If-None-Match 는 하나라도 같으면 304, 모두 다르면 200 이다
        self.assert_client_error(lambda: client.get_object(Bucket=bucket_name, Key=key, IfNoneMatch=hit), 304, "304")
        assert self.get_body(client.get_object(Bucket=bucket_name, Key=key, IfNoneMatch=miss)) == "0123456789"

    @pytest.mark.tag("IfMatch")
    def test_get_object_if_match_etag_format(self):
        key = "test_get_object_if_match_etag_format"
        client = self.get_client()
        bucket_name = self._put_digits(client, 72, key)
        etag = client.head_object(Bucket=bucket_name, Key=key)["ETag"]

        # 따옴표 없는 ETag 와 W/ 를 붙인 weak ETag 도 같은 ETag 로 본다
        for value in (etag.strip('"'), f"W/{etag}"):
            response = client.get_object(Bucket=bucket_name, Key=key, IfMatch=value)
            assert self.get_body(response) == "0123456789", value
            self.assert_client_error(
                lambda: client.get_object(Bucket=bucket_name, Key=key, IfNoneMatch=value), 304, "304"
            )

    @pytest.mark.tag("Range")
    def test_get_object_if_range(self):
        key = "test_get_object_if_range"
        client = self.get_client()
        bucket_name = self._put_digits(client, 73, key)
        head = client.head_object(Bucket=bucket_name, Key=key)
        etag = head["ETag"]
        last_modified = head["LastModified"]

        def http_date(value):
            return value.astimezone(timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")

        # If-Range 가 ETag(W/ 포함)·Last-Modified 와 같으면 Range 대로 206 이다
        for value in (etag, f"W/{etag}", http_date(last_modified)):
            response = self._get_with_header(bucket_name, key, "If-Range", value, Range="bytes=0-4")
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 206, value
            assert response["ContentRange"] == "bytes 0-4/10", value
            assert self.get_body(response) == "01234", value

        # 다르면 Range 를 무시하고 전체를 200 으로 준다(Last-Modified 보다 늦은 날짜여도 같지 않으면 전체다)
        for value in (
            '"wrong"',
            http_date(last_modified - timedelta(days=1)),
            http_date(last_modified + timedelta(days=1)),
        ):
            response = self._get_with_header(bucket_name, key, "If-Range", value, Range="bytes=0-4")
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 200, value
            assert "ContentRange" not in response, value
            assert self.get_body(response) == "0123456789", value

        # Range 가 없으면 If-Range 와 상관없이 전체다
        response = self._get_with_header(bucket_name, key, "If-Range", etag)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200
        assert self.get_body(response) == "0123456789"
