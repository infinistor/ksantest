"""Multipart tests ported from Java testV2/Multipart.java."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import pytest
from botocore.exceptions import ClientError

from s3tests.data import main_data as md
from s3tests.data.multipart_upload_data import MultipartUploadData
from s3tests.test_base import S3TestBase
from s3tests.utils import checksum, utils

DEFAULT_PART_SIZE = 5 * md.MB
PAST_DATE = datetime(1994, 9, 29, 19, 43, 31, tzinfo=timezone.utc)
FUTURE_DATE = datetime(2100, 9, 29, 19, 43, 31, tzinfo=timezone.utc)

_CHECKSUM_TEST_CONFIGS: List[Tuple[str, str, str, List[str]]] = [
    ("when_required", "when_required", "FULL_OBJECT", checksum.FULL_OBJECT_ALGORITHMS),
    ("when_required", "when_supported", "FULL_OBJECT", checksum.FULL_OBJECT_ALGORITHMS),
    ("when_supported", "when_required", "FULL_OBJECT", checksum.FULL_OBJECT_ALGORITHMS),
    ("when_supported", "when_supported", "FULL_OBJECT", checksum.FULL_OBJECT_ALGORITHMS),
    ("when_required", "when_required", "COMPOSITE", checksum.COMPOSITE_ALGORITHMS),
    ("when_required", "when_supported", "COMPOSITE", checksum.COMPOSITE_ALGORITHMS),
    ("when_supported", "when_required", "COMPOSITE", checksum.COMPOSITE_ALGORITHMS),
    ("when_supported", "when_supported", "COMPOSITE", checksum.COMPOSITE_ALGORITHMS),
]

_UNSUPPORTED_FULL_OBJECT_CHECKSUMS = [
    "SHA1",
    "SHA256",
    "MD5",
    "SHA512",
    "XXHASH64",
    "XXHASH3",
    "XXHASH128",
]

_UNSUPPORTED_COMPOSITE_CHECKSUMS = ["CRC64NVME"]


class TestMultipart(S3TestBase):
    def _client_call(self, client: Any, operation: str, **kwargs: Any) -> Dict[str, Any]:
        return getattr(client, operation)(**kwargs)

    def _multipart_copy_checksum(
        self,
        client: Any,
        source_bucket: str,
        source_key: str,
        target_bucket: str,
        target_key: str,
        checksum_algorithm: str,
    ) -> None:
        size = 10 * md.MB
        part_size = 5 * md.MB
        upload_data = MultipartUploadData()
        source_head = self._client_call(
            client,
            "head_object",
            Bucket=source_bucket,
            Key=source_key,
            ChecksumMode="ENABLED",
        )
        source_checksum = checksum.get_checksum(source_head, checksum_algorithm)
        create_response = self._client_call(
            client,
            "create_multipart_upload",
            Bucket=target_bucket,
            Key=target_key,
            ChecksumAlgorithm=checksum_algorithm,
        )
        upload_data.upload_id = create_response["UploadId"]
        index = 0
        while index < size:
            start = index
            end = min(index + part_size, size) - 1
            part_number = upload_data.next_part_number()
            part_response = self._client_call(
                client,
                "upload_part_copy",
                CopySource={"Bucket": source_bucket, "Key": source_key},
                Bucket=target_bucket,
                Key=target_key,
                UploadId=upload_data.upload_id,
                PartNumber=part_number,
                CopySourceRange=f"bytes={start}-{end}",
            )
            upload_data.add_part_from_copy(checksum_algorithm, part_response)
            index = end + 1
        complete_response = self._client_call(
            client,
            "complete_multipart_upload",
            Bucket=target_bucket,
            Key=target_key,
            UploadId=upload_data.upload_id,
            MultipartUpload={"Parts": upload_data.parts},
        )
        checksum.checksum_compare_multipart(
            checksum_algorithm,
            upload_data,
            complete_response,
            source_checksum=source_checksum,
        )

    def _upload_part_copy_with_request_headers(
        self,
        client: Any,
        bucket_name: str,
        key: str,
        upload_id: str,
        part_number: int,
        copy_source: Dict[str, str],
        headers: Dict[str, str],
    ) -> Dict[str, Any]:
        def _inject_headers(request, **kwargs):
            for header_name, header_value in headers.items():
                request.headers[header_name] = header_value

        client.meta.events.register("before-sign.s3.UploadPartCopy", _inject_headers)
        try:
            return client.upload_part_copy(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_id,
                PartNumber=part_number,
                CopySource=copy_source,
            )
        finally:
            client.meta.events.unregister("before-sign.s3.UploadPartCopy", _inject_headers)

    def _assert_precondition_failed(self, func) -> None:
        with pytest.raises(ClientError) as exc_info:
            func()
        error = exc_info.value.response.get("Error", {})
        status = exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"]
        assert status in (412, 200), f"statusCode: {status}"
        assert error.get("Code") == md.PRECONDITION_FAILED

    @pytest.mark.tag("ERROR")
    def test_multipart_upload_empty(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 1)
        key = "test_multipart_upload_empty"
        size = 0

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size)
        self.assert_client_error(
            lambda: client.complete_multipart_upload(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_data.upload_id,
                MultipartUpload=upload_data.completed_multipart_upload(),
            ),
            400,
            md.MALFORMED_XML,
        )
        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_data.upload_id)

    @pytest.mark.tag("Check")
    def test_multipart_upload_small(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 2)
        key = "test_multipart_upload_small"
        size = 1

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size)
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_data.upload_id,
            MultipartUpload=upload_data.completed_multipart_upload(),
        )
        response = client.head_object(Bucket=bucket_name, Key=key)
        assert response["ContentLength"] == size

    @pytest.mark.tag("Copy")
    def test_multipart_copy_small(self):
        source_key = "test_multipart_copy_small_source_key"
        target_key = "test_multipart_copy_small_target_key"
        size = 1

        client = self.get_client()
        source_bucket_name = self.create_key_with_random_content(client, source_key, 0, test_id=3)
        target_bucket_name = self.create_bucket(client, 3)

        upload_data = self.multipart_copy(client, source_bucket_name, source_key, target_bucket_name, target_key, size)
        client.complete_multipart_upload(
            Bucket=target_bucket_name,
            Key=target_key,
            UploadId=upload_data.upload_id,
            MultipartUpload=upload_data.completed_multipart_upload(),
        )
        response = client.head_object(Bucket=target_bucket_name, Key=target_key)
        assert response["ContentLength"] == size

    @pytest.mark.tag("ERROR")
    def test_multipart_copy_invalid_range(self):
        client = self.get_client()
        source_key = "test_multipart_copy_invalid_range_source_key"
        bucket_name = self.create_key_with_random_content(client, source_key, 5, test_id=4)

        target_key = "test_multipart_copy_invalid_range_target_key"
        response = client.create_multipart_upload(Bucket=bucket_name, Key=target_key)
        upload_id = response["UploadId"]

        with pytest.raises(ClientError) as exc_info:
            client.upload_part_copy(
                CopySource={"Bucket": bucket_name, "Key": source_key},
                Bucket=bucket_name,
                Key=target_key,
                UploadId=upload_id,
                PartNumber=1,
                CopySourceRange="bytes=0-21",
            )
        status = exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"]
        assert status in (400, 416)
        assert exc_info.value.response["Error"]["Code"] == md.INVALID_ARGUMENT

        client.abort_multipart_upload(Bucket=bucket_name, Key=target_key, UploadId=upload_id)

    @pytest.mark.tag("Range")
    def test_multipart_copy_without_range(self):
        client = self.get_client()
        source_key = "test_multipart_copy_without_range_source_key"
        source_bucket_name = self.create_key_with_random_content(client, source_key, 10, test_id=5)
        target_bucket_name = self.create_bucket(client, 5)
        target_key = "test_multipart_copy_without_range_target_key"

        init_response = client.create_multipart_upload(Bucket=target_bucket_name, Key=target_key)
        upload_id = init_response["UploadId"]
        parts: List[Dict[str, Any]] = []

        copy_response = client.upload_part_copy(
            CopySource={"Bucket": source_bucket_name, "Key": source_key},
            Bucket=target_bucket_name,
            Key=target_key,
            UploadId=upload_id,
            PartNumber=1,
            CopySourceRange="bytes=0-9",
        )
        parts.append({"PartNumber": 1, "ETag": copy_response["CopyPartResult"]["ETag"]})
        client.complete_multipart_upload(
            Bucket=target_bucket_name,
            Key=target_key,
            UploadId=upload_id,
            MultipartUpload={"Parts": parts},
        )

        response = client.head_object(Bucket=target_bucket_name, Key=target_key)
        assert response["ContentLength"] == 10

    @pytest.mark.tag("SpecialNames")
    def test_multipart_copy_special_names(self):
        source_keys = [" ", "_", "__", "?versionId"]
        target_key = "test_multipart_copy_special_names"
        size = 10 * md.MB
        client = self.get_client()
        source_bucket_name = self.create_bucket(client, 6)
        target_bucket_name = self.create_bucket(client, 6)

        for source_key in source_keys:
            self.create_key_with_random_content(client, source_key, size, source_bucket_name)
            upload_data = self.multipart_copy(client, source_bucket_name, source_key, target_bucket_name, target_key, size)
            client.complete_multipart_upload(
                Bucket=target_bucket_name,
                Key=target_key,
                UploadId=upload_data.upload_id,
                MultipartUpload=upload_data.completed_multipart_upload(),
            )
            response = client.head_object(Bucket=target_bucket_name, Key=target_key)
            assert response["ContentLength"] == size
            self.check_copy_content_using_range(source_bucket_name, source_key, target_bucket_name, target_key, md.MB)

    @pytest.mark.tag("Put")
    def test_multipart_upload(self):
        key = "test_multipart_upload"
        size = 50 * md.MB
        metadata = {"foo": "bar"}
        client = self.get_client()
        bucket_name = self.create_bucket(client, 7)

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size, metadata=metadata)
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_data.upload_id,
            MultipartUpload=upload_data.completed_multipart_upload(),
        )

        list_response = client.list_objects_v2(Bucket=bucket_name)
        assert list_response["KeyCount"] == 1
        assert self.get_bytes_used(list_response) == size

        get_response = client.head_object(Bucket=bucket_name, Key=key)
        assert get_response["Metadata"] == metadata

        body = upload_data.get_body()
        self.check_content_using_range(bucket_name, key, body, md.MB)
        self.check_content_using_range(bucket_name, key, body, 10 * md.MB)
        self.check_content_using_random_range(bucket_name, key, body, 100)

    @pytest.mark.tag("Copy")
    def test_multipart_copy_versioned(self):
        source_key = "test_multipart_copy_versioned_source_key"
        target_key = "test_multipart_copy_versioned_target_key"
        size = 15 * md.MB
        client = self.get_client()
        source_bucket_name = self.create_bucket(client, 8)
        target_bucket_name = self.create_bucket(client, 8)

        self.check_configure_versioning_retry(source_bucket_name, "Enabled")

        self.create_key_with_random_content(client, source_key, size, source_bucket_name)
        self.create_key_with_random_content(client, source_key, size, source_bucket_name)
        self.create_key_with_random_content(client, source_key, size, source_bucket_name)

        list_response = client.list_object_versions(Bucket=source_bucket_name)
        version_ids = [version["VersionId"] for version in list_response.get("Versions", [])]

        for version_id in version_ids:
            upload_data = self.multipart_copy(
                client,
                source_bucket_name,
                source_key,
                target_bucket_name,
                target_key,
                size,
                version_id=version_id,
            )
            client.complete_multipart_upload(
                Bucket=target_bucket_name,
                Key=target_key,
                UploadId=upload_data.upload_id,
                MultipartUpload=upload_data.completed_multipart_upload(),
            )
            response = client.head_object(Bucket=target_bucket_name, Key=target_key)
            assert response["ContentLength"] == size
            self.check_copy_content(source_bucket_name, source_key, target_bucket_name, target_key, version_id)

    @pytest.mark.tag("Duplicate")
    def test_multipart_upload_resend_part(self):
        key = "test_multipart_upload_resend_part"
        size = 50 * md.MB
        client = self.get_client()
        bucket_name = self.create_bucket(client, 9)

        self.check_upload_multipart_resend(bucket_name, key, size, [0])
        self.check_upload_multipart_resend(bucket_name, key, size, [1])
        self.check_upload_multipart_resend(bucket_name, key, size, [2])
        self.check_upload_multipart_resend(bucket_name, key, size, [1, 2])
        self.check_upload_multipart_resend(bucket_name, key, size, [0, 1, 2, 3, 4, 5])

    @pytest.mark.tag("Put")
    def test_multipart_upload_multiple_sizes(self):
        key = "test_multipart_upload_multiple_sizes"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 10)

        size_list = [
            5 * md.MB,
            5 * md.MB + 100 * md.KB,
            5 * md.MB + 600 * md.KB,
            10 * md.MB,
            10 * md.MB + 100 * md.KB,
            10 * md.MB + 600 * md.KB,
        ]

        for size in size_list:
            upload_data = self.setup_multipart_upload(client, bucket_name, key, size)
            client.complete_multipart_upload(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_data.upload_id,
                MultipartUpload=upload_data.completed_multipart_upload(),
            )

    @pytest.mark.tag("Copy")
    def test_multipart_copy_multiple_sizes(self):
        source_key = "test_multipart_copy_multiple_sizes_source_key"
        target_key = "test_multipart_copy_multiple_sizes_target_key"
        client = self.get_client()
        source_bucket_name = self.create_key_with_random_content(client, source_key, 12 * md.MB, test_id=11)
        target_bucket_name = self.create_bucket(client, 11)

        size_list = [
            5 * md.MB,
            5 * md.MB + 100 * md.KB,
            5 * md.MB + 600 * md.KB,
            10 * md.MB,
            10 * md.MB + 100 * md.KB,
            10 * md.MB + 600 * md.KB,
        ]

        for size in size_list:
            upload_data = self.multipart_copy(client, source_bucket_name, source_key, target_bucket_name, target_key, size)
            client.complete_multipart_upload(
                Bucket=target_bucket_name,
                Key=target_key,
                UploadId=upload_data.upload_id,
                MultipartUpload=upload_data.completed_multipart_upload(),
            )
            self.check_copy_content_using_range(source_bucket_name, source_key, target_bucket_name, target_key)

    @pytest.mark.tag("ERROR")
    def test_multipart_upload_size_too_small(self):
        key = "test_multipart_upload_size_too_small"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 12)
        content = utils.random_text_to_long(10 * md.KB)

        init_response = client.create_multipart_upload(Bucket=bucket_name, Key=key)
        upload_id = init_response["UploadId"]
        parts: List[Dict[str, Any]] = []

        for i in range(10):
            part_number = i + 1
            part_response = client.upload_part(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_id,
                PartNumber=part_number,
                Body=content.encode("utf-8"),
            )
            parts.append({"PartNumber": part_number, "ETag": part_response["ETag"]})

        self.assert_client_error(
            lambda: client.complete_multipart_upload(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            ),
            400,
            md.ENTITY_TOO_SMALL,
        )
        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id)

    @pytest.mark.tag("Check")
    def test_multipart_upload_contents(self):
        bucket_name = self.create_bucket(13)
        self.do_test_multipart_upload_contents(bucket_name, "test_multipart_upload_contents", 3)

    @pytest.mark.tag("OverWrite")
    def test_multipart_upload_overwrite_existing_object(self):
        key = "test_multipart_upload_overwrite_existing_object"
        part_count = 2
        client = self.get_client()
        bucket_name = self.create_bucket(client, 14)
        content = utils.random_text_to_long(5 * md.MB)

        client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))

        init_response = client.create_multipart_upload(Bucket=bucket_name, Key=key)
        upload_id = init_response["UploadId"]
        parts: List[Dict[str, Any]] = []
        total_content = ""

        for i in range(part_count):
            part_number = i + 1
            part_response = client.upload_part(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_id,
                PartNumber=part_number,
                Body=content.encode("utf-8"),
            )
            parts.append({"PartNumber": part_number, "ETag": part_response["ETag"]})
            total_content += content

        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_id,
            MultipartUpload={"Parts": parts},
        )

        response = client.get_object(Bucket=bucket_name, Key=key)
        body = self.get_body(response)
        assert body == total_content, md.NOT_MATCHED

    @pytest.mark.tag("OverWrite")
    def test_put_object_overwrite_multipart_upload(self):
        key = "test_put_object_overwrite_multipart_upload"
        multipart_size = 10 * md.MB
        client = self.get_client()
        bucket_name = self.create_bucket(client, 48)
        content = utils.random_text_to_long(1 * md.MB)

        upload_data = self.setup_multipart_upload(client, bucket_name, key, multipart_size)
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_data.upload_id,
            MultipartUpload=upload_data.completed_multipart_upload(),
        )

        client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))

        head_response = client.head_object(Bucket=bucket_name, Key=key)
        assert head_response["ContentLength"] == len(content)

        response = client.get_object(Bucket=bucket_name, Key=key)
        body = self.get_body(response)
        assert len(body) == len(content)
        assert body == content, md.NOT_MATCHED

        self.check_content_using_range(bucket_name, key, content, md.KB)

    @pytest.mark.tag("Cancel")
    def test_abort_multipart_upload(self):
        key = "test_abort_multipart_upload"
        size = 10 * md.MB
        client = self.get_client()
        bucket_name = self.create_bucket(client, 15)

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size)
        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_data.upload_id)

        head_response = client.list_objects_v2(Bucket=bucket_name)
        assert head_response["KeyCount"] == 0
        assert self.get_bytes_used(head_response) == 0

    @pytest.mark.tag("ERROR")
    def test_abort_multipart_upload_not_found(self):
        key = "test_abort_multipart_upload_not_found"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 16)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"")

        self.assert_client_error(
            lambda: client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId="nonexistent"),
            404,
            md.NO_SUCH_UPLOAD,
        )

    @pytest.mark.tag("List")
    def test_list_multipart_upload(self):
        key = "test_list_multipart_upload"
        key2 = "test_list_multipart_upload2"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 17)

        upload_data1 = self.setup_multipart_upload(client, bucket_name, key, 5 * md.MB)
        upload_data2 = self.setup_multipart_upload(client, bucket_name, key, 6 * md.MB)
        upload_data3 = self.setup_multipart_upload(client, bucket_name, key2, 5 * md.MB)

        upload_ids = [upload_data1.upload_id, upload_data2.upload_id, upload_data3.upload_id]

        response = client.list_multipart_uploads(Bucket=bucket_name)
        get_upload_ids = [upload["UploadId"] for upload in response.get("Uploads", [])]

        for upload_id in upload_ids:
            assert upload_id in get_upload_ids

        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_ids[0])
        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_ids[1])
        client.abort_multipart_upload(Bucket=bucket_name, Key=key2, UploadId=upload_ids[2])

    @pytest.mark.tag("ERROR")
    def test_multipart_upload_missing_part(self):
        key = "test_multipart_upload_missing_part"
        body = "test"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 18)

        init_response = client.create_multipart_upload(Bucket=bucket_name, Key=key)
        upload_id = init_response["UploadId"]

        parts: List[Dict[str, Any]] = []
        part_response = client.upload_part(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_id,
            PartNumber=1,
            Body=body.encode("utf-8"),
        )
        parts.append({"PartNumber": 9999, "ETag": part_response["ETag"]})

        self.assert_client_error(
            lambda: client.complete_multipart_upload(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            ),
            400,
            md.INVALID_PART,
        )
        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id)

    @pytest.mark.tag("ERROR")
    def test_multipart_upload_incorrect_etag(self):
        key = "test_multipart_upload_incorrect_etag"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 19)

        init_response = client.create_multipart_upload(Bucket=bucket_name, Key=key)
        upload_id = init_response["UploadId"]

        parts: List[Dict[str, Any]] = []
        client.upload_part(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_id,
            PartNumber=1,
            Body=b"test",
        )
        parts.append({"PartNumber": 1, "ETag": "ffffffffffffffffffffffffffffffff"})

        self.assert_client_error(
            lambda: client.complete_multipart_upload(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            ),
            400,
            md.INVALID_PART,
        )
        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id)

    @pytest.mark.tag("Overwrite")
    def test_atomic_multipart_upload_write(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 20)
        key = "test_atomic_multipart_upload_write"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")

        init_response = client.create_multipart_upload(Bucket=bucket_name, Key=key)
        upload_id = init_response["UploadId"]

        response = client.get_object(Bucket=bucket_name, Key=key)
        body = self.get_body(response)
        assert body == "bar"

        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id)

        response = client.get_object(Bucket=bucket_name, Key=key)
        body = self.get_body(response)
        assert body == "bar"

    @pytest.mark.tag("List")
    def test_multipart_upload_list(self):
        key = "test_multipart_upload_list"
        size = 50 * md.MB
        client = self.get_client()
        bucket_name = self.create_bucket(client, 21)

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size)

        response = client.list_parts(Bucket=bucket_name, Key=key, UploadId=upload_data.upload_id)
        self.parts_etag_compare(upload_data.parts, response["Parts"])

        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_data.upload_id)

    @pytest.mark.tag("Cancel")
    def test_abort_multipart_upload_list(self):
        key = "test_abort_multipart_upload_list"
        size = 10 * md.MB
        client = self.get_client()
        bucket_name = self.create_bucket(client, 22)

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size)
        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_data.upload_id)

        list_response = client.list_multipart_uploads(Bucket=bucket_name)
        assert len(list_response.get("Uploads", [])) == 0

    @pytest.mark.tag("Copy")
    def test_multipart_copy_many(self):
        source_key = "test_multipart_copy_many"
        size = 10 * md.MB
        client = self.get_client()
        bucket_name = self.create_bucket(client, 23)
        body = ""

        upload_data = self.setup_multipart_upload(client, bucket_name, source_key, size)
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=source_key,
            UploadId=upload_data.upload_id,
            MultipartUpload=upload_data.completed_multipart_upload(),
        )
        body += upload_data.body
        self.check_content_using_range(bucket_name, source_key, body, md.MB)

        target_key1 = "test_multipart_copy_many1"
        upload_data2 = self.multipart_copy(client, bucket_name, source_key, bucket_name, target_key1, size)
        copy_data1 = self.multipart_upload(client, bucket_name, target_key1, size, DEFAULT_PART_SIZE, upload_data2)
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=target_key1,
            UploadId=copy_data1.upload_id,
            MultipartUpload=copy_data1.completed_multipart_upload(),
        )
        body += copy_data1.body
        self.check_content_using_range(bucket_name, target_key1, body, md.MB)

        target_key2 = "test_multipart_copy_many2"
        upload_data3 = self.multipart_copy(client, bucket_name, target_key1, bucket_name, target_key2, size * 2)
        copy_data2 = self.multipart_upload(client, bucket_name, target_key2, size, DEFAULT_PART_SIZE, upload_data3)
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=target_key2,
            UploadId=copy_data2.upload_id,
            MultipartUpload=copy_data2.completed_multipart_upload(),
        )
        body += copy_data2.body
        self.check_content_using_range(bucket_name, target_key2, body, md.MB)

    @pytest.mark.tag("List")
    def test_multipart_list_parts(self):
        key = "test_multipart_list_parts"
        size = 50 * md.MB
        client = self.get_client()
        bucket_name = self.create_bucket(client, 24)

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size, part_size=1 * md.MB)

        index = 0
        while True:
            part_number = index
            response = client.list_parts(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_data.upload_id,
                MaxParts=10,
                PartNumberMarker=part_number,
            )
            assert len(response["Parts"]) == 10
            self.parts_etag_compare(upload_data.parts[index : index + 10], response["Parts"])
            if response.get("IsTruncated"):
                index = response["NextPartNumberMarker"]
            else:
                break

        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_data.upload_id)

    @pytest.mark.tag("checksum")
    def test_multipart_upload_checksum_use_chunk_encoding(self):
        bucket_name = self.create_bucket(25)

        for request_option, response_option, checksum_type, algorithms in _CHECKSUM_TEST_CONFIGS:
            client = self.get_client_with_checksum(True, request_option, response_option)

            for checksum_algorithm in algorithms:
                prefix = f"req_{request_option}/resp_{response_option}"
                key = f"{prefix}/sync/{checksum_type.lower()}/{checksum_algorithm}"

                self.multipart_upload_checksum(client, bucket_name, key, checksum_type, checksum_algorithm)

    @pytest.mark.tag("checksum")
    def test_multipart_upload_checksum(self):
        bucket_name = self.create_bucket(26)

        for request_option, response_option, checksum_type, algorithms in _CHECKSUM_TEST_CONFIGS:
            client = self.get_client_with_checksum(False, request_option, response_option)

            for checksum_algorithm in algorithms:
                prefix = f"req_{request_option}/resp_{response_option}"
                key = f"{prefix}/sync/{checksum_type.lower()}/{checksum_algorithm}"

                self.multipart_upload_checksum(client, bucket_name, key, checksum_type, checksum_algorithm)

    @pytest.mark.tag("checksum-failure")
    def test_multipart_upload_checksum_failure(self):
        bucket_name = self.create_bucket(27)

        failure_configs = [
            ("when_required", "when_required", "FULL_OBJECT", _UNSUPPORTED_FULL_OBJECT_CHECKSUMS),
            ("when_required", "when_supported", "FULL_OBJECT", _UNSUPPORTED_FULL_OBJECT_CHECKSUMS),
            ("when_supported", "when_required", "FULL_OBJECT", _UNSUPPORTED_FULL_OBJECT_CHECKSUMS),
            ("when_supported", "when_supported", "FULL_OBJECT", _UNSUPPORTED_FULL_OBJECT_CHECKSUMS),
            ("when_required", "when_required", "COMPOSITE", _UNSUPPORTED_COMPOSITE_CHECKSUMS),
            ("when_required", "when_supported", "COMPOSITE", _UNSUPPORTED_COMPOSITE_CHECKSUMS),
            ("when_supported", "when_required", "COMPOSITE", _UNSUPPORTED_COMPOSITE_CHECKSUMS),
            ("when_supported", "when_supported", "COMPOSITE", _UNSUPPORTED_COMPOSITE_CHECKSUMS),
        ]

        for request_option, response_option, checksum_type, algorithms in failure_configs:
            client = self.get_client_with_checksum(True, request_option, response_option)

            for checksum_algorithm in algorithms:
                prefix = f"req_{request_option}/resp_{response_option}"
                key = f"{prefix}/sync/{checksum_type.lower()}/{checksum_algorithm}"

                self.assert_client_error(
                    lambda c=client, k=key, ct=checksum_type, ca=checksum_algorithm: self.multipart_upload_checksum(c, bucket_name, k, ct, ca),
                    400,
                    md.INVALID_REQUEST,
                )

    @pytest.mark.tag("checksum")
    def test_multipart_copy_checksum(self):
        bucket_name = self.create_bucket(28)

        for request_option, response_option, checksum_type, algorithms in _CHECKSUM_TEST_CONFIGS:
            client = self.get_client_with_checksum(True, request_option, response_option)

            for checksum_algorithm in algorithms:
                prefix = f"req_{request_option}/resp_{response_option}"
                key = f"{prefix}/sync/{checksum_type.lower()}/{checksum_algorithm}"

                self.multipart_upload_checksum(client, bucket_name, key, checksum_type, checksum_algorithm)
                self._multipart_copy_checksum(client, bucket_name, key, bucket_name, key, checksum_algorithm)

    @pytest.mark.tag("checksum")
    def test_create_multipart_upload_empty_checksum_algorithm(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 29)
        key = "test_create_multipart_upload_empty_checksum_algorithm"
        checksum_type = "FULL_OBJECT"

        self.assert_client_error(
            lambda: client.create_multipart_upload(
                Bucket=bucket_name,
                Key=key,
                ChecksumType=checksum_type,
            ),
            400,
            md.INVALID_REQUEST,
        )

    @pytest.mark.tag("checksum")
    def test_create_multipart_upload_empty_checksum_type(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 30)
        key = "test_create_multipart_upload_empty_checksum_type"
        size = 10 * md.MB
        part_size = 5 * md.MB
        checksum_type = "COMPOSITE"
        checksum_algorithm = "CRC32"
        upload_data = MultipartUploadData()

        create_response = client.create_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            ChecksumAlgorithm=checksum_algorithm,
        )
        upload_data.upload_id = create_response["UploadId"]

        parts = utils.generate_random_string(size, part_size)
        for part in parts:
            upload_data.append_body(part)
            part_response = client.upload_part(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_data.upload_id,
                PartNumber=upload_data.next_part_number(),
                Body=part.encode("utf-8"),
                ChecksumAlgorithm=checksum_algorithm,
            )
            checksum.checksum_compare_part(checksum_algorithm, part, part_response)
            upload_data.add_part_with_checksum(checksum_algorithm, part_response)

        complete_response = client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_data.upload_id,
            ChecksumType=checksum_type,
            MultipartUpload=upload_data.completed_multipart_upload(),
        )
        checksum.checksum_compare_multipart(checksum_algorithm, upload_data, complete_response)

    @pytest.mark.tag("If Match")
    def test_upload_part_copy_if_match_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 31)
        source = "test_upload_part_copy_if_match_good_source"
        target = "test_upload_part_copy_if_match_good_target"

        etag = client.put_object(Bucket=bucket_name, Key=source, Body=source.encode("utf-8"))["ETag"]
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=target)["UploadId"]

        part_response = client.upload_part_copy(
            CopySource={"Bucket": bucket_name, "Key": source},
            CopySourceIfMatch=etag,
            Bucket=bucket_name,
            Key=target,
            UploadId=upload_id,
            PartNumber=1,
        )

        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=target,
            UploadId=upload_id,
            MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part_response["CopyPartResult"]["ETag"]}]},
        )

        response = client.get_object(Bucket=bucket_name, Key=target)
        assert self.get_body(response) == source

    @pytest.mark.tag("If Match")
    def test_upload_part_copy_if_match_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 32)
        source = "test_upload_part_copy_if_match_failed_source"
        target = "test_upload_part_copy_if_match_failed_target"

        client.put_object(Bucket=bucket_name, Key=source, Body=source.encode("utf-8"))
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=target)["UploadId"]

        self.assert_client_error(
            lambda: client.upload_part_copy(
                CopySource={"Bucket": bucket_name, "Key": source},
                CopySourceIfMatch="ABC",
                Bucket=bucket_name,
                Key=target,
                UploadId=upload_id,
                PartNumber=1,
            ),
            412,
            md.PRECONDITION_FAILED,
        )
        client.abort_multipart_upload(Bucket=bucket_name, Key=target, UploadId=upload_id)

    @pytest.mark.tag("If Match")
    def test_upload_part_copy_if_none_match_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 33)
        source = "test_upload_part_copy_if_none_match_good_source"
        target = "test_upload_part_copy_if_none_match_good_target"

        client.put_object(Bucket=bucket_name, Key=source, Body=source.encode("utf-8"))
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=target)["UploadId"]

        part_response = client.upload_part_copy(
            CopySource={"Bucket": bucket_name, "Key": source},
            CopySourceIfNoneMatch="ABC",
            Bucket=bucket_name,
            Key=target,
            UploadId=upload_id,
            PartNumber=1,
        )

        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=target,
            UploadId=upload_id,
            MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part_response["CopyPartResult"]["ETag"]}]},
        )

        response = client.get_object(Bucket=bucket_name, Key=target)
        assert self.get_body(response) == source

    @pytest.mark.tag("If Match")
    def test_upload_part_copy_if_none_match_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 34)
        source = "test_upload_part_copy_if_none_match_failed_source"
        target = "test_upload_part_copy_if_none_match_failed_target"

        etag = client.put_object(Bucket=bucket_name, Key=source, Body=source.encode("utf-8"))["ETag"]
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=target)["UploadId"]

        self.assert_client_error(
            lambda: client.upload_part_copy(
                CopySource={"Bucket": bucket_name, "Key": source},
                CopySourceIfNoneMatch=etag,
                Bucket=bucket_name,
                Key=target,
                UploadId=upload_id,
                PartNumber=1,
            ),
            412,
            md.PRECONDITION_FAILED,
        )
        client.abort_multipart_upload(Bucket=bucket_name, Key=target, UploadId=upload_id)

    @pytest.mark.tag("IfMatch")
    @pytest.mark.tag("IfNoneMatch")
    def test_upload_part_copy_if_match_and_if_none_match(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 35)
        source = "test_upload_part_copy_if_match_and_if_none_match_source"
        target = "test_upload_part_copy_if_match_and_if_none_match_target"

        client.put_object(Bucket=bucket_name, Key=source, Body=source.encode("utf-8"))
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=target)["UploadId"]

        self.assert_client_error(
            lambda: self._upload_part_copy_with_request_headers(
                client,
                bucket_name,
                target,
                upload_id,
                1,
                {"Bucket": bucket_name, "Key": source},
                {"If-Match": "ABC", "If-None-Match": "DEF"},
            ),
            501,
            md.NOT_IMPLEMENTED,
        )
        client.abort_multipart_upload(Bucket=bucket_name, Key=target, UploadId=upload_id)

    @pytest.mark.tag("IfMatch")
    @pytest.mark.tag("IfNoneMatch")
    def test_upload_part_copy_if_match_and_if_none_match_any(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 36)
        source = "test_upload_part_copy_if_match_and_if_none_match_any_source"
        target = "test_upload_part_copy_if_match_and_if_none_match_any_target"

        client.put_object(Bucket=bucket_name, Key=source, Body=source.encode("utf-8"))
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=target)["UploadId"]

        self.assert_client_error(
            lambda: self._upload_part_copy_with_request_headers(
                client,
                bucket_name,
                target,
                upload_id,
                1,
                {"Bucket": bucket_name, "Key": source},
                {"If-Match": "ABC", "If-None-Match": "*"},
            ),
            501,
            md.NOT_IMPLEMENTED,
        )
        client.abort_multipart_upload(Bucket=bucket_name, Key=target, UploadId=upload_id)

    @pytest.mark.tag("If Match")
    def test_upload_part_copy_if_modified_since_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 37)
        source = "test_upload_part_copy_if_modified_since_good_source"
        target = "test_upload_part_copy_if_modified_since_good_target"

        client.put_object(Bucket=bucket_name, Key=source, Body=source.encode("utf-8"))
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=target)["UploadId"]

        part_response = client.upload_part_copy(
            CopySource={"Bucket": bucket_name, "Key": source},
            CopySourceIfModifiedSince=PAST_DATE,
            Bucket=bucket_name,
            Key=target,
            UploadId=upload_id,
            PartNumber=1,
        )

        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=target,
            UploadId=upload_id,
            MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part_response["CopyPartResult"]["ETag"]}]},
        )

        response = client.get_object(Bucket=bucket_name, Key=target)
        assert self.get_body(response) == source

    @pytest.mark.tag("If Match")
    def test_upload_part_copy_if_modified_since_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 38)
        source = "test_upload_part_copy_if_modified_since_failed_source"
        target = "test_upload_part_copy_if_modified_since_failed_target"

        client.put_object(Bucket=bucket_name, Key=source, Body=source.encode("utf-8"))
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=target)["UploadId"]

        last_modified = client.head_object(Bucket=bucket_name, Key=source)["LastModified"]
        after = last_modified + timedelta(seconds=1)

        self.delay(1000)

        self.assert_client_error(
            lambda: client.upload_part_copy(
                CopySource={"Bucket": bucket_name, "Key": source},
                CopySourceIfModifiedSince=after,
                Bucket=bucket_name,
                Key=target,
                UploadId=upload_id,
                PartNumber=1,
            ),
            412,
            md.PRECONDITION_FAILED,
        )
        client.abort_multipart_upload(Bucket=bucket_name, Key=target, UploadId=upload_id)

    @pytest.mark.tag("If Match")
    def test_upload_part_copy_if_unmodified_since_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 39)
        source = "test_upload_part_copy_if_unmodified_since_good_source"
        target = "test_upload_part_copy_if_unmodified_since_good_target"

        client.put_object(Bucket=bucket_name, Key=source, Body=source.encode("utf-8"))
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=target)["UploadId"]

        part_response = client.upload_part_copy(
            CopySource={"Bucket": bucket_name, "Key": source},
            CopySourceIfUnmodifiedSince=FUTURE_DATE,
            Bucket=bucket_name,
            Key=target,
            UploadId=upload_id,
            PartNumber=1,
        )

        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=target,
            UploadId=upload_id,
            MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": part_response["CopyPartResult"]["ETag"]}]},
        )

        response = client.get_object(Bucket=bucket_name, Key=target)
        assert self.get_body(response) == source

    @pytest.mark.tag("If Match")
    def test_upload_part_copy_if_unmodified_since_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 40)
        source = "test_upload_part_copy_if_unmodified_since_failed_source"
        target = "test_upload_part_copy_if_unmodified_since_failed_target"

        client.put_object(Bucket=bucket_name, Key=source, Body=source.encode("utf-8"))
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=target)["UploadId"]

        self.assert_client_error(
            lambda: client.upload_part_copy(
                CopySource={"Bucket": bucket_name, "Key": source},
                CopySourceIfUnmodifiedSince=PAST_DATE,
                Bucket=bucket_name,
                Key=target,
                UploadId=upload_id,
                PartNumber=1,
            ),
            412,
            md.PRECONDITION_FAILED,
        )
        client.abort_multipart_upload(Bucket=bucket_name, Key=target, UploadId=upload_id)

    @pytest.mark.tag("IfMatch")
    def test_complete_multipart_upload_if_match_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 41)
        key = "test_complete_multipart_upload_if_match_good"
        size = 5 * md.MB

        etag = client.put_object(Bucket=bucket_name, Key=key, Body=b"old")["ETag"]

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size)
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_data.upload_id,
            MultipartUpload=upload_data.completed_multipart_upload(),
            IfMatch=etag,
        )

        response = client.get_object(Bucket=bucket_name, Key=key)
        assert self.get_body(response) == upload_data.get_body()

    @pytest.mark.tag("IfMatch")
    def test_complete_multipart_upload_if_match_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 42)
        key = "test_complete_multipart_upload_if_match_failed"
        size = 5 * md.MB

        client.put_object(Bucket=bucket_name, Key=key, Body=b"old")

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size)
        self._assert_precondition_failed(
            lambda: client.complete_multipart_upload(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_data.upload_id,
                MultipartUpload=upload_data.completed_multipart_upload(),
                IfMatch="ABCDEFGHIJKLMNOPQRSTUVWXYZ",
            )
        )

        response = client.get_object(Bucket=bucket_name, Key=key)
        assert self.get_body(response) == "old"

    @pytest.mark.tag("IfNoneMatch")
    def test_complete_multipart_upload_if_none_match_good(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 43)
        key = "test_complete_multipart_upload_if_none_match_good"
        size = 5 * md.MB

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size)
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_data.upload_id,
            MultipartUpload=upload_data.completed_multipart_upload(),
            IfNoneMatch="*",
        )

        response = client.get_object(Bucket=bucket_name, Key=key)
        assert self.get_body(response) == upload_data.get_body()

    @pytest.mark.tag("IfNoneMatch")
    def test_complete_multipart_upload_if_none_match_failed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 44)
        key = "test_complete_multipart_upload_if_none_match_failed"
        size = 5 * md.MB

        client.put_object(Bucket=bucket_name, Key=key, Body=b"old")

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size)
        self._assert_precondition_failed(
            lambda: client.complete_multipart_upload(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_data.upload_id,
                MultipartUpload=upload_data.completed_multipart_upload(),
                IfNoneMatch="*",
            )
        )

        response = client.get_object(Bucket=bucket_name, Key=key)
        assert self.get_body(response) == "old"

    @pytest.mark.tag("IfMatch")
    @pytest.mark.tag("IfNoneMatch")
    def test_complete_multipart_upload_if_match_and_if_none_match(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 45)
        key = "test_complete_multipart_upload_if_match_and_if_none_match"
        size = 5 * md.MB

        etag = client.put_object(Bucket=bucket_name, Key=key, Body=b"old")["ETag"]

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size)
        self.assert_client_error(
            lambda: client.complete_multipart_upload(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_data.upload_id,
                MultipartUpload=upload_data.completed_multipart_upload(),
                IfMatch=etag,
                IfNoneMatch=etag,
            ),
            501,
            md.NOT_IMPLEMENTED,
        )

        response = client.get_object(Bucket=bucket_name, Key=key)
        assert self.get_body(response) == "old"

    @pytest.mark.tag("IfMatch")
    @pytest.mark.tag("IfNoneMatch")
    def test_complete_multipart_upload_if_match_and_if_none_match_any(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 46)
        key = "test_complete_multipart_upload_if_match_and_if_none_match_any"
        size = 5 * md.MB

        etag = client.put_object(Bucket=bucket_name, Key=key, Body=b"old")["ETag"]

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size)
        self.assert_client_error(
            lambda: client.complete_multipart_upload(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_data.upload_id,
                MultipartUpload=upload_data.completed_multipart_upload(),
                IfMatch=etag,
                IfNoneMatch="*",
            ),
            501,
            md.NOT_IMPLEMENTED,
        )

        response = client.get_object(Bucket=bucket_name, Key=key)
        assert self.get_body(response) == "old"

    @pytest.mark.tag("Cancel")
    def test_multipart_upload_abort_during_upload(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 47)
        key = "test_multipart_upload_abort_during_upload"
        part_body = utils.random_text_to_long(5 * md.MB)

        init_response = client.create_multipart_upload(Bucket=bucket_name, Key=key)
        upload_id = init_response["UploadId"]

        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id)

        self.assert_client_error(
            lambda: client.upload_part(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_id,
                PartNumber=1,
                Body=part_body.encode("utf-8"),
            ),
            404,
            md.NO_SUCH_UPLOAD,
        )

    @staticmethod
    def _parts(*parts) -> dict:
        return {"Parts": [{"PartNumber": number, "ETag": etag} for number, etag in parts]}

    def _upload_small_parts(self, client, bucket_name: str, key: str, count: int) -> tuple:
        """10바이트짜리 파트를 count 개 올리고 (upload_id, etag 목록)을 돌려준다."""
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=key)["UploadId"]
        etags = [
            client.upload_part(
                Bucket=bucket_name, Key=key, UploadId=upload_id, PartNumber=number, Body=b"0123456789"
            )["ETag"]
            for number in range(1, count + 1)
        ]
        return upload_id, etags

    @pytest.mark.tag("ERROR")
    def test_upload_part_invalid_part_number(self):
        key = "test_upload_part_invalid_part_number"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 49)
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=key)["UploadId"]
        # 파트 번호는 1~10000
        for part_number in (0, 10001):
            self.assert_client_error(
                lambda part_number=part_number: client.upload_part(
                    Bucket=bucket_name, Key=key, UploadId=upload_id, PartNumber=part_number, Body=b"content"
                ),
                400,
                md.INVALID_ARGUMENT,
            )
        client.upload_part(Bucket=bucket_name, Key=key, UploadId=upload_id, PartNumber=10000, Body=b"content")
        parts = client.list_parts(Bucket=bucket_name, Key=key, UploadId=upload_id)["Parts"]
        assert [part["PartNumber"] for part in parts] == [10000]

    @pytest.mark.tag("ERROR")
    def test_upload_part_no_such_upload(self):
        key = "test_upload_part_no_such_upload"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 50)
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=key)["UploadId"]
        # 없는 업로드 ID, 다른 키의 업로드 ID
        for target_key, target_upload_id in ((key, "invalid"), (key + "_other", upload_id)):
            self.assert_client_error(
                lambda target_key=target_key, target_upload_id=target_upload_id: client.upload_part(
                    Bucket=bucket_name, Key=target_key, UploadId=target_upload_id, PartNumber=1, Body=b"content"
                ),
                404,
                md.NO_SUCH_UPLOAD,
            )
            self.assert_client_error(
                lambda target_key=target_key, target_upload_id=target_upload_id: client.list_parts(
                    Bucket=bucket_name, Key=target_key, UploadId=target_upload_id
                ),
                404,
                md.NO_SUCH_UPLOAD,
            )

    @pytest.mark.tag("ContentMD5")
    def test_upload_part_content_md5_mismatch(self):
        key = "test_upload_part_content_md5_mismatch"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 51)
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=key)["UploadId"]
        self.assert_client_error(
            lambda: client.upload_part(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_id,
                PartNumber=1,
                Body=b"content",
                ContentMD5=utils.get_md5("other"),
            ),
            400,
            md.BAD_DIGEST,
        )
        assert not client.list_parts(Bucket=bucket_name, Key=key, UploadId=upload_id).get("Parts")

    @pytest.mark.tag("Access")
    def test_multipart_access_denied(self):
        key = "test_multipart_access_denied"
        client = self.get_client()
        alt_client = self.get_alt_client()
        bucket_name = self.create_bucket(client, 52)
        upload_id, etags = self._upload_small_parts(client, bucket_name, key, 1)
        denied = [
            lambda: alt_client.create_multipart_upload(Bucket=bucket_name, Key=key),
            lambda: alt_client.upload_part(
                Bucket=bucket_name, Key=key, UploadId=upload_id, PartNumber=2, Body=b"content"
            ),
            lambda: alt_client.list_parts(Bucket=bucket_name, Key=key, UploadId=upload_id),
            lambda: alt_client.list_multipart_uploads(Bucket=bucket_name),
            lambda: alt_client.complete_multipart_upload(
                Bucket=bucket_name, Key=key, UploadId=upload_id, MultipartUpload=self._parts((1, etags[0]))
            ),
            lambda: alt_client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id),
        ]
        for request in denied:
            self.assert_client_error(request, 403, md.ACCESS_DENIED)
        # 업로드는 그대로 남아 있다
        parts = client.list_parts(Bucket=bucket_name, Key=key, UploadId=upload_id)["Parts"]
        assert [part["PartNumber"] for part in parts] == [1]

    @pytest.mark.tag("ERROR")
    def test_multipart_bucket_not_exist(self):
        client = self.get_client()
        bucket_name = self.get_new_bucket_name_only(53)
        self.assert_client_error(
            lambda: client.create_multipart_upload(Bucket=bucket_name, Key="key"), 404, md.NO_SUCH_BUCKET
        )
        self.assert_client_error(lambda: client.list_multipart_uploads(Bucket=bucket_name), 404, md.NO_SUCH_BUCKET)

    @pytest.mark.tag("StorageClass")
    def test_multipart_invalid_storage_class(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 54)
        self.assert_client_error(
            lambda: client.create_multipart_upload(Bucket=bucket_name, Key="key", StorageClass="INVALID"),
            400,
            md.INVALID_STORAGE_CLASS,
        )
        assert not client.list_multipart_uploads(Bucket=bucket_name).get("Uploads")

    @pytest.mark.tag("List")
    def test_list_parts_max_parts(self):
        key = "test_list_parts_max_parts"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 55)
        upload_id, _ = self._upload_small_parts(client, bucket_name, key, 3)

        def list_parts(**kwargs):
            return client.list_parts(Bucket=bucket_name, Key=key, UploadId=upload_id, **kwargs)

        def numbers(response):
            return [part["PartNumber"] for part in response.get("Parts", [])]

        response = list_parts()
        assert numbers(response) == [1, 2, 3]
        assert response["IsTruncated"] is False
        assert response["MaxParts"] == 1000

        response = list_parts(MaxParts=2)
        assert numbers(response) == [1, 2]
        assert response["IsTruncated"] is True
        assert response["NextPartNumberMarker"] == 2

        response = list_parts(PartNumberMarker=2)
        assert numbers(response) == [3]
        assert response["IsTruncated"] is False

        response = list_parts(MaxParts=0)
        assert numbers(response) == []
        assert response["IsTruncated"] is False

        # 1000 보다 큰 값은 1000 으로 낮춘다
        assert list_parts(MaxParts=1001)["MaxParts"] == 1000
        self.assert_client_error(lambda: list_parts(MaxParts=-1), 400, md.INVALID_ARGUMENT)

    @pytest.mark.tag("ERROR")
    def test_complete_multipart_upload_invalid_part_order(self):
        key = "test_complete_multipart_upload_invalid_part_order"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 56)
        upload_id, etags = self._upload_small_parts(client, bucket_name, key, 2)
        # 파트 번호는 오름차순이어야 하고 중복될 수 없다
        for parts in (((2, etags[1]), (1, etags[0])), ((1, etags[0]), (1, etags[0]))):
            self.assert_client_error(
                lambda parts=parts: client.complete_multipart_upload(
                    Bucket=bucket_name, Key=key, UploadId=upload_id, MultipartUpload=self._parts(*parts)
                ),
                400,
                md.INVALID_PART_ORDER,
            )
        self.assert_client_error(lambda: client.head_object(Bucket=bucket_name, Key=key), 404, "404")

    @pytest.mark.tag("ERROR")
    def test_complete_multipart_upload_no_parts(self):
        key = "test_complete_multipart_upload_no_parts"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 57)
        upload_id, _ = self._upload_small_parts(client, bucket_name, key, 1)
        self.assert_client_error(
            lambda: client.complete_multipart_upload(
                Bucket=bucket_name, Key=key, UploadId=upload_id, MultipartUpload={"Parts": []}
            ),
            400,
            md.MALFORMED_XML,
        )

    @pytest.mark.tag("Check")
    def test_complete_multipart_upload_skip_part(self):
        key = "test_complete_multipart_upload_skip_part"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 58)
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=key)["UploadId"]
        bodies = {1: b"a" * (5 * md.MB), 2: b"b" * (5 * md.MB), 3: b"c" * 10}
        etags = {
            number: client.upload_part(
                Bucket=bucket_name, Key=key, UploadId=upload_id, PartNumber=number, Body=body
            )["ETag"]
            for number, body in bodies.items()
        }

        # 올린 파트 중 일부만 골라 완료할 수 있고, ETag 는 따옴표가 없어도 된다
        response = client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_id,
            MultipartUpload=self._parts((1, etags[1].strip('"')), (3, etags[3].strip('"'))),
        )
        assert response["ETag"].endswith('-2"')
        assert response["Bucket"] == bucket_name
        assert response["Key"] == key

        response = client.get_object(Bucket=bucket_name, Key=key)
        assert response["ContentLength"] == len(bodies[1]) + len(bodies[3])
        assert response["Body"].read() == bodies[1] + bodies[3]

    @pytest.mark.tag("Check")
    def test_complete_multipart_upload_twice(self):
        key = "test_complete_multipart_upload_twice"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 59)
        upload_id, etags = self._upload_small_parts(client, bucket_name, key, 1)
        parts = self._parts((1, etags[0]))
        first = client.complete_multipart_upload(
            Bucket=bucket_name, Key=key, UploadId=upload_id, MultipartUpload=parts
        )
        assert first["ETag"].endswith('-1"')

        # 완료한 업로드를 같은 내용으로 다시 완료하면 같은 결과로 성공한다
        second = client.complete_multipart_upload(
            Bucket=bucket_name, Key=key, UploadId=upload_id, MultipartUpload=parts
        )
        assert second["ETag"] == first["ETag"]

        # 완료한 업로드에는 파트를 더 올리거나 목록을 볼 수 없고, 중단 요청은 성공한다
        self.assert_client_error(
            lambda: client.upload_part(Bucket=bucket_name, Key=key, UploadId=upload_id, PartNumber=2, Body=b"content"),
            404,
            md.NO_SUCH_UPLOAD,
        )
        self.assert_client_error(
            lambda: client.list_parts(Bucket=bucket_name, Key=key, UploadId=upload_id), 404, md.NO_SUCH_UPLOAD
        )
        response = client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 204
        assert self.get_body(client.get_object(Bucket=bucket_name, Key=key)) == "0123456789"

    @pytest.mark.tag("Check")
    def test_abort_multipart_upload_twice(self):
        key = "test_abort_multipart_upload_twice"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 60)
        upload_id, etags = self._upload_small_parts(client, bucket_name, key, 1)
        client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id)

        # 이미 중단한 업로드를 다시 중단해도 성공한다
        response = client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 204

        self.assert_client_error(
            lambda: client.upload_part(Bucket=bucket_name, Key=key, UploadId=upload_id, PartNumber=1, Body=b"content"),
            404,
            md.NO_SUCH_UPLOAD,
        )
        self.assert_client_error(
            lambda: client.complete_multipart_upload(
                Bucket=bucket_name, Key=key, UploadId=upload_id, MultipartUpload=self._parts((1, etags[0]))
            ),
            404,
            md.NO_SUCH_UPLOAD,
        )

    def _create_uploads(self, client, bucket_name: str) -> None:
        """a/1 에 2개, a/2, b/1, c 에 1개씩 업로드를 만든다."""
        for key in ("a/1", "a/1", "a/2", "b/1", "c"):
            client.create_multipart_upload(Bucket=bucket_name, Key=key)

    @staticmethod
    def _upload_keys(response) -> list:
        return [upload["Key"] for upload in response.get("Uploads", [])]

    @pytest.mark.tag("List")
    def test_list_multipart_uploads_prefix_delimiter(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 61)
        self._create_uploads(client, bucket_name)

        response = client.list_multipart_uploads(Bucket=bucket_name)
        assert self._upload_keys(response) == ["a/1", "a/1", "a/2", "b/1", "c"]
        assert response["IsTruncated"] is False
        assert response["MaxUploads"] == 1000

        response = client.list_multipart_uploads(Bucket=bucket_name, Prefix="a/")
        assert self._upload_keys(response) == ["a/1", "a/1", "a/2"]

        response = client.list_multipart_uploads(Bucket=bucket_name, Delimiter="/")
        assert self._upload_keys(response) == ["c"]
        assert [prefix["Prefix"] for prefix in response["CommonPrefixes"]] == ["a/", "b/"]

    @pytest.mark.tag("List")
    def test_list_multipart_uploads_pagination(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 62)
        self._create_uploads(client, bucket_name)

        response = client.list_multipart_uploads(Bucket=bucket_name, MaxUploads=2)
        assert self._upload_keys(response) == ["a/1", "a/1"]
        assert response["IsTruncated"] is True
        assert response["NextKeyMarker"] == "a/1"
        assert response["NextUploadIdMarker"] == response["Uploads"][1]["UploadId"]

        response = client.list_multipart_uploads(
            Bucket=bucket_name,
            MaxUploads=2,
            KeyMarker=response["NextKeyMarker"],
            UploadIdMarker=response["NextUploadIdMarker"],
        )
        assert self._upload_keys(response) == ["a/2", "b/1"]
        assert response["IsTruncated"] is True

        # 키 마커만 주면 그 키의 업로드는 모두 건너뛴다
        response = client.list_multipart_uploads(Bucket=bucket_name, KeyMarker="a/1")
        assert self._upload_keys(response) == ["a/2", "b/1", "c"]
        assert response["IsTruncated"] is False

    @pytest.mark.tag("List")
    def test_list_multipart_uploads_max_uploads(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 63)
        self._create_uploads(client, bucket_name)

        response = client.list_multipart_uploads(Bucket=bucket_name, MaxUploads=0)
        assert self._upload_keys(response) == []
        assert response["IsTruncated"] is False

        # 1000 보다 큰 값은 1000 으로 낮춘다
        assert client.list_multipart_uploads(Bucket=bucket_name, MaxUploads=1001)["MaxUploads"] == 1000
        self.assert_client_error(
            lambda: client.list_multipart_uploads(Bucket=bucket_name, MaxUploads=-1), 400, md.INVALID_ARGUMENT
        )

    @pytest.mark.tag("ERROR")
    def test_upload_part_copy_source_not_exist(self):
        key = "test_upload_part_copy_source_not_exist"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 64)
        client.put_object(Bucket=bucket_name, Key="source", Body=b"0123456789")
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=key)["UploadId"]

        def copy(source_bucket: str, source_key: str, target_upload_id: str = upload_id):
            return client.upload_part_copy(
                Bucket=bucket_name,
                Key=key,
                UploadId=target_upload_id,
                PartNumber=1,
                CopySource={"Bucket": source_bucket, "Key": source_key},
            )

        self.assert_client_error(lambda: copy(bucket_name, "not_exist"), 404, md.NO_SUCH_KEY)
        self.assert_client_error(
            lambda: copy(self.get_new_bucket_name_only(64), "source"), 404, md.NO_SUCH_BUCKET
        )
        self.assert_client_error(lambda: copy(bucket_name, "source", "invalid"), 404, md.NO_SUCH_UPLOAD)
        assert not client.list_parts(Bucket=bucket_name, Key=key, UploadId=upload_id).get("Parts")

    @pytest.mark.tag("ERROR")
    def test_upload_part_copy_invalid_range_format(self):
        key = "test_upload_part_copy_invalid_range_format"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 65)
        client.put_object(Bucket=bucket_name, Key="source", Body=b"0123456789")
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=key)["UploadId"]
        # bytes=시작-끝 형식만 허용한다(뒤에서부터의 길이 지정 불가)
        for value in ("bytes=abc", "bytes=-5"):
            self.assert_client_error(
                lambda value=value: client.upload_part_copy(
                    Bucket=bucket_name,
                    Key=key,
                    UploadId=upload_id,
                    PartNumber=1,
                    CopySource={"Bucket": bucket_name, "Key": "source"},
                    CopySourceRange=value,
                ),
                400,
                md.INVALID_ARGUMENT,
            )

    @pytest.mark.tag("PartNumber")
    def test_multipart_get_part_number(self):
        key = "test_multipart_get_part_number"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 66)
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=key)["UploadId"]
        bodies = [b"a" * (5 * md.MB), b"b" * 10]
        etags = [
            client.upload_part(
                Bucket=bucket_name, Key=key, UploadId=upload_id, PartNumber=index + 1, Body=body
            )["ETag"]
            for index, body in enumerate(bodies)
        ]
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_id,
            MultipartUpload=self._parts((1, etags[0]), (2, etags[1])),
        )
        total = len(bodies[0]) + len(bodies[1])

        # partNumber 를 주면 그 파트만 206 으로 돌려주고 전체 파트 수를 알려준다
        response = client.head_object(Bucket=bucket_name, Key=key, PartNumber=1)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert response["ContentLength"] == len(bodies[0])
        assert response["PartsCount"] == 2
        assert response["ContentRange"] == f"bytes 0-{len(bodies[0]) - 1}/{total}"

        response = client.get_object(Bucket=bucket_name, Key=key, PartNumber=2)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert response["PartsCount"] == 2
        assert response["ContentRange"] == f"bytes {len(bodies[0])}-{total - 1}/{total}"
        assert response["Body"].read() == bodies[1]

        self.assert_client_error(
            lambda: client.get_object(Bucket=bucket_name, Key=key, PartNumber=3), 416, md.INVALID_PART_NUMBER
        )

    _SAME_KEY_BODIES = ["a" * md.KB, "b" * md.KB, "c" * md.KB]

    def _complete_same_key_uploads(self, client, bucket_name: str, key: str) -> list:
        """같은 키로 업로드 3개(a, b, c)를 모두 열고 파트를 올린 뒤 a, b, c 순으로 완료한다."""
        upload_ids = [
            client.create_multipart_upload(Bucket=bucket_name, Key=key)["UploadId"] for _ in self._SAME_KEY_BODIES
        ]
        etags = [
            client.upload_part(
                Bucket=bucket_name, Key=key, UploadId=upload_id, PartNumber=1, Body=body.encode("utf-8")
            )["ETag"]
            for upload_id, body in zip(upload_ids, self._SAME_KEY_BODIES)
        ]
        assert len(client.list_multipart_uploads(Bucket=bucket_name).get("Uploads", [])) == 3

        responses = [
            client.complete_multipart_upload(
                Bucket=bucket_name, Key=key, UploadId=upload_id, MultipartUpload=self._parts((1, etag))
            )
            for upload_id, etag in zip(upload_ids, etags)
        ]
        assert not client.list_multipart_uploads(Bucket=bucket_name).get("Uploads")
        return responses

    @pytest.mark.tag("OverWrite")
    def test_multipart_upload_same_key_complete_order(self):
        key = "test_multipart_upload_same_key_complete_order"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 67)

        responses = self._complete_same_key_uploads(client, bucket_name, key)

        # 마지막에 완료한 c 가 남는다
        response = client.get_object(Bucket=bucket_name, Key=key)
        assert response["ETag"] == responses[2]["ETag"]
        assert self.get_body(response) == self._SAME_KEY_BODIES[2]
        assert self.get_keys(client.list_objects_v2(Bucket=bucket_name).get("Contents")) == [key]

    @pytest.mark.tag("Versioning")
    def test_multipart_upload_same_key_complete_order_versioning(self):
        key = "test_multipart_upload_same_key_complete_order_versioning"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 68)
        self.check_configure_versioning_retry(bucket_name, "Enabled")

        responses = self._complete_same_key_uploads(client, bucket_name, key)
        version_ids = [response.get("VersionId") for response in responses]
        assert all(version_ids)

        # 완료한 순서대로 a, b, c 버전이 쌓이고 c 가 최신이다
        versions = client.list_object_versions(Bucket=bucket_name)["Versions"]
        assert [version["VersionId"] for version in versions] == version_ids[::-1]
        assert [version["IsLatest"] for version in versions] == [True, False, False]

        for version_id, body, completed in zip(version_ids, self._SAME_KEY_BODIES, responses):
            response = client.get_object(Bucket=bucket_name, Key=key, VersionId=version_id)
            assert response["ETag"] == completed["ETag"]
            assert self.get_body(response) == body
        assert self.get_body(client.get_object(Bucket=bucket_name, Key=key)) == self._SAME_KEY_BODIES[2]
