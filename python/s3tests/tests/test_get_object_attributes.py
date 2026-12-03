"""GetObjectAttributes tests ported from Java testV2/GetObjectAttributes.java."""

from __future__ import annotations

import pytest

from s3tests.data import main_data as md
from s3tests.test_base import S3TestBase
from s3tests.utils import checksum, utils


class TestGetObjectAttributes(S3TestBase):
    @pytest.mark.tag("Basic")
    def test_get_object_attributes_basic(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 1)
        key = "test_get_object_attributes_basic"

        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))

        response = client.get_object_attributes(
            Bucket=bucket_name,
            Key=key,
            ObjectAttributes=["ObjectSize", "StorageClass", "ETag"],
        )
        assert response is not None
        assert response["ObjectSize"] == len(key)
        assert response["StorageClass"] == "STANDARD"
        assert response.get("ETag") is not None

    @pytest.mark.tag("SpecificAttributes")
    def test_get_object_attributes_specific_attributes(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 2)
        key = "test_get_object_attributes_specific_attributes"

        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))

        size_response = client.get_object_attributes(
            Bucket=bucket_name,
            Key=key,
            ObjectAttributes=["ObjectSize"],
        )
        assert size_response is not None
        assert size_response["ObjectSize"] == len(key)
        assert size_response.get("Checksum") is None

        etag_response = client.get_object_attributes(
            Bucket=bucket_name,
            Key=key,
            ObjectAttributes=["ETag"],
        )
        assert etag_response is not None
        assert etag_response.get("ETag") is not None
        assert etag_response.get("ObjectSize") is None

    @pytest.mark.tag("Multipart")
    def test_get_object_attributes_multipart(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 3)
        key = "test_get_object_attributes_multipart"
        size = 10 * md.MB

        upload_data = self.setup_multipart_upload(client, bucket_name, key, size)
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_data.upload_id,
            MultipartUpload=upload_data.completed_multipart_upload(),
        )

        response = client.get_object_attributes(
            Bucket=bucket_name,
            Key=key,
            ObjectAttributes=["ObjectSize", "StorageClass", "ETag", "ObjectParts"],
        )
        assert response is not None
        assert response["ObjectSize"] == size
        assert response["StorageClass"] == "STANDARD"
        assert response.get("ETag") is not None
        assert response.get("ObjectParts") is not None
        assert response["ObjectParts"]["TotalPartsCount"] > 0
        assert response["ObjectParts"]["TotalPartsCount"] == len(upload_data.parts)

    @pytest.mark.tag("Checksum")
    def test_get_object_attributes_with_checksum(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 4)
        key = "test_get_object_attributes_with_checksum"

        client.put_object(
            Bucket=bucket_name,
            Key=key,
            Body=key.encode("utf-8"),
            ChecksumAlgorithm="SHA256",
        )

        response = client.get_object_attributes(
            Bucket=bucket_name,
            Key=key,
            ObjectAttributes=["Checksum"],
        )
        assert response is not None
        assert response.get("Checksum") is not None

    @pytest.mark.tag("ERROR")
    def test_get_object_attributes_non_existent_object(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 5)
        key = "test_get_object_attributes_non_existent_object"

        self.assert_client_error(
            lambda: client.get_object_attributes(
                Bucket=bucket_name,
                Key=key,
                ObjectAttributes=["ObjectSize"],
            ),
            404,
            md.NO_SUCH_KEY,
        )

    @pytest.mark.tag("ERROR")
    def test_get_object_attributes_non_existent_bucket(self):
        client = self.get_client()
        bucket_name = f"non-existent-bucket-{utils.random_text(10).lower()}"
        key = "test_get_object_attributes_non_existent_bucket"

        self.assert_client_error(
            lambda: client.get_object_attributes(
                Bucket=bucket_name,
                Key=key,
                ObjectAttributes=["ObjectSize"],
            ),
            404,
            md.NO_SUCH_BUCKET,
        )

    @pytest.mark.tag("ERROR")
    def test_get_object_attributes_no_attributes(self):
        from botocore.exceptions import ClientError, ParamValidationError

        client = self.get_client()
        bucket_name = self.create_bucket(client, 7)
        key = "test_get_object_attributes_no_attributes"

        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))

        # Java reaches the service (400 InvalidRequest); botocore validates ObjectAttributes first.
        with pytest.raises((ClientError, ParamValidationError)) as exc_info:
            client.get_object_attributes(Bucket=bucket_name, Key=key)
        if isinstance(exc_info.value, ClientError):
            assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
            assert exc_info.value.response["Error"]["Code"] == md.INVALID_REQUEST


    @pytest.mark.tag("Versioning")
    def test_get_object_attributes_with_version_id(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 8)
        key = "test_get_object_attributes_with_version_id"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        content1 = f"{key}-v1"
        client.put_object(Bucket=bucket_name, Key=key, Body=content1.encode("utf-8"))
        content2 = f"{key}-v2"
        client.put_object(Bucket=bucket_name, Key=key, Body=content2.encode("utf-8"))

        list_response = client.list_object_versions(Bucket=bucket_name, Prefix=key)
        versions = list_response.get("Versions", [])
        assert len(versions) == 2

        first_version_id = versions[1]["VersionId"]
        second_version_id = versions[0]["VersionId"]

        first_version_response = client.get_object_attributes(
            Bucket=bucket_name,
            Key=key,
            VersionId=first_version_id,
            ObjectAttributes=["ObjectSize"],
        )
        second_version_response = client.get_object_attributes(
            Bucket=bucket_name,
            Key=key,
            VersionId=second_version_id,
            ObjectAttributes=["ObjectSize"],
        )
        assert first_version_response["ObjectSize"] == len(content1)
        assert second_version_response["ObjectSize"] == len(content2)

    @pytest.mark.tag("ERROR")
    def test_get_object_attributes_invalid_version_id(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 9)
        key = "test_get_object_attributes_invalid_version_id"

        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))

        self.assert_client_error(
            lambda: client.get_object_attributes(
                Bucket=bucket_name,
                Key=key,
                VersionId="f0lPRNkF3bFOqnocdRx5wLUxaJoESQ59",
                ObjectAttributes=["ObjectSize"],
            ),
            404,
            md.NO_SUCH_VERSION,
        )

    @pytest.mark.tag("LargeMultipart")
    def test_get_object_attributes_large_multipart(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 10)
        key = "test_get_object_attributes_large_multipart"
        size = 100 * md.MB
        part_size = 5 * md.MB

        init_response = client.create_multipart_upload(Bucket=bucket_name, Key=key)
        upload_id = init_response["UploadId"]
        parts = []
        part_count = size // part_size
        for part_number in range(1, part_count + 1):
            part_content = utils.random_text_to_long(part_size)
            part_response = client.upload_part(
                Bucket=bucket_name,
                Key=key,
                UploadId=upload_id,
                PartNumber=part_number,
                Body=part_content.encode("utf-8"),
            )
            parts.append({"PartNumber": part_number, "ETag": part_response["ETag"]})

        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_id,
            MultipartUpload={"Parts": parts},
        )

        response = client.get_object_attributes(
            Bucket=bucket_name,
            Key=key,
            ObjectAttributes=["ObjectSize", "ObjectParts"],
        )
        assert response is not None
        assert response["ObjectSize"] == size
        assert response.get("ObjectParts") is not None
        assert response["ObjectParts"]["TotalPartsCount"] == part_count

    @pytest.mark.tag("Metadata")
    def test_get_object_attributes_with_metadata(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 11)
        key = "test_get_object_attributes_with_metadata"
        metadata = {
            "custom-key1": "custom-value1",
            "custom-key2": "custom-value2",
        }

        client.put_object(
            Bucket=bucket_name,
            Key=key,
            Body=key.encode("utf-8"),
            Metadata=metadata,
        )

        response = client.get_object_attributes(
            Bucket=bucket_name,
            Key=key,
            ObjectAttributes=["ObjectSize", "ETag"],
        )
        assert response is not None
        assert response["ObjectSize"] == len(key)

        head_response = client.head_object(Bucket=bucket_name, Key=key)
        assert head_response["Metadata"] == metadata

    @pytest.mark.tag("Encryption")
    def test_get_object_attributes_with_sse_s3(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 12)
        key = "test_get_object_attributes_with_sse_s3"

        client.put_object(
            Bucket=bucket_name,
            Key=key,
            Body=key.encode("utf-8"),
            ServerSideEncryption="AES256",
        )

        response = client.get_object_attributes(
            Bucket=bucket_name,
            Key=key,
            ObjectAttributes=["ObjectSize", "ETag"],
        )
        assert response is not None
        assert response["ObjectSize"] == len(key)

        head_response = client.head_object(Bucket=bucket_name, Key=key)
        assert head_response.get("ServerSideEncryption") == "AES256"

    @pytest.mark.tag("Async")
    def test_get_object_attributes_async(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 13)
        key = "test_get_object_attributes_async"

        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))

        response = client.get_object_attributes(
            Bucket=bucket_name,
            Key=key,
            ObjectAttributes=["ObjectSize", "ETag"],
        )
        assert response is not None
        assert response["ObjectSize"] == len(key)
        assert response.get("ETag") is not None

    @pytest.mark.tag("ERROR")
    def test_get_object_attributes_async_error(self):
        client = self.get_client()
        bucket_name = self.get_new_bucket_name_only(14)
        key = "test_get_object_attributes_async_error"

        self.assert_client_error(
            lambda: client.get_object_attributes(
                Bucket=bucket_name,
                Key=key,
                ObjectAttributes=["ObjectSize"],
            ),
            404,
            md.NO_SUCH_BUCKET,
        )

    @pytest.mark.tag("AllAttributes")
    def test_get_object_attributes_all_attributes(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 15)
        key = "test_get_object_attributes_all_attributes"
        size = 10 * md.MB
        checksum_type = "FULL_OBJECT"
        checksum_algorithm = "CRC64NVME"

        init_response = client.create_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            ChecksumType=checksum_type,
            ChecksumAlgorithm=checksum_algorithm,
        )
        upload_id = init_response["UploadId"]
        part_content = utils.random_text_to_long(size)
        part_params = checksum.apply_put_checksum_params(
            {
                "Bucket": bucket_name,
                "Key": key,
                "UploadId": upload_id,
                "PartNumber": 1,
                "Body": part_content.encode("utf-8"),
            },
            checksum_algorithm,
            part_content,
        )
        part_response = client.upload_part(**part_params)
        parts = [{"PartNumber": 1, "ETag": part_response["ETag"]}]

        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_id,
            ChecksumType=checksum_type,
            MultipartUpload={"Parts": parts},
        )

        response = client.get_object_attributes(
            Bucket=bucket_name,
            Key=key,
            ObjectAttributes=[
                "ObjectSize",
                "StorageClass",
                "ETag",
                "ObjectParts",
                "Checksum",
            ],
        )
        assert response is not None
        assert response["ObjectSize"] == size
        assert response["StorageClass"] == "STANDARD"
        assert response.get("ETag") is not None
        assert response.get("ObjectParts") is not None
        assert response["ObjectParts"]["TotalPartsCount"] == 1
        assert response.get("Checksum") is not None

    @pytest.mark.tag("ERROR")
    def test_get_object_attributes_invalid_attribute(self):
        key = "test_get_object_attributes_invalid_attribute"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 16)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        # 알 수 없는 속성 이름이 하나라도 있으면 거부된다
        for attributes in (["Invalid"], ["ETag", "Invalid"]):
            self.assert_client_error(
                lambda attributes=attributes: client.get_object_attributes(
                    Bucket=bucket_name, Key=key, ObjectAttributes=attributes
                ),
                400,
                md.INVALID_ARGUMENT,
            )

    @pytest.mark.tag("Access")
    def test_get_object_attributes_access_denied(self):
        key = "test_get_object_attributes_access_denied"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 17)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self.assert_client_error(
            lambda: self.get_alt_client().get_object_attributes(
                Bucket=bucket_name, Key=key, ObjectAttributes=["ETag", "ObjectSize"]
            ),
            403,
            md.ACCESS_DENIED,
        )

    @pytest.mark.tag("Version")
    def test_get_object_attributes_delete_marker(self):
        key = "test_get_object_attributes_delete_marker"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 18)
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        version_id = client.put_object(Bucket=bucket_name, Key=key, Body=b"content")["VersionId"]
        client.delete_object(Bucket=bucket_name, Key=key)

        # 최신 버전이 삭제 마커이면 없는 키로 취급한다
        self.assert_client_error(
            lambda: client.get_object_attributes(Bucket=bucket_name, Key=key, ObjectAttributes=["ETag"]),
            404,
            md.NO_SUCH_KEY,
        )
        # 버전을 지정하면 삭제 마커 아래의 버전을 조회할 수 있다
        response = client.get_object_attributes(
            Bucket=bucket_name, Key=key, VersionId=version_id, ObjectAttributes=["ObjectSize"]
        )
        assert response["VersionId"] == version_id
        assert response["ObjectSize"] == 7

    # 파트 크기: 5 MiB, 5 MiB, 1 KiB (마지막 파트만 짧다)
    PART_SIZES = [5 * md.MB, 5 * md.MB, md.KB]

    def _upload_checksum_parts(self, client, bucket_name, key, checksum_type):
        """PART_SIZES 3파트를 CRC32 COMPOSITE 또는 CRC64NVME FULL_OBJECT 로 올리고 완료한다.

        완료 응답의 객체 체크섬과 UploadPart 응답의 파트 체크섬을 돌려준다.
        """
        composite = checksum_type == "COMPOSITE"
        algorithm = "CRC32" if composite else "CRC64NVME"
        field = "ChecksumCRC32" if composite else "ChecksumCRC64NVME"
        upload_id = client.create_multipart_upload(
            Bucket=bucket_name, Key=key, ChecksumAlgorithm=algorithm, ChecksumType=checksum_type
        )["UploadId"]
        parts = []
        part_checksums = []
        for index, size in enumerate(self.PART_SIZES):
            part_number = index + 1
            content = utils.random_text_to_long(size)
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
        return complete[field], part_checksums

    @pytest.mark.tag("ObjectParts")
    def test_get_object_attributes_parts_composite(self):
        key = "test_get_object_attributes_parts_composite"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 19)
        object_checksum, part_checksums = self._upload_checksum_parts(client, bucket_name, key, "COMPOSITE")

        response = client.get_object_attributes(
            Bucket=bucket_name, Key=key, ObjectAttributes=["Checksum", "ObjectParts"]
        )

        # 객체 체크섬은 완료 응답의 값에서 파트 수 접미사(-3)를 뺀 값이다
        assert object_checksum.endswith(f"-{len(self.PART_SIZES)}"), object_checksum
        assert response["Checksum"]["ChecksumCRC32"] == object_checksum.rsplit("-", 1)[0]
        assert response["Checksum"]["ChecksumType"] == "COMPOSITE"

        # COMPOSITE 객체는 파트마다 번호·크기·체크섬을 돌려준다
        object_parts = response["ObjectParts"]
        assert object_parts["TotalPartsCount"] == len(self.PART_SIZES)
        assert object_parts.get("IsTruncated", False) is False
        assert [p["PartNumber"] for p in object_parts["Parts"]] == [1, 2, 3]
        assert [p["Size"] for p in object_parts["Parts"]] == self.PART_SIZES
        assert [p.get("ChecksumCRC32") for p in object_parts["Parts"]] == part_checksums

    @pytest.mark.tag("ObjectParts")
    def test_get_object_attributes_parts_pagination(self):
        key = "test_get_object_attributes_parts_pagination"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 20)
        self._upload_checksum_parts(client, bucket_name, key, "COMPOSITE")

        # MaxParts 로 잘라도 TotalPartsCount 는 전체 파트 수이고, 다음 마커는 마지막으로 돌려준 파트 번호다
        first = client.get_object_attributes(
            Bucket=bucket_name, Key=key, ObjectAttributes=["ObjectParts"], MaxParts=2
        )["ObjectParts"]
        assert first["TotalPartsCount"] == len(self.PART_SIZES)
        assert first["MaxParts"] == 2
        assert first["IsTruncated"] is True
        assert first["NextPartNumberMarker"] == 2
        assert [p["PartNumber"] for p in first["Parts"]] == [1, 2]

        # PartNumberMarker 는 그 번호 다음 파트부터 돌려준다
        second = client.get_object_attributes(
            Bucket=bucket_name,
            Key=key,
            ObjectAttributes=["ObjectParts"],
            PartNumberMarker=first["NextPartNumberMarker"],
        )["ObjectParts"]
        assert second["TotalPartsCount"] == len(self.PART_SIZES)
        assert second["PartNumberMarker"] == 2
        assert second.get("IsTruncated", False) is False
        assert [p["PartNumber"] for p in second["Parts"]] == [3]

    @pytest.mark.tag("ObjectParts")
    def test_get_object_attributes_parts_full_object(self):
        key = "test_get_object_attributes_parts_full_object"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 21)
        object_checksum, _ = self._upload_checksum_parts(client, bucket_name, key, "FULL_OBJECT")

        response = client.get_object_attributes(
            Bucket=bucket_name, Key=key, ObjectAttributes=["Checksum", "ObjectParts"]
        )

        # 객체 체크섬은 완료 응답의 값 그대로다
        assert response["Checksum"]["ChecksumCRC64NVME"] == object_checksum
        assert response["Checksum"]["ChecksumType"] == "FULL_OBJECT"
        # FULL_OBJECT 객체는 파트 수만 돌려주고 파트 목록은 없다
        assert response["ObjectParts"]["TotalPartsCount"] == len(self.PART_SIZES)
        assert response["ObjectParts"].get("Parts", []) == []

    @pytest.mark.tag("ObjectParts")
    def test_get_object_attributes_part_number_checksum(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 22)
        _, part_checksums = self._upload_checksum_parts(client, bucket_name, "composite", "COMPOSITE")
        self._upload_checksum_parts(client, bucket_name, "full-object", "FULL_OBJECT")

        # COMPOSITE 객체를 partNumber 로 받으면 그 파트의 체크섬이 온다
        for part_number in (1, 3):
            head = client.head_object(
                Bucket=bucket_name, Key="composite", PartNumber=part_number, ChecksumMode="ENABLED"
            )
            assert head.get("ChecksumCRC32") == part_checksums[part_number - 1]
            assert head.get("ChecksumType") == "COMPOSITE"
        # FULL_OBJECT 객체를 partNumber 로 받으면 체크섬이 오지 않는다
        head = client.head_object(Bucket=bucket_name, Key="full-object", PartNumber=1, ChecksumMode="ENABLED")
        assert head.get("ChecksumCRC64NVME") is None
        assert head["ContentLength"] == self.PART_SIZES[0]
