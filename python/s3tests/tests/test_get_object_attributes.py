"""GetObjectAttributes tests ported from Java testV2/GetObjectAttributes.java."""

from __future__ import annotations

from datetime import timedelta, timezone
from email.utils import format_datetime

import pytest
from botocore.exceptions import ClientError

from s3tests.data import main_data as md
from s3tests.test_base import SSE_CUSTOMER_ALGORITHM, SSE_KEY, S3TestBase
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

    # 32바이트 0 으로 만든 다른 SSE-C 키와 그 MD5
    OTHER_SSE_KEY = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
    OTHER_SSE_KEY_MD5 = "cLyPS3KoaSFGi/joRB3OUQ=="

    @staticmethod
    def _sse_c(key, md5):
        return {"SSECustomerAlgorithm": SSE_CUSTOMER_ALGORITHM, "SSECustomerKey": key, "SSECustomerKeyMD5": md5}

    @staticmethod
    def _http_date(time):
        """조건부 헤더용 HTTP 날짜"""
        return format_datetime(time.astimezone(timezone.utc), usegmt=True)

    @pytest.mark.tag("ETag")
    def test_get_object_attributes_etag(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 23)

        # ETag 는 PutObject·CompleteMultipartUpload 응답의 값에서 따옴표를 뺀 값이다
        put = client.put_object(Bucket=bucket_name, Key="single", Body=b"content")
        single = client.get_object_attributes(Bucket=bucket_name, Key="single", ObjectAttributes=["ETag"])
        assert single["ETag"] == put["ETag"].replace('"', "")

        upload = self.setup_multipart_upload(client, bucket_name, "multipart", 6 * md.MB)
        parts = upload.completed_multipart_upload()
        complete = client.complete_multipart_upload(
            Bucket=bucket_name, Key="multipart", UploadId=upload.upload_id, MultipartUpload=parts
        )
        multipart = client.get_object_attributes(Bucket=bucket_name, Key="multipart", ObjectAttributes=["ETag"])
        assert multipart["ETag"] == complete["ETag"].replace('"', "")
        assert multipart["ETag"].endswith(f"-{len(parts['Parts'])}")

    @pytest.mark.tag("LastModified")
    def test_get_object_attributes_last_modified(self):
        key = "test_get_object_attributes_last_modified"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 24)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")

        # 어떤 속성을 요청해도 Last-Modified 헤더가 오고 HeadObject 와 같다
        head = client.head_object(Bucket=bucket_name, Key=key)
        response = client.get_object_attributes(Bucket=bucket_name, Key=key, ObjectAttributes=["ObjectSize"])
        assert response.get("LastModified") == head["LastModified"]

    @pytest.mark.tag("Versioning")
    def test_get_object_attributes_unversioned(self):
        key = "test_get_object_attributes_unversioned"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 25)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")

        # 버전 관리를 켠 적 없는 버킷은 x-amz-version-id 를 주지 않는다
        response = client.get_object_attributes(Bucket=bucket_name, Key=key, ObjectAttributes=["ObjectSize"])
        assert "VersionId" not in response

        # 버전 관리를 켜면 그 전에 올린 오브젝트는 null 버전이라 versionId=null 로 조회된다.
        # AWS 는 버전 관리를 켜기 전에 쓰던 연결에서는 계속 버전 ID 를 주지 않아 새 클라이언트로 본다
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        null_version = self.get_client().get_object_attributes(
            Bucket=bucket_name, Key=key, VersionId="null", ObjectAttributes=["ObjectSize"]
        )
        assert null_version.get("VersionId") == "null"
        assert null_version["ObjectSize"] == 7

    @pytest.mark.tag("ObjectParts")
    def test_get_object_attributes_single_part_object(self):
        key = "test_get_object_attributes_single_part_object"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 26)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")

        # 멀티파트로 올리지 않은 오브젝트는 ObjectParts 를 요청해도 주지 않는다
        response = client.get_object_attributes(
            Bucket=bucket_name, Key=key, ObjectAttributes=["ObjectParts", "ObjectSize"]
        )
        assert "ObjectParts" not in response, response.get("ObjectParts")
        assert response["ObjectSize"] == 7

    @pytest.mark.tag("Checksum")
    def test_get_object_attributes_checksum_algorithms(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 27)
        unexpected = []

        # 단일 PUT 의 체크섬은 알고리즘마다 PutObject 응답 값 그대로 FULL_OBJECT 로 돌려준다
        for algorithm in ("CRC32", "CRC32C", "SHA1", "SHA256", "CRC64NVME"):
            key = f"checksum-{algorithm}"
            field = f"Checksum{algorithm}"
            put = client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"), ChecksumAlgorithm=algorithm)
            response = client.get_object_attributes(Bucket=bucket_name, Key=key, ObjectAttributes=["Checksum"])
            expected = put.get(field)
            actual = response.get("Checksum", {}).get(field)
            checksum_type = response.get("Checksum", {}).get("ChecksumType")
            if expected is None or expected != actual or checksum_type != "FULL_OBJECT":
                unexpected.append(f"{algorithm} put={expected} got={actual} type={checksum_type}")
        assert unexpected == []

    @pytest.mark.tag("Checksum")
    def test_get_object_attributes_default_checksum(self):
        key = "test_get_object_attributes_default_checksum"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 28)
        # 체크섬 없이 올려도 S3 가 CRC64NVME 전체 체크섬을 계산해 둔다
        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))

        response = client.get_object_attributes(Bucket=bucket_name, Key=key, ObjectAttributes=["Checksum"])
        assert "Checksum" in response
        assert response["Checksum"].get("ChecksumCRC64NVME") == checksum.calculate_checksum("CRC64NVME", key)
        assert response["Checksum"].get("ChecksumType") == "FULL_OBJECT"

    @pytest.mark.tag("Basic")
    def test_get_object_attributes_empty_object(self):
        key = "test_get_object_attributes_empty_object"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 29)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"")

        response = client.get_object_attributes(
            Bucket=bucket_name, Key=key, ObjectAttributes=["ETag", "ObjectSize", "StorageClass"]
        )
        assert response["ObjectSize"] == 0
        assert response["ETag"] == "d41d8cd98f00b204e9800998ecf8427e"
        assert response["StorageClass"] == "STANDARD"

    @pytest.mark.tag("Version")
    def test_get_object_attributes_delete_marker_version_id(self):
        key = "test_get_object_attributes_delete_marker_version_id"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 30)
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        marker_id = client.delete_object(Bucket=bucket_name, Key=key)["VersionId"]

        # 최신 버전이 삭제 마커면 404 에 x-amz-delete-marker: true 와 마커의 버전 ID 를 붙인다
        with pytest.raises(ClientError) as latest:
            client.get_object_attributes(Bucket=bucket_name, Key=key, ObjectAttributes=["ETag"])
        assert latest.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
        assert latest.value.response["Error"]["Code"] == md.NO_SUCH_KEY
        headers = latest.value.response["ResponseMetadata"]["HTTPHeaders"]
        assert headers.get("x-amz-delete-marker") == "true"
        assert headers.get("x-amz-version-id") == marker_id

        # 삭제 마커의 버전 ID 를 지정하면 405 MethodNotAllowed 다
        with pytest.raises(ClientError) as marker:
            client.get_object_attributes(Bucket=bucket_name, Key=key, VersionId=marker_id, ObjectAttributes=["ETag"])
        assert marker.value.response["ResponseMetadata"]["HTTPStatusCode"] == 405
        assert marker.value.response["Error"]["Code"] == md.METHOD_NOT_ALLOWED
        headers = marker.value.response["ResponseMetadata"]["HTTPHeaders"]
        assert headers.get("x-amz-delete-marker") == "true"
        assert headers.get("x-amz-version-id") == marker_id

    @pytest.mark.tag("SSE-C")
    def test_get_object_attributes_sse_c(self):
        key = "test_get_object_attributes_sse_c"
        client = self.get_client_https()
        bucket_name = self.create_bucket(client, 31)
        self.unblock_sse_c(bucket_name)
        put = client.put_object(Bucket=bucket_name, Key=key, Body=b"content", **self.sse_c_extra_args())

        # SSE-C 오브젝트는 키 없이 조회할 수 없다
        self.assert_client_error(
            lambda: client.get_object_attributes(Bucket=bucket_name, Key=key, ObjectAttributes=["ETag"]),
            400,
            md.INVALID_REQUEST,
        )
        # 올린 키로는 조회된다
        response = client.get_object_attributes(
            Bucket=bucket_name, Key=key, ObjectAttributes=["ETag", "ObjectSize"], **self.sse_c_extra_args()
        )
        assert response["ETag"] == put["ETag"].replace('"', "")
        assert response["ObjectSize"] == 7
        # 다른 키는 403, 키와 맞지 않는 MD5 는 400 이다
        self.assert_client_error(
            lambda: client.get_object_attributes(
                Bucket=bucket_name,
                Key=key,
                ObjectAttributes=["ETag"],
                **self._sse_c(self.OTHER_SSE_KEY, self.OTHER_SSE_KEY_MD5),
            ),
            403,
            md.ACCESS_DENIED,
        )
        self.assert_client_error(
            lambda: client.get_object_attributes(
                Bucket=bucket_name, Key=key, ObjectAttributes=["ETag"], **self._sse_c(SSE_KEY, self.OTHER_SSE_KEY_MD5)
            ),
            400,
            md.INVALID_ARGUMENT,
        )

    @pytest.mark.tag("SSE-C")
    def test_get_object_attributes_sse_c_not_encrypted(self):
        key = "test_get_object_attributes_sse_c_not_encrypted"
        client = self.get_client_https()
        bucket_name = self.create_bucket(client, 32)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")

        # SSE-C 로 올리지 않은 오브젝트에 SSE-C 키를 보내면 400 이다
        self.assert_client_error(
            lambda: client.get_object_attributes(
                Bucket=bucket_name, Key=key, ObjectAttributes=["ETag"], **self.sse_c_extra_args()
            ),
            400,
            md.INVALID_REQUEST,
        )

    @pytest.mark.tag("Encryption")
    def test_get_object_attributes_sse_s3_header(self):
        key = "test_get_object_attributes_sse_s3_header"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 33)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content", ServerSideEncryption="AES256")

        # 조회 요청에 x-amz-server-side-encryption 헤더를 보내면 400 이다
        self.assert_client_error(
            lambda: self.backend_call_with_headers(
                client,
                "GetObjectAttributes",
                {"x-amz-server-side-encryption": "AES256"},
                lambda: client.get_object_attributes(Bucket=bucket_name, Key=key, ObjectAttributes=["ETag"]),
            ),
            400,
            md.INVALID_ARGUMENT,
        )

    # 조건부 헤더: API 문서의 요청 문법에는 없지만 설명에 있고 AWS 가 반영한다.
    # 304 가 되어야 하는 If-None-Match 일치·If-Modified-Since 이후 날짜는 AWS 가 500 InternalError 를 돌려주어
    # 테스트하지 않는다(2026-12-03 실측).
    def _attributes_with_headers(self, client, bucket_name, key, attributes, headers):
        return self.backend_call_with_headers(
            client,
            "GetObjectAttributes",
            headers,
            lambda: client.get_object_attributes(Bucket=bucket_name, Key=key, ObjectAttributes=attributes),
        )

    @pytest.mark.tag("Conditional")
    def test_get_object_attributes_if_match(self):
        key = "test_get_object_attributes_if_match"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 34)
        e_tag = client.put_object(Bucket=bucket_name, Key=key, Body=b"content")["ETag"]

        response = self._attributes_with_headers(client, bucket_name, key, ["ETag"], {"If-Match": e_tag})
        assert response["ETag"] == e_tag.replace('"', "")
        self.assert_client_error(
            lambda: self._attributes_with_headers(
                client, bucket_name, key, ["ETag"], {"If-Match": '"00000000000000000000000000000000"'}
            ),
            412,
            md.PRECONDITION_FAILED,
        )

    @pytest.mark.tag("Conditional")
    def test_get_object_attributes_if_unmodified_since(self):
        key = "test_get_object_attributes_if_unmodified_since"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 35)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        last_modified = client.head_object(Bucket=bucket_name, Key=key)["LastModified"]

        # 마지막 수정 시각 이후로 바뀌지 않았으면 200, 그 전 날짜면 412 다
        response = self._attributes_with_headers(
            client, bucket_name, key, ["ObjectSize"], {"If-Unmodified-Since": self._http_date(last_modified)}
        )
        assert response["ObjectSize"] == 7
        self.assert_client_error(
            lambda: self._attributes_with_headers(
                client,
                bucket_name,
                key,
                ["ObjectSize"],
                {"If-Unmodified-Since": self._http_date(last_modified - timedelta(days=1))},
            ),
            412,
            md.PRECONDITION_FAILED,
        )

    @pytest.mark.tag("Conditional")
    def test_get_object_attributes_if_match_and_unmodified_since(self):
        key = "test_get_object_attributes_if_match_and_unmodified_since"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 36)
        e_tag = client.put_object(Bucket=bucket_name, Key=key, Body=b"content")["ETag"]
        last_modified = client.head_object(Bucket=bucket_name, Key=key)["LastModified"]

        # If-Match 가 맞으면 If-Unmodified-Since 가 틀려도 200 이다
        response = self._attributes_with_headers(
            client,
            bucket_name,
            key,
            ["ETag"],
            {"If-Match": e_tag, "If-Unmodified-Since": self._http_date(last_modified - timedelta(days=1))},
        )
        assert response["ETag"] == e_tag.replace('"', "")
