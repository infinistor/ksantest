"""Backend tests ported from Java testV2/Backend.java."""

from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import pytest
from botocore.exceptions import ClientError

from s3tests.auth import aws4_signer_base as aws4
from s3tests.auth.aws4_signer_auth_header import AWS4SignerForAuthorizationHeader
from s3tests.data import backend_headers as bh
from s3tests.data import main_data as md
from s3tests.data.http_result import HttpResult
from s3tests.data.multipart_upload_data import MultipartUploadData, MultipartUploadV2Data
from s3tests.test_base import DEFAULT_PART_SIZE, S3TestBase
from s3tests.utils import checksum, net_utils, utils


# 복제 시 원본 GetObject 응답에서 대상으로 넘어오는 체크섬 알고리즘 목록
REPLICATION_CHECKSUMS = ["CRC32", "CRC32C", "CRC64NVME", "SHA1", "SHA256"]


class TestBackend(S3TestBase):
    @staticmethod
    def _register_put_object_version_headers(client, version_id: str) -> None:
        def _inject(request, **kwargs):
            request.headers[bh.IFS_VERSION_ID] = version_id
            request.headers[bh.KSAN_VERSION_ID] = version_id

        client.meta.events.register("before-sign.s3.PutObject", _inject)

    @staticmethod
    def _register_copy_object_version_headers(client, version_id: str) -> None:
        def _inject(request, **kwargs):
            request.headers[bh.IFS_VERSION_ID] = version_id
            request.headers[bh.KSAN_VERSION_ID] = version_id

        client.meta.events.register("before-sign.s3.CopyObject", _inject)

    # @pytest.mark.tag("PUT")
    # def test_put_object(self):
    #     self.skip_if_aws()
    #     client = self.get_client()
    #     backend_client = self.get_backend_client()
    #     bucket_name = self.create_bucket(client, 1)
    #     key = "test_put_object"
    #     content = "test content"

    #     response = backend_client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))
    #     assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

    #     get_response = client.get_object(Bucket=bucket_name, Key=key)
    #     assert self.get_body(get_response) == content

    # @pytest.mark.tag("GET")
    # def test_get_object(self):
    #     self.skip_if_aws()
    #     client = self.get_client()
    #     backend_client = self.get_backend_client()
    #     bucket_name = self.create_bucket(client, 2)
    #     key = "test_get_object"
    #     content = "test content"

    #     client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))

    #     response = backend_client.get_object(Bucket=bucket_name, Key=key)
    #     assert self.get_body(response) == content

    # @pytest.mark.tag("DELETE")
    # def test_delete_object(self):
    #     self.skip_if_aws()
    #     client = self.get_client()
    #     backend_client = self.get_backend_client()
    #     bucket_name = self.create_bucket(client, 3)
    #     key = "test_delete_object"
    #     content = "test content"

    #     client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))

    #     response = backend_client.delete_object(Bucket=bucket_name, Key=key)
    #     assert response["ResponseMetadata"]["HTTPStatusCode"] == 204

    #     list_response = client.list_objects_v2(Bucket=bucket_name)
    #     assert len(list_response.get("Contents", [])) == 0

    # @pytest.mark.tag("COPY")
    # def test_copy_object(self):
    #     self.skip_if_aws()
    #     client = self.get_client()
    #     backend_client = self.get_backend_client()
    #     source_bucket = self.create_bucket(client, 4)
    #     target_bucket = self.create_bucket(client, 4)
    #     source_key = "test_copy_object_source_key"
    #     target_key = "test_copy_object_target_key"
    #     content = "test content"

    #     client.put_object(Bucket=source_bucket, Key=source_key, Body=content.encode("utf-8"))

    #     response = backend_client.copy_object(
    #         CopySource={"Bucket": source_bucket, "Key": source_key},
    #         Bucket=target_bucket,
    #         Key=target_key,
    #     )
    #     assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

    #     get_response = client.get_object(Bucket=target_bucket, Key=target_key)
    #     assert self.get_body(get_response) == content

    # @pytest.mark.tag("MULTIPART")
    # def test_multipart_upload(self):
    #     self.skip_if_aws()
    #     client = self.get_client()
    #     backend_client = self.get_backend_client()
    #     bucket_name = self.create_bucket(client, 5)
    #     key = "test_multipart_upload"
    #     size = 10 * md.MB

    #     upload_data = self.setup_multipart_upload(backend_client, bucket_name, key, size, DEFAULT_PART_SIZE)
    #     complete_response = backend_client.complete_multipart_upload(
    #         Bucket=bucket_name,
    #         Key=key,
    #         UploadId=upload_data.upload_id,
    #         MultipartUpload=upload_data.completed_multipart_upload(),
    #     )
    #     version_id = complete_response["VersionId"]

    #     response = client.head_object(Bucket=bucket_name, Key=key, VersionId=version_id)
    #     assert response["ContentLength"] == size

    #     self.check_content_using_range(bucket_name, key, upload_data.get_body(), md.MB)

    # @pytest.mark.tag("ACL")
    # def test_put_object_acl(self):
    #     self.skip_if_aws()
    #     client = self.get_client()
    #     backend_client = self.get_backend_client()
    #     bucket_name = self.create_bucket_canned_acl(client, 6)
    #     key = "test_put_object_acl"
    #     content = "test content"

    #     client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))

    #     response = backend_client.put_object_acl(Bucket=bucket_name, Key=key, ACL="public-read")
    #     assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

    #     acl_response = client.get_object_acl(Bucket=bucket_name, Key=key)
    #     assert len(acl_response["Grants"]) == 2

    # @pytest.mark.tag("ACL")
    # def test_get_object_acl(self):
    #     self.skip_if_aws()
    #     client = self.get_client()
    #     backend_client = self.get_backend_client()
    #     bucket_name = self.create_bucket_canned_acl(client, 7)
    #     key = "test_get_object_acl"
    #     content = "test content"

    #     client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"), ACL="public-read")

    #     response = backend_client.get_object_acl(Bucket=bucket_name, Key=key)
    #     assert len(response["Grants"]) == 2

    # @pytest.mark.tag("TAGGING")
    # def test_put_object_tagging(self):
    #     self.skip_if_aws()
    #     client = self.get_client()
    #     backend_client = self.get_backend_client()
    #     bucket_name = self.create_bucket(client, 8)
    #     key = "test_put_object_tagging"
    #     content = "test content"
    #     tagging = {"TagSet": [{"Key": "testKey", "Value": "testValue"}]}

    #     client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))

    #     response = backend_client.put_object_tagging(Bucket=bucket_name, Key=key, Tagging=tagging)
    #     assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

    #     get_response = client.get_object_tagging(Bucket=bucket_name, Key=key)
    #     assert len(get_response["TagSet"]) == 1
    #     assert get_response["TagSet"][0]["Key"] == "testKey"
    #     assert get_response["TagSet"][0]["Value"] == "testValue"

    # @pytest.mark.tag("TAGGING")
    # def test_get_object_tagging(self):
    #     self.skip_if_aws()
    #     client = self.get_client()
    #     backend_client = self.get_backend_client()
    #     bucket_name = self.create_bucket(client, 9)
    #     key = "test_get_object_tagging"
    #     content = "test content"
    #     tagging = {"TagSet": [{"Key": "testKey", "Value": "testValue"}]}

    #     client.put_object(
    #         Bucket=bucket_name,
    #         Key=key,
    #         Body=content.encode("utf-8"),
    #         Tagging="testKey=testValue",
    #     )

    #     response = backend_client.get_object_tagging(Bucket=bucket_name, Key=key)
    #     assert len(response["TagSet"]) == 1
    #     assert response["TagSet"][0]["Key"] == "testKey"
    #     assert response["TagSet"][0]["Value"] == "testValue"

    # @pytest.mark.tag("TAGGING")
    # def test_delete_object_tagging(self):
    #     self.skip_if_aws()
    #     client = self.get_client()
    #     backend_client = self.get_backend_client()
    #     bucket_name = self.create_bucket(client, 10)
    #     key = "test_delete_object_tagging"
    #     content = "test content"
    #     tagging = {"TagSet": [{"Key": "testKey", "Value": "testValue"}]}

    #     client.put_object(
    #         Bucket=bucket_name,
    #         Key=key,
    #         Body=content.encode("utf-8"),
    #         Tagging="testKey=testValue",
    #     )

    #     response = backend_client.delete_object_tagging(Bucket=bucket_name, Key=key)
    #     assert response["ResponseMetadata"]["HTTPStatusCode"] == 204

    #     get_response = client.get_object_tagging(Bucket=bucket_name, Key=key)
    #     assert len(get_response["TagSet"]) == 0

    @pytest.mark.tag("PUT")
    def test_put_object_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 11)
        key = "test_put_object_versioning"
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        response = backend_client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

        get_response = client.get_object(Bucket=bucket_name, Key=key)
        assert self.get_body(get_response) == content

    @pytest.mark.tag("PUT")
    def test_put_object_versioning_with_version_id(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 12)
        key = "test_put_object_versioning_with_version_id_source"
        key2 = "test_put_object_versioning_with_version_id_target"
        content = "test content"
        content2 = "test content2"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        put_response = client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))
        version_id = put_response["VersionId"]

        self._register_put_object_version_headers(backend_client, version_id)
        response = backend_client.put_object(Bucket=bucket_name, Key=key2, Body=content2.encode("utf-8"))
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

        get_response = client.get_object(Bucket=bucket_name, Key=key2, VersionId=version_id)
        assert self.get_body(get_response) == content2
        assert get_response["VersionId"] == version_id

    @pytest.mark.tag("GET")
    def test_get_object_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 13)
        key = "test_get_object_versioning"
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        put_response = client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))
        version_id = put_response["VersionId"]

        response = backend_client.get_object(Bucket=bucket_name, Key=key, VersionId=version_id)
        assert self.get_body(response) == content

    @pytest.mark.tag("DELETE")
    def test_delete_object_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 14)
        key = "test_delete_object_versioning"
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        put_response = client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))
        version_id = put_response["VersionId"]

        response = backend_client.delete_object(Bucket=bucket_name, Key=key)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 204

        list_response = client.list_object_versions(Bucket=bucket_name)
        assert len(list_response.get("DeleteMarkers", [])) == 1

        delete_response = backend_client.delete_object(
            Bucket=bucket_name,
            Key=key,
            VersionId=version_id,
        )
        assert delete_response["ResponseMetadata"]["HTTPStatusCode"] == 204

        list_response = client.list_object_versions(Bucket=bucket_name)
        assert len(list_response.get("Versions", [])) == 0
        assert len(list_response.get("DeleteMarkers", [])) == 1

    @pytest.mark.tag("DELETE")
    def test_delete_objects_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 15)
        method_name = "test_delete_objects_versioning"
        key_names = [f"{method_name}-{i}" for i in range(5)]
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        for key in key_names:
            client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))

        object_list = self.get_key_versions(key_names)
        delete_response = backend_client.delete_objects(
            Bucket=bucket_name,
            Delete={"Objects": object_list},
        )
        assert len(delete_response.get("Deleted", [])) == 5

        list_response = client.list_object_versions(Bucket=bucket_name)
        assert len(list_response.get("DeleteMarkers", [])) == 5
        assert len(list_response.get("Versions", [])) == 5

        delete_list = []
        for version in list_response.get("Versions", []):
            delete_list.append({"Key": version["Key"], "VersionId": version["VersionId"]})
        for delete_marker in list_response.get("DeleteMarkers", []):
            delete_list.append({"Key": delete_marker["Key"], "VersionId": delete_marker["VersionId"]})

        final_delete_response = backend_client.delete_objects(
            Bucket=bucket_name,
            Delete={"Objects": delete_list},
        )
        assert len(final_delete_response.get("Deleted", [])) == 10

        list_response = client.list_object_versions(Bucket=bucket_name)
        assert len(list_response.get("Versions", [])) == 0
        assert len(list_response.get("DeleteMarkers", [])) == 0

    @pytest.mark.tag("HEAD")
    def test_head_object_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 16)
        key = "test_head_object_versioning"
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        put_response = client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))
        version_id = put_response["VersionId"]

        response = backend_client.head_object(Bucket=bucket_name, Key=key, VersionId=version_id)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200
        assert response["ContentLength"] == len(content)
        assert response["VersionId"] == version_id

    @pytest.mark.tag("COPY")
    def test_copy_object_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        source_bucket = self.create_bucket(client, 17)
        target_bucket = self.create_bucket(client, 17)
        source_key = "test_copy_object_versioning_source"
        source_key2 = "test_copy_object_versioning_source2"
        target_key = "test_copy_object_versioning_target"
        content = "test content"

        self.check_configure_versioning_retry(source_bucket, "Enabled")
        self.check_configure_versioning_retry(target_bucket, "Enabled")

        put_response = client.put_object(Bucket=source_bucket, Key=source_key, Body=content.encode("utf-8"))
        source_vid = put_response["VersionId"]

        copy_response = client.copy_object(
            CopySource={"Bucket": source_bucket, "Key": source_key, "VersionId": source_vid},
            Bucket=source_bucket,
            Key=source_key2,
        )
        target_vid = copy_response["VersionId"]

        self._register_copy_object_version_headers(backend_client, target_vid)
        backend_client.copy_object(
            CopySource={"Bucket": source_bucket, "Key": source_key2, "VersionId": target_vid},
            Bucket=target_bucket,
            Key=target_key,
        )

        get_response = client.get_object(Bucket=target_bucket, Key=target_key)
        assert self.get_body(get_response) == content
        assert get_response["VersionId"] == target_vid

    @pytest.mark.tag("MULTIPART")
    def test_multipart_upload_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 18)
        key = "test_multipart_upload_versioning"
        size = 10 * md.MB

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        upload_data = self.setup_multipart_upload(backend_client, bucket_name, key, size, DEFAULT_PART_SIZE)
        complete_response = backend_client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_data.upload_id,
            MultipartUpload=upload_data.completed_multipart_upload(),
        )
        version_id = complete_response["VersionId"]

        response = client.head_object(Bucket=bucket_name, Key=key, VersionId=version_id)
        assert response["ContentLength"] == size

        self.check_content_using_range(bucket_name, key, upload_data.get_body(), md.MB)

    @pytest.mark.tag("ACL")
    def test_put_object_acl_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket_canned_acl(client, 19)
        key = "test_put_object_acl_versioning"
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        put_response = client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))
        version_id = put_response["VersionId"]

        response = backend_client.put_object_acl(
            Bucket=bucket_name,
            Key=key,
            VersionId=version_id,
            ACL="public-read",
        )
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

        acl_response = client.get_object_acl(Bucket=bucket_name, Key=key, VersionId=version_id)
        assert len(acl_response["Grants"]) == 2

    @pytest.mark.tag("ACL")
    def test_get_object_acl_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket_canned_acl(client, 20)
        key = "test_get_object_acl_versioning"
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"), ACL="public-read")

        response = backend_client.get_object_acl(Bucket=bucket_name, Key=key)
        assert len(response["Grants"]) == 2

    @pytest.mark.tag("TAGGING")
    def test_put_object_tagging_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 21)
        key = "test_put_object_tagging_versioning"
        content = "test content"
        tagging = {"TagSet": [{"Key": "testKey", "Value": "testValue"}]}

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))

        response = backend_client.put_object_tagging(Bucket=bucket_name, Key=key, Tagging=tagging)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

        get_response = client.get_object_tagging(Bucket=bucket_name, Key=key)
        assert len(get_response["TagSet"]) == 1
        assert get_response["TagSet"][0]["Key"] == "testKey"
        assert get_response["TagSet"][0]["Value"] == "testValue"

    @pytest.mark.tag("TAGGING")
    def test_get_object_tagging_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 22)
        key = "test_get_object_tagging_versioning"
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        client.put_object(
            Bucket=bucket_name,
            Key=key,
            Body=content.encode("utf-8"),
            Tagging="testKey=testValue",
        )

        response = backend_client.get_object_tagging(Bucket=bucket_name, Key=key)
        assert len(response["TagSet"]) == 1
        assert response["TagSet"][0]["Key"] == "testKey"
        assert response["TagSet"][0]["Value"] == "testValue"

    @pytest.mark.tag("TAGGING")
    def test_delete_object_tagging_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 23)
        key = "test_delete_object_tagging_versioning"
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        client.put_object(
            Bucket=bucket_name,
            Key=key,
            Body=content.encode("utf-8"),
            Tagging="testKey=testValue",
        )

        response = backend_client.delete_object_tagging(Bucket=bucket_name, Key=key)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 204

        get_response = client.get_object_tagging(Bucket=bucket_name, Key=key)
        assert len(get_response["TagSet"]) == 0

    @pytest.mark.tag("RETENTION")
    def test_put_object_retention_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket_object_lock(client, 24)
        key = "test_put_object_retention_versioning"
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        put_response = client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))

        retain_until_date = self.get_expired_date_instant(datetime.now(timezone.utc), 1)
        response = backend_client.put_object_retention(
            Bucket=bucket_name,
            Key=key,
            Retention={"Mode": "GOVERNANCE", "RetainUntilDate": retain_until_date},
            BypassGovernanceRetention=True,
        )
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

        client.delete_object(
            Bucket=bucket_name,
            Key=key,
            VersionId=put_response["VersionId"],
            BypassGovernanceRetention=True,
        )

    @pytest.mark.tag("RETENTION")
    def test_get_object_retention_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket_object_lock(client, 25)
        key = "test_get_object_retention_versioning"
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))

        with pytest.raises(ClientError):
            backend_client.get_object_retention(Bucket=bucket_name, Key=key)

    @pytest.mark.tag("RETENTION")
    def test_put_and_get_object_retention_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket_object_lock(client, 26)
        key = "test_put_and_get_object_retention_versioning"
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        put_response = client.put_object(Bucket=bucket_name, Key=key, Body=content.encode("utf-8"))

        retain_until_date = self.get_expired_date_instant(datetime.now(timezone.utc), 1)
        put_retention_response = backend_client.put_object_retention(
            Bucket=bucket_name,
            Key=key,
            Retention={"Mode": "GOVERNANCE", "RetainUntilDate": retain_until_date},
            BypassGovernanceRetention=True,
        )
        assert put_retention_response["ResponseMetadata"]["HTTPStatusCode"] == 200

        get_retention_response = backend_client.get_object_retention(Bucket=bucket_name, Key=key)
        assert get_retention_response["ResponseMetadata"]["HTTPStatusCode"] == 200
        assert get_retention_response["Retention"]["Mode"] == "GOVERNANCE"
        assert get_retention_response["Retention"]["RetainUntilDate"] == retain_until_date

        client.delete_object(
            Bucket=bucket_name,
            Key=key,
            VersionId=put_response["VersionId"],
            BypassGovernanceRetention=True,
        )

    @pytest.mark.tag("Replication")
    def test_put_object_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        source_bucket_name = self.create_bucket(client, 27)
        target_bucket_name = self.create_bucket(client, 27)
        key = "test_put_object_replication"
        content = "test content"

        self.check_configure_versioning_retry(source_bucket_name, "Enabled")
        self.check_configure_versioning_retry(target_bucket_name, "Enabled")

        put_response = client.put_object(Bucket=source_bucket_name, Key=key, Body=content.encode("utf-8"))
        version_id = put_response["VersionId"]

        self.backend_put_object(backend_client, source_bucket_name, key, target_bucket_name, key, version_id)

        get_response = client.get_object(Bucket=target_bucket_name, Key=key)
        assert self.get_body(get_response) == content
        assert get_response["VersionId"] == version_id
        # 복제본은 REPLICA 로 표시되고 원본의 수정 시각을 그대로 갖는다
        assert get_response["ReplicationStatus"] == bh.HEADER_REPLICATION_STATUS_REPLICA
        source_response = client.head_object(Bucket=source_bucket_name, Key=key, VersionId=version_id)
        assert get_response["LastModified"] == source_response["LastModified"]

    @pytest.mark.tag("Replication")
    def test_put_object_with_tagging_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        source_bucket_name = self.create_bucket(client, 28)
        target_bucket_name = self.create_bucket(client, 28)
        key = "test_put_object_with_tagging_replication"
        content = "test content"
        tagging = {"TagSet": [{"Key": "testKey", "Value": "testValue"}]}

        self.check_configure_versioning_retry(source_bucket_name, "Enabled")
        self.check_configure_versioning_retry(target_bucket_name, "Enabled")

        put_response = client.put_object(
            Bucket=source_bucket_name,
            Key=key,
            Body=content.encode("utf-8"),
            Tagging="testKey=testValue",
        )
        version_id = put_response["VersionId"]

        self.backend_put_object(backend_client, source_bucket_name, key, target_bucket_name, key, version_id)

        get_response = client.get_object(Bucket=target_bucket_name, Key=key)
        assert self.get_body(get_response) == content
        assert get_response["VersionId"] == version_id

        tag_response = client.get_object_tagging(Bucket=target_bucket_name, Key=key)
        self.tag_compare(tagging["TagSet"], tag_response["TagSet"])

    @pytest.mark.tag("Replication")
    def test_put_object_with_metadata_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        source_bucket_name = self.create_bucket(client, 29)
        target_bucket_name = self.create_bucket(client, 29)
        key = "test_put_object_with_metadata_replication"
        content = "test content"
        metadata = {"test-key": "testValue"}

        self.check_configure_versioning_retry(source_bucket_name, "Enabled")
        self.check_configure_versioning_retry(target_bucket_name, "Enabled")

        put_response = client.put_object(
            Bucket=source_bucket_name,
            Key=key,
            Body=content.encode("utf-8"),
            Metadata=metadata,
        )
        version_id = put_response["VersionId"]

        self.backend_put_object(backend_client, source_bucket_name, key, target_bucket_name, key, version_id)

        get_response = client.get_object(Bucket=target_bucket_name, Key=key)
        assert self.get_body(get_response) == content
        assert get_response["VersionId"] == version_id
        assert get_response.get("Metadata", {}) == metadata

    @pytest.mark.tag("Replication")
    def test_copy_object_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket = self.create_bucket(client, 30)
        source_key = "test_copy_object_replication_source"
        source_key2 = "test_copy_object_replication_source2"
        target_key = "test_copy_object_replication_target"
        content = "test content"

        self.check_configure_versioning_retry(bucket, "Enabled")

        put_response = client.put_object(Bucket=bucket, Key=source_key, Body=content.encode("utf-8"))
        source_vid = put_response["VersionId"]

        copy_response = client.copy_object(
            CopySource={"Bucket": bucket, "Key": source_key, "VersionId": source_vid},
            Bucket=bucket,
            Key=source_key2,
        )
        target_vid = copy_response["VersionId"]

        self.backend_copy_object(backend_client, bucket, source_key2, bucket, target_key, target_vid, target_vid)

        get_response = client.get_object(Bucket=bucket, Key=target_key)
        assert self.get_body(get_response) == content
        assert get_response["VersionId"] == target_vid

    @pytest.mark.tag("Replication")
    def test_copy_object_with_tagging_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket = self.create_bucket(client, 31)
        source_key = "test_copy_object_with_tagging_replication_source"
        source_key2 = "test_copy_object_with_tagging_replication_source2"
        target_key = "test_copy_object_with_tagging_replication_target"
        content = "test content"
        tagging = {"TagSet": [{"Key": "testKey", "Value": "testValue"}]}

        self.check_configure_versioning_retry(bucket, "Enabled")

        put_response = client.put_object(
            Bucket=bucket,
            Key=source_key,
            Body=content.encode("utf-8"),
            Tagging="testKey=testValue",
        )
        source_vid = put_response["VersionId"]

        copy_response = client.copy_object(
            CopySource={"Bucket": bucket, "Key": source_key, "VersionId": source_vid},
            Bucket=bucket,
            Key=source_key2,
        )
        target_vid = copy_response["VersionId"]

        self.backend_copy_object(backend_client, bucket, source_key2, bucket, target_key, target_vid, target_vid)

        get_response = client.get_object(Bucket=bucket, Key=target_key)
        assert self.get_body(get_response) == content
        assert get_response["VersionId"] == target_vid

        tag_response = client.get_object_tagging(Bucket=bucket, Key=target_key)
        self.tag_compare(tagging["TagSet"], tag_response["TagSet"])

    @pytest.mark.tag("Replication")
    def test_copy_object_with_metadata_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket = self.create_bucket(client, 32)
        source_key = "test_copy_object_with_metadata_replication_source"
        source_key2 = "test_copy_object_with_metadata_replication_source2"
        target_key = "test_copy_object_with_metadata_replication_target"
        content = "test content"
        metadata = {"test-key": "testValue"}

        self.check_configure_versioning_retry(bucket, "Enabled")

        put_response = client.put_object(
            Bucket=bucket,
            Key=source_key,
            Body=content.encode("utf-8"),
            Metadata=metadata,
        )
        source_vid = put_response["VersionId"]

        copy_response = client.copy_object(
            CopySource={"Bucket": bucket, "Key": source_key, "VersionId": source_vid},
            Bucket=bucket,
            Key=source_key2,
        )
        target_vid = copy_response["VersionId"]

        self.backend_copy_object(backend_client, bucket, source_key2, bucket, target_key, target_vid, target_vid)

        get_response = client.get_object(Bucket=bucket, Key=target_key)
        assert self.get_body(get_response) == content
        assert get_response["VersionId"] == target_vid
        assert get_response.get("Metadata", {}) == metadata

    @pytest.mark.tag("Replication")
    def test_copy_object_metadata_replace_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket = self.create_bucket(client, 33)
        source_key = "test_copy_object_metadata_replace_replication_source"
        source_key2 = "test_copy_object_metadata_replace_replication_source2"
        target_key = "test_copy_object_metadata_replace_replication_target"
        content = "test content"
        metadata = {"test-key": "testValue"}
        metadata2 = {"test-key2": "testValue2"}

        self.check_configure_versioning_retry(bucket, "Enabled")

        put_response = client.put_object(
            Bucket=bucket,
            Key=source_key,
            Body=content.encode("utf-8"),
            Metadata=metadata,
        )
        source_vid = put_response["VersionId"]

        copy_response = client.copy_object(
            CopySource={"Bucket": bucket, "Key": source_key, "VersionId": source_vid},
            Bucket=bucket,
            Key=source_key2,
            Metadata=metadata2,
            MetadataDirective="REPLACE",
        )
        target_vid = copy_response["VersionId"]

        self.backend_copy_object(backend_client, bucket, source_key2, bucket, target_key, target_vid, target_vid)

        get_response = client.get_object(Bucket=bucket, Key=target_key)
        assert self.get_body(get_response) == content
        assert get_response["VersionId"] == target_vid
        assert get_response.get("Metadata", {}) == metadata2

    @pytest.mark.tag("Replication")
    def test_multipart_upload_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 34)
        source_key = "test_multipart_upload_replication_source"
        target_key = "test_multipart_upload_replication_target"
        size = 10 * md.MB

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        upload_data = self.setup_multipart_upload(client, bucket_name, source_key, size, DEFAULT_PART_SIZE)
        complete_response = client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=source_key,
            UploadId=upload_data.upload_id,
            MultipartUpload=upload_data.completed_multipart_upload(),
        )
        version_id = complete_response["VersionId"]

        self.backend_multipart_upload(backend_client, bucket_name, source_key, bucket_name, target_key, version_id)

        get_response = client.head_object(Bucket=bucket_name, Key=target_key, VersionId=version_id)
        assert get_response["ContentLength"] == size
        assert get_response["VersionId"] == version_id
        # 복제본은 REPLICA 로 표시된다
        assert get_response["ReplicationStatus"] == bh.HEADER_REPLICATION_STATUS_REPLICA

        self.check_content_using_range(bucket_name, target_key, upload_data.get_body(), md.MB, version_id)

    @pytest.mark.tag("Replication")
    def test_multipart_upload_with_tagging_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 35)
        source_key = "test_multipart_upload_with_tagging_replication_source"
        target_key = "test_multipart_upload_with_tagging_replication_target"
        size = 10 * md.MB
        tagging = {"TagSet": [{"Key": "testKey", "Value": "testValue"}]}

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        init_upload_data = MultipartUploadData()
        create_response = client.create_multipart_upload(
            Bucket=bucket_name,
            Key=source_key,
            Tagging="testKey=testValue",
        )
        init_upload_data.upload_id = create_response["UploadId"]
        upload_data = self.multipart_upload(client, bucket_name, source_key, size, DEFAULT_PART_SIZE, init_upload_data)

        complete_response = client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=source_key,
            UploadId=upload_data.upload_id,
            MultipartUpload=upload_data.completed_multipart_upload(),
        )
        version_id = complete_response["VersionId"]

        tag_response = client.get_object_tagging(Bucket=bucket_name, Key=source_key)
        self.tag_compare(tagging["TagSet"], tag_response["TagSet"])

        self.backend_multipart_upload(backend_client, bucket_name, source_key, bucket_name, target_key, version_id)

        get_response = client.head_object(Bucket=bucket_name, Key=target_key, VersionId=version_id)
        assert get_response["ContentLength"] == size
        assert get_response["VersionId"] == version_id

        tag_response = client.get_object_tagging(Bucket=bucket_name, Key=target_key)
        self.tag_compare(tagging["TagSet"], tag_response["TagSet"])

        self.check_content_using_range(bucket_name, target_key, upload_data.get_body(), md.MB, version_id)

    @pytest.mark.tag("Replication")
    def test_multipart_upload_with_metadata_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 36)
        source_key = "test_multipart_upload_with_metadata_replication_source"
        target_key = "test_multipart_upload_with_metadata_replication_target"
        size = 10 * md.MB
        metadata = {"test-key": "testValue"}

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        upload_data = self.setup_multipart_upload(client, bucket_name, source_key, size, DEFAULT_PART_SIZE, metadata=metadata)
        complete_response = client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=source_key,
            UploadId=upload_data.upload_id,
            MultipartUpload=upload_data.completed_multipart_upload(),
        )
        version_id = complete_response["VersionId"]

        metadata_response = client.head_object(Bucket=bucket_name, Key=source_key)
        assert metadata_response.get("Metadata", {}) == metadata

        self.backend_multipart_upload(backend_client, bucket_name, source_key, bucket_name, target_key, version_id)

        get_response = client.head_object(Bucket=bucket_name, Key=target_key, VersionId=version_id)
        assert get_response["ContentLength"] == size
        assert get_response["VersionId"] == version_id
        assert get_response.get("Metadata", {}) == metadata

        self.check_content_using_range(bucket_name, target_key, upload_data.get_body(), md.MB, version_id)

    @pytest.mark.tag("Replication")
    def test_put_object_acl_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket_canned_acl(client, 37)
        source_key = "test_put_object_acl_replication_source"
        target_key = "test_put_object_acl_replication_target"
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        put_response = client.put_object(Bucket=bucket_name, Key=source_key, Body=content.encode("utf-8"))
        version_id = put_response["VersionId"]

        client.put_object_acl(Bucket=bucket_name, Key=source_key, ACL="public-read")

        self.backend_put_object(backend_client, bucket_name, source_key, bucket_name, target_key, version_id)
        self.backend_put_object_acl(backend_client, bucket_name, source_key, bucket_name, target_key, version_id)

        get_response = client.get_object(Bucket=bucket_name, Key=target_key)
        assert self.get_body(get_response) == content
        assert get_response["VersionId"] == version_id

        acl_response = client.get_object_acl(Bucket=bucket_name, Key=target_key)
        assert len(acl_response["Grants"]) == 2
        self.check_acl(self.create_public_acl("READ"), acl_response)

    @pytest.mark.tag("Replication")
    def test_put_object_tagging_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 38)
        source_key = "test_put_object_tagging_replication_source"
        target_key = "test_put_object_tagging_replication_target"
        content = "test content"
        tagging = {"TagSet": [{"Key": "testKey", "Value": "testValue"}]}

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        put_response = client.put_object(
            Bucket=bucket_name,
            Key=source_key,
            Body=content.encode("utf-8"),
            Tagging="testKey=testValue",
        )
        version_id = put_response["VersionId"]

        self.backend_put_object(backend_client, bucket_name, source_key, bucket_name, target_key, version_id)
        self.backend_put_object_tagging(backend_client, bucket_name, source_key, bucket_name, target_key, version_id)

        get_response = client.get_object(Bucket=bucket_name, Key=target_key)
        assert self.get_body(get_response) == content
        assert get_response["VersionId"] == version_id

        tag_response = client.get_object_tagging(Bucket=bucket_name, Key=target_key)
        self.tag_compare(tagging["TagSet"], tag_response["TagSet"])

    @pytest.mark.tag("Replication")
    def test_delete_object_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 39)
        source_key = "test_delete_object_replication_source"
        target_key = "test_delete_object_replication_target"
        content = "test content"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        put_response = client.put_object(Bucket=bucket_name, Key=source_key, Body=content.encode("utf-8"))
        version_id = put_response["VersionId"]

        self.backend_put_object(backend_client, bucket_name, source_key, bucket_name, target_key, version_id)

        delete_response = client.delete_object(Bucket=bucket_name, Key=source_key)
        marker_version_id = delete_response["VersionId"]

        self.backend_delete_object(backend_client, bucket_name, target_key, marker_version_id)

        list_response = client.list_object_versions(Bucket=bucket_name)

        assert len(list_response.get("DeleteMarkers", [])) == 2
        assert list_response["DeleteMarkers"][0]["VersionId"] == marker_version_id
        assert list_response["DeleteMarkers"][1]["VersionId"] == marker_version_id

        assert len(list_response.get("Versions", [])) == 2
        assert list_response["Versions"][0]["VersionId"] == version_id
        assert list_response["Versions"][1]["VersionId"] == version_id

    @pytest.mark.tag("Replication")
    def test_delete_object_tagging_replication(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 40)
        source_key = "test_delete_object_tagging_replication_source"
        target_key = "test_delete_object_tagging_replication_target"
        content = "test content"
        tagging = {"TagSet": [{"Key": "testKey", "Value": "testValue"}]}

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        put_response = client.put_object(Bucket=bucket_name, Key=source_key, Body=content.encode("utf-8"))
        version_id = put_response["VersionId"]

        self.backend_put_object(backend_client, bucket_name, source_key, bucket_name, target_key, version_id)

        client.put_object_tagging(Bucket=bucket_name, Key=source_key, Tagging=tagging)

        self.backend_put_object_tagging(backend_client, bucket_name, source_key, bucket_name, target_key, version_id)

        tag_response = client.get_object_tagging(Bucket=bucket_name, Key=target_key)
        self.tag_compare(tagging["TagSet"], tag_response["TagSet"])

        tag_response2 = client.get_object_tagging(Bucket=bucket_name, Key=source_key)
        self.tag_compare(tagging["TagSet"], tag_response2["TagSet"])

        client.delete_object_tagging(Bucket=bucket_name, Key=target_key)

        self.backend_delete_object_tagging(backend_client, bucket_name, target_key, version_id)

        tag_response3 = client.get_object_tagging(Bucket=bucket_name, Key=source_key)
        self.tag_compare(tagging["TagSet"], tag_response3["TagSet"])

        tag_response4 = client.get_object_tagging(Bucket=bucket_name, Key=target_key)
        assert len(tag_response4["TagSet"]) == 0

    @pytest.mark.tag("PUT")
    def test_put_object_checksum_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 41)

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        for algorithm in REPLICATION_CHECKSUMS:
            key = f"client/{algorithm}"
            backend_key = f"backend/{algorithm}"
            value = checksum.calculate_checksum(algorithm, key)
            backend_value = checksum.calculate_checksum(algorithm, backend_key)

            # 대조군: 일반 클라이언트로 업로드하면 체크섬이 저장된다
            params = {"Bucket": bucket_name, "Key": key, "Body": key.encode("utf-8")}
            checksum.set_checksum(params, algorithm, value)
            client.put_object(**params)
            self._check_stored_checksum(client, bucket_name, key, None, algorithm, value)

            # Backend 클라이언트로 업로드
            params = {"Bucket": bucket_name, "Key": backend_key, "Body": backend_key.encode("utf-8")}
            checksum.set_checksum(params, algorithm, backend_value)
            backend_client.put_object(**params)
            self._check_stored_checksum(client, bucket_name, backend_key, None, algorithm, backend_value)

    @pytest.mark.tag("PUT")
    def test_put_object_checksum_versioning_with_version_id(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 42)

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        # 반복마다 원본 버전 ID가 바뀌므로 핸들러는 한 번만 등록하고 값을 바꿔 끼운다
        current = {"version_id": ""}

        def _inject(request, **kwargs):
            request.headers[bh.IFS_VERSION_ID] = current["version_id"]
            request.headers[bh.KSAN_VERSION_ID] = current["version_id"]

        backend_client.meta.events.register("before-sign.s3.PutObject", _inject)

        for algorithm in REPLICATION_CHECKSUMS:
            source_key = f"source/{algorithm}"
            target_key = f"target/{algorithm}"
            content = "test content"
            value = checksum.calculate_checksum(algorithm, content)

            params = {"Bucket": bucket_name, "Key": source_key, "Body": content.encode("utf-8")}
            checksum.set_checksum(params, algorithm, value)
            version_id = client.put_object(**params)["VersionId"]
            self._check_stored_checksum(client, bucket_name, source_key, version_id, algorithm, value)

            # Backend 클라이언트로 원본과 같은 버전 ID, 체크섬 값을 지정해 업로드
            current["version_id"] = version_id
            params = {"Bucket": bucket_name, "Key": target_key, "Body": content.encode("utf-8")}
            checksum.set_checksum(params, algorithm, value)
            backend_client.put_object(**params)
            self._check_stored_checksum(client, bucket_name, target_key, version_id, algorithm, value)

    @pytest.mark.tag("MULTIPART")
    def test_multipart_upload_checksum_versioning(self):
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 43)

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        for algorithm in checksum.FULL_OBJECT_ALGORITHMS:
            key = f"client/{algorithm}"
            backend_key = f"backend/{algorithm}"

            # 대조군: 일반 클라이언트로 업로드하면 체크섬이 저장된다
            body = self._checksum_multipart_upload(client, bucket_name, key, algorithm)
            self._check_stored_checksum(
                client, bucket_name, key, None, algorithm, checksum.calculate_checksum(algorithm, body)
            )

            # Backend 클라이언트로 업로드
            backend_body = self._checksum_multipart_upload(backend_client, bucket_name, backend_key, algorithm)
            self._check_stored_checksum(
                client, bucket_name, backend_key, None, algorithm, checksum.calculate_checksum(algorithm, backend_body)
            )

    @pytest.mark.tag("MULTIPART")
    def test_multipart_upload_checksum_replication(self):
        """복제기와 같이 원본 체크섬 헤더(객체 전체 값)를 멀티파트 시작 요청에 복사하고 파트를 다르게 나눠
        Backend 헤더로 업로드해도 성공하는지 확인 (COMPOSITE, FULL_OBJECT)"""
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 47)

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        # 반복마다 값이 바뀌므로 핸들러는 한 번만 등록하고 값을 바꿔 끼운다
        current = {"checksum_headers": {}, "version_id": ""}

        def _inject_checksum(request, **kwargs):
            for name, value in current["checksum_headers"].items():
                request.headers[name] = value

        def _inject_version(request, **kwargs):
            request.headers[bh.IFS_VERSION_ID] = current["version_id"]
            request.headers[bh.KSAN_VERSION_ID] = current["version_id"]

        backend_client.meta.events.register("before-sign.s3.CreateMultipartUpload", _inject_checksum)
        backend_client.meta.events.register("before-sign.s3.CompleteMultipartUpload", _inject_version)

        for checksum_type, algorithms in (
            ("COMPOSITE", checksum.COMPOSITE_ALGORITHMS),
            ("FULL_OBJECT", checksum.FULL_OBJECT_ALGORITHMS),
        ):
            for algorithm in REPLICATION_CHECKSUMS:
                if algorithm not in algorithms:
                    continue
                source_key = f"source/{checksum_type}/{algorithm}"
                target_key = f"target/{checksum_type}/{algorithm}"

                # 일반 클라이언트로 6MB + 5MB 멀티파트 업로드
                upload_data = MultipartUploadV2Data()
                upload_data.upload_id = client.create_multipart_upload(
                    Bucket=bucket_name, Key=source_key, ChecksumType=checksum_type, ChecksumAlgorithm=algorithm
                )["UploadId"]
                for part in utils.generate_random_string(6 * md.MB, 5 * md.MB):
                    upload_data.append_body(part)
                    part_params = checksum.apply_put_checksum_params(
                        {
                            "Bucket": bucket_name,
                            "Key": source_key,
                            "UploadId": upload_data.upload_id,
                            "PartNumber": upload_data.next_part_number(),
                            "Body": part.encode("utf-8"),
                        },
                        algorithm,
                        part,
                    )
                    upload_data.add_part_with_checksum(algorithm, client.upload_part(**part_params))
                version_id = client.complete_multipart_upload(
                    Bucket=bucket_name,
                    Key=source_key,
                    UploadId=upload_data.upload_id,
                    ChecksumType=checksum_type,
                    MultipartUpload={"Parts": upload_data.parts},
                )["VersionId"]
                body = upload_data.get_body()
                if checksum_type == "COMPOSITE":
                    value = checksum.calculate_checksum_by_base64(
                        algorithm, [checksum.get_checksum(p, algorithm) for p in upload_data.parts]
                    )
                else:
                    value = checksum.calculate_checksum(algorithm, body)
                self._check_stored_checksum(client, bucket_name, source_key, version_id, algorithm, value)

                # 복제기와 같이 Backend 클라이언트로 원본을 HEAD 하고 체크섬 헤더를 멀티파트 시작 요청에 복사
                head = backend_client.head_object(Bucket=bucket_name, Key=source_key, VersionId=version_id)
                current["checksum_headers"] = {
                    name: value
                    for name, value in head["ResponseMetadata"]["HTTPHeaders"].items()
                    if name.lower().startswith("x-amz-checksum-")
                }
                target_upload_id = backend_client.create_multipart_upload(Bucket=bucket_name, Key=target_key)[
                    "UploadId"
                ]

                # 원본과 다른 경계(5MB 단위)로 나눠 체크섬 없이 업로드
                target_parts = MultipartUploadV2Data()
                for start in range(0, len(body), 5 * md.MB):
                    response = backend_client.upload_part(
                        Bucket=bucket_name,
                        Key=target_key,
                        UploadId=target_upload_id,
                        PartNumber=target_parts.next_part_number(),
                        Body=body[start : start + 5 * md.MB].encode("utf-8"),
                    )
                    target_parts.add_part(response["ETag"])
                current["version_id"] = version_id
                backend_client.complete_multipart_upload(
                    Bucket=bucket_name,
                    Key=target_key,
                    UploadId=target_upload_id,
                    MultipartUpload={"Parts": target_parts.parts},
                )

                # 업로드가 성공하고 내용이 같다. 대상 체크섬은 보지 않는다
                response = client.get_object(Bucket=bucket_name, Key=target_key, VersionId=version_id)
                assert response["Body"].read().decode("utf-8") == body, target_key

    @pytest.mark.tag("Replication")
    def test_put_object_retention_remove_replication(self):
        """GOVERNANCE 보존을 bypass + 빈 Retention 으로 제거하면 복제 대상의 보존도 제거되는지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket_object_lock(client, 44)
        source_key = "test_put_object_retention_remove_replication_source"
        target_key = "test_put_object_retention_remove_replication_target"
        content = "test content"
        retention = {
            "Mode": "GOVERNANCE",
            "RetainUntilDate": self.get_expired_date_instant(datetime.now(timezone.utc), 1),
        }

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        put_response = client.put_object(Bucket=bucket_name, Key=source_key, Body=content.encode("utf-8"))
        version_id = put_response["VersionId"]

        try:
            # Backend 클라이언트로 복사
            self.backend_put_object(backend_client, bucket_name, source_key, bucket_name, target_key, version_id)

            # 원본에 GOVERNANCE 보존 설정 후 Backend 클라이언트로 보존 복제
            client.put_object_retention(Bucket=bucket_name, Key=source_key, Retention=retention)
            self._backend_put_object_retention(
                backend_client, bucket_name, source_key, bucket_name, target_key, version_id
            )
            target = client.get_object_retention(Bucket=bucket_name, Key=target_key, VersionId=version_id)
            assert target["Retention"] == retention

            # bypass 없이 빈 Retention 으로 제거하면 거부
            self.assert_client_error(
                lambda: client.put_object_retention(Bucket=bucket_name, Key=source_key, Retention={}),
                403,
                md.ACCESS_DENIED,
            )

            # bypass + 빈 Retention 으로 원본 보존 제거
            client.put_object_retention(
                Bucket=bucket_name, Key=source_key, Retention={}, BypassGovernanceRetention=True
            )
            self._assert_no_retention(client, bucket_name, source_key, version_id)

            # Backend 클라이언트로 보존 제거 복제
            self._backend_put_object_retention(
                backend_client, bucket_name, source_key, bucket_name, target_key, version_id
            )
            self._assert_no_retention(client, bucket_name, target_key, version_id)

            # 제거 뒤 다시 설정한 보존도 복제
            client.put_object_retention(Bucket=bucket_name, Key=source_key, Retention=retention)
            self._backend_put_object_retention(
                backend_client, bucket_name, source_key, bucket_name, target_key, version_id
            )
            target = client.get_object_retention(Bucket=bucket_name, Key=target_key, VersionId=version_id)
            assert target["Retention"] == retention
        finally:
            for key in (source_key, target_key):
                client.delete_object(
                    Bucket=bucket_name, Key=key, VersionId=version_id, BypassGovernanceRetention=True
                )

    @pytest.mark.tag("Replication")
    def test_put_object_replication_status(self):
        """복제 상태 갱신 요청(PUT /{bucket}/-)으로 원본의 x-amz-replication-status 가 COMPLETED, FAILED 로 바뀌는지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 45)
        key = "test_put_object_replication_status"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        # 일반 클라이언트로 업로드. 갱신 전에는 복제 상태가 없다
        version_id = client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))["VersionId"]
        assert "ReplicationStatus" not in client.head_object(Bucket=bucket_name, Key=key, VersionId=version_id)

        objects = [
            {"Key": key, "VersionId": version_id},
            {"Key": "not-exist-key", "VersionId": version_id},
        ]

        # Backend 클라이언트로 COMPLETED 기록. 없는 객체가 섞여 있어도 200
        response = self._backend_put_replication_status(
            backend_client, bucket_name, bh.HEADER_REPLICATION_STATUS_COMPLETED, objects
        )
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200
        head = client.head_object(Bucket=bucket_name, Key=key, VersionId=version_id)
        assert head.get("ReplicationStatus") == "COMPLETED"
        get = client.get_object(Bucket=bucket_name, Key=key, VersionId=version_id)
        get["Body"].read()
        assert get.get("ReplicationStatus") == "COMPLETED"

        # Backend 클라이언트로 FAILED 기록
        self._backend_put_replication_status(
            backend_client, bucket_name, bh.HEADER_REPLICATION_STATUS_FAILED, objects
        )
        head = client.head_object(Bucket=bucket_name, Key=key, VersionId=version_id)
        assert head.get("ReplicationStatus") == "FAILED"

        # 갱신 요청이 "-" 객체나 새 버전을 만들지 않는다
        versions = client.list_object_versions(Bucket=bucket_name).get("Versions", [])
        assert [(v["Key"], v["VersionId"]) for v in versions] == [(key, version_id)]

    @pytest.mark.tag("Replication")
    def test_put_object_replication_status_invalid(self):
        """복제 상태 갱신 요청에 REPLICA 상태나 빈 ObjectList 를 보내면 InvalidArgument 로 거부되는지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 46)
        key = "test_put_object_replication_status_invalid"

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        version_id = client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))["VersionId"]
        objects = [{"Key": key, "VersionId": version_id}]

        # REPLICA 는 갱신할 수 없다
        self.assert_client_error(
            lambda: self._backend_put_replication_status(
                backend_client, bucket_name, bh.HEADER_REPLICATION_STATUS_REPLICA, objects
            ),
            400,
            md.INVALID_ARGUMENT,
        )

        # 빈 ObjectList 는 거부된다
        self.assert_client_error(
            lambda: self._backend_put_replication_status(
                backend_client, bucket_name, bh.HEADER_REPLICATION_STATUS_COMPLETED, []
            ),
            400,
            md.INVALID_ARGUMENT,
        )

        # 복제 상태는 그대로 없고, "-" 객체도 만들어지지 않는다
        assert "ReplicationStatus" not in client.head_object(Bucket=bucket_name, Key=key, VersionId=version_id)
        versions = client.list_object_versions(Bucket=bucket_name).get("Versions", [])
        assert [v["Key"] for v in versions] == [key]

    # region 복제 외 백엔드 요청과 요청 판별 (KSAN 송신기 동작 기준)

    @pytest.mark.tag("Lifecycle")
    def test_lifecycle_delete_objects_object_lock(self):
        """수명주기 삭제(Backend DeleteObjects)는 보존·Legal Hold 가 걸린 버전을 지우지 못하고, 잠기지 않은 버전만 지우는지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        lifecycle_client = self._get_backend_client(bh.LIFECYCLE_HEADERS)
        bucket_name = self.create_bucket_object_lock(client, 48)
        until = self.get_expired_date_instant(datetime.now(timezone.utc), 1)
        versions = {}
        try:
            versions["retention"] = client.put_object(
                Bucket=bucket_name,
                Key="retention",
                Body=b"test content",
                ObjectLockMode="GOVERNANCE",
                ObjectLockRetainUntilDate=until,
            )["VersionId"]
            versions["legal-hold"] = client.put_object(
                Bucket=bucket_name, Key="legal-hold", Body=b"test content", ObjectLockLegalHoldStatus="ON"
            )["VersionId"]
            versions["free"] = client.put_object(Bucket=bucket_name, Key="free", Body=b"test content")["VersionId"]

            response = lifecycle_client.delete_objects(
                Bucket=bucket_name,
                Delete={"Objects": [{"Key": key, "VersionId": version_id} for key, version_id in versions.items()]},
            )
            assert [d["Key"] for d in response.get("Deleted", [])] == ["free"]
            errors = {e["Key"]: e["Code"] for e in response.get("Errors", [])}
            assert errors == {"retention": md.ACCESS_DENIED, "legal-hold": md.ACCESS_DENIED}

            remains = client.list_object_versions(Bucket=bucket_name).get("Versions", [])
            assert sorted(v["Key"] for v in remains) == ["legal-hold", "retention"]
        finally:
            self._remove_locked_versions(client, bucket_name)

    @pytest.mark.tag("Lifecycle")
    def test_lifecycle_expire_locked_current_version(self):
        """수명주기 만료(버전 지정 없는 Backend DeleteObjects)는 보존이 걸린 오브젝트에도 삭제 마커를 만드는지 확인.
        Object Lock 은 버전 삭제만 막고 삭제 마커 생성은 막지 않는다(일반 DeleteObjects 와 같다)."""
        self.skip_if_aws()
        client = self.get_client()
        lifecycle_client = self._get_backend_client(bh.LIFECYCLE_HEADERS)
        bucket_name = self.create_bucket_object_lock(client, 49)
        key = "test_lifecycle_expire_locked_current_version"
        until = self.get_expired_date_instant(datetime.now(timezone.utc), 1)
        try:
            version_id = client.put_object(
                Bucket=bucket_name,
                Key=key,
                Body=b"test content",
                ObjectLockMode="GOVERNANCE",
                ObjectLockRetainUntilDate=until,
            )["VersionId"]

            response = lifecycle_client.delete_objects(Bucket=bucket_name, Delete={"Objects": [{"Key": key}]})
            assert response.get("Errors", []) == []
            assert len(response["Deleted"]) == 1
            assert response["Deleted"][0]["DeleteMarker"] is True

            list_response = client.list_object_versions(Bucket=bucket_name)
            assert len(list_response.get("DeleteMarkers", [])) == 1
            # 잠긴 버전은 그대로 남는다
            assert [v["VersionId"] for v in list_response.get("Versions", [])] == [version_id]
        finally:
            self._remove_locked_versions(client, bucket_name)

    @pytest.mark.tag("Lifecycle")
    def test_lifecycle_abort_multipart_upload(self):
        """수명주기의 미완료 멀티파트 정리(Backend AbortMultipartUpload)로 사용자의 업로드가 중단되는지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        lifecycle_client = self._get_backend_client(bh.LIFECYCLE_HEADERS)
        bucket_name = self.create_bucket(client, 50)
        key = "test_lifecycle_abort_multipart_upload"

        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=key)["UploadId"]
        client.upload_part(Bucket=bucket_name, Key=key, UploadId=upload_id, PartNumber=1, Body=b"a" * md.KB)

        response = lifecycle_client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 204
        assert client.list_multipart_uploads(Bucket=bucket_name).get("Uploads", []) == []

        # 이미 중단된 업로드는 NoSuchUpload
        self.assert_client_error(
            lambda: lifecycle_client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id),
            404,
            md.NO_SUCH_UPLOAD,
        )

    @pytest.mark.tag("PUT")
    def test_put_object_backend_unversioned(self):
        """버전 관리를 쓰지 않는 버킷에 복제가 아닌 백엔드 PUT(로그 전달)을 하면 null 버전 하나로 덮어쓰는지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        logging_client = self._get_backend_client(bh.LOGGING_HEADERS)
        bucket_name = self.create_bucket(client, 51)
        key = "test_put_object_backend_unversioned"

        client.put_object(Bucket=bucket_name, Key=key, Body=b"user content")
        logging_client.put_object(Bucket=bucket_name, Key=key, Body=b"first")
        logging_client.put_object(Bucket=bucket_name, Key=key, Body=b"second")

        get_response = client.get_object(Bucket=bucket_name, Key=key)
        assert self.get_body(get_response) == "second"

        list_response = client.list_object_versions(Bucket=bucket_name)
        versions = list_response.get("Versions", [])
        assert [(v["Key"], v["VersionId"]) for v in versions] == [(key, bh.S3_NULL_VERSION)]

    @pytest.mark.tag("ERROR")
    def test_put_object_replication_versioning_not_enabled(self):
        """버전 관리가 Enabled 가 아닌 버킷에는 복제 PUT 이 BadRequest 로 거부되는지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 52)
        key = "test_put_object_replication_versioning_not_enabled"

        # 버전 관리 미사용
        self.assert_client_error(
            lambda: backend_client.put_object(Bucket=bucket_name, Key=key, Body=b"test content"),
            400,
            md.BAD_REQUEST,
        )

        # 버전 관리 중지
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        self.check_configure_versioning_retry(bucket_name, "Suspended")
        self.assert_client_error(
            lambda: backend_client.put_object(Bucket=bucket_name, Key=key, Body=b"test content"),
            400,
            md.BAD_REQUEST,
        )
        assert client.list_object_versions(Bucket=bucket_name).get("Versions", []) == []

    @pytest.mark.tag("Replication")
    def test_put_object_replication_same_version_id(self):
        """같은 버전 ID 로 복제를 다시 보내면(재시도) 버전이 늘지 않고 내용만 바뀌는지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 53)
        source_key = "test_put_object_replication_same_version_id_source"
        target_key = "test_put_object_replication_same_version_id_target"

        self.check_configure_versioning_retry(bucket_name, "Enabled")
        version_id = client.put_object(Bucket=bucket_name, Key=source_key, Body=b"first")["VersionId"]

        self._register_put_object_version_headers(backend_client, version_id)
        backend_client.put_object(Bucket=bucket_name, Key=target_key, Body=b"first")
        backend_client.put_object(Bucket=bucket_name, Key=target_key, Body=b"second")

        get_response = client.get_object(Bucket=bucket_name, Key=target_key, VersionId=version_id)
        assert self.get_body(get_response) == "second"

        versions = client.list_object_versions(Bucket=bucket_name, Prefix=target_key).get("Versions", [])
        assert [(v["VersionId"], v["Size"]) for v in versions] == [(version_id, len("second"))]

    @pytest.mark.tag("ERROR")
    def test_backend_header_authentication(self):
        """백엔드 헤더는 백엔드 키로 서명한 요청에서만 통하는지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        bucket_name = self.create_bucket(client, 54)
        key = "test_backend_header_authentication"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"test content")

        # 일반 사용자 키 + 백엔드 헤더(backend·admin 네 가지, GW 모드와 무관): 백엔드 키 목록에 없는 키라 거부
        for header in (bh.KSAN_BACKEND, bh.IFS_BACKEND, bh.KSAN_ADMIN, bh.IFS_ADMIN):
            user_client = self.create_client(
                self.config.is_secure, self.config.main_user, True, extra_headers={header: bh.HEADER_DATA}
            )
            self.assert_client_error(
                lambda: user_client.get_object(Bucket=bucket_name, Key=key), 403, md.INVALID_ACCESS_KEY_ID
            )
            self.assert_client_error(
                lambda: user_client.put_object(Bucket=bucket_name, Key=key, Body=b"changed"),
                403,
                md.INVALID_ACCESS_KEY_ID,
            )

        # 백엔드 키 + 백엔드 헤더 없음: 일반 사용자 키 목록에 없는 키라 거부
        no_header_client = self.create_client(self.config.is_secure, self.config.backend_user, True)
        self.assert_client_error(
            lambda: no_header_client.get_object(Bucket=bucket_name, Key=key), 403, md.INVALID_ACCESS_KEY_ID
        )

        # 서명 없는 요청 + 백엔드 헤더: 헤더를 무시하고 익명 요청으로 처리
        anonymous_client = self.create_client(
            self.config.is_secure, None, True, extra_headers={bh.KSAN_BACKEND: bh.HEADER_DATA}
        )
        self.assert_client_error(
            lambda: anonymous_client.get_object(Bucket=bucket_name, Key=key), 403, md.ACCESS_DENIED
        )

        # 복제 헤더만으로는 백엔드 요청이 되지 않는다(일반 요청으로 처리)
        replication_only_client = self.create_client(
            self.config.is_secure, self.config.main_user, True, extra_headers={bh.KSAN_REPLICATION: bh.HEADER_DATA}
        )
        replication_only_client.put_object(Bucket=bucket_name, Key=key, Body=b"test content")

        get_response = client.get_object(Bucket=bucket_name, Key=key)
        assert self.get_body(get_response) == "test content"

    @pytest.mark.tag("GET")
    def test_version_id_header_ignored_for_user(self):
        """일반 사용자 요청의 버전 ID 헤더(x-ksan-version-id, x-ifs-version-id)는 무시하고 최신 버전을 돌려주는지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        bucket_name = self.create_bucket(client, 55)
        key = "test_version_id_header_ignored_for_user"

        self.check_configure_versioning_retry(bucket_name, "Enabled")
        old_version_id = client.put_object(Bucket=bucket_name, Key=key, Body=b"first")["VersionId"]
        new_version_id = client.put_object(Bucket=bucket_name, Key=key, Body=b"second")["VersionId"]

        for header in (bh.KSAN_VERSION_ID, bh.IFS_VERSION_ID):
            user_client = self.create_client(
                self.config.is_secure, self.config.main_user, True, extra_headers={header: old_version_id}
            )
            get_response = user_client.get_object(Bucket=bucket_name, Key=key)
            assert self.get_body(get_response) == "second", header
            assert get_response["VersionId"] == new_version_id, header

    @pytest.mark.tag("Lifecycle")
    def test_backend_delete_object_object_lock(self):
        """백엔드 단건 DeleteObject 도 보존·Legal Hold 가 걸린 버전은 지우지 못하고, 잠기지 않은 버전만 지우는지 확인
        (Backend DeleteObjects 와 같다)"""
        self.skip_if_aws()
        client = self.get_client()
        lifecycle_client = self._get_backend_client(bh.LIFECYCLE_HEADERS)
        bucket_name = self.create_bucket_object_lock(client, 56)
        until = self.get_expired_date_instant(datetime.now(timezone.utc), 1)
        versions = {}
        try:
            versions["retention"] = client.put_object(
                Bucket=bucket_name,
                Key="retention",
                Body=b"test content",
                ObjectLockMode="GOVERNANCE",
                ObjectLockRetainUntilDate=until,
            )["VersionId"]
            versions["legal-hold"] = client.put_object(
                Bucket=bucket_name, Key="legal-hold", Body=b"test content", ObjectLockLegalHoldStatus="ON"
            )["VersionId"]
            versions["free"] = client.put_object(Bucket=bucket_name, Key="free", Body=b"test content")["VersionId"]

            for key in ("retention", "legal-hold"):
                self.assert_client_error(
                    lambda key=key: lifecycle_client.delete_object(
                        Bucket=bucket_name, Key=key, VersionId=versions[key]
                    ),
                    403,
                    md.ACCESS_DENIED,
                )
            response = lifecycle_client.delete_object(Bucket=bucket_name, Key="free", VersionId=versions["free"])
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 204

            remains = client.list_object_versions(Bucket=bucket_name).get("Versions", [])
            assert sorted(v["Key"] for v in remains) == ["legal-hold", "retention"]
        finally:
            self._remove_locked_versions(client, bucket_name)

    @pytest.mark.tag("Policy")
    def test_version_id_header_ignored_with_policy(self):
        """버전 지정 액션(s3:GetObjectVersion, s3:DeleteObjectVersion)을 허용받지 못한 사용자가 버전 ID 헤더를 붙여도
        옛 버전을 읽거나 지우지 못하고, 헤더 없는 요청과 같게 처리되는지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        alt_client = self.get_alt_client()
        bucket_name = self.create_bucket(client, 57)
        key = "test_version_id_header_ignored_with_policy"

        self.check_configure_versioning_retry(bucket_name, "Enabled")
        old_version_id = client.put_object(Bucket=bucket_name, Key=key, Body=b"first")["VersionId"]
        new_version_id = client.put_object(Bucket=bucket_name, Key=key, Body=b"second")["VersionId"]

        policy = {
            md.POLICY_VERSION: md.POLICY_VERSION_DATE,
            md.POLICY_STATEMENT: [
                {
                    md.POLICY_EFFECT: md.POLICY_EFFECT_ALLOW,
                    md.POLICY_PRINCIPAL: {"CanonicalUser": self.config.alt_user.id},
                    md.POLICY_ACTION: ["s3:GetObject", "s3:DeleteObject"],
                    md.POLICY_RESOURCE: utils.make_arn_resource(f"{bucket_name}/*"),
                }
            ],
        }
        client.put_bucket_policy(Bucket=bucket_name, Policy=json.dumps(policy))

        # 쿼리로 버전을 지정하면 버전 지정 액션이 필요하다
        self.assert_client_error(
            lambda: alt_client.get_object(Bucket=bucket_name, Key=key, VersionId=old_version_id), 403, md.ACCESS_DENIED
        )
        self.assert_client_error(
            lambda: alt_client.delete_object(Bucket=bucket_name, Key=key, VersionId=old_version_id),
            403,
            md.ACCESS_DENIED,
        )

        # 헤더는 무시된다: 조회는 최신 버전
        for header in (bh.KSAN_VERSION_ID, bh.IFS_VERSION_ID):
            header_client = self.create_client(
                self.config.is_secure, self.config.alt_user, True, extra_headers={header: old_version_id}
            )
            get_response = header_client.get_object(Bucket=bucket_name, Key=key)
            assert self.get_body(get_response) == "second", header
            assert get_response["VersionId"] == new_version_id, header

        # 헤더는 무시된다: 삭제는 삭제 마커를 만들고 옛 버전은 남는다
        header_client = self.create_client(
            self.config.is_secure, self.config.alt_user, True, extra_headers={bh.KSAN_VERSION_ID: old_version_id}
        )
        delete_response = header_client.delete_object(Bucket=bucket_name, Key=key)
        assert delete_response["DeleteMarker"] is True

        list_response = client.list_object_versions(Bucket=bucket_name)
        assert len(list_response.get("DeleteMarkers", [])) == 1
        assert sorted(v["VersionId"] for v in list_response.get("Versions", [])) == sorted(
            [old_version_id, new_version_id]
        )

    # 수명주기 전이·복원에서 쓰는 아카이브 스토리지 클래스. 사용자 디스크 풀에 GLACIER 풀이 있어야 한다.
    # 이 클래스로 옮기는 첫 요청이 400 이면 GLACIER 풀이 없는 것으로 보고 건너뛴다.
    STORAGE_MOVE_ARCHIVE_CLASS = "GLACIER"

    @pytest.mark.tag("Lifecycle")
    def test_backend_storage_move_no_storage_class(self):
        """storagemove 에 StorageClass 가 없거나 비어 있으면 400 이고 오브젝트가 그대로인지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        bucket_name = self.create_bucket(client, 65)
        key = "testBackendStorageMoveNoStorageClass"
        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))
        before = client.head_object(Bucket=bucket_name, Key=key)

        self._assert_storage_move_status(
            400, self._backend_storage_move(bucket_name, key, None, None), "StorageClass 없음"
        )
        self._assert_storage_move_status(
            400, self._backend_storage_move(bucket_name, key, "", None), "StorageClass 빈 값"
        )

        self._assert_object_unchanged(client, bucket_name, key, None, before, key)

    @pytest.mark.tag("Lifecycle")
    def test_backend_storage_move_unknown_storage_class(self):
        """storagemove 에 사용자 디스크 풀에 없는 StorageClass 를 주면 400 이고 오브젝트가 그대로인지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        bucket_name = self.create_bucket(client, 66)
        key = "testBackendStorageMoveUnknownStorageClass"
        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))
        before = client.head_object(Bucket=bucket_name, Key=key)

        self._assert_storage_move_status(
            400, self._backend_storage_move(bucket_name, key, "NOT_EXIST_CLASS", None), "없는 클래스"
        )

        self._assert_object_unchanged(client, bucket_name, key, None, before, key)

    @pytest.mark.tag("Lifecycle")
    def test_backend_storage_move_same_class(self):
        """이미 STANDARD 인 오브젝트에 StorageClass=STANDARD 로 두 번 보내면 둘 다 200 이고 아무것도 바뀌지 않는지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        bucket_name = self.create_bucket(client, 67)
        key = "testBackendStorageMoveSameClass"
        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))
        before = client.head_object(Bucket=bucket_name, Key=key)

        for i in range(1, 3):
            self._assert_storage_move_status(
                200, self._backend_storage_move(bucket_name, key, "STANDARD", None), f"{i}번째"
            )
            self._assert_object_unchanged(client, bucket_name, key, None, before, key)

    @pytest.mark.tag("Lifecycle")
    def test_backend_storage_move_archive(self):
        """StorageClass 로 옮기면 HeadObject 의 StorageClass 가 그 값이 되고, 같은 요청을 다시 보내도 200 이고 그대로인지 확인
        (GW 수정 전에는 StorageClass 를 보지 않고 STANDARD<->GLACIER 를 뒤집는다)"""
        self.skip_if_aws()
        client = self.get_client()
        bucket_name = self.create_bucket(client, 68)
        key = "testBackendStorageMoveArchive"
        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))
        before = client.head_object(Bucket=bucket_name, Key=key)

        for i in range(1, 3):
            result = self._backend_storage_move(bucket_name, key, self.STORAGE_MOVE_ARCHIVE_CLASS, None)
            if i == 1:
                self._skip_if_no_archive_pool(result)
            self._assert_storage_move_status(200, result, f"{i}번째")
            head = client.head_object(Bucket=bucket_name, Key=key)
            assert head.get("StorageClass") == self.STORAGE_MOVE_ARCHIVE_CLASS, f"{i}번째"
            assert head["ETag"] == before["ETag"], f"{i}번째"
            assert head["ContentLength"] == before["ContentLength"], f"{i}번째"

        # STANDARD 로 되돌리면 내용도 그대로 읽힌다
        self._assert_storage_move_status(
            200, self._backend_storage_move(bucket_name, key, "STANDARD", None), "STANDARD 로 복귀"
        )
        head = client.head_object(Bucket=bucket_name, Key=key)
        assert head.get("StorageClass") in (None, "STANDARD"), head.get("StorageClass")
        assert head["ETag"] == before["ETag"]
        assert self.get_body(client.get_object(Bucket=bucket_name, Key=key)) == key

    @pytest.mark.tag("Lifecycle")
    def test_backend_storage_move_noncurrent_version(self):
        """버전 관리 버킷에서 비현재 버전을 옮겨도 현재 버전이 그대로인지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        bucket_name = self.create_bucket(client, 69)
        key = "testBackendStorageMoveNoncurrentVersion"
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        old_version_id = client.put_object(Bucket=bucket_name, Key=key, Body=b"old")["VersionId"]
        current_version_id = client.put_object(Bucket=bucket_name, Key=key, Body=b"current")["VersionId"]
        current = client.head_object(Bucket=bucket_name, Key=key)

        result = self._backend_storage_move(bucket_name, key, self.STORAGE_MOVE_ARCHIVE_CLASS, old_version_id)
        self._skip_if_no_archive_pool(result)
        self._assert_storage_move_status(200, result, "비현재 버전 이동")

        # 옮긴 비현재 버전만 클래스가 바뀐다
        moved = client.head_object(Bucket=bucket_name, Key=key, VersionId=old_version_id)
        assert moved.get("StorageClass") == self.STORAGE_MOVE_ARCHIVE_CLASS
        assert moved["VersionId"] == old_version_id

        # 현재 버전은 그대로다
        self._assert_object_unchanged(client, bucket_name, key, None, current, "current")
        assert client.head_object(Bucket=bucket_name, Key=key)["VersionId"] == current_version_id
        versions = client.list_object_versions(Bucket=bucket_name).get("Versions", [])
        assert len(versions) == 2
        for version in versions:
            assert version["IsLatest"] == (version["VersionId"] == current_version_id), version["VersionId"]

    @pytest.mark.tag("Lifecycle")
    def test_backend_storage_move_delete_marker(self):
        """버전 관리 버킷에서 삭제 마커 버전에 storagemove 를 보내면 200(아무것도 하지 않음)이고 버전 목록이 그대로인지 확인"""
        self.skip_if_aws()
        client = self.get_client()
        bucket_name = self.create_bucket(client, 70)
        key = "testBackendStorageMoveDeleteMarker"
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        version_id = client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))["VersionId"]
        marker_version_id = client.delete_object(Bucket=bucket_name, Key=key)["VersionId"]
        before = client.head_object(Bucket=bucket_name, Key=key, VersionId=version_id)

        result = self._backend_storage_move(bucket_name, key, self.STORAGE_MOVE_ARCHIVE_CLASS, marker_version_id)
        self._skip_if_no_archive_pool(result)
        self._assert_storage_move_status(200, result, "삭제 마커")

        # 삭제 마커가 여전히 최신이고 이전 버전도 그대로다
        response = client.list_object_versions(Bucket=bucket_name)
        delete_markers = response.get("DeleteMarkers", [])
        assert len(delete_markers) == 1
        assert delete_markers[0]["VersionId"] == marker_version_id
        assert delete_markers[0]["IsLatest"] is True
        assert len(response.get("Versions", [])) == 1
        self._assert_object_unchanged(client, bucket_name, key, version_id, before, key)

    # 이동 중 경합 테스트의 오브젝트 크기. storagemove 가 충분히 오래 걸려 그 사이에 다른 요청이 끼어들 수 있어야 한다.
    STORAGE_MOVE_RACE_SIZE = 256 * md.MB
    # 이동과 다른 요청이 겹치지 않으면 다시 시도하는 횟수
    STORAGE_MOVE_RACE_ATTEMPTS = 3
    # storagemove 를 보낸 뒤 다른 요청을 보내기까지 기다리는 시간(초). GW 가 원본 메타를 읽은 뒤에 끼어들게 한다.
    STORAGE_MOVE_RACE_DELAY_SECONDS = 0.5

    @pytest.mark.tag("Lifecycle")
    def test_backend_storage_move_delete_during_move(self):
        """storagemove 가 진행되는 동안 같은 오브젝트를 지우면, 이동이 끝난 뒤에도 오브젝트가 다시 생기지 않는지 확인
        (storagemove 응답은 404 여도 된다. GW 수정 전에는 이동이 지운 오브젝트를 GLACIER 로 다시 넣는다)"""
        self.skip_if_aws()
        client = self.get_client()
        bucket_name = self.create_bucket(client, 71)
        key = "testBackendStorageMoveDeleteDuringMove"
        data = bytes(self.STORAGE_MOVE_RACE_SIZE)

        overlapped = False
        for _ in range(self.STORAGE_MOVE_RACE_ATTEMPTS):
            client.put_object(Bucket=bucket_name, Key=key, Body=data)
            overlapped = self._run_during_storage_move(
                bucket_name, key, lambda: client.delete_object(Bucket=bucket_name, Key=key)
            )
            if overlapped:
                break
        if not overlapped:
            pytest.skip(f"storagemove 와 DeleteObject 가 {self.STORAGE_MOVE_RACE_ATTEMPTS}번 모두 겹치지 않았다")

        # 지운 오브젝트가 다시 생기지 않는다
        self.assert_client_error(lambda: client.head_object(Bucket=bucket_name, Key=key), 404, md.NO_SUCH_KEY)
        response = client.list_object_versions(Bucket=bucket_name)
        assert response.get("Versions", []) == [], str(response.get("Versions"))
        assert response.get("DeleteMarkers", []) == []

    @pytest.mark.tag("Lifecycle")
    def test_backend_storage_move_overwrite_during_move(self):
        """버전 관리 없는 버킷에서 storagemove 가 진행되는 동안 같은 키에 다른 내용을 올리면, 이동이 끝난 뒤 새 내용이 남는지 확인
        (GW 수정 전에는 이동이 처음 읽은 옛 메타를 다시 넣어 새 내용을 덮어쓸 수 있다)"""
        self.skip_if_aws()
        client = self.get_client()
        bucket_name = self.create_bucket(client, 72)
        key = "testBackendStorageMoveOverwriteDuringMove"
        data = bytes(self.STORAGE_MOVE_RACE_SIZE)
        new_content = "new content"
        new_etag = {}

        def _overwrite():
            new_etag["ETag"] = client.put_object(Bucket=bucket_name, Key=key, Body=new_content.encode("utf-8"))["ETag"]

        overlapped = False
        for _ in range(self.STORAGE_MOVE_RACE_ATTEMPTS):
            client.put_object(Bucket=bucket_name, Key=key, Body=data)
            overlapped = self._run_during_storage_move(bucket_name, key, _overwrite)
            if overlapped:
                break
        if not overlapped:
            pytest.skip(f"storagemove 와 PutObject 가 {self.STORAGE_MOVE_RACE_ATTEMPTS}번 모두 겹치지 않았다")

        # 이동이 끝난 뒤에도 새로 올린 내용이 남는다
        head = client.head_object(Bucket=bucket_name, Key=key)
        assert head["ETag"] == new_etag.get("ETag")
        assert head["ContentLength"] == len(new_content)
        assert self.get_body(client.get_object(Bucket=bucket_name, Key=key)) == new_content
        assert len(client.list_object_versions(Bucket=bucket_name).get("Versions", [])) == 1

    # endregion

    def _get_backend_client(self, headers: dict):
        """복제기가 아닌 송신기(수명주기·로그 전달)와 같은 헤더를 붙인 백엔드 클라이언트"""
        return self.create_client(self.config.is_secure, self.config.backend_user, True, extra_headers=headers)

    @staticmethod
    def _remove_locked_versions(client, bucket_name: str) -> None:
        """보존·Legal Hold 가 걸린 버전까지 모두 지운다(버킷 정리가 실패하지 않게)"""
        response = client.list_object_versions(Bucket=bucket_name)
        for item in response.get("Versions", []) + response.get("DeleteMarkers", []):
            try:
                client.put_object_legal_hold(
                    Bucket=bucket_name, Key=item["Key"], VersionId=item["VersionId"], LegalHold={"Status": "OFF"}
                )
            except ClientError:
                pass
            client.delete_object(
                Bucket=bucket_name, Key=item["Key"], VersionId=item["VersionId"], BypassGovernanceRetention=True
            )

    def _run_during_storage_move(self, bucket_name: str, key: str, action) -> bool:
        """storagemove(GLACIER) 를 다른 스레드에서 보내고, STORAGE_MOVE_RACE_DELAY_SECONDS 뒤 그때까지 응답이 없으면 action 을 실행한다.
        action 이 storagemove 응답보다 먼저 끝났으면(이동 도중에 끼어들었으면) True 를 돌려준다."""
        executor = ThreadPoolExecutor(max_workers=1)
        try:
            move = executor.submit(
                self._backend_storage_move, bucket_name, key, self.STORAGE_MOVE_ARCHIVE_CLASS, None
            )
            time.sleep(self.STORAGE_MOVE_RACE_DELAY_SECONDS)
            if move.done():
                self._skip_if_no_archive_pool(move.result())
                return False
            action()
            overlapped = not move.done()
            result = move.result(timeout=600)
            self._skip_if_no_archive_pool(result)
            assert 0 < result.status_code < 500, f"storagemove : {result.status_code} {result.message}"
            return overlapped
        finally:
            executor.shutdown(wait=False, cancel_futures=True)

    def _backend_storage_move(self, bucket_name: str, key: str, storage_class, version_id) -> HttpResult:
        """수명주기 송신기(KsanClient.storageMove)와 같이 Backend 헤더를 붙여 POST /{bucket}/{key}?storagemove 를 보낸다.
        storage_class·version_id 가 None 이면 해당 쿼리를 빼고, 빈 문자열이면 빈 값으로 보낸다.
        버전 ID 는 GW 가 읽는 versionId 로 보낸다(수명주기 KsanClient 는 VersionId 로 보내 GW 가 읽지 못한다)."""
        query = {"storagemove": "", "encoding-type": "url"}
        if storage_class is not None:
            query["StorageClass"] = storage_class
        if version_id is not None:
            query["versionId"] = version_id

        query_string = "&".join(
            name if name == "storagemove" else f"{name}={net_utils.url_encode(value)}" for name, value in query.items()
        )
        endpoint = f"{self.create_url(bucket_name, key)}?{query_string}"

        headers = {
            aws4.X_AMZ_CONTENT_SHA256: aws4.EMPTY_BODY_SHA256,
            bh.KSAN_BACKEND: bh.HEADER_DATA,
            bh.KSAN_LIFECYCLE: bh.HEADER_DATA,
        }
        signer = AWS4SignerForAuthorizationHeader(endpoint, "POST", "s3", self.config.region_name)
        headers["Authorization"] = signer.compute_signature(
            headers,
            query,
            aws4.EMPTY_BODY_SHA256,
            self.config.backend_user.access_key,
            self.config.backend_user.secret_key,
        )
        headers[bh.HEADER_USER_AGENT] = bh.HEADER_USER_AGENT_LIFECYCLE
        return net_utils.put_upload(endpoint, "POST", headers, "")

    @classmethod
    def _skip_if_no_archive_pool(cls, result: HttpResult) -> None:
        """STORAGE_MOVE_ARCHIVE_CLASS 로 옮기는 요청이 400 이면 사용자 디스크 풀에 GLACIER 풀이 없는 것으로 보고 건너뛴다."""
        assert result is not None, "storagemove 응답 없음"
        if result.status_code == 400:
            pytest.skip(f"사용자 디스크 풀에 {cls.STORAGE_MOVE_ARCHIVE_CLASS} 풀이 없다 : {result.message}")

    @staticmethod
    def _assert_storage_move_status(expected: int, result: HttpResult, message: str) -> None:
        assert result is not None, message
        assert result.status_code == expected, f"{message} : {result.message}"

    def _assert_object_unchanged(
        self, client, bucket_name: str, key: str, version_id, before: dict, content: str
    ) -> None:
        """오브젝트(버전)의 ETag·크기·수정 시각·버전 ID·StorageClass·내용이 before 와 같은지 확인"""
        params = {"Bucket": bucket_name, "Key": key}
        if version_id is not None:
            params["VersionId"] = version_id
        head = client.head_object(**params)
        assert head["ETag"] == before["ETag"]
        assert head["ContentLength"] == before["ContentLength"]
        assert head["LastModified"] == before["LastModified"]
        assert head.get("VersionId") == before.get("VersionId")
        assert head.get("StorageClass") == before.get("StorageClass")
        assert self.get_body(client.get_object(**params)) == content

    # 복제 상태 갱신 API 의 객체 이름. GW 는 Backend 헤더 + PUT + 이 이름 + x-amz-replication-status 헤더를 이 API 로 처리한다.
    REPLICATION_STATUS_KEY = "-"

    @classmethod
    def _backend_put_replication_status(cls, backend_client, bucket_name: str, status: str, objects: list) -> dict:
        """복제기와 같이 원본 객체들의 복제 상태를 갱신한다.
        PUT /{bucket}/- 에 x-amz-replication-status 헤더와 {"ObjectList":[{"path","versionId"}]} 본문을 보낸다."""
        body = json.dumps(
            {"ObjectList": [{"path": o["Key"], "versionId": o["VersionId"]} for o in objects]},
            separators=(",", ":"),
        )

        def _inject(request, **kwargs):
            request.headers[bh.HEADER_REPLICATION_STATUS] = status
            request.headers[bh.KSAN_REPLICATION] = bh.HEADER_DATA

        event = "before-sign.s3.PutObject"
        backend_client.meta.events.register(event, _inject, unique_id="replication-status")
        try:
            return backend_client.put_object(Bucket=bucket_name, Key=cls.REPLICATION_STATUS_KEY, Body=body.encode("utf-8"))
        finally:
            backend_client.meta.events.unregister(event, unique_id="replication-status")

    @staticmethod
    def _backend_put_object_retention(
        backend_client, source_bucket: str, source_key: str, target_bucket: str, target_key: str, version_id: str
    ) -> None:
        """복제기와 같이 원본 보존을 읽어 대상에 설정한다. 원본에 보존이 없으면 빈 Retention 으로 대상 보존을 제거한다.
        복제기는 bypass 헤더를 보내지 않는다(Backend 요청은 GOVERNANCE 보존을 bypass 없이 바꿀 수 있다)."""
        try:
            retention = backend_client.get_object_retention(
                Bucket=source_bucket, Key=source_key, VersionId=version_id
            )["Retention"]
        except ClientError as e:
            assert e.response["Error"]["Code"] == md.NO_SUCH_OBJECT_LOCK_CONFIGURATION
            retention = {}
        response = backend_client.put_object_retention(
            Bucket=target_bucket,
            Key=target_key,
            VersionId=version_id,
            Retention=retention,
        )
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

    def _assert_no_retention(self, client, bucket_name: str, key: str, version_id: str) -> None:
        """GetObjectRetention 이 NoSuchObjectLockConfiguration(404) 인지 확인"""
        self.assert_client_error(
            lambda: client.get_object_retention(Bucket=bucket_name, Key=key, VersionId=version_id),
            404,
            md.NO_SUCH_OBJECT_LOCK_CONFIGURATION,
        )

    @staticmethod
    def _checksum_multipart_upload(client, bucket_name: str, key: str, algorithm: str) -> str:
        """FULL_OBJECT 체크섬을 지정해 파트 2개로 멀티파트 업로드하고 업로드한 본문을 반환"""
        upload_data = MultipartUploadV2Data()
        upload_data.upload_id = client.create_multipart_upload(
            Bucket=bucket_name, Key=key, ChecksumType="FULL_OBJECT", ChecksumAlgorithm=algorithm
        )["UploadId"]
        for part in utils.generate_random_string(6 * md.MB, 5 * md.MB):
            upload_data.append_body(part)
            part_params = checksum.apply_put_checksum_params(
                {
                    "Bucket": bucket_name,
                    "Key": key,
                    "UploadId": upload_data.upload_id,
                    "PartNumber": upload_data.next_part_number(),
                    "Body": part.encode("utf-8"),
                },
                algorithm,
                part,
            )
            upload_data.add_part_with_checksum(algorithm, client.upload_part(**part_params))
        client.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload_data.upload_id,
            ChecksumType="FULL_OBJECT",
            MultipartUpload={"Parts": upload_data.parts},
        )
        return upload_data.get_body()

    @staticmethod
    def _check_stored_checksum(client, bucket_name: str, key: str, version_id, algorithm: str, expected: str) -> None:
        """일반 클라이언트로 HeadObject(ChecksumMode=ENABLED)해 저장된 체크섬이 기대값과 같은지 확인"""
        params = {"Bucket": bucket_name, "Key": key, "ChecksumMode": "ENABLED"}
        if version_id:
            params["VersionId"] = version_id
        response = client.head_object(**params)
        assert checksum.get_checksum(response, algorithm) == expected, f"{key} {algorithm} 체크섬"
        if version_id:
            assert response["VersionId"] == version_id
