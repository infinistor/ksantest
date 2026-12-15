"""Backend tests ported from Java testV2/Backend.java."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest
from botocore.exceptions import ClientError

from s3tests.data import backend_headers as bh
from s3tests.data import main_data as md
from s3tests.data.multipart_upload_data import MultipartUploadData, MultipartUploadV2Data
from s3tests.test_base import DEFAULT_PART_SIZE, S3TestBase
from s3tests.utils import checksum, utils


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

        # 원본보다 5초 늦게 복제해, 복제 시각이 아니라 원본 수정 시각을 옮기는지 확인한다
        self.delay(5000)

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

    # endregion

    # region 복제기가 읽고 쓰는 백엔드 API 응답 (GW KsanGetObject·KsanHeadObject·KsanCreateMultipartUpload)

    @pytest.mark.tag("Replication")
    def test_backend_get_head_object_checksum_headers(self):
        """Backend GetObject·HeadObject 가 일반 GetObject·HeadObject(ChecksumMode ENABLED)와 같은
        x-amz-checksum-<알고리즘>, x-amz-checksum-type 응답 헤더를 돌려주는지 확인.
        수정 전 GW 의 KsanGetObject·KsanHeadObject 는 체크섬 헤더를 돌려주지 않아 복제본에 체크섬이 옮겨지지 않았다
        (replication-usage TC11). 단일 PUT 체크섬이므로 Backend 응답에는 x-amz-checksum-type: FULL_OBJECT 도 요구한다
        (일반 GetObject 의 x-amz-checksum-type 은 이 케이스에서 보지 않는다)."""
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 58)

        # 복제 원본과 같이 버저닝 활성화
        self.check_configure_versioning_retry(bucket_name, "Enabled")

        failures: list[str] = []
        for algorithm in REPLICATION_CHECKSUMS:
            key = f"checksum/{algorithm}"
            value = checksum.calculate_checksum(algorithm, key)
            put_params = {"Bucket": bucket_name, "Key": key, "Body": key.encode("utf-8")}
            checksum.set_checksum(put_params, algorithm, value)
            version_id = client.put_object(**put_params)["VersionId"]
            checksum_header = f"x-amz-checksum-{algorithm.lower()}"
            params = {"Bucket": bucket_name, "Key": key, "VersionId": version_id, "ChecksumMode": "ENABLED"}

            # 대조군: 일반 GetObject·HeadObject(ChecksumMode ENABLED)
            get_headers = self._get_checksum_headers(self._read_and_close(client.get_object(**params)))
            head_headers = self._get_checksum_headers(client.head_object(**params))
            assert get_headers.get(checksum_header) == value, f"{key} 일반 GetObject {checksum_header}"
            assert head_headers.get(checksum_header) == value, f"{key} 일반 HeadObject {checksum_header}"

            # Backend GetObject·HeadObject 도 같은 체크섬 헤더를 돌려줘야 한다
            backend_get_headers = self._get_checksum_headers(
                self._read_and_close(backend_client.get_object(**params))
            )
            backend_head_headers = self._get_checksum_headers(backend_client.head_object(**params))
            # 단일 PUT 체크섬은 FULL_OBJECT 다. 일반 GetObject 가 x-amz-checksum-type 을 빠뜨려도 Backend 에는 요구한다
            expected = {checksum_header: value, "x-amz-checksum-type": "FULL_OBJECT"}
            if expected != backend_get_headers:
                failures.append(
                    f"{key} Backend GetObject(KsanGetObject): 기대 {dict(sorted(expected.items()))}, "
                    f"실제 {backend_get_headers} (일반 GetObject {get_headers})"
                )
            if expected != backend_head_headers:
                failures.append(
                    f"{key} Backend HeadObject(KsanHeadObject): 기대 {dict(sorted(expected.items()))}, "
                    f"실제 {backend_head_headers} (일반 HeadObject {head_headers})"
                )

        assert failures == [], (
            "Backend GetObject·HeadObject 의 x-amz-checksum-* 응답이 일반 요청과 다름"
            " (GW KsanGetObject·KsanHeadObject 체크섬 헤더 누락, replication-usage TC11)"
        )

    @staticmethod
    def _get_checksum_headers(response: dict) -> dict:
        """응답 헤더 중 x-amz-checksum-* 만 이름을 소문자로 바꿔 모은다(이름순)"""
        headers = response["ResponseMetadata"]["HTTPHeaders"]
        return dict(
            sorted((name.lower(), value) for name, value in headers.items() if name.lower().startswith("x-amz-checksum-"))
        )

    @staticmethod
    def _read_and_close(response: dict) -> dict:
        """GetObject 본문을 다 읽고 닫는다(연결을 돌려주려고). 응답은 그대로 돌려준다"""
        response["Body"].read()
        response["Body"].close()
        return response

    @staticmethod
    def _error_text(e: ClientError) -> str:
        return f"{e.response['ResponseMetadata']['HTTPStatusCode']} {e.response.get('Error', {}).get('Code')}"

    @pytest.mark.tag("Replication")
    def test_backend_put_object_encryption_replication(self):
        """[Replication] 복제기와 같이 Backend PutObject(원본 GetObject 응답 헤더를 옮김)로 복제할 때
        원본(일반·SSE-S3) × 대상 버킷(일반·기본 암호화 SSE-S3) 4가지 모두 암호화와 내용이 맞는지 확인.
        원본이 SSE 이거나 대상 버킷에 기본 암호화가 있으면 복제본은 AES256, 둘 다 아니면 암호화하지 않는다."""
        self._check_backend_encryption_replication("PutObject", 60)

    @pytest.mark.tag("Replication")
    def test_backend_copy_object_encryption_replication(self):
        """[Replication] Backend CopyObject(원본 버전 ID 지정)로 복제할 때
        원본(일반·SSE-S3) × 대상 버킷(일반·기본 암호화 SSE-S3) 4가지 모두 암호화와 내용이 맞는지 확인.
        복제 CopyObject 는 일반 CopyObject 와 같이 동작해야 하므로, 같은 원본을 일반 클라이언트로 같은 대상 버킷에
        복사한 결과의 암호화를 기대값으로 쓴다."""
        self._check_backend_encryption_replication("CopyObject", 61)

    @pytest.mark.tag("Replication")
    def test_backend_multipart_upload_encryption_replication(self):
        """[Replication] 복제기와 같이 Backend 멀티파트 업로드(원본 HeadObject 응답 헤더를 CreateMultipartUpload 에
        옮김)로 복제할 때 원본(일반·SSE-S3 멀티파트) × 대상 버킷(일반·기본 암호화 SSE-S3) 4가지 모두 암호화와 내용이
        맞는지 확인. 원본이 SSE 이거나 대상 버킷에 기본 암호화가 있으면 복제본은 AES256, 둘 다 아니면 암호화하지 않는다.
        replication-usage TC23(SSE 없는 멀티파트 → 기본 암호화 버킷)이 이 행렬의 일반→SSE 칸이다."""
        self._check_backend_encryption_replication("MultipartUpload", 59)

    # 복제 암호화 행렬에서 원본·대상 한 칸: (표시 이름, SSE 여부)
    ENCRYPTION_CASES = (("일반", False), ("SSE", True))

    def _check_backend_encryption_replication(self, operation: str, test_id: int) -> None:
        """원본 버킷에 일반·SSE-S3 오브젝트를 하나씩 올리고, 일반 대상 버킷과 기본 암호화(SSE-S3) 대상 버킷에
        operation(PutObject·CopyObject·MultipartUpload) 방식의 Backend 요청으로 복제해 4가지 결과를 한 번에 확인한다."""
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        multipart = operation == "MultipartUpload"
        source_bucket_name = self.create_bucket(client, test_id)
        target_bucket_names = {False: self.create_bucket(client, test_id), True: self.create_bucket(client, test_id)}

        # 버저닝 활성화, SSE 대상 버킷은 기본 암호화(SSE-S3)
        self.check_configure_versioning_retry(source_bucket_name, "Enabled")
        for target_bucket_name in target_bucket_names.values():
            self.check_configure_versioning_retry(target_bucket_name, "Enabled")
        client.put_bucket_encryption(
            Bucket=target_bucket_names[True],
            ServerSideEncryptionConfiguration={
                "Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]
            },
        )

        failures: list[str] = []
        for source_label, source_sse in self.ENCRYPTION_CASES:
            # 일반 클라이언트로 원본 업로드 (멀티파트는 5MB + 1MB)
            source_key = f"source-{source_label}"
            sse = "AES256" if source_sse else None
            sse_params = {"ServerSideEncryption": sse} if sse else {}
            if multipart:
                parts = utils.generate_random_string(6 * md.MB, 5 * md.MB)
                body = "".join(parts)
                upload_id = client.create_multipart_upload(Bucket=source_bucket_name, Key=source_key, **sse_params)[
                    "UploadId"
                ]
                upload_data = MultipartUploadV2Data()
                for part in parts:
                    part_number = upload_data.next_part_number()
                    part_response = client.upload_part(
                        Bucket=source_bucket_name,
                        Key=source_key,
                        UploadId=upload_id,
                        PartNumber=part_number,
                        Body=part.encode("utf-8"),
                    )
                    upload_data.add_part(part_response["ETag"], part_number)
                version_id = client.complete_multipart_upload(
                    Bucket=source_bucket_name,
                    Key=source_key,
                    UploadId=upload_id,
                    MultipartUpload={"Parts": upload_data.parts},
                )["VersionId"]
            else:
                body = utils.random_text_to_long(10 * md.KB)
                version_id = client.put_object(
                    Bucket=source_bucket_name, Key=source_key, Body=body.encode("utf-8"), **sse_params
                )["VersionId"]
            # 대조군: 원본 암호화 상태
            source_head = client.head_object(Bucket=source_bucket_name, Key=source_key, VersionId=version_id)
            assert source_head.get("ServerSideEncryption") == sse, f"{source_key} 원본 x-amz-server-side-encryption"

            for target_label, target_sse in self.ENCRYPTION_CASES:
                target_bucket_name = target_bucket_names[target_sse]
                target_key = f"{source_label}-to-{target_label}"
                label = f"{source_label}→{target_label}({operation})"
                try:
                    if operation == "PutObject":
                        self.backend_put_object(
                            backend_client, source_bucket_name, source_key, target_bucket_name, target_key, version_id
                        )
                    elif operation == "CopyObject":
                        self.backend_copy_object(
                            backend_client,
                            source_bucket_name,
                            source_key,
                            target_bucket_name,
                            target_key,
                            version_id,
                            version_id,
                        )
                    else:
                        self.backend_multipart_upload(
                            backend_client, source_bucket_name, source_key, target_bucket_name, target_key, version_id
                        )
                except ClientError as e:
                    failures.append(f"{label}: Backend 요청 실패 {self._error_text(e)}")
                    continue

                # 복제 PUT·멀티파트는 원본 헤더(SSE 포함)를 옮기므로 원본 SSE 또는 대상 기본 암호화를 따른다.
                # 복제 CopyObject 는 일반 CopyObject 결과와 같아야 한다
                if operation == "CopyObject":
                    user_key = f"{target_key}-user"
                    client.copy_object(
                        CopySource={"Bucket": source_bucket_name, "Key": source_key, "VersionId": version_id},
                        Bucket=target_bucket_name,
                        Key=user_key,
                    )
                    expected = client.head_object(Bucket=target_bucket_name, Key=user_key).get("ServerSideEncryption")
                else:
                    expected = "AES256" if source_sse or target_sse else None
                target_head = client.head_object(Bucket=target_bucket_name, Key=target_key, VersionId=version_id)
                if target_head.get("ServerSideEncryption") != expected:
                    failures.append(
                        f"{label}: x-amz-server-side-encryption 기대 {self._text(expected)}, "
                        f"실제 {self._text(target_head.get('ServerSideEncryption'))}"
                    )
                target_body = self.get_body(
                    client.get_object(Bucket=target_bucket_name, Key=target_key, VersionId=version_id)
                )
                if body != target_body:
                    failures.append(
                        f"{label}: 내용 기대 {len(body)}바이트 MD5 {utils.get_md5(body)}, "
                        f"실제 {len(target_body)}바이트 MD5 {utils.get_md5(target_body)}"
                    )

        assert failures == [], (
            f"Backend {operation} 복제의 암호화·내용이 기대와 다름"
            " (PUT·멀티파트: 원본이 SSE 이거나 대상 버킷에 기본 암호화가 있으면 AES256,"
            " CopyObject: 일반 CopyObject 와 같아야 함. GW Ksan* 백엔드 API 문제)"
        )

    # endregion

    # region 원본 파트 구성대로 복제 (Backend GetObjectAttributes)

    # 원본 멀티파트 파트 크기. 복제기 PartSize(기본 1GB, 11.151 은 MultipartSize 5MB)와 다른 경계이고 마지막만 5MB 미만이다
    LAYOUT_PART_SIZES = (5 * md.MB, 7 * md.MB, 5 * md.MB + 1, md.MB - 17)

    # GetObjectAttributes ObjectParts 이어 받기를 보려고 한 번에 받을 파트 수를 일부러 작게 준다
    LAYOUT_MAX_PARTS = 2

    @staticmethod
    def _layout_label(layout: tuple) -> str:
        """원본 체크섬 조합 (알고리즘, 타입) 의 표시 이름. 알고리즘이 None 이면 체크섬 없이 올린다"""
        algorithm, checksum_type = layout
        return "none" if algorithm is None else f"{checksum_type}/{algorithm}"

    @staticmethod
    def _layout_cases() -> list:
        """체크섬 없음 + COMPOSITE(CRC32·CRC32C·SHA1·SHA256) + FULL_OBJECT(CRC32·CRC32C·CRC64NVME)"""
        cases = [(None, None)]
        for checksum_type in ("COMPOSITE", "FULL_OBJECT"):
            algorithms = (
                checksum.COMPOSITE_ALGORITHMS if checksum_type == "COMPOSITE" else checksum.FULL_OBJECT_ALGORITHMS
            )
            for algorithm in REPLICATION_CHECKSUMS:
                if algorithm in algorithms:
                    cases.append((algorithm, checksum_type))
        return cases

    @classmethod
    def _upload_layout_source(cls, client, bucket_name: str, key: str, layout: tuple) -> tuple:
        """일반 클라이언트로 LAYOUT_PART_SIZES 대로 멀티파트 업로드하고 (versionId, 본문)을 돌려준다"""
        algorithm, checksum_type = layout
        upload_data = MultipartUploadV2Data()
        create_params = {"Bucket": bucket_name, "Key": key}
        if algorithm is not None:
            create_params.update(ChecksumType=checksum_type, ChecksumAlgorithm=algorithm)
        upload_data.upload_id = client.create_multipart_upload(**create_params)["UploadId"]
        for size in cls.LAYOUT_PART_SIZES:
            part = utils.random_text_to_long(size)
            upload_data.append_body(part)
            part_params = {
                "Bucket": bucket_name,
                "Key": key,
                "UploadId": upload_data.upload_id,
                "PartNumber": upload_data.next_part_number(),
                "Body": part.encode("utf-8"),
            }
            if algorithm is None:
                upload_data.add_part(client.upload_part(**part_params)["ETag"])
            else:
                checksum.apply_put_checksum_params(part_params, algorithm, part)
                upload_data.add_part_with_checksum(algorithm, client.upload_part(**part_params))
        complete_params = {
            "Bucket": bucket_name,
            "Key": key,
            "UploadId": upload_data.upload_id,
            "MultipartUpload": {"Parts": upload_data.parts},
        }
        if checksum_type is not None:
            complete_params["ChecksumType"] = checksum_type
        version_id = client.complete_multipart_upload(**complete_params)["VersionId"]
        return version_id, upload_data.get_body()

    @staticmethod
    def _text(value) -> str:
        """Java 문자열 연결과 같게 None 을 null 로 적는다"""
        return "null" if value is None else str(value)

    @staticmethod
    def _checksum_text(response: dict) -> str:
        """체크섬 값들을 "알고리즘=값" 으로 (Checksum·ObjectPart·HeadObject 응답 공용). 없으면 빈 문자열"""
        values = []
        for algorithm in REPLICATION_CHECKSUMS:
            value = checksum.get_checksum(response, algorithm)
            if value is not None:
                values.append(f"{algorithm}={value}")
        return ",".join(values)

    @classmethod
    def _object_attributes(cls, client, bucket_name: str, key: str, version_id: str, max_parts: int) -> dict:
        """GetObjectAttributes(ETag·Checksum·ObjectParts·ObjectSize)를 비교용 dict 로.
        ObjectParts 는 max_parts 단위로 NextPartNumberMarker 를 따라 끝까지 이어 받고, 파트는 "번호:크기:체크섬" 이다"""
        result: dict = {}
        parts: list[str] = []
        marker = None
        page = 1
        while True:
            params = {
                "Bucket": bucket_name,
                "Key": key,
                "VersionId": version_id,
                "MaxParts": max_parts,
                "ObjectAttributes": ["ETag", "Checksum", "ObjectParts", "ObjectSize"],
            }
            if marker is not None:
                params["PartNumberMarker"] = marker
            response = client.get_object_attributes(**params)
            if page == 1:
                etag = response.get("ETag")
                result["ETag"] = None if etag is None else etag.replace('"', "")
                result["ObjectSize"] = response.get("ObjectSize")
                checksum_value = response.get("Checksum")
                result["Checksum"] = None if checksum_value is None else cls._checksum_text(checksum_value)
                result["ChecksumType"] = None if checksum_value is None else checksum_value.get("ChecksumType")
            object_parts = response.get("ObjectParts")
            if object_parts is None:
                break
            # Java putIfAbsent: 처음 받은 값(또는 null 이었으면 다음 값)을 쓴다
            if result.get("TotalPartsCount") is None:
                result["TotalPartsCount"] = object_parts.get("TotalPartsCount")
            for part in object_parts.get("Parts", []):
                parts.append(
                    f"{cls._text(part.get('PartNumber'))}:{cls._text(part.get('Size'))}:{cls._checksum_text(part)}"
                )
            if (
                object_parts.get("IsTruncated") is not True
                or object_parts.get("NextPartNumberMarker") is None
                or page >= 100
            ):
                break
            marker = object_parts["NextPartNumberMarker"]
            page += 1
        result["Parts"] = parts
        return result

    @classmethod
    def _part_heads(cls, client, bucket_name: str, key: str, version_id: str) -> list:
        """HeadObject PartNumber=1..N 의 "번호:Content-Length:x-amz-mp-parts-count". N 은 PartNumber=1 의 파트 수"""
        first = client.head_object(Bucket=bucket_name, Key=key, VersionId=version_id, PartNumber=1)
        count = 1 if first.get("PartsCount") is None else first["PartsCount"]
        heads = [f"1:{cls._text(first.get('ContentLength'))}:{cls._text(first.get('PartsCount'))}"]
        for number in range(2, count + 1):
            head = client.head_object(Bucket=bucket_name, Key=key, VersionId=version_id, PartNumber=number)
            heads.append(f"{number}:{cls._text(head.get('ContentLength'))}:{cls._text(head.get('PartsCount'))}")
        return heads

    @classmethod
    def _layout_parts(cls, body: str, layout: tuple) -> list:
        """올린 본문과 LAYOUT_PART_SIZES 로 만든 실제 파트 구성 "번호:크기:알고리즘=파트 체크섬"
        (체크섬 없음은 "번호:크기:")"""
        algorithm = layout[0]
        parts = []
        offset = 0
        for index, size in enumerate(cls.LAYOUT_PART_SIZES):
            part = body[offset : offset + size]
            offset += size
            text = "" if algorithm is None else f"{algorithm}={checksum.calculate_checksum(algorithm, part)}"
            parts.append(f"{index + 1}:{size}:{text}")
        return parts

    @pytest.mark.tag("Replication")
    def test_backend_get_object_attributes_parts(self):
        """[Replication] 복제기가 원본 파트 구성을 읽을 Backend GetObjectAttributes 가 일반 요청과 같은 값을 돌려주는지
        확인. 원본은 파트 크기가 고르지 않은 멀티파트(5MB·7MB·5MB+1·1MB-17)를 체크섬 없음·COMPOSITE·FULL_OBJECT
        조합마다 하나씩 올리고, ObjectParts 는 max-parts 2 로 이어 받아 비교한다.
        파트 목록만은 일반 요청과 같거나 실제 올린 구성과 같으면 된다. 일반 요청(AWS 와 같음)은 COMPOSITE 에만 파트
        목록을 주지만, 11.151 Backend 요청은 체크섬 없음·FULL_OBJECT 에도 실제 파트 크기·파트 체크섬을 준다."""
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 62)

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        failures: list[str] = []
        for layout in self._layout_cases():
            key = f"source/{self._layout_label(layout)}"
            version_id, body = self._upload_layout_source(client, bucket_name, key, layout)
            actual_parts = self._layout_parts(body, layout)

            # 대조군: 일반 GetObjectAttributes. COMPOSITE 는 실제 파트 구성을 그대로 준다
            expected = self._object_attributes(client, bucket_name, key, version_id, self.LAYOUT_MAX_PARTS)
            assert expected.get("TotalPartsCount") == len(self.LAYOUT_PART_SIZES), f"{key} 일반 TotalPartsCount"
            if layout[1] == "COMPOSITE":
                assert expected["Parts"] == actual_parts, f"{key} 일반 ObjectParts"

            try:
                got = self._object_attributes(backend_client, bucket_name, key, version_id, self.LAYOUT_MAX_PARTS)
            except ClientError as e:
                failures.append(f"{key} Backend GetObjectAttributes 실패 {self._error_text(e)}")
                continue
            # 파트 목록 외에는 일반 요청과 같아야 한다
            expected_rest = {name: value for name, value in expected.items() if name != "Parts"}
            got_rest = {name: value for name, value in got.items() if name != "Parts"}
            if expected_rest != got_rest:
                failures.append(f"{key} Backend GetObjectAttributes: 기대 {expected_rest}, 실제 {got_rest}")
            got_parts = got["Parts"]
            if got_parts != expected["Parts"] and got_parts != actual_parts:
                failures.append(
                    f"{key} Backend ObjectParts: 일반 {expected['Parts']} 또는 실제 구성 {actual_parts} 이어야 하는데"
                    f" {got_parts}"
                )

        assert failures == [], "Backend GetObjectAttributes 가 일반 요청과 다름 (복제기가 원본 파트 구성을 읽을 수 없음)"

    @pytest.mark.tag("Replication")
    def test_backend_head_object_part_number(self):
        """[Replication] Backend HeadObject 에 PartNumber 를 주면 일반 HeadObject 와 같이 그 파트의 크기와
        x-amz-mp-parts-count 를 돌려주는지 확인(원본은 test_backend_get_object_attributes_parts 와 같은 고르지 않은
        파트)."""
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 64)

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        failures: list[str] = []
        for layout in ((None, None), ("CRC32", "COMPOSITE"), ("CRC32", "FULL_OBJECT")):
            key = f"source/{self._layout_label(layout)}"
            version_id = self._upload_layout_source(client, bucket_name, key, layout)[0]

            # 대조군: 일반 HeadObject PartNumber
            expected = self._part_heads(client, bucket_name, key, version_id)
            assert len(expected) == len(self.LAYOUT_PART_SIZES), f"{key} 일반 HeadObject partNumber 수"
            try:
                got = self._part_heads(backend_client, bucket_name, key, version_id)
                if expected != got:
                    failures.append(f"{key} Backend HeadObject partNumber: 기대 {expected}, 실제 {got}")
            except ClientError as e:
                failures.append(f"{key} Backend HeadObject partNumber 실패 {self._error_text(e)}")

        assert failures == [], (
            "Backend HeadObject partNumber 가 일반 HeadObject 와 다름"
            ' ("번호:Content-Length:x-amz-mp-parts-count", GW KsanHeadObject partNumber 무시)'
        )

    @pytest.mark.tag("Replication")
    def test_backend_multipart_upload_layout_replication(self):
        """[Replication] 원본 파트 구성대로 복제하는 복제기와 같이 Backend 요청만으로 멀티파트 복제하면
        복제본의 ETag·체크섬(알고리즘·값·ChecksumType)·파트 수·파트별 크기·체크섬·내용이 원본과 같은지 확인.
        순서: 파트 경계·파트 체크섬을 Backend GetObjectAttributes ObjectParts(COMPOSITE)로, 파트 목록이 없으면
        (FULL_OBJECT·체크섬 없음) Backend HeadObject PartNumber 로 정함 → Backend HeadObject 헤더를 옮기고 체크섬
        알고리즘·타입을 지정해 CreateMultipartUpload → 파트마다 Backend 범위 GetObject → 파트 체크섬을 붙여 UploadPart
        → 버전 ID 헤더로 Complete (replication-usage MP01 과 같은 기준)."""
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 63)

        self.check_configure_versioning_retry(bucket_name, "Enabled")

        failures: list[str] = []
        for layout in self._layout_cases():
            source_key = f"source/{self._layout_label(layout)}"
            target_key = f"target/{self._layout_label(layout)}"
            version_id, source_body = self._upload_layout_source(client, bucket_name, source_key, layout)

            try:
                self._backend_layout_multipart_upload(
                    client, backend_client, bucket_name, source_key, bucket_name, target_key, version_id, failures
                )
            except ClientError as e:
                failures.append(f"{target_key} Backend 멀티파트 복제 실패 {self._error_text(e)}")
                continue

            # 일반 클라이언트로 원본·복제본 비교
            expected = self._object_attributes(client, bucket_name, source_key, version_id, self.LAYOUT_MAX_PARTS)
            got = self._object_attributes(client, bucket_name, target_key, version_id, self.LAYOUT_MAX_PARTS)
            if expected != got:
                failures.append(f"{target_key} GetObjectAttributes: 원본 {expected}, 복제본 {got}")
            expected_heads = self._part_heads(client, bucket_name, source_key, version_id)
            got_heads = self._part_heads(client, bucket_name, target_key, version_id)
            if expected_heads != got_heads:
                failures.append(f"{target_key} HeadObject partNumber: 원본 {expected_heads}, 복제본 {got_heads}")
            expected_checksum = self._checksum_text(
                client.head_object(Bucket=bucket_name, Key=source_key, VersionId=version_id, ChecksumMode="ENABLED")
            )
            got_checksum = self._checksum_text(
                client.head_object(Bucket=bucket_name, Key=target_key, VersionId=version_id, ChecksumMode="ENABLED")
            )
            if expected_checksum != got_checksum:
                failures.append(f"{target_key} HeadObject 체크섬: 원본 {expected_checksum}, 복제본 {got_checksum}")
            body = self.get_body(client.get_object(Bucket=bucket_name, Key=target_key, VersionId=version_id))
            if source_body != body:
                failures.append(
                    f"{target_key} 내용: 기대 {len(source_body)}바이트 MD5 {utils.get_md5(source_body)}, "
                    f"실제 {len(body)}바이트 MD5 {utils.get_md5(body)}"
                )

        assert failures == [], "원본 파트 구성대로 한 Backend 멀티파트 복제본이 원본과 다름"

    @pytest.mark.tag("Replication")
    def test_put_object_replication_last_modified_format(self):
        """[Replication] 1~9일에 수정된 객체의 Last-Modified 헤더 원문이 일자를 두 자리("01 Nov")로 쓰는지 확인.
        SDK 는 한 자리 일자도 받아들이므로 파싱된 값이 아니라 원문을 비교하고, 실행 날짜와 상관없도록
        x-ksan-lastmodified(ifs32 는 x-ifs-timestamp)로 수정 시각을 지정한다.
        2026-12-15 227(ifs 모드): FAIL. 올린 시각이 온다. GW 는 ksan 4f1459ed6 에서 고쳤고, 227 은 반영 뒤 다시 확인한다."""
        self.skip_if_aws()
        client = self.get_client()
        backend_client = self.get_backend_client()
        bucket_name = self.create_bucket(client, 65)
        source_key = "source/test_put_object_replication_last_modified_format"
        target_key = "target/test_put_object_replication_last_modified_format"
        last_modified = datetime(2026, 11, 1, 0, 35, 33, tzinfo=timezone.utc)
        expected = "Sun, 01 Nov 2026 00:35:33 GMT"

        self.check_configure_versioning_retry(bucket_name, "Enabled")
        version_id = client.put_object(Bucket=bucket_name, Key=source_key, Body=b"test content")["VersionId"]

        # 수정 시각을 1일로 지정해 복제
        self.backend_call_with_headers(
            backend_client,
            "PutObject",
            {
                bh.IFS_VERSION_ID: version_id,
                bh.KSAN_VERSION_ID: version_id,
                bh.HEADER_REPLICATION_STATUS: bh.HEADER_REPLICATION_STATUS_REPLICA,
                bh.KSAN_LAST_MODIFIED: f"{int(last_modified.timestamp())}000000000",
                bh.IFS_TIMESTAMP: str(2**63 - int(last_modified.timestamp()) * 10**9),
            },
            lambda: backend_client.put_object(Bucket=bucket_name, Key=target_key, Body=b"test content"),
        )

        failures: list[str] = []
        for name, target in (("일반", client), ("Backend", backend_client)):
            get_response = target.get_object(Bucket=bucket_name, Key=target_key)
            self.get_body(get_response)
            head_response = target.head_object(Bucket=bucket_name, Key=target_key)
            for operation, response in (("GetObject", get_response), ("HeadObject", head_response)):
                got = response["ResponseMetadata"]["HTTPHeaders"].get("last-modified")
                if expected != got:
                    failures.append(f"{name} {operation}: 기대 {expected}, 실제 {got}")

        assert failures == [], "Last-Modified 헤더 원문이 HTTP 날짜 형식과 다름"

    def _backend_layout_multipart_upload(
        self,
        client,
        backend_client,
        source_bucket_name: str,
        source_key: str,
        target_bucket_name: str,
        target_key: str,
        version_id: str,
        failures: list,
    ) -> None:
        """원본 파트 구성대로 복제하는 복제기와 같이 Backend 요청만으로 멀티파트 복제한다.
        Backend GetObjectAttributes 가 실패하면 failures 에 적고 일반 클라이언트(client)로 구성을 읽는다."""
        layout_client = backend_client  # 파트 구성을 읽는 클라이언트
        try:
            attributes = self._object_attributes(backend_client, source_bucket_name, source_key, version_id, 1000)
        except ClientError as e:
            failures.append(
                f"{source_key} Backend GetObjectAttributes 실패 {self._error_text(e)} (일반 요청으로 구성을 읽어 계속)"
            )
            layout_client = client
            attributes = self._object_attributes(client, source_bucket_name, source_key, version_id, 1000)
        # 체크섬 알고리즘·타입: "CRC32=값" 의 알고리즘과 ChecksumType
        checksum_value = attributes.get("Checksum")
        algorithm = None if not checksum_value else checksum_value[: checksum_value.index("=")]
        checksum_type = attributes.get("ChecksumType")

        # 파트 경계: ObjectParts 가 있으면 그 크기·체크섬, 없으면 HeadObject PartNumber 크기
        sizes: list[int] = []
        part_checksums: list = []
        if attributes["Parts"]:
            for part in attributes["Parts"]:
                fields = part.split(":", 2)
                sizes.append(int(fields[1]))
                part_checksums.append(None if fields[2] == "" else fields[2][fields[2].index("=") + 1 :])
        else:
            for part_head in self._part_heads(layout_client, source_bucket_name, source_key, version_id):
                sizes.append(int(part_head.split(":")[1]))
                part_checksums.append(None)

        # 원본 HeadObject 헤더(메타데이터·체크섬 헤더 포함)를 옮기고 체크섬 알고리즘·타입을 지정해 시작
        head = backend_client.head_object(Bucket=source_bucket_name, Key=source_key, VersionId=version_id)
        create_params = {"Bucket": target_bucket_name, "Key": target_key, "Metadata": head.get("Metadata") or {}}
        if algorithm is not None:
            create_params["ChecksumAlgorithm"] = algorithm
            if checksum_type is not None:
                create_params["ChecksumType"] = checksum_type
        upload_id = self.backend_call_with_headers(
            backend_client,
            "CreateMultipartUpload",
            self.backend_copy_headers(head),
            lambda: backend_client.create_multipart_upload(**create_params),
        )["UploadId"]

        completed_parts = []
        offset = 0
        for index, size in enumerate(sizes):
            part_number = index + 1
            byte_range = f"bytes={offset}-{offset + size - 1}"
            offset += size
            part = self.get_body(
                backend_client.get_object(
                    Bucket=source_bucket_name, Key=source_key, VersionId=version_id, Range=byte_range
                )
            )
            # 파트 체크섬: ObjectParts 값, 없으면(FULL_OBJECT) 파트 내용으로 계산
            if algorithm is None:
                part_checksum = None
            elif part_checksums[index] is not None:
                part_checksum = part_checksums[index]
            else:
                part_checksum = checksum.calculate_checksum(algorithm, part)
            part_params = {
                "Bucket": target_bucket_name,
                "Key": target_key,
                "UploadId": upload_id,
                "PartNumber": part_number,
                "Body": part.encode("utf-8"),
            }
            if part_checksum is not None:
                checksum.set_checksum(part_params, algorithm, part_checksum)
            part_response = backend_client.upload_part(**part_params)
            completed = {"PartNumber": part_number, "ETag": part_response["ETag"]}
            if part_checksum is not None:
                checksum.set_checksum(completed, algorithm, part_checksum)
            completed_parts.append(completed)

        complete_params = {
            "Bucket": target_bucket_name,
            "Key": target_key,
            "UploadId": upload_id,
            "MultipartUpload": {"Parts": completed_parts},
        }
        if checksum_type is not None:
            complete_params["ChecksumType"] = checksum_type
        self.backend_call_with_headers(
            backend_client,
            "CompleteMultipartUpload",
            {bh.IFS_VERSION_ID: version_id, bh.KSAN_VERSION_ID: version_id},
            lambda: backend_client.complete_multipart_upload(**complete_params),
        )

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
