"""Policy tests ported from Java testV2/Policy.java."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from datetime import datetime, timedelta, timezone

import pytest
from botocore.exceptions import ClientError

from s3tests.auth import aws4_signer_base as aws4
from s3tests.auth.aws4_signer_auth_header import AWS4SignerForAuthorizationHeader
from s3tests.data import main_data as md
from s3tests.data.form_file import FormFile
from s3tests.test_base import S3TestBase
from s3tests.utils import net_utils, utils

# 허용을 기대한 요청이 403 AccessDenied 이면 다시 보내는 횟수와 간격(AWS 는 넣은 정책이 늦게 반영될 수 있다)
ACCESS_RETRY_COUNT = 5
ACCESS_RETRY_DELAY_SECONDS = 2


class TestPolicy(S3TestBase):
    @pytest.mark.tag("Check")
    def test_bucket_policy(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 1)
        key = "test_bucket_policy_key"
        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))

        resource1 = f"arn:aws:s3:::{bucket_name}"
        resource2 = f"arn:aws:s3:::{bucket_name}/*"
        policy_document = {
            md.POLICY_VERSION: md.POLICY_VERSION_DATE,
            md.POLICY_STATEMENT: [
                {
                    md.POLICY_EFFECT: md.POLICY_EFFECT_ALLOW,
                    md.POLICY_PRINCIPAL: "*",
                    md.POLICY_ACTION: "s3:ListBucket",
                    md.POLICY_RESOURCE: [resource1, resource2],
                }
            ],
        }
        policy_str = json.dumps(policy_document, separators=(",", ":"))
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_str)

        alt_client = self.get_alt_client()
        response = alt_client.list_objects(Bucket=bucket_name)
        assert len(response.get("Contents", [])) == 1

        get_response = client.get_bucket_policy(Bucket=bucket_name)
        assert json.loads(get_response["Policy"]) == policy_document

    @pytest.mark.tag("Check")
    def test_bucket_v2_policy(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 2)
        key = "test_bucket_v2_policy_key"
        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))

        resource1 = f"arn:aws:s3:::{bucket_name}"
        resource2 = f"arn:aws:s3:::{bucket_name}/*"
        policy_document = {
            md.POLICY_VERSION: md.POLICY_VERSION_DATE,
            md.POLICY_STATEMENT: [
                {
                    md.POLICY_EFFECT: md.POLICY_EFFECT_ALLOW,
                    md.POLICY_PRINCIPAL: "*",
                    md.POLICY_ACTION: "s3:ListBucket",
                    md.POLICY_RESOURCE: [resource1, resource2],
                }
            ],
        }
        policy_str = json.dumps(policy_document, separators=(",", ":"))
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_str)

        alt_client = self.get_alt_client()
        response = alt_client.list_objects_v2(Bucket=bucket_name)
        assert len(response.get("Contents", [])) == 1

        get_response = client.get_bucket_policy(Bucket=bucket_name)
        assert json.loads(get_response["Policy"]) == policy_document

    @pytest.mark.tag("Priority")
    def test_bucket_policy_acl(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 3)
        key = "test_bucket_policy_acl_key"
        # 오브젝트 ACL 로 인증 사용자에게 읽기를 준다
        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"), ACL="authenticated-read")
        assert self.get_body(self.get_alt_client().get_object(Bucket=bucket_name, Key=key)) == key

        statement = {
            md.POLICY_EFFECT: md.POLICY_EFFECT_DENY,
            md.POLICY_PRINCIPAL: {"AWS": "*"},
            md.POLICY_ACTION: "s3:GetObject",
            md.POLICY_RESOURCE: f"arn:aws:s3:::{bucket_name}/*",
        }
        client.put_bucket_policy(Bucket=bucket_name, Policy=self._policy_document(statement))

        # ACL 이 허용해도 정책의 Deny 가 이긴다
        alt_client = self.get_alt_client()
        self._assert_denied(lambda: alt_client.get_object(Bucket=bucket_name, Key=key))
        # 정책을 지우면 ACL 대로 다시 읽을 수 있다
        client.delete_bucket_policy(Bucket=bucket_name)
        assert self.get_body(self.get_alt_client().get_object(Bucket=bucket_name, Key=key)) == key

    @pytest.mark.tag("Priority")
    def test_bucket_v2_policy_acl(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 4)
        key = "test_bucket_v2_policy_acl_key"
        client.put_object(Bucket=bucket_name, Key=key, Body=key.encode("utf-8"))

        resource1 = f"arn:aws:s3:::{bucket_name}"
        resource2 = f"arn:aws:s3:::{bucket_name}/*"
        policy_document = {
            md.POLICY_VERSION: md.POLICY_VERSION_DATE,
            md.POLICY_STATEMENT: [
                {
                    md.POLICY_EFFECT: md.POLICY_EFFECT_DENY,
                    md.POLICY_PRINCIPAL: {"AWS": "*"},
                    md.POLICY_ACTION: "s3:ListBucket",
                    md.POLICY_RESOURCE: [resource1, resource2],
                }
            ],
        }
        policy_str = json.dumps(policy_document, separators=(",", ":"))

        client.put_bucket_acl(Bucket=bucket_name, ACL="authenticated-read")
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_str)

        alt_client = self.get_alt_client()
        self.assert_client_error(
            lambda: alt_client.list_objects_v2(Bucket=bucket_name),
            403,
            md.ACCESS_DENIED,
        )

        client.delete_bucket_policy(Bucket=bucket_name)
        client.put_bucket_acl(Bucket=bucket_name, ACL="public-read")

    @pytest.mark.tag("Tagging")
    def test_get_tags_acl_public(self):
        key = "test_get_tags_acl_public_key"
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 5)
        self.create_key_with_random_content(client, key, 0, bucket_name)

        resource = utils.make_arn_resource(f"{bucket_name}/{key}")
        policy_document = self.make_json_policy("s3:GetObjectTagging", resource)
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_document)

        input_tag_set = self.make_simple_tag_set(10)
        client.put_object_tagging(
            Bucket=bucket_name,
            Key=key,
            Tagging={"TagSet": input_tag_set},
        )

        alt_client = self.get_alt_client()
        get_response = alt_client.get_object_tagging(Bucket=bucket_name, Key=key)
        self.tag_compare(input_tag_set, get_response["TagSet"])

    @pytest.mark.tag("Tagging")
    def test_put_tags_acl_public(self):
        key = "test_put_tags_acl_public_key"
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 6)
        self.create_key_with_random_content(client, key, 0, bucket_name)

        resource = utils.make_arn_resource(f"{bucket_name}/{key}")
        policy_document = self.make_json_policy("s3:PutObjectTagging", resource)
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_document)

        input_tag_set = self.make_simple_tag_set(10)
        alt_client = self.get_alt_client()
        alt_client.put_object_tagging(
            Bucket=bucket_name,
            Key=key,
            Tagging={"TagSet": input_tag_set},
        )

        get_response = client.get_object_tagging(Bucket=bucket_name, Key=key)
        self.tag_compare(input_tag_set, get_response["TagSet"])

    @pytest.mark.tag("Tagging")
    def test_delete_tags_obj_public(self):
        key = "test_delete_tags_obj_public_key"
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 7)
        self.create_key_with_random_content(client, key, 0, bucket_name)

        resource = utils.make_arn_resource(f"{bucket_name}/{key}")
        policy_document = self.make_json_policy("s3:DeleteObjectTagging", resource)
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_document)

        input_tag_set = self.make_simple_tag_set(10)
        client.put_object_tagging(
            Bucket=bucket_name,
            Key=key,
            Tagging={"TagSet": input_tag_set},
        )

        alt_client = self.get_alt_client()
        alt_client.delete_object_tagging(Bucket=bucket_name, Key=key)

        get_response = client.get_object_tagging(Bucket=bucket_name, Key=key)
        assert len(get_response["TagSet"]) == 0

    @pytest.mark.tag("TagOptions")
    def test_bucket_policy_get_obj_existing_tag(self):
        public_tag = "publicTag"
        private_tag = "privateTag"
        invalid_tag = "invalidTag"
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 8)
        self.create_objects(client, bucket_name, [public_tag, private_tag, invalid_tag])

        tag_conditional = {"StringEquals": {"s3:ExistingObjectTag/security": "public"}}
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        policy_document = self.make_json_policy("s3:GetObject", resource, None, tag_conditional)
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_document)

        client.put_object_tagging(
            Bucket=bucket_name,
            Key=public_tag,
            Tagging={
                "TagSet": [
                    {"Key": "security", "Value": "public"},
                    {"Key": "foo", "Value": "bar"},
                ]
            },
        )
        client.put_object_tagging(
            Bucket=bucket_name,
            Key=private_tag,
            Tagging={"TagSet": [{"Key": "security", "Value": "private"}]},
        )
        client.put_object_tagging(
            Bucket=bucket_name,
            Key=invalid_tag,
            Tagging={"TagSet": [{"Key": "security1", "Value": "public"}]},
        )

        alt_client = self.get_alt_client()
        alt_client.get_object(Bucket=bucket_name, Key=public_tag)

        self.assert_client_error(
            lambda: alt_client.get_object(Bucket=bucket_name, Key=private_tag),
            403,
            md.ACCESS_DENIED,
        )
        self.assert_client_error(
            lambda: alt_client.get_object(Bucket=bucket_name, Key=invalid_tag),
            403,
            md.ACCESS_DENIED,
        )

    @pytest.mark.tag("TagOptions")
    def test_bucket_policy_get_obj_tagging_existing_tag(self):
        public_tag = "publicTag"
        private_tag = "privateTag"
        invalid_tag = "invalidTag"
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 9)
        self.create_objects(client, bucket_name, [public_tag, private_tag, invalid_tag])

        tag_conditional = {"StringEquals": {"s3:ExistingObjectTag/security": "public"}}
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        policy_document = self.make_json_policy("s3:GetObjectTagging", resource, None, tag_conditional)
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_document)

        client.put_object_tagging(
            Bucket=bucket_name,
            Key=public_tag,
            Tagging={
                "TagSet": [
                    {"Key": "security", "Value": "public"},
                    {"Key": "foo", "Value": "bar"},
                ]
            },
        )
        client.put_object_tagging(
            Bucket=bucket_name,
            Key=private_tag,
            Tagging={"TagSet": [{"Key": "security", "Value": "private"}]},
        )
        client.put_object_tagging(
            Bucket=bucket_name,
            Key=invalid_tag,
            Tagging={"TagSet": [{"Key": "security1", "Value": "public"}]},
        )

        alt_client = self.get_alt_client()
        alt_client.get_object_tagging(Bucket=bucket_name, Key=public_tag)

        self.assert_client_error(
            lambda: alt_client.get_object(Bucket=bucket_name, Key=public_tag),
            403,
            md.ACCESS_DENIED,
        )
        self.assert_client_error(
            lambda: alt_client.get_object_tagging(Bucket=bucket_name, Key=private_tag),
            403,
            md.ACCESS_DENIED,
        )
        self.assert_client_error(
            lambda: alt_client.get_object_tagging(Bucket=bucket_name, Key=invalid_tag),
            403,
            md.ACCESS_DENIED,
        )

    @pytest.mark.tag("TagOptions")
    def test_bucket_policy_put_obj_tagging_existing_tag(self):
        public_tag = "publicTag"
        private_tag = "privateTag"
        invalid_tag = "invalidTag"
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 10)
        self.create_objects(client, bucket_name, [public_tag, private_tag, invalid_tag])

        tag_conditional = {"StringEquals": {"s3:ExistingObjectTag/security": "public"}}
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        policy_document = self.make_json_policy("s3:PutObjectTagging", resource, None, tag_conditional)
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_document)

        client.put_object_tagging(
            Bucket=bucket_name,
            Key=public_tag,
            Tagging={
                "TagSet": [
                    {"Key": "security", "Value": "public"},
                    {"Key": "foo", "Value": "bar"},
                ]
            },
        )
        client.put_object_tagging(
            Bucket=bucket_name,
            Key=private_tag,
            Tagging={"TagSet": [{"Key": "security", "Value": "private"}]},
        )
        client.put_object_tagging(
            Bucket=bucket_name,
            Key=invalid_tag,
            Tagging={"TagSet": [{"Key": "security1", "Value": "public"}]},
        )

        test_tag_set = [
            {"Key": "security", "Value": "public"},
            {"Key": "foo", "Value": "bar"},
        ]
        alt_client = self.get_alt_client()
        alt_client.put_object_tagging(
            Bucket=bucket_name,
            Key=public_tag,
            Tagging={"TagSet": test_tag_set},
        )

        self.assert_client_error(
            lambda: alt_client.put_object_tagging(
                Bucket=bucket_name,
                Key=private_tag,
                Tagging={"TagSet": test_tag_set},
            ),
            403,
            md.ACCESS_DENIED,
        )

        alt_client.put_object_tagging(
            Bucket=bucket_name,
            Key=public_tag,
            Tagging={"TagSet": [{"Key": "security", "Value": "private"}]},
        )
        self.assert_client_error(
            lambda: alt_client.put_object_tagging(
                Bucket=bucket_name,
                Key=invalid_tag,
                Tagging={"TagSet": test_tag_set},
            ),
            403,
            md.ACCESS_DENIED,
        )

    @pytest.mark.tag("PathOptions")
    def test_bucket_policy_put_obj_copy_source(self):
        public_foo = "public/foo"
        public_bar = "public/bar"
        private_foo = "private/foo"
        client = self.get_client()
        alt_client = self.get_alt_client()
        source_bucket_name = self.create_bucket_canned_acl(client, 11)
        target_bucket_name = self.create_bucket_canned_acl(client, 11)
        self.create_objects(client, source_bucket_name, [public_foo, public_bar, private_foo])

        source_resource = utils.make_arn_resource(f"{source_bucket_name}/*")
        policy_document = self.make_json_policy("s3:GetObject", source_resource)
        client.put_bucket_policy(Bucket=source_bucket_name, Policy=policy_document)

        tag_conditional = {"StringLike": {"s3:x-amz-copy-source": f"{source_bucket_name}/public/*"}}
        resource = utils.make_arn_resource(f"{target_bucket_name}/*")
        policy_document2 = self.make_json_policy("s3:PutObject", resource, None, tag_conditional)
        client.put_bucket_policy(Bucket=target_bucket_name, Policy=policy_document2)

        new_foo = "newFoo"
        alt_client.copy_object(
            CopySource={"Bucket": source_bucket_name, "Key": public_foo},
            Bucket=target_bucket_name,
            Key=new_foo,
        )
        response = alt_client.get_object(Bucket=target_bucket_name, Key=new_foo)
        assert self.get_body(response) == public_foo

        new_foo2 = "newFoo2"
        alt_client.copy_object(
            CopySource={"Bucket": source_bucket_name, "Key": public_bar},
            Bucket=target_bucket_name,
            Key=new_foo2,
        )
        response = alt_client.get_object(Bucket=target_bucket_name, Key=new_foo2)
        assert self.get_body(response) == public_bar

        self._assert_denied(
            lambda: alt_client.copy_object(
                CopySource={"Bucket": source_bucket_name, "Key": private_foo},
                Bucket=target_bucket_name,
                Key=new_foo2,
            )
        )

    @pytest.mark.tag("MetadataOptions")
    def test_bucket_policy_put_obj_copy_source_meta(self):
        public_foo = "public/foo"
        public_bar = "public/bar"
        client = self.get_client()
        source_bucket_name = self.create_bucket_canned_acl(client, 12)
        self.create_objects(client, source_bucket_name, [public_foo, public_bar])

        source_resource = utils.make_arn_resource(f"{source_bucket_name}/*")
        policy_document = self.make_json_policy("s3:GetObject", source_resource)
        client.put_bucket_policy(Bucket=source_bucket_name, Policy=policy_document)

        target_bucket_name = self.create_bucket_canned_acl(client, 12)
        s3_conditional = {"StringEquals": {"s3:x-amz-metadata-directive": "COPY"}}
        resource = utils.make_arn_resource(f"{target_bucket_name}/*")
        policy_document2 = self.make_json_policy("s3:PutObject", resource, None, s3_conditional)
        client.put_bucket_policy(Bucket=target_bucket_name, Policy=policy_document2)

        alt_client = self.get_alt_client()
        new_foo = "newFoo"
        alt_client.copy_object(
            CopySource={"Bucket": source_bucket_name, "Key": public_foo},
            Bucket=target_bucket_name,
            Key=new_foo,
            MetadataDirective="COPY",
        )
        response = alt_client.get_object(Bucket=target_bucket_name, Key=new_foo)
        assert self.get_body(response) == public_foo

        new_foo2 = "newFoo2"
        # 지시자를 보내지 않으면 조건 키가 없어 맞지 않는다
        self._assert_denied(
            lambda: alt_client.copy_object(
                CopySource={"Bucket": source_bucket_name, "Key": public_bar},
                Bucket=target_bucket_name,
                Key=new_foo2,
            )
        )
        self._assert_denied(
            lambda: alt_client.copy_object(
                CopySource={"Bucket": source_bucket_name, "Key": public_bar},
                Bucket=target_bucket_name,
                Key=new_foo2,
                MetadataDirective="REPLACE",
            )
        )

    @pytest.mark.tag("ACLOptions")
    def test_bucket_policy_put_obj_acl(self):
        client = self.get_client()
        alt_client = self.get_alt_client()
        bucket_name = self.create_bucket_canned_acl(client, 13)

        tag_conditional = {"StringLike": {"s3:x-amz-acl": "public*"}}
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        s1 = self.make_json_statement("s3:PutObject", resource)
        s2 = self.make_json_statement(
            "s3:PutObject",
            resource,
            md.POLICY_EFFECT_DENY,
            None,
            tag_conditional,
        )
        policy_document = self.make_json_policy_statements(s1, s2)
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_document)

        key1 = "test_bucket_policy_put_obj_acl_private"
        alt_client.put_object(Bucket=bucket_name, Key=key1, Body=key1.encode("utf-8"))

        key2 = "test_bucket_policy_put_obj_acl_public"
        self.assert_client_error(
            lambda: alt_client.put_object(
                Bucket=bucket_name,
                Key=key2,
                Body=key2.encode("utf-8"),
                ACL="public-read",
            ),
            403,
            md.ACCESS_DENIED,
        )

    @pytest.mark.tag("GrantOptions")
    def test_bucket_policy_put_obj_grant(self):
        client = self.get_client()
        bucket_name1 = self.create_bucket_canned_acl(client, 14)
        bucket_name2 = self.create_bucket_canned_acl(client, 14)

        main_user_id = self.config.main_user.id
        alt_user_id = self.config.alt_user.id
        owner_id = f"id={main_user_id}"

        s3_conditional = {"StringEquals": {"s3:x-amz-grant-full-control": owner_id}}
        resource = utils.make_arn_resource(f"{bucket_name1}/*")
        policy_document = self.make_json_policy("s3:PutObject", resource, None, s3_conditional)

        resource2 = utils.make_arn_resource(f"{bucket_name2}/*")
        policy_document2 = self.make_json_policy("s3:PutObject", resource2)
        client.put_bucket_policy(Bucket=bucket_name1, Policy=policy_document)
        client.put_bucket_policy(Bucket=bucket_name2, Policy=policy_document2)

        alt_client = self.get_alt_client()
        key1 = "test_bucket_policy_put_obj_grant_private"
        alt_client.put_object(
            Bucket=bucket_name1,
            Key=key1,
            Body=key1.encode("utf-8"),
            GrantFullControl=owner_id,
        )

        key2 = "test_bucket_policy_put_obj_grant_public"
        alt_client.put_object(Bucket=bucket_name2, Key=key2, Body=key2.encode("utf-8"))

        acl1_response = client.get_object_acl(Bucket=bucket_name1, Key=key1)
        # 권한을 주지 않고 올린 오브젝트는 올린 사용자의 것이라 버킷 소유자도 ACL 을 읽을 수 없다
        self._assert_denied(lambda: client.get_object_acl(Bucket=bucket_name2, Key=key2))

        acl2_response = alt_client.get_object_acl(Bucket=bucket_name2, Key=key2)
        assert acl1_response["Grants"][0]["Grantee"]["ID"] == main_user_id
        assert acl2_response["Grants"][0]["Grantee"]["ID"] == alt_user_id

    @pytest.mark.tag("TagOptions")
    def test_bucket_policy_get_obj_acl_existing_tag(self):
        public_tag = "publicTag"
        private_tag = "privateTag"
        invalid_tag = "invalidTag"
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 15)
        self.create_objects(client, bucket_name, [public_tag, private_tag, invalid_tag])

        tag_conditional = {"StringEquals": {"s3:ExistingObjectTag/security": "public"}}
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        policy_document = self.make_json_policy("s3:GetObjectAcl", resource, None, tag_conditional)
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_document)

        client.put_object_tagging(
            Bucket=bucket_name,
            Key=public_tag,
            Tagging={
                "TagSet": [
                    {"Key": "security", "Value": "public"},
                    {"Key": "foo", "Value": "bar"},
                ]
            },
        )
        client.put_object_tagging(
            Bucket=bucket_name,
            Key=private_tag,
            Tagging={"TagSet": [{"Key": "security", "Value": "private"}]},
        )
        client.put_object_tagging(
            Bucket=bucket_name,
            Key=invalid_tag,
            Tagging={"TagSet": [{"Key": "security1", "Value": "public"}]},
        )

        alt_client = self.get_alt_client()
        alt_client.get_object_acl(Bucket=bucket_name, Key=public_tag)

        self._assert_denied(lambda: alt_client.get_object(Bucket=bucket_name, Key=public_tag))
        # 태그 값이 다르거나 태그 키가 없으면 ACL 도 읽을 수 없다
        self._assert_denied(lambda: alt_client.get_object_acl(Bucket=bucket_name, Key=private_tag))
        self._assert_denied(lambda: alt_client.get_object_acl(Bucket=bucket_name, Key=invalid_tag))

    @pytest.mark.tag("Status")
    def test_bucket_policy_status_with_all_user(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 16)

        self.assert_client_error(
            lambda: client.get_bucket_policy_status(Bucket=bucket_name), 404, md.NO_SUCH_BUCKET_POLICY
        )

        resource1 = f"{md.POLICY_RESOURCE_PREFIX}{bucket_name}"
        resource2 = f"{md.POLICY_RESOURCE_PREFIX}{bucket_name}/*"
        policy_document = {
            md.POLICY_VERSION: md.POLICY_VERSION_DATE,
            md.POLICY_STATEMENT: [
                {
                    md.POLICY_EFFECT: md.POLICY_EFFECT_ALLOW,
                    md.POLICY_PRINCIPAL: {"AWS": "*"},
                    md.POLICY_ACTION: "s3:ListBucket",
                    md.POLICY_RESOURCE: [resource1, resource2],
                }
            ],
        }
        policy_str = json.dumps(policy_document, separators=(",", ":"))
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_str)

        response = client.get_bucket_policy_status(Bucket=bucket_name)
        assert response["PolicyStatus"]["IsPublic"] is True

    @pytest.mark.tag("Status")
    def test_bucket_policy_status_with_specific_user_access(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 17)

        self.assert_client_error(
            lambda: client.get_bucket_policy_status(Bucket=bucket_name), 404, md.NO_SUCH_BUCKET_POLICY
        )

        resource1 = f"{md.POLICY_RESOURCE_PREFIX}{bucket_name}"
        resource2 = f"{md.POLICY_RESOURCE_PREFIX}{bucket_name}/*"
        policy_document = {
            md.POLICY_VERSION: md.POLICY_VERSION_DATE,
            md.POLICY_STATEMENT: [
                {
                    md.POLICY_EFFECT: md.POLICY_EFFECT_ALLOW,
                    md.POLICY_PRINCIPAL: {"CanonicalUser": self.config.main_user.id},
                    md.POLICY_ACTION: "s3:ListBucket",
                    md.POLICY_RESOURCE: [resource1, resource2],
                }
            ],
        }
        policy_str = json.dumps(policy_document, separators=(",", ":"))
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_str)

        response = client.get_bucket_policy_status(Bucket=bucket_name)
        assert response["PolicyStatus"]["IsPublic"] is False

    @pytest.mark.tag("Status")
    def test_bucket_policy_status_with_wide_ip_range(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 18)

        policy_document = {
            md.POLICY_VERSION: md.POLICY_VERSION_DATE,
            md.POLICY_STATEMENT: [
                {
                    md.POLICY_EFFECT: md.POLICY_EFFECT_ALLOW,
                    md.POLICY_PRINCIPAL: {"AWS": "*"},
                    md.POLICY_ACTION: "s3:GetObject",
                    md.POLICY_RESOURCE: utils.make_arn_resource(f"{bucket_name}/*"),
                    md.POLICY_CONDITION: {"IpAddress": {"aws:SourceIp": "0.0.0.0/1"}},
                }
            ],
        }
        policy_str = json.dumps(policy_document, separators=(",", ":"))
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_str)

        response = client.get_bucket_policy_status(Bucket=bucket_name)
        assert response["PolicyStatus"]["IsPublic"] is True

    @pytest.mark.tag("Status")
    def test_bucket_policy_status_with_ip_range(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 19)

        policy_document = {
            md.POLICY_VERSION: md.POLICY_VERSION_DATE,
            md.POLICY_STATEMENT: [
                {
                    md.POLICY_EFFECT: md.POLICY_EFFECT_ALLOW,
                    md.POLICY_PRINCIPAL: {"AWS": "*"},
                    md.POLICY_ACTION: "s3:GetObject",
                    md.POLICY_RESOURCE: [utils.make_arn_resource(f"{bucket_name}/*")],
                    md.POLICY_CONDITION: {"IpAddress": {"aws:SourceIp": "192.168.1.0/24"}},
                }
            ],
        }
        policy_str = json.dumps(policy_document, separators=(",", ":"))
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_str)

        response = client.get_bucket_policy_status(Bucket=bucket_name)
        assert response["PolicyStatus"]["IsPublic"] is False

    @pytest.mark.tag("Status")
    def test_bucket_policy_status_with_time_condition(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 20)
        resource = utils.make_arn_resource(f"{bucket_name}/*")

        now = datetime.now(timezone.utc)
        start_time = (now + timedelta(minutes=10)).isoformat()
        end_time = (now + timedelta(minutes=10, seconds=1)).isoformat()

        policy_document = {
            md.POLICY_VERSION: md.POLICY_VERSION_DATE,
            md.POLICY_STATEMENT: [
                {
                    md.POLICY_EFFECT: md.POLICY_EFFECT_ALLOW,
                    md.POLICY_PRINCIPAL: {"AWS": "*"},
                    md.POLICY_ACTION: "s3:GetObject",
                    md.POLICY_RESOURCE: resource,
                    md.POLICY_CONDITION: {
                        "DateGreaterThan": {"aws:CurrentTime": start_time},
                        "DateLessThan": {"aws:CurrentTime": end_time},
                    },
                }
            ],
        }
        policy_str = json.dumps(policy_document, separators=(",", ":"))
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_str)

        response = client.get_bucket_policy_status(Bucket=bucket_name)
        assert response["PolicyStatus"]["IsPublic"] is True

    @pytest.mark.tag("Status")
    def test_bucket_policy_status_with_tag_condition(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 21)
        resource = utils.make_arn_resource(f"{bucket_name}/*")

        policy_document = {
            md.POLICY_VERSION: md.POLICY_VERSION_DATE,
            md.POLICY_STATEMENT: [
                {
                    md.POLICY_EFFECT: md.POLICY_EFFECT_ALLOW,
                    md.POLICY_PRINCIPAL: {"AWS": "*"},
                    md.POLICY_ACTION: "s3:GetObject",
                    md.POLICY_RESOURCE: resource,
                    md.POLICY_CONDITION: {"StringEquals": {"s3:ExistingObjectTag/access": "restricted"}},
                }
            ],
        }
        policy_str = json.dumps(policy_document, separators=(",", ":"))
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy_str)

        response = client.get_bucket_policy_status(Bucket=bucket_name)
        assert response["PolicyStatus"]["IsPublic"] is True

    @staticmethod
    def _deny_statement(bucket_name: str, **overrides) -> dict:
        """모든 주체의 GetObject 를 거부하는 문장에 주어진 항목을 덮어쓴다."""
        statement = {
            "Effect": "Deny",
            "Principal": "*",
            "Action": "s3:GetObject",
            "Resource": f"arn:aws:s3:::{bucket_name}/*",
        }
        statement.update(overrides)
        return statement

    @staticmethod
    def _policy_document(*statements, version: str = "2012-10-17") -> str:
        return json.dumps({"Version": version, "Statement": list(statements)})

    def _assert_malformed_policy(self, client, bucket_name: str, policy: str) -> None:
        self.assert_client_error(
            lambda: client.put_bucket_policy(Bucket=bucket_name, Policy=policy), 400, md.MALFORMED_POLICY
        )

    @pytest.mark.tag("Get")
    def test_bucket_policy_get_not_exist(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 22)
        self.assert_client_error(lambda: client.get_bucket_policy(Bucket=bucket_name), 404, md.NO_SUCH_BUCKET_POLICY)
        self.assert_client_error(
            lambda: client.get_bucket_policy_status(Bucket=bucket_name), 404, md.NO_SUCH_BUCKET_POLICY
        )

    @pytest.mark.tag("Delete")
    def test_bucket_policy_delete_not_exist(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 23)
        # 정책이 없어도 삭제는 성공한다
        response = client.delete_bucket_policy(Bucket=bucket_name)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 204

    @pytest.mark.tag("Check")
    def test_bucket_policy_put_get_delete(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 24)
        policy = self._policy_document(self._deny_statement(bucket_name, Sid="deny-get"))
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy)

        assert json.loads(client.get_bucket_policy(Bucket=bucket_name)["Policy"]) == json.loads(policy)
        assert client.get_bucket_policy_status(Bucket=bucket_name)["PolicyStatus"]["IsPublic"] is False

        client.delete_bucket_policy(Bucket=bucket_name)
        self.assert_client_error(lambda: client.get_bucket_policy(Bucket=bucket_name), 404, md.NO_SUCH_BUCKET_POLICY)

    @pytest.mark.tag("ERROR")
    def test_bucket_policy_bucket_not_exist(self):
        client = self.get_client()
        bucket_name = self.get_new_bucket_name_only(25)
        policy = self._policy_document(self._deny_statement(bucket_name))
        self.assert_client_error(lambda: client.get_bucket_policy(Bucket=bucket_name), 404, md.NO_SUCH_BUCKET)
        self.assert_client_error(
            lambda: client.put_bucket_policy(Bucket=bucket_name, Policy=policy), 404, md.NO_SUCH_BUCKET
        )
        self.assert_client_error(lambda: client.delete_bucket_policy(Bucket=bucket_name), 404, md.NO_SUCH_BUCKET)

    @pytest.mark.tag("Access")
    def test_bucket_policy_access_denied(self):
        client = self.get_client()
        alt_client = self.get_alt_client()
        bucket_name = self.create_bucket(client, 26)
        policy = self._policy_document(self._deny_statement(bucket_name))
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy)

        self.assert_client_error(lambda: alt_client.get_bucket_policy(Bucket=bucket_name), 403, md.ACCESS_DENIED)
        self.assert_client_error(
            lambda: alt_client.put_bucket_policy(Bucket=bucket_name, Policy=policy), 403, md.ACCESS_DENIED
        )
        self.assert_client_error(lambda: alt_client.delete_bucket_policy(Bucket=bucket_name), 403, md.ACCESS_DENIED)
        # 정책은 그대로 남아 있다
        assert json.loads(client.get_bucket_policy(Bucket=bucket_name)["Policy"]) == json.loads(policy)

    @pytest.mark.tag("ERROR")
    def test_bucket_policy_invalid_json(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 27)
        self._assert_malformed_policy(client, bucket_name, "not json")
        # Statement 가 비어 있다
        self._assert_malformed_policy(client, bucket_name, self._policy_document())
        self._assert_malformed_policy(
            client, bucket_name, self._policy_document(self._deny_statement(bucket_name), version="2020-01-01")
        )

    @pytest.mark.tag("ERROR")
    def test_bucket_policy_invalid_element(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 28)
        invalid_overrides = [
            {"Effect": "Maybe"},
            {"Action": "s3:Invalid"},
            {"Principal": {"AWS": "arn:aws:iam::000000000000:user/not-exist"}},
            {"Condition": {"StringEquals": {"s3:invalid": "value"}}},  # 없는 조건 키
            {"Condition": {"InvalidEquals": {"aws:SourceIp": "1.1.1.1"}}},  # 없는 조건 연산자
        ]
        for overrides in invalid_overrides:
            self._assert_malformed_policy(
                client, bucket_name, self._policy_document(self._deny_statement(bucket_name, **overrides))
            )
        self.assert_client_error(lambda: client.get_bucket_policy(Bucket=bucket_name), 404, md.NO_SUCH_BUCKET_POLICY)

    @pytest.mark.tag("ERROR")
    def test_bucket_policy_invalid_resource(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 29)
        # 다른 버킷의 리소스
        self._assert_malformed_policy(
            client,
            bucket_name,
            self._policy_document(self._deny_statement(bucket_name, Resource="arn:aws:s3:::other-bucket-name/*")),
        )
        # 버킷 대상 액션에 오브젝트 리소스
        self._assert_malformed_policy(
            client, bucket_name, self._policy_document(self._deny_statement(bucket_name, Action="s3:ListBucket"))
        )
        # Resource, Principal 누락
        for missing in ("Resource", "Principal"):
            statement = self._deny_statement(bucket_name)
            del statement[missing]
            self._assert_malformed_policy(client, bucket_name, self._policy_document(statement))

    @pytest.mark.tag("Max")
    def test_bucket_policy_too_large(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 30)
        # 정책 문서는 20KB 까지
        statements = [
            self._deny_statement(
                bucket_name, Sid=f"statement{i}", Condition={"StringEquals": {"aws:Referer": "x" * 180}}
            )
            for i in range(70)
        ]
        policy = self._policy_document(*statements)
        assert len(policy) > 20480
        self._assert_malformed_policy(client, bucket_name, policy)

    # region 정책 효과 (AWS 실측 기준)
    # 정책을 바꾼 뒤에는 새 클라이언트로 확인한다(같은 연결은 바뀌기 전 권한으로 답할 수 있다).
    # Deny 는 정리에 필요 없는 액션(GetObject, PutObject 등)으로만 건다.

    def _alt_principal(self) -> dict:
        return {"CanonicalUser": self.config.alt_user.id}

    def _statement(self, effect: str, action, resource, principal=None, condition=None, **overrides) -> dict:
        """문장을 만든다. overrides 값이 None 이면 그 항목을 뺀다(NotAction 등으로 바꿀 때)."""
        statement = {
            "Effect": effect,
            "Principal": principal or self._alt_principal(),
            "Action": action,
            "Resource": resource,
        }
        if condition:
            statement["Condition"] = condition
        for name, value in overrides.items():
            if value is None:
                statement.pop(name, None)
            else:
                statement[name] = value
        return statement

    def _put_policy(self, client, bucket_name: str, *statements) -> None:
        client.put_bucket_policy(Bucket=bucket_name, Policy=self._policy_document(*statements))

    def _assert_denied(self, func) -> None:
        self.assert_client_error(func, 403, md.ACCESS_DENIED)

    @pytest.mark.tag("Effect")
    def test_bucket_policy_allow_user(self):
        key = "test_bucket_policy_allow_user"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 31)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self._put_policy(client, bucket_name, self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*")))
        assert client.get_bucket_policy_status(Bucket=bucket_name)["PolicyStatus"]["IsPublic"] is False

        alt_client = self.get_alt_client()
        assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key=key)) == "content"
        assert alt_client.head_object(Bucket=bucket_name, Key=key)["ContentLength"] == 7
        # 허용한 액션 말고는 그대로 거부된다
        self._assert_denied(lambda: alt_client.put_object(Bucket=bucket_name, Key="new", Body=b"x"))
        self._assert_denied(lambda: alt_client.list_objects_v2(Bucket=bucket_name))
        self._assert_denied(lambda: alt_client.get_object_acl(Bucket=bucket_name, Key=key))
        self._assert_denied(lambda: alt_client.get_object_tagging(Bucket=bucket_name, Key=key))
        self._assert_denied(lambda: alt_client.delete_object(Bucket=bucket_name, Key=key))
        # 목록 권한이 없으면 없는 키도 403 이다
        self._assert_denied(lambda: alt_client.get_object(Bucket=bucket_name, Key="not-exist"))
        # 정책에 없는 주체
        self._assert_denied(lambda: self.get_public_client().get_object(Bucket=bucket_name, Key=key))

    @pytest.mark.tag("Effect")
    def test_bucket_policy_deny_overrides_allow(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 32)
        self.create_objects(client, bucket_name, ["public/a", "private/a"])
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*")),
            self._statement("Deny", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/private/*")),
        )
        alt_client = self.get_alt_client()
        assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key="public/a")) == "public/a"
        self._assert_denied(lambda: alt_client.get_object(Bucket=bucket_name, Key="private/a"))
        # Deny 의 주체가 아닌 소유자는 읽을 수 있다
        assert self.get_body(self.get_client().get_object(Bucket=bucket_name, Key="private/a")) == "private/a"

    @pytest.mark.tag("Effect")
    def test_bucket_policy_deny_owner(self):
        key = "test_bucket_policy_deny_owner"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 33)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self._put_policy(
            client, bucket_name, self._statement("Deny", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*"), principal="*")
        )
        # 명시적 Deny 는 버킷 소유자에게도 적용된다
        owner = self.get_client()
        self._assert_denied(lambda: owner.get_object(Bucket=bucket_name, Key=key))
        self.assert_client_error(lambda: owner.head_object(Bucket=bucket_name, Key=key), 403, "403")
        self._assert_denied(
            lambda: owner.copy_object(Bucket=bucket_name, Key="copy", CopySource={"Bucket": bucket_name, "Key": key})
        )
        # 거부하지 않은 액션은 그대로 된다
        owner.put_object(Bucket=bucket_name, Key="new", Body=b"x")
        assert owner.get_object_tagging(Bucket=bucket_name, Key=key)["TagSet"] == []

    @pytest.mark.tag("NotAction")
    def test_bucket_policy_not_action_deny(self):
        key = "test_bucket_policy_not_action_deny"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 34)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        resources = [utils.make_arn_resource(bucket_name), utils.make_arn_resource(f"{bucket_name}/*")]
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:*", resources),
            # GetObject, ListBucket 이 아닌 모든 액션을 거부
            self._statement("Deny", None, resources, Action=None, NotAction=["s3:GetObject", "s3:ListBucket"]),
        )
        alt_client = self.get_alt_client()
        assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key=key)) == "content"
        assert alt_client.list_objects_v2(Bucket=bucket_name)["KeyCount"] == 1
        self._assert_denied(lambda: alt_client.put_object(Bucket=bucket_name, Key="new", Body=b"x"))
        self._assert_denied(lambda: alt_client.delete_object(Bucket=bucket_name, Key=key))
        self._assert_denied(lambda: alt_client.get_object_tagging(Bucket=bucket_name, Key=key))

    @pytest.mark.tag("NotAction")
    def test_bucket_policy_not_action_allow(self):
        key = "test_bucket_policy_not_action_allow"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 35)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        # PutObject, DeleteObject 가 아닌 모든 오브젝트 액션을 허용
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow",
                None,
                utils.make_arn_resource(f"{bucket_name}/*"),
                Action=None,
                NotAction=["s3:PutObject", "s3:DeleteObject"],
            ),
        )
        alt_client = self.get_alt_client()
        assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key=key)) == "content"
        assert alt_client.get_object_tagging(Bucket=bucket_name, Key=key)["TagSet"] == []
        self._assert_denied(lambda: alt_client.put_object(Bucket=bucket_name, Key="new", Body=b"x"))
        self._assert_denied(lambda: alt_client.delete_object(Bucket=bucket_name, Key=key))

    @pytest.mark.tag("NotResource")
    def test_bucket_policy_not_resource_allow(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 36)
        self.create_objects(client, bucket_name, ["public/a", "private/a"])
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow", "s3:GetObject", None, Resource=None, NotResource=utils.make_arn_resource(f"{bucket_name}/private/*")
            ),
        )
        alt_client = self.get_alt_client()
        assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key="public/a")) == "public/a"
        self._assert_denied(lambda: alt_client.get_object(Bucket=bucket_name, Key="private/a"))

    @pytest.mark.tag("NotResource")
    def test_bucket_policy_not_resource_deny(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 37)
        self.create_objects(client, bucket_name, ["public/a", "private/a"])
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*")),
            # public/ 아래가 아닌 것은 모두 거부
            self._statement(
                "Deny", "s3:GetObject", None, Resource=None, NotResource=utils.make_arn_resource(f"{bucket_name}/public/*")
            ),
        )
        alt_client = self.get_alt_client()
        assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key="public/a")) == "public/a"
        self._assert_denied(lambda: alt_client.get_object(Bucket=bucket_name, Key="private/a"))

    @pytest.mark.tag("NotPrincipal")
    def test_bucket_policy_not_principal(self):
        key = "test_bucket_policy_not_principal"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 38)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        # Allow 에는 NotPrincipal 을 쓸 수 없다
        self._assert_malformed_policy(
            client,
            bucket_name,
            self._policy_document(
                self._statement("Allow", "s3:GetObject", resource, Principal=None, NotPrincipal=self._alt_principal())
            ),
        )
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:GetObject", resource),
            # 서브 사용자가 아닌 모든 주체의 GetObject 를 거부(소유자 포함)
            self._statement("Deny", "s3:GetObject", resource, Principal=None, NotPrincipal=self._alt_principal()),
        )
        assert self.get_body(self.get_alt_client().get_object(Bucket=bucket_name, Key=key)) == "content"
        self._assert_denied(lambda: self.get_client().get_object(Bucket=bucket_name, Key=key))

    @pytest.mark.tag("Wildcard")
    def test_bucket_policy_resource_wildcard(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 39)
        keys = ["a1/file1.txt", "a1/file10.txt", "b1/file1.txt", "a1/sub/file2.txt", "a1/file1.TXT"]
        self.create_objects(client, bucket_name, keys)
        # * 는 0자 이상(/ 포함), ? 는 정확히 한 글자, 대소문자를 구분한다
        self._put_policy(
            client, bucket_name, self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/a*/file?.txt"))
        )
        alt_client = self.get_alt_client()
        for key in ("a1/file1.txt", "a1/sub/file2.txt"):
            assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key=key)) == key
        for key in ("a1/file10.txt", "b1/file1.txt", "a1/file1.TXT"):
            self._assert_denied(lambda key=key: alt_client.get_object(Bucket=bucket_name, Key=key))

    @pytest.mark.tag("Wildcard")
    def test_bucket_policy_action_wildcard(self):
        key = "test_bucket_policy_action_wildcard"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 40)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow", "s3:Get*", [utils.make_arn_resource(bucket_name), utils.make_arn_resource(f"{bucket_name}/*")]
            ),
        )
        alt_client = self.get_alt_client()
        assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key=key)) == "content"
        assert len(alt_client.get_object_acl(Bucket=bucket_name, Key=key)["Grants"]) == 1
        assert alt_client.get_object_tagging(Bucket=bucket_name, Key=key)["TagSet"] == []
        assert "Status" not in alt_client.get_bucket_versioning(Bucket=bucket_name)
        alt_client.get_bucket_location(Bucket=bucket_name)
        alt_client.get_bucket_acl(Bucket=bucket_name)
        # Get 으로 시작하지 않는 액션
        self._assert_denied(lambda: alt_client.list_objects_v2(Bucket=bucket_name))
        self._assert_denied(lambda: alt_client.put_object(Bucket=bucket_name, Key="new", Body=b"x"))

    @pytest.mark.tag("Wildcard")
    def test_bucket_policy_action_case_insensitive(self):
        key = "test_bucket_policy_action_case_insensitive"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 41)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        # 액션 이름은 대소문자를 구분하지 않는다
        self._put_policy(client, bucket_name, self._statement("Allow", "s3:getobject", utils.make_arn_resource(f"{bucket_name}/*")))
        assert self.get_body(self.get_alt_client().get_object(Bucket=bucket_name, Key=key)) == "content"

    @pytest.mark.tag("Resource")
    def test_bucket_policy_list_bucket_resource(self):
        key = "test_bucket_policy_list_bucket_resource"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 42)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self._put_policy(client, bucket_name, self._statement("Allow", "s3:ListBucket", utils.make_arn_resource(bucket_name)))
        alt_client = self.get_alt_client()
        assert alt_client.list_objects_v2(Bucket=bucket_name)["KeyCount"] == 1
        assert len(alt_client.list_objects(Bucket=bucket_name)["Contents"]) == 1
        alt_client.head_bucket(Bucket=bucket_name)
        # ListBucket 만으로는 읽을 수 없고, 버전·멀티파트 목록은 다른 액션이다
        self._assert_denied(lambda: alt_client.get_object(Bucket=bucket_name, Key=key))
        self._assert_denied(lambda: alt_client.list_object_versions(Bucket=bucket_name))
        self._assert_denied(lambda: alt_client.list_multipart_uploads(Bucket=bucket_name))
        # 목록 권한이 있으면 없는 키는 404 다
        self.assert_client_error(lambda: alt_client.get_object(Bucket=bucket_name, Key="not-exist"), 404, md.NO_SUCH_KEY)

    @pytest.mark.tag("Condition")
    def test_bucket_policy_list_prefix_condition(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 43)
        self.create_objects(client, bucket_name, ["public/a", "private/a"])
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow",
                "s3:ListBucket",
                utils.make_arn_resource(bucket_name),
                condition={"StringEquals": {"s3:prefix": "public/"}},
            ),
        )
        alt_client = self.get_alt_client()
        assert alt_client.list_objects_v2(Bucket=bucket_name, Prefix="public/")["KeyCount"] == 1
        assert len(alt_client.list_objects(Bucket=bucket_name, Prefix="public/")["Contents"]) == 1
        self._assert_denied(lambda: alt_client.list_objects_v2(Bucket=bucket_name))
        self._assert_denied(lambda: alt_client.list_objects_v2(Bucket=bucket_name, Prefix="public/a"))
        self._assert_denied(lambda: alt_client.list_objects_v2(Bucket=bucket_name, Prefix="private/"))

    @pytest.mark.tag("Condition")
    def test_bucket_policy_list_condition_keys(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 44)
        self.create_objects(client, bucket_name, ["public/a", "private/a"])
        # 조건 연산자가 여럿이면 모두 맞아야 한다
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow",
                "s3:ListBucket",
                utils.make_arn_resource(bucket_name),
                condition={
                    "StringLike": {"s3:prefix": "public/*"},
                    "StringEquals": {"s3:delimiter": "/"},
                    "NumericLessThanEquals": {"s3:max-keys": "10"},
                },
            ),
        )
        alt_client = self.get_alt_client()
        response = alt_client.list_objects_v2(Bucket=bucket_name, Prefix="public/", Delimiter="/", MaxKeys=10)
        assert response["KeyCount"] == 1
        self._assert_denied(lambda: alt_client.list_objects_v2(Bucket=bucket_name, Prefix="public/", MaxKeys=10))
        self._assert_denied(
            lambda: alt_client.list_objects_v2(Bucket=bucket_name, Prefix="public/", Delimiter="/", MaxKeys=11)
        )
        self._assert_denied(lambda: alt_client.list_objects_v2(Bucket=bucket_name, Prefix="public/", Delimiter="/"))
        self._assert_denied(
            lambda: alt_client.list_objects_v2(Bucket=bucket_name, Prefix="private/", Delimiter="/", MaxKeys=10)
        )

    @pytest.mark.tag("Condition")
    def test_bucket_policy_list_deny_prefix(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 45)
        self.create_objects(client, bucket_name, ["public/a", "private/a"])
        resource = utils.make_arn_resource(bucket_name)
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:ListBucket", resource),
            self._statement("Deny", "s3:ListBucket", resource, condition={"StringLike": {"s3:prefix": "private/*"}}),
        )
        alt_client = self.get_alt_client()
        self._assert_denied(lambda: alt_client.list_objects_v2(Bucket=bucket_name, Prefix="private/"))
        # 조건은 요청의 prefix 값만 본다. 응답에 private/ 아래 키가 들어 있어도 막지 않는다
        assert alt_client.list_objects_v2(Bucket=bucket_name)["KeyCount"] == 2
        assert alt_client.list_objects_v2(Bucket=bucket_name, Prefix="priv")["KeyCount"] == 1

    @pytest.mark.tag("Condition")
    def test_bucket_policy_list_max_keys(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 46)
        self.create_objects(client, bucket_name, ["a"])
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow",
                "s3:ListBucket",
                utils.make_arn_resource(bucket_name),
                condition={"NumericLessThanEquals": {"s3:max-keys": "10"}},
            ),
        )
        alt_client = self.get_alt_client()
        assert alt_client.list_objects_v2(Bucket=bucket_name, MaxKeys=10)["KeyCount"] == 1
        assert len(alt_client.list_objects(Bucket=bucket_name, MaxKeys=5)["Contents"]) == 1
        self._assert_denied(lambda: alt_client.list_objects_v2(Bucket=bucket_name, MaxKeys=11))
        # max-keys 를 보내지 않으면 조건 키가 없어 맞지 않는다
        self._assert_denied(lambda: alt_client.list_objects_v2(Bucket=bucket_name))

    @pytest.mark.tag("Condition")
    def test_bucket_policy_secure_transport(self):
        key = "test_bucket_policy_secure_transport"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 47)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Deny",
                "s3:GetObject",
                utils.make_arn_resource(f"{bucket_name}/*"),
                principal="*",
                condition={"Bool": {"aws:SecureTransport": "false"}},
            ),
        )
        http_client = self.create_client(False, self.config.main_user, False)
        https_client = self.create_client(True, self.config.main_user, False)
        assert self.get_body(https_client.get_object(Bucket=bucket_name, Key=key)) == "content"
        self._assert_denied(lambda: http_client.get_object(Bucket=bucket_name, Key=key))
        # 거부한 액션이 아니면 http 로도 된다
        http_client.put_object(Bucket=bucket_name, Key="new", Body=b"x")

    @pytest.mark.tag("Condition")
    def test_bucket_policy_source_ip(self):
        key = "test_bucket_policy_source_ip"
        client = self.get_client()
        # (조건, 서브 사용자의 GetObject 가 되는지). 192.0.2.0/24 는 문서용 대역이라 요청 주소가 될 수 없다
        cases = [
            ({"IpAddress": {"aws:SourceIp": "0.0.0.0/0"}}, True),
            ({"IpAddress": {"aws:SourceIp": "192.0.2.0/24"}}, False),
            ({"NotIpAddress": {"aws:SourceIp": "192.0.2.0/24"}}, True),
            ({"NotIpAddress": {"aws:SourceIp": "0.0.0.0/0"}}, False),
            ({"IpAddress": {"aws:SourceIp": ["192.0.2.0/24", "0.0.0.0/0"]}}, True),
        ]
        for condition, allowed in cases:
            bucket_name = self.create_bucket(client, 48)
            client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
            self._put_policy(
                client,
                bucket_name,
                self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*"), condition=condition),
            )
            alt_client = self.get_alt_client()
            if allowed:
                assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key=key)) == "content"
            else:
                self._assert_denied(lambda: alt_client.get_object(Bucket=bucket_name, Key=key))

        bucket_name = self.create_bucket(client, 48)
        self._assert_malformed_policy(
            client,
            bucket_name,
            self._policy_document(
                self._statement(
                    "Allow",
                    "s3:GetObject",
                    utils.make_arn_resource(f"{bucket_name}/*"),
                    condition={"IpAddress": {"aws:SourceIp": "not-an-ip"}},
                )
            ),
        )

    @pytest.mark.tag("Condition")
    def test_bucket_policy_deny_unencrypted_put(self):
        key = "test_bucket_policy_deny_unencrypted_put"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 49)
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Deny",
                "s3:PutObject",
                utils.make_arn_resource(f"{bucket_name}/*"),
                principal="*",
                condition={"StringNotEquals": {"s3:x-amz-server-side-encryption": "AES256"}},
            ),
        )
        owner = self.get_client()
        source = {"Bucket": bucket_name, "Key": key}
        # 헤더가 없으면 값이 AES256 이 아닌 것으로 본다
        self._assert_denied(lambda: owner.put_object(Bucket=bucket_name, Key=key, Body=b"content"))
        owner.put_object(Bucket=bucket_name, Key=key, Body=b"content", ServerSideEncryption="AES256")
        # 멀티파트 시작과 복사도 PutObject 액션이다
        self._assert_denied(lambda: owner.create_multipart_upload(Bucket=bucket_name, Key="multi"))
        self._assert_denied(lambda: owner.copy_object(Bucket=bucket_name, Key="copy", CopySource=source))
        owner.copy_object(Bucket=bucket_name, Key="copy", CopySource=source, ServerSideEncryption="AES256")
        assert self.get_body(owner.get_object(Bucket=bucket_name, Key="copy")) == "content"

    @pytest.mark.tag("Condition")
    def test_bucket_policy_null_condition(self):
        key = "test_bucket_policy_null_condition"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 50)
        # 암호화 헤더가 없는(Null) 업로드를 거부
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Deny",
                "s3:PutObject",
                utils.make_arn_resource(f"{bucket_name}/*"),
                principal="*",
                condition={"Null": {"s3:x-amz-server-side-encryption": "true"}},
            ),
        )
        owner = self.get_client()
        self._assert_denied(lambda: owner.put_object(Bucket=bucket_name, Key=key, Body=b"content"))
        owner.put_object(Bucket=bucket_name, Key=key, Body=b"content", ServerSideEncryption="AES256")
        assert owner.head_object(Bucket=bucket_name, Key=key)["ServerSideEncryption"] == "AES256"

    @pytest.mark.tag("Version")
    def test_bucket_policy_get_object_version_action(self):
        key = "test_bucket_policy_get_object_version_action"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 51)
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        version1 = client.put_object(Bucket=bucket_name, Key=key, Body=b"1")["VersionId"]
        version2 = client.put_object(Bucket=bucket_name, Key=key, Body=b"2")["VersionId"]
        self._put_policy(client, bucket_name, self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*")))
        alt_client = self.get_alt_client()
        assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key=key)) == "2"
        # 버전을 지정한 조회는 s3:GetObjectVersion 이 필요하다(최신 버전이어도)
        for version_id in (version1, version2):
            self._assert_denied(
                lambda version_id=version_id: alt_client.get_object(Bucket=bucket_name, Key=key, VersionId=version_id)
            )
        self.assert_client_error(
            lambda: alt_client.head_object(Bucket=bucket_name, Key=key, VersionId=version1), 403, "403"
        )

    @pytest.mark.tag("Version")
    def test_bucket_policy_version_id_condition(self):
        key = "test_bucket_policy_version_id_condition"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 52)
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        version1 = client.put_object(Bucket=bucket_name, Key=key, Body=b"1")["VersionId"]
        version2 = client.put_object(Bucket=bucket_name, Key=key, Body=b"2")["VersionId"]
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow",
                "s3:GetObjectVersion",
                utils.make_arn_resource(f"{bucket_name}/*"),
                condition={"StringEquals": {"s3:VersionId": version1}},
            ),
        )
        alt_client = self.get_alt_client()
        assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key=key, VersionId=version1)) == "1"
        self._assert_denied(lambda: alt_client.get_object(Bucket=bucket_name, Key=key, VersionId=version2))
        # 버전을 지정하지 않은 조회는 s3:GetObject 가 필요하다
        self._assert_denied(lambda: alt_client.get_object(Bucket=bucket_name, Key=key))

    @pytest.mark.tag("Version")
    def test_bucket_policy_delete_object_version_action(self):
        key = "test_bucket_policy_delete_object_version_action"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 53)
        self.check_configure_versioning_retry(bucket_name, "Enabled")
        version_id = client.put_object(Bucket=bucket_name, Key=key, Body=b"1")["VersionId"]
        self._put_policy(client, bucket_name, self._statement("Allow", "s3:DeleteObject", utils.make_arn_resource(f"{bucket_name}/*")))
        alt_client = self.get_alt_client()
        # 버전을 지정한 삭제는 s3:DeleteObjectVersion 이 필요하다
        self._assert_denied(lambda: alt_client.delete_object(Bucket=bucket_name, Key=key, VersionId=version_id))
        response = alt_client.delete_objects(
            Bucket=bucket_name, Delete={"Objects": [{"Key": key, "VersionId": version_id}]}
        )
        assert not response.get("Deleted")
        assert response["Errors"][0]["Code"] == md.ACCESS_DENIED
        # 버전을 지정하지 않은 삭제(삭제 마커)는 된다
        assert alt_client.delete_object(Bucket=bucket_name, Key=key)["DeleteMarker"] is True
        assert self.get_body(client.get_object(Bucket=bucket_name, Key=key, VersionId=version_id)) == "1"

    @pytest.mark.tag("Condition")
    def test_bucket_policy_request_object_tag_keys(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 54, "BucketOwnerEnforced")
        # 요청의 태그 키가 모두 project, team 안에 있어야 한다
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow",
                ["s3:PutObject", "s3:PutObjectTagging"],
                utils.make_arn_resource(f"{bucket_name}/*"),
                condition={"ForAllValues:StringEquals": {"s3:RequestObjectTagKeys": ["project", "team"]}},
            ),
        )
        alt_client = self.get_alt_client()
        alt_client.put_object(Bucket=bucket_name, Key="allowed", Body=b"x", Tagging="project=a")
        # 태그가 없으면 ForAllValues 는 참이다
        alt_client.put_object(Bucket=bucket_name, Key="no-tag", Body=b"x")
        self._assert_denied(
            lambda: alt_client.put_object(Bucket=bucket_name, Key="denied", Body=b"x", Tagging="project=a&owner=b")
        )
        assert client.get_object_tagging(Bucket=bucket_name, Key="allowed")["TagSet"] == [{"Key": "project", "Value": "a"}]

    @pytest.mark.tag("Action")
    def test_bucket_policy_put_object_action(self):
        key = "test_bucket_policy_put_object_action"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 55, "BucketOwnerEnforced")
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self._put_policy(client, bucket_name, self._statement("Allow", "s3:PutObject", utils.make_arn_resource(f"{bucket_name}/*")))
        alt_client = self.get_alt_client()
        alt_client.put_object(Bucket=bucket_name, Key="new", Body=b"x")
        # 멀티파트 시작·파트 업로드는 PutObject 로, 시작한 사용자는 파트 목록·중단도 할 수 있다
        upload_id = alt_client.create_multipart_upload(Bucket=bucket_name, Key="multi")["UploadId"]
        alt_client.upload_part(Bucket=bucket_name, Key="multi", UploadId=upload_id, PartNumber=1, Body=b"x")
        assert len(alt_client.list_parts(Bucket=bucket_name, Key="multi", UploadId=upload_id)["Parts"]) == 1
        alt_client.abort_multipart_upload(Bucket=bucket_name, Key="multi", UploadId=upload_id)

        # 태그를 붙이려면 PutObjectTagging, 복사하려면 원본의 GetObject 가 필요하다
        self._assert_denied(lambda: alt_client.put_object(Bucket=bucket_name, Key="tagged", Body=b"x", Tagging="a=b"))
        self._assert_denied(
            lambda: alt_client.copy_object(Bucket=bucket_name, Key="copy", CopySource={"Bucket": bucket_name, "Key": key})
        )
        self._assert_denied(lambda: alt_client.list_multipart_uploads(Bucket=bucket_name))
        self._assert_denied(lambda: alt_client.get_object(Bucket=bucket_name, Key="new"))
        self._assert_denied(lambda: alt_client.delete_object(Bucket=bucket_name, Key="new"))

    @pytest.mark.tag("Action")
    def test_bucket_policy_multipart_list_actions(self):
        key = "test_bucket_policy_multipart_list_actions"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 56)
        upload_id = client.create_multipart_upload(Bucket=bucket_name, Key=key)["UploadId"]
        client.upload_part(Bucket=bucket_name, Key=key, UploadId=upload_id, PartNumber=1, Body=b"x")
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow",
                ["s3:ListMultipartUploadParts", "s3:ListBucketMultipartUploads"],
                [utils.make_arn_resource(bucket_name), utils.make_arn_resource(f"{bucket_name}/*")],
            ),
        )
        alt_client = self.get_alt_client()
        assert len(alt_client.list_parts(Bucket=bucket_name, Key=key, UploadId=upload_id)["Parts"]) == 1
        assert len(alt_client.list_multipart_uploads(Bucket=bucket_name)["Uploads"]) == 1
        self._assert_denied(lambda: alt_client.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload_id))
        self._assert_denied(
            lambda: alt_client.upload_part(Bucket=bucket_name, Key=key, UploadId=upload_id, PartNumber=2, Body=b"x")
        )

    @pytest.mark.tag("Action")
    def test_bucket_policy_bucket_config_actions(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 57)
        actions = [
            "s3:GetBucketVersioning",
            "s3:GetBucketTagging",
            "s3:PutBucketTagging",
            "s3:GetBucketCORS",
            "s3:PutBucketCORS",
            "s3:GetBucketAcl",
            "s3:GetBucketLocation",
            "s3:ListBucketVersions",
        ]
        self._put_policy(client, bucket_name, self._statement("Allow", actions, utils.make_arn_resource(bucket_name)))
        alt_client = self.get_alt_client()
        assert "Status" not in alt_client.get_bucket_versioning(Bucket=bucket_name)
        alt_client.get_bucket_acl(Bucket=bucket_name)
        alt_client.get_bucket_location(Bucket=bucket_name)
        assert not alt_client.list_object_versions(Bucket=bucket_name).get("Versions")
        # 권한은 있고 설정이 없으면 403 이 아니라 404 다
        self.assert_client_error(lambda: alt_client.get_bucket_tagging(Bucket=bucket_name), 404, md.NO_SUCH_TAG_SET)
        self.assert_client_error(
            lambda: alt_client.get_bucket_cors(Bucket=bucket_name), 404, md.NO_SUCH_CORS_CONFIGURATION
        )
        # 설정 삭제는 Put 액션으로 판정한다
        tag_set = [{"Key": "a", "Value": "b"}]
        alt_client.put_bucket_tagging(Bucket=bucket_name, Tagging={"TagSet": tag_set})
        assert client.get_bucket_tagging(Bucket=bucket_name)["TagSet"] == tag_set
        alt_client.delete_bucket_tagging(Bucket=bucket_name)
        alt_client.put_bucket_cors(
            Bucket=bucket_name, CORSConfiguration={"CORSRules": [{"AllowedMethods": ["GET"], "AllowedOrigins": ["*"]}]}
        )
        alt_client.delete_bucket_cors(Bucket=bucket_name)

        # 허용하지 않은 액션
        self._assert_denied(lambda: alt_client.list_objects_v2(Bucket=bucket_name))
        self._assert_denied(
            lambda: alt_client.put_bucket_versioning(Bucket=bucket_name, VersioningConfiguration={"Status": "Enabled"})
        )
        self._assert_denied(lambda: alt_client.get_bucket_lifecycle_configuration(Bucket=bucket_name))
        self._assert_denied(lambda: alt_client.delete_bucket(Bucket=bucket_name))

    @pytest.mark.tag("Form")
    def test_bucket_policy_statement_forms(self):
        key = "test_bucket_policy_statement_forms"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 58)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        statement = self._statement("Allow", "s3:GetObject", resource)

        # Statement 는 배열이 아니라 객체 하나여도 된다
        client.put_bucket_policy(Bucket=bucket_name, Policy=json.dumps({"Version": "2012-10-17", "Statement": statement}))
        assert self.get_body(self.get_alt_client().get_object(Bucket=bucket_name, Key=key)) == "content"

        # Version 을 빼면 2008-10-17 로 저장된다
        client.put_bucket_policy(Bucket=bucket_name, Policy=json.dumps({"Statement": [statement]}))
        assert json.loads(client.get_bucket_policy(Bucket=bucket_name)["Policy"])["Version"] == "2008-10-17"
        client.put_bucket_policy(Bucket=bucket_name, Policy=self._policy_document(statement, version="2008-10-17"))

        # Id 와 Sid 는 그대로 돌려준다. Sid 가 겹쳐도 받는다
        policy = {
            "Version": "2012-10-17",
            "Id": "policy-id",
            "Statement": [
                self._statement("Allow", "s3:GetObject", resource, Sid="same"),
                self._statement("Allow", "s3:GetObjectTagging", resource, Sid="same"),
            ],
        }
        client.put_bucket_policy(Bucket=bucket_name, Policy=json.dumps(policy))
        actual = json.loads(client.get_bucket_policy(Bucket=bucket_name)["Policy"])
        assert actual["Id"] == "policy-id"
        assert [s["Sid"] for s in actual["Statement"]] == ["same", "same"]
        assert [s["Action"] for s in actual["Statement"]] == ["s3:GetObject", "s3:GetObjectTagging"]

        # 주체를 여럿 적을 수 있다
        principal = {"CanonicalUser": [self.config.alt_user.id, self.config.main_user.id]}
        self._put_policy(client, bucket_name, self._statement("Allow", "s3:GetObject", resource, principal=principal))
        assert self.get_body(self.get_alt_client().get_object(Bucket=bucket_name, Key=key)) == "content"

    @pytest.mark.tag("ERROR")
    def test_bucket_policy_invalid_statement(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 59)
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        invalid_statements = [
            # 같은 뜻의 항목을 함께 쓴다
            self._statement("Allow", "s3:GetObject", resource, NotAction="s3:PutObject"),
            self._statement("Allow", "s3:GetObject", resource, NotResource=utils.make_arn_resource(f"{bucket_name}/a/*")),
            self._statement("Deny", "s3:GetObject", resource, NotPrincipal=self._alt_principal()),
            # 필수 항목 누락
            self._statement("Allow", None, resource, Action=None),
            self._statement("Allow", "s3:GetObject", resource, Effect=None),
            {},
            # 값이 잘못됐다
            self._statement("Allow", "s3:GetObject", resource, Unknown="value"),
            self._statement("Allow", [], resource),
            self._statement("Allow", "ec2:RunInstances", resource),
            self._statement("Allow", "s3:GetObject", "*"),
            self._statement("Allow", "s3:GetObject", resource, principal={"CanonicalUser": "0" * 64}),
        ]
        for statement in invalid_statements:
            self._assert_malformed_policy(client, bucket_name, self._policy_document(statement))
        # 최상위가 객체가 아니다
        self._assert_malformed_policy(client, bucket_name, "[]")
        self.assert_client_error(lambda: client.get_bucket_policy(Bucket=bucket_name), 404, md.NO_SUCH_BUCKET_POLICY)

    @pytest.mark.tag("Delete")
    def test_bucket_policy_delete_revokes(self):
        key = "test_bucket_policy_delete_revokes"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 60)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self._put_policy(client, bucket_name, self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*")))
        assert self.get_body(self.get_alt_client().get_object(Bucket=bucket_name, Key=key)) == "content"

        client.delete_bucket_policy(Bucket=bucket_name)
        self._assert_denied(lambda: self.get_alt_client().get_object(Bucket=bucket_name, Key=key))

    @pytest.mark.tag("Effect")
    def test_bucket_policy_other_user_write(self):
        key = "test_bucket_policy_other_user_write"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 61, "BucketOwnerEnforced")
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow", ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"], utils.make_arn_resource(f"{bucket_name}/*")
            ),
        )
        alt_client = self.get_alt_client()
        alt_client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        # 다른 사용자가 올린 오브젝트도 버킷 소유자의 것이다
        assert self.get_body(client.get_object(Bucket=bucket_name, Key=key)) == "content"
        assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key=key)) == "content"
        response = alt_client.delete_objects(Bucket=bucket_name, Delete={"Objects": [{"Key": key}, {"Key": "not-exist"}]})
        assert sorted(d["Key"] for d in response["Deleted"]) == sorted([key, "not-exist"])
        assert not response.get("Errors")
        self.assert_client_error(lambda: client.get_object(Bucket=bucket_name, Key=key), 404, md.NO_SUCH_KEY)

    @pytest.mark.tag("Effect")
    def test_bucket_policy_anonymous_prefix(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 62)
        self.create_objects(client, bucket_name, ["public/a", "private/a"])
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/public/*"), principal="*"),
        )
        assert client.get_bucket_policy_status(Bucket=bucket_name)["PolicyStatus"]["IsPublic"] is True

        public_client = self.get_public_client()
        assert self.get_body(public_client.get_object(Bucket=bucket_name, Key="public/a")) == "public/a"
        self._assert_denied(lambda: public_client.get_object(Bucket=bucket_name, Key="private/a"))
        self._assert_denied(lambda: public_client.put_object(Bucket=bucket_name, Key="public/b", Body=b"x"))
        self._assert_denied(lambda: public_client.list_objects_v2(Bucket=bucket_name))

    # endregion

    # region 주체 형식 (AWS 실측 기준)
    # AWS 의 계정 ID 자리에 KSAN 은 사용자 ID 를 쓴다(get_owner, get_wrong_owner).

    @staticmethod
    def _root_arn_of(account_id: str) -> str:
        return f"arn:aws:iam::{account_id}:root"

    def _alt_account_principal(self) -> dict:
        """서브 사용자를 계정 ID 로 적은 주체"""
        return {"AWS": self.get_wrong_owner()}

    @staticmethod
    def _stored_principal(client, bucket_name: str, index: int):
        """저장된 정책에서 index 번째 문장의 주체"""
        policy = json.loads(client.get_bucket_policy(Bucket=bucket_name)["Policy"])
        return policy["Statement"][index]["Principal"]

    @pytest.mark.tag("Principal")
    def test_bucket_policy_principal_account_id(self):
        key = "test_bucket_policy_principal_account_id"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 63)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*"), principal=self._alt_account_principal()
            ),
        )

        assert self.get_body(self.get_alt_client().get_object(Bucket=bucket_name, Key=key)) == "content"
        self._assert_denied(lambda: self.get_public_client().get_object(Bucket=bucket_name, Key=key))
        # 계정 ID 는 root ARN 으로 바뀌어 저장된다
        assert self._stored_principal(client, bucket_name, 0) == {"AWS": self._root_arn_of(self.get_wrong_owner())}

    @pytest.mark.tag("Principal")
    def test_bucket_policy_principal_root_arn(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 64)
        self.create_objects(client, bucket_name, ["public/a", "private/a"])
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow", "s3:GetObject", resource, principal={"AWS": self._root_arn_of(self.get_wrong_owner())}
            ),
            # 소유자 계정도 root ARN 으로 거부할 수 있다
            self._statement(
                "Deny",
                "s3:GetObject",
                utils.make_arn_resource(f"{bucket_name}/private/*"),
                principal={"AWS": self._root_arn_of(self.get_owner())},
            ),
        )

        alt_client = self.get_alt_client()
        assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key="public/a")) == "public/a"
        assert self.get_body(alt_client.get_object(Bucket=bucket_name, Key="private/a")) == "private/a"
        owner = self.get_client()
        assert self.get_body(owner.get_object(Bucket=bucket_name, Key="public/a")) == "public/a"
        self._assert_denied(lambda: owner.get_object(Bucket=bucket_name, Key="private/a"))
        # root ARN 은 그대로 저장된다
        assert self._stored_principal(client, bucket_name, 0) == {"AWS": self._root_arn_of(self.get_wrong_owner())}

    @pytest.mark.tag("Principal")
    def test_bucket_policy_principal_canonical_stored(self):
        key = "test_bucket_policy_principal_canonical_stored"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 65)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self._put_policy(client, bucket_name, self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*")))

        assert self.get_body(self.get_alt_client().get_object(Bucket=bucket_name, Key=key)) == "content"
        # CanonicalUser 는 계정의 root ARN 으로 바뀌어 저장된다
        assert self._stored_principal(client, bucket_name, 0) == {"AWS": self._root_arn_of(self.get_wrong_owner())}

    @pytest.mark.tag("Principal")
    def test_bucket_policy_principal_any_forms(self):
        key = "test_bucket_policy_principal_any_forms"
        client = self.get_client()
        # "*" 와 {"AWS": "*"} 는 같은 뜻이다
        for principal in ["*", {"AWS": "*"}]:
            bucket_name = self.create_bucket_canned_acl(client, 66)
            client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
            self._put_policy(
                client,
                bucket_name,
                self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*"), principal=principal),
            )

            assert self.get_body(self.get_public_client().get_object(Bucket=bucket_name, Key=key)) == "content"
            assert self.get_body(self.get_alt_client().get_object(Bucket=bucket_name, Key=key)) == "content"
            assert client.get_bucket_policy_status(Bucket=bucket_name)["PolicyStatus"]["IsPublic"] is True
            assert self._stored_principal(client, bucket_name, 0) == principal

    @pytest.mark.tag("Principal")
    def test_bucket_policy_principal_mixed(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 67)
        self.create_objects(client, bucket_name, ["public/a", "private/a"])
        # 한 주체에 AWS 와 CanonicalUser 를 함께 적으면 어느 쪽이든 맞으면 된다
        mixed = {"AWS": [self.get_owner()], "CanonicalUser": [self.config.alt_user.id]}
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*"), principal=self._alt_account_principal()
            ),
            self._statement("Deny", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/private/*"), principal=mixed),
        )

        for reader in [self.get_alt_client(), self.get_client()]:
            assert self.get_body(reader.get_object(Bucket=bucket_name, Key="public/a")) == "public/a"
            self._assert_denied(lambda: reader.get_object(Bucket=bucket_name, Key="private/a"))
        self._assert_denied(lambda: self.get_public_client().get_object(Bucket=bucket_name, Key="public/a"))

    @pytest.mark.tag("Principal")
    def test_bucket_policy_principal_invalid(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 68)
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        principals = [
            # 없는 계정
            {"AWS": "000000000000"},
            {"AWS": self._root_arn_of("000000000000")},
            # 형식이 틀린 ARN
            {"AWS": "arn:aws:iam::not-an-account:root"},
            {"AWS": f"arn:aws:s3:::{bucket_name}"},
            # 없는 IAM 사용자
            {"AWS": f"arn:aws:iam::{self.get_wrong_owner()}:user/not-exist-user"},
            # 주체 종류 이름은 대소문자를 구분한다
            {"aws": self.get_wrong_owner()},
            {"Unknown": self.get_wrong_owner()},
            # 빈 값
            "",
            {"AWS": []},
            {},
        ]
        # 모두 400 MalformedPolicy 여야 한다. 다르게 답한 주체를 모아 한 번에 보인다
        unexpected = []
        for principal in principals:
            policy = self._policy_document(self._statement("Allow", "s3:GetObject", resource, Principal=principal))
            try:
                client.put_bucket_policy(Bucket=bucket_name, Policy=policy)
                unexpected.append(f"{json.dumps(principal)} => 200")
                client.delete_bucket_policy(Bucket=bucket_name)
            except ClientError as e:
                status = e.response["ResponseMetadata"]["HTTPStatusCode"]
                code = e.response["Error"]["Code"]
                if status != 400 or code != md.MALFORMED_POLICY:
                    unexpected.append(f"{json.dumps(principal)} => {status} {code}")
        assert unexpected == []
        self.assert_client_error(lambda: client.get_bucket_policy(Bucket=bucket_name), 404, md.NO_SUCH_BUCKET_POLICY)

    @pytest.mark.tag("Principal")
    def test_bucket_policy_not_principal_account_id(self):
        key = "test_bucket_policy_not_principal_account_id"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 69)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:GetObject", resource, principal=self._alt_account_principal()),
            # 서브 사용자 계정이 아닌 모든 주체의 GetObject 를 거부(소유자 포함)
            self._statement(
                "Deny",
                "s3:GetObject",
                resource,
                Principal=None,
                NotPrincipal={"AWS": self._root_arn_of(self.get_wrong_owner())},
            ),
        )

        assert self.get_body(self.get_alt_client().get_object(Bucket=bucket_name, Key=key)) == "content"
        self._assert_denied(lambda: self.get_client().get_object(Bucket=bucket_name, Key=key))

    # endregion

    # region 정책 공개 판정 (AWS 실측 기준)

    @pytest.mark.tag("Status")
    def test_bucket_policy_status_deny_only(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 70)
        self._put_policy(client, bucket_name, self._deny_statement(bucket_name))
        assert client.get_bucket_policy_status(Bucket=bucket_name)["PolicyStatus"]["IsPublic"] is False

    @pytest.mark.tag("Status")
    def test_bucket_policy_status_account_principal(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 71)
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        principals = [
            self._alt_account_principal(),
            {"AWS": self._root_arn_of(self.get_wrong_owner())},
            self._alt_principal(),
        ]
        for principal in principals:
            self._put_policy(client, bucket_name, self._statement("Allow", "s3:GetObject", resource, principal=principal))
            assert client.get_bucket_policy_status(Bucket=bucket_name)["PolicyStatus"]["IsPublic"] is False

    @pytest.mark.tag("Status")
    def test_bucket_policy_status_restricting_condition(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 72)
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        # 주체가 * 여도 접근 주체를 좁히는 조건이 있으면 공개가 아니다
        conditions = [
            ({"StringEquals": {"aws:SourceVpc": "vpc-12345678"}}, False),
            ({"StringEquals": {"aws:SourceVpce": "vpce-12345678"}}, False),
            ({"StringEquals": {"aws:PrincipalAccount": self.get_wrong_owner()}}, False),
            ({"StringEquals": {"aws:SourceAccount": self.get_wrong_owner()}}, False),
            # 요청 내용만 보는 조건은 누구나 맞출 수 있어 공개다
            ({"StringEquals": {"aws:Referer": "http://example.com"}}, True),
            ({"StringEquals": {"aws:UserAgent": "agent"}}, True),
            ({"Bool": {"aws:SecureTransport": "true"}}, True),
        ]
        # 판정이 다른 조건을 모아 한 번에 보인다
        unexpected = []
        for condition, expected in conditions:
            self._put_policy(
                client,
                bucket_name,
                self._statement("Allow", "s3:GetObject", resource, principal="*", condition=condition),
            )
            is_public = client.get_bucket_policy_status(Bucket=bucket_name)["PolicyStatus"]["IsPublic"]
            if is_public != expected:
                unexpected.append(f"{json.dumps(condition)} => {is_public}")
        assert unexpected == []

    @pytest.mark.tag("Status")
    def test_bucket_policy_status_mixed(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 73)
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        # 공개 Allow 가 하나라도 있으면 Deny 가 함께 있어도 공개다
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:GetObject", resource, principal="*"),
            self._statement("Deny", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/private/*"), principal="*"),
        )
        assert client.get_bucket_policy_status(Bucket=bucket_name)["PolicyStatus"]["IsPublic"] is True

        # 특정 주체 Allow 와 공개 Deny 만 있으면 공개가 아니다
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:GetObject", resource),
            self._statement("Deny", "s3:GetObject", resource, principal="*"),
        )
        assert client.get_bucket_policy_status(Bucket=bucket_name)["PolicyStatus"]["IsPublic"] is False

    # endregion

    # region 조건 연산자 (AWS 실측 기준)
    # 여러 경우를 한 테스트에서 확인할 때는 기대와 다른 결과를 모아 한 번에 보인다.

    # 정책이 반영되기 전에 거부된 연결은 AWS 가 한동안 거부 판정을 유지해 재시도로 풀리지 않으므로 먼저 기다린다
    def _wait_policy_propagation(self) -> None:
        if self.config.is_aws():
            time.sleep(5)

    @staticmethod
    def _check_access(unexpected: list, label: str, allowed: bool, func) -> None:
        """allowed 면 성공해야 하고, 아니면 403 AccessDenied 여야 한다. 다르면 unexpected 에 남긴다"""
        attempt = 0
        while True:
            try:
                func()
                if not allowed:
                    unexpected.append(f"{label} => 200")
                return
            except ClientError as e:
                status = e.response["ResponseMetadata"]["HTTPStatusCode"]
                code = e.response["Error"]["Code"]
                denied = status == 403 and code == md.ACCESS_DENIED
                if allowed and denied and attempt < ACCESS_RETRY_COUNT:
                    attempt += 1
                    time.sleep(ACCESS_RETRY_DELAY_SECONDS)
                    continue
                if allowed or not denied:
                    unexpected.append(f"{label} => {status} {code}")
                return
            except Exception as e:  # noqa: BLE001 - 예외 종류와 관계없이 결과로 모은다
                unexpected.append(f"{label} => {e!r}")
                return

    def _create_list_bucket_with(self, client, test_id: int, condition: dict) -> str:
        """서브 사용자에게 condition 을 붙여 ListBucket 을 허용한 새 버킷"""
        bucket_name = self.create_bucket(client, test_id)
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:ListBucket", utils.make_arn_resource(bucket_name), condition=condition),
        )
        return bucket_name

    def _check_list_prefix(self, unexpected: list, bucket_name: str, label: str, prefix, allowed: bool) -> None:
        """서브 사용자가 prefix(None 이면 보내지 않는다)로 목록을 볼 수 있는지 확인한다"""
        alt_client = self.get_alt_client()
        kwargs = {"Bucket": bucket_name}
        if prefix is not None:
            kwargs["Prefix"] = prefix
        self._check_access(unexpected, f"{label} prefix={prefix}", allowed, lambda: alt_client.list_objects_v2(**kwargs))

    def _check_list_max_keys(self, unexpected: list, bucket_name: str, label: str, max_keys: int, allowed: bool) -> None:
        """서브 사용자가 max-keys 로 목록을 볼 수 있는지 확인한다"""
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected,
            f"{label} max-keys={max_keys}",
            allowed,
            lambda: alt_client.list_objects_v2(Bucket=bucket_name, MaxKeys=max_keys),
        )

    @pytest.mark.tag("Condition")
    def test_bucket_policy_string_operators(self):
        client = self.get_client()
        unexpected = []

        # StringEquals 는 대소문자를 구분한다
        bucket_name = self._create_list_bucket_with(client, 74, {"StringEquals": {"s3:prefix": "Public/"}})
        self._check_list_prefix(unexpected, bucket_name, "StringEquals", "Public/", True)
        self._check_list_prefix(unexpected, bucket_name, "StringEquals", "public/", False)

        ignore_case = self._create_list_bucket_with(client, 74, {"StringEqualsIgnoreCase": {"s3:prefix": "Public/"}})
        for prefix in ["Public/", "public/", "PUBLIC/"]:
            self._check_list_prefix(unexpected, ignore_case, "StringEqualsIgnoreCase", prefix, True)
        self._check_list_prefix(unexpected, ignore_case, "StringEqualsIgnoreCase", "private/", False)

        # 부정 연산자는 키가 없으면 참이다
        not_like = self._create_list_bucket_with(client, 74, {"StringNotLike": {"s3:prefix": "private*"}})
        self._check_list_prefix(unexpected, not_like, "StringNotLike", "public/", True)
        self._check_list_prefix(unexpected, not_like, "StringNotLike", None, True)
        self._check_list_prefix(unexpected, not_like, "StringNotLike", "private/", False)
        self._check_list_prefix(unexpected, not_like, "StringNotLike", "private", False)

        not_equals_ignore_case = self._create_list_bucket_with(
            client, 74, {"StringNotEqualsIgnoreCase": {"s3:prefix": "PRIVATE/"}}
        )
        self._check_list_prefix(unexpected, not_equals_ignore_case, "StringNotEqualsIgnoreCase", "public/", True)
        self._check_list_prefix(unexpected, not_equals_ignore_case, "StringNotEqualsIgnoreCase", "private/", False)
        self._check_list_prefix(unexpected, not_equals_ignore_case, "StringNotEqualsIgnoreCase", "Private/", False)

        # StringLike 의 ? 는 정확히 한 글자다
        like = self._create_list_bucket_with(client, 74, {"StringLike": {"s3:prefix": "a?/*"}})
        self._check_list_prefix(unexpected, like, "StringLike", "a1/", True)
        self._check_list_prefix(unexpected, like, "StringLike", "a1/b/", True)
        self._check_list_prefix(unexpected, like, "StringLike", "a12/", False)
        self._check_list_prefix(unexpected, like, "StringLike", "a/", False)
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_numeric_operators(self):
        client = self.get_client()
        unexpected = []
        # 연산자, 허용되는 값, 거부되는 값
        cases = [
            ("NumericEquals", 10, 9),
            ("NumericNotEquals", 9, 10),
            ("NumericLessThan", 9, 10),
            ("NumericGreaterThan", 11, 10),
            ("NumericGreaterThanEquals", 10, 9),
        ]
        for operator, allowed_value, denied_value in cases:
            bucket_name = self._create_list_bucket_with(client, 75, {operator: {"s3:max-keys": "10"}})
            self._check_list_max_keys(unexpected, bucket_name, operator, allowed_value, True)
            self._check_list_max_keys(unexpected, bucket_name, operator, denied_value, False)
        # 숫자가 아닌 값도 저장은 되지만, 어떤 요청과도 맞지 않는다
        invalid = self._create_list_bucket_with(client, 75, {"NumericEquals": {"s3:max-keys": "ten"}})
        self._check_list_max_keys(unexpected, invalid, "NumericEquals ten", 10, False)
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_date_condition(self):
        key = "test_bucket_policy_date_condition"
        client = self.get_client()
        unexpected = []
        now = datetime.now(timezone.utc).replace(microsecond=0)
        past = now - timedelta(hours=1)
        future = now + timedelta(hours=1)

        def iso(value: datetime) -> str:
            return value.strftime("%Y-%m-%dT%H:%M:%SZ")

        # 조건, 서브 사용자의 GetObject 가 되는지
        cases = [
            ({"DateLessThan": {"aws:CurrentTime": iso(future)}}, True),
            ({"DateGreaterThan": {"aws:CurrentTime": iso(past)}}, True),
            ({"DateGreaterThan": {"aws:CurrentTime": iso(future)}}, False),
            ({"DateLessThan": {"aws:CurrentTime": iso(past)}}, False),
            # 날짜는 epoch 초로도 적을 수 있다
            ({"DateGreaterThan": {"aws:CurrentTime": str(int(past.timestamp()))}}, True),
            ({"NumericLessThan": {"aws:EpochTime": str(int(future.timestamp()))}}, True),
            ({"NumericGreaterThan": {"aws:EpochTime": str(int(future.timestamp()))}}, False),
            # 날짜가 아닌 값도 저장은 되지만, 어떤 요청과도 맞지 않는다
            ({"DateLessThan": {"aws:CurrentTime": "not-a-date"}}, False),
        ]
        for condition, allowed in cases:
            bucket_name = self.create_bucket(client, 76)
            client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
            self._put_policy(
                client,
                bucket_name,
                self._statement(
                    "Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*"), condition=condition
                ),
            )
            alt_client = self.get_alt_client()
            self._check_access(
                unexpected,
                json.dumps(condition),
                allowed,
                lambda: alt_client.get_object(Bucket=bucket_name, Key=key)["Body"].read(),
            )
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_if_exists(self):
        client = self.get_client()
        unexpected = []
        # ...IfExists 는 키가 없으면 참이고, 있으면 원래 연산자대로 본다
        bucket_name = self._create_list_bucket_with(client, 77, {"StringEqualsIfExists": {"s3:prefix": "public/"}})
        self._check_list_prefix(unexpected, bucket_name, "StringEqualsIfExists", None, True)
        self._check_list_prefix(unexpected, bucket_name, "StringEqualsIfExists", "public/", True)
        self._check_list_prefix(unexpected, bucket_name, "StringEqualsIfExists", "private/", False)

        numeric = self._create_list_bucket_with(client, 77, {"NumericLessThanEqualsIfExists": {"s3:max-keys": "10"}})
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "NumericLessThanEqualsIfExists no max-keys",
            True,
            lambda: alt_client.list_objects_v2(Bucket=numeric),
        )
        self._check_list_max_keys(unexpected, numeric, "NumericLessThanEqualsIfExists", 10, True)
        self._check_list_max_keys(unexpected, numeric, "NumericLessThanEqualsIfExists", 11, False)
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_for_any_value(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 78, "BucketOwnerEnforced")
        # 요청의 태그 키 가운데 하나라도 project 면 된다
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow",
                ["s3:PutObject", "s3:PutObjectTagging"],
                utils.make_arn_resource(f"{bucket_name}/*"),
                condition={"ForAnyValue:StringEquals": {"s3:RequestObjectTagKeys": ["project"]}},
            ),
        )

        alt_client = self.get_alt_client()
        unexpected = []
        self._check_access(
            unexpected,
            "project",
            True,
            lambda: alt_client.put_object(Bucket=bucket_name, Key="one", Body=b"x", Tagging="project=a"),
        )
        self._check_access(
            unexpected,
            "project&owner",
            True,
            lambda: alt_client.put_object(Bucket=bucket_name, Key="two", Body=b"x", Tagging="project=a&owner=b"),
        )
        self._check_access(
            unexpected,
            "owner",
            False,
            lambda: alt_client.put_object(Bucket=bucket_name, Key="other", Body=b"x", Tagging="owner=b"),
        )
        # 태그가 없으면 ForAnyValue 는 거짓이다
        self._check_access(
            unexpected, "no tag", False, lambda: alt_client.put_object(Bucket=bucket_name, Key="no-tag", Body=b"x")
        )
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_condition_values_or(self):
        client = self.get_client()
        unexpected = []
        # 한 키에 값이 여럿이면 어느 하나만 맞으면 된다
        bucket_name = self._create_list_bucket_with(client, 79, {"StringEquals": {"s3:prefix": ["a/", "b/"]}})
        self._check_list_prefix(unexpected, bucket_name, "a/,b/", "a/", True)
        self._check_list_prefix(unexpected, bucket_name, "a/,b/", "b/", True)
        self._check_list_prefix(unexpected, bucket_name, "a/,b/", "c/", False)

        # 한 연산자에 키가 여럿이면 모두 맞아야 한다
        both = self._create_list_bucket_with(client, 79, {"StringEquals": {"s3:prefix": "a/", "s3:delimiter": "/"}})
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "prefix&delimiter",
            True,
            lambda: alt_client.list_objects_v2(Bucket=both, Prefix="a/", Delimiter="/"),
        )
        self._check_access(unexpected, "prefix only", False, lambda: alt_client.list_objects_v2(Bucket=both, Prefix="a/"))
        self._check_access(
            unexpected, "delimiter only", False, lambda: alt_client.list_objects_v2(Bucket=both, Delimiter="/")
        )
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_condition_key_case(self):
        client = self.get_client()
        unexpected = []
        # 조건 키 이름은 대소문자를 구분하지 않는다
        bucket_name = self._create_list_bucket_with(client, 80, {"StringEquals": {"S3:Prefix": "public/"}})
        self._check_list_prefix(unexpected, bucket_name, "S3:Prefix", "public/", True)
        self._check_list_prefix(unexpected, bucket_name, "S3:Prefix", "private/", False)
        assert unexpected == []

        # 조건 연산자 이름은 대소문자를 구분한다
        other = self.create_bucket(client, 80)
        self._assert_malformed_policy(
            client,
            other,
            self._policy_document(
                self._statement(
                    "Allow",
                    "s3:ListBucket",
                    utils.make_arn_resource(other),
                    condition={"stringequals": {"s3:prefix": "public/"}},
                )
            ),
        )

    @pytest.mark.tag("Condition")
    def test_bucket_policy_condition_key_action(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 81)
        object_resource = utils.make_arn_resource(f"{bucket_name}/*")
        bucket_resource = utils.make_arn_resource(bucket_name)
        # 액션에 쓸 수 없는 조건 키는 정책을 거부한다
        invalid = [
            self._statement(
                "Allow",
                "s3:GetObject",
                object_resource,
                condition={"StringEquals": {"s3:x-amz-server-side-encryption": "AES256"}},
            ),
            self._statement(
                "Allow", "s3:GetObject", object_resource, condition={"StringEquals": {"s3:prefix": "public/"}}
            ),
            self._statement(
                "Allow", "s3:ListBucket", bucket_resource, condition={"StringEquals": {"s3:x-amz-acl": "private"}}
            ),
        ]
        unexpected = []
        for statement in invalid:
            try:
                self._put_policy(client, bucket_name, statement)
                unexpected.append(f"{json.dumps(statement)} => 200")
                client.delete_bucket_policy(Bucket=bucket_name)
            except ClientError as e:
                status = e.response["ResponseMetadata"]["HTTPStatusCode"]
                code = e.response["Error"]["Code"]
                if status != 400 or code != md.MALFORMED_POLICY:
                    unexpected.append(f"{json.dumps(statement)} => {status} {code}")
        assert unexpected == []

        # 전역 조건 키와 여러 액션에 쓸 수 있는 키는 된다
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow",
                ["s3:GetObject", "s3:PutObject"],
                object_resource,
                condition={"IpAddress": {"aws:SourceIp": "0.0.0.0/0"}},
            ),
            self._statement(
                "Allow",
                "s3:PutObject",
                object_resource,
                condition={"StringEquals": {"s3:x-amz-server-side-encryption": "AES256"}},
            ),
        )

    # endregion

    # region 요청 조건 키 (AWS 실측 기준)

    @staticmethod
    def _check_result(unexpected: list, label: str, allowed: bool, success_code: int, result) -> None:
        """allowed 면 success_code 여야 하고, 아니면 403 AccessDenied 여야 한다. 다르면 unexpected 에 남긴다"""
        if allowed:
            ok = result.status_code == success_code
        else:
            ok = result.status_code == 403 and f"<Code>{md.ACCESS_DENIED}</Code>" in result.message
        if not ok:
            unexpected.append(f"{label} => {result.status_code} {result.get_error_code()}")

    def _signing_region(self) -> str:
        return self.config.region_name or "us-east-1"

    def _presigned_get(self, user, bucket_name: str, key: str, signed_at: datetime):
        """user 가 signed_at 시각에 서명한 presigned URL 로 GetObject 를 보낸다(유효 시간 1시간)"""
        endpoint = self.create_url(bucket_name, key)
        region = self._signing_region()
        date_time_stamp = signed_at.strftime(aws4.ISO8601_BASIC_FORMAT)
        date_stamp = signed_at.strftime(aws4.DATE_STRING_FORMAT)
        scope = f"{date_stamp}/{region}/s3/{aws4.TERMINATOR}"
        headers = {"Host": aws4.format_host_header(endpoint)}
        signed_headers = aws4.canonicalize_header_names(headers)
        parameters = {
            "X-Amz-Algorithm": f"{aws4.SCHEME}-{aws4.ALGORITHM}",
            "X-Amz-Credential": f"{user.access_key}/{scope}",
            "X-Amz-Date": date_time_stamp,
            "X-Amz-Expires": "3600",
            "X-Amz-SignedHeaders": signed_headers,
        }
        query = aws4.canonicalized_query_string(parameters)
        canonical = aws4.canonical_request(
            endpoint,
            "GET",
            query,
            signed_headers,
            aws4.canonicalized_header_string(headers),
            aws4.UNSIGNED_PAYLOAD,
        )
        string_to_sign = aws4.string_to_sign(aws4.SCHEME, aws4.ALGORITHM, date_time_stamp, scope, canonical)
        key_bytes = aws4.signing_key(user.secret_key, date_stamp, region, "s3")
        signature = hmac.new(key_bytes, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
        return net_utils.put_upload(f"{endpoint}?{query}&X-Amz-Signature={signature}", "GET", {}, None)

    def _post_as(self, user, bucket_name: str, key: str):
        """user 의 SigV4 POST 폼으로 key 를 올린다"""
        region = self._signing_region()
        amz_date = aws4.get_amz_date()
        date_stamp = amz_date[:8]
        credential = f"{user.access_key}/{date_stamp}/{region}/s3/{aws4.TERMINATOR}"
        document = {
            "expiration": self.get_time_to_add_minutes(100),
            "conditions": [
                {"bucket": bucket_name},
                ["starts-with", "$key", ""],
                {"x-amz-algorithm": "AWS4-HMAC-SHA256"},
                {"x-amz-credential": credential},
                {"x-amz-date": amz_date},
            ],
        }
        policy = base64.b64encode(json.dumps(document).encode("utf-8")).decode("ascii")
        payload = {
            "key": key,
            "policy": policy,
            "x-amz-algorithm": "AWS4-HMAC-SHA256",
            "x-amz-credential": credential,
            "x-amz-date": amz_date,
            "x-amz-signature": aws4.get_post_policy_signature(user.secret_key, date_stamp, region, policy),
        }
        return net_utils.post_upload(self.create_url(bucket_name), payload, FormFile(key, "text/plain", "x"))

    def _create_object_bucket_with(self, client, test_id: int, key: str, action, condition: dict) -> str:
        """서브 사용자에게 condition 을 붙여 action 을 허용한 새 버킷. key 오브젝트를 하나 넣어 둔다"""
        bucket_name = self.create_bucket(client, test_id, "BucketOwnerEnforced")
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", action, utils.make_arn_resource(f"{bucket_name}/*"), condition=condition),
        )
        return bucket_name

    def _alt_client_with_header(self, name: str, value: str):
        """서명 직전(before-sign)에 헤더를 넣는 서브 사용자 클라이언트"""
        client = self.get_alt_client()

        def _inject(request, **kwargs):
            request.headers[name] = value

        client.meta.events.register("before-sign.s3.*", _inject)
        return client

    @pytest.mark.tag("Condition")
    def test_bucket_policy_referer(self):
        key = "test_bucket_policy_referer"
        client = self.get_client()
        bucket_name = self._create_object_bucket_with(
            client, 82, key, "s3:GetObject", {"StringLike": {"aws:Referer": "https://www.example.com/*"}}
        )
        unexpected = []
        for referer in [
            "https://www.example.com/",
            "https://www.example.com/page.html",
            "https://example.com/",
            "http://www.example.com/",
        ]:
            alt_client = self._alt_client_with_header("Referer", referer)
            self._check_access(
                unexpected,
                f"Referer={referer}",
                referer.startswith("https://www.example.com/"),
                lambda: alt_client.get_object(Bucket=bucket_name, Key=key)["Body"].read(),
            )
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "Referer 없음",
            False,
            lambda: alt_client.get_object(Bucket=bucket_name, Key=key)["Body"].read(),
        )
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_user_agent(self):
        key = "test_bucket_policy_user_agent"
        client = self.get_client()
        bucket_name = self._create_object_bucket_with(
            client, 83, key, "s3:GetObject", {"StringLike": {"aws:UserAgent": "*policy-test-agent*"}}
        )
        unexpected = []
        for agent, allowed in [("policy-test-agent/1.0", True), ("other-agent/1.0", False)]:
            alt_client = self._alt_client_with_header("User-Agent", agent)
            self._check_access(
                unexpected,
                f"UserAgent={agent}",
                allowed,
                lambda: alt_client.get_object(Bucket=bucket_name, Key=key)["Body"].read(),
            )
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "UserAgent 기본값",
            False,
            lambda: alt_client.get_object(Bucket=bucket_name, Key=key)["Body"].read(),
        )
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_auth_type(self):
        key = "test_bucket_policy_auth_type"
        client = self.get_client()
        unexpected = []
        now = datetime.now(timezone.utc)
        alt_user = self.config.alt_user

        # presigned URL 은 REST-QUERY-STRING, SDK 요청은 REST-HEADER 다
        query = self._create_object_bucket_with(
            client, 84, key, "s3:GetObject", {"StringEquals": {"s3:authType": "REST-QUERY-STRING"}}
        )
        self._check_result(
            unexpected, "REST-QUERY-STRING presigned", True, 200, self._presigned_get(alt_user, query, key, now)
        )
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "REST-QUERY-STRING header",
            False,
            lambda: alt_client.get_object(Bucket=query, Key=key)["Body"].read(),
        )

        header = self._create_object_bucket_with(
            client, 84, key, "s3:GetObject", {"StringEquals": {"s3:authType": "REST-HEADER"}}
        )
        self._check_result(
            unexpected, "REST-HEADER presigned", False, 200, self._presigned_get(alt_user, header, key, now)
        )
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "REST-HEADER header",
            True,
            lambda: alt_client.get_object(Bucket=header, Key=key)["Body"].read(),
        )

        # 브라우저 POST 업로드는 POST 다
        post = self._create_object_bucket_with(client, 84, key, "s3:PutObject", {"StringEquals": {"s3:authType": "POST"}})
        self._check_result(unexpected, "POST post", True, 204, self._post_as(alt_user, post, "post"))
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected, "POST header", False, lambda: alt_client.put_object(Bucket=post, Key="header", Body=b"x")
        )
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_signature_version(self):
        key = "test_bucket_policy_signature_version"
        client = self.get_client()
        unexpected = []

        v4 = self._create_object_bucket_with(
            client, 85, key, "s3:GetObject", {"StringEquals": {"s3:signatureversion": "AWS4-HMAC-SHA256"}}
        )
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "AWS4-HMAC-SHA256 header",
            True,
            lambda: alt_client.get_object(Bucket=v4, Key=key)["Body"].read(),
        )
        self._check_result(
            unexpected,
            "AWS4-HMAC-SHA256 presigned",
            True,
            200,
            self._presigned_get(self.config.alt_user, v4, key, datetime.now(timezone.utc)),
        )

        # SigV2 만 허용하면 SigV4 요청은 거부된다
        v2 = self._create_object_bucket_with(
            client, 85, key, "s3:GetObject", {"StringEquals": {"s3:signatureversion": "AWS"}}
        )
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected, "AWS header", False, lambda: alt_client.get_object(Bucket=v2, Key=key)["Body"].read()
        )
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_signature_age(self):
        key = "test_bucket_policy_signature_age"
        client = self.get_client()
        unexpected = []
        # 서명한 지 10분(밀리초)이 안 된 요청만 허용한다
        bucket_name = self._create_object_bucket_with(
            client, 86, key, "s3:GetObject", {"NumericLessThan": {"s3:signatureAge": "600000"}}
        )
        now = datetime.now(timezone.utc)
        alt_user = self.config.alt_user
        self._check_result(
            unexpected, "presigned 방금", True, 200, self._presigned_get(alt_user, bucket_name, key, now)
        )
        # 유효 시간(1시간) 안이지만 서명한 지 20분이 지났다
        self._check_result(
            unexpected,
            "presigned 20분 전",
            False,
            200,
            self._presigned_get(alt_user, bucket_name, key, now - timedelta(minutes=20)),
        )
        # 헤더 서명 요청에는 s3:signatureAge 키가 없어 조건이 맞지 않는다
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected, "header", False, lambda: alt_client.get_object(Bucket=bucket_name, Key=key)["Body"].read()
        )
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_content_sha256(self):
        key = "test_bucket_policy_content_sha256"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 87)
        # 본문 해시를 서명하지 않은 업로드를 거부한다
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Deny",
                "s3:PutObject",
                utils.make_arn_resource(f"{bucket_name}/*"),
                principal="*",
                condition={"StringEquals": {"s3:x-amz-content-sha256": aws4.UNSIGNED_PAYLOAD}},
            ),
        )

        unexpected = []
        content = "content"
        content_hash = hashlib.sha256(content.encode("utf-8")).hexdigest()
        for body_hash in [aws4.UNSIGNED_PAYLOAD, content_hash]:
            endpoint = self.create_url(bucket_name, key)
            headers = {"x-amz-content-sha256": body_hash}
            signer = AWS4SignerForAuthorizationHeader(endpoint, "PUT", "s3", self._signing_region())
            headers["Authorization"] = signer.compute_signature(
                headers, None, body_hash, self.config.main_user.access_key, self.config.main_user.secret_key
            )
            self._check_result(
                unexpected,
                f"x-amz-content-sha256={body_hash}",
                body_hash != aws4.UNSIGNED_PAYLOAD,
                200,
                net_utils.put_upload(endpoint, "PUT", headers, content),
            )
        assert unexpected == []
        assert self.get_body(client.get_object(Bucket=bucket_name, Key=key)) == content

    @pytest.mark.tag("Condition")
    def test_bucket_policy_tls_version(self):
        key = "test_bucket_policy_tls_version"
        client = self.get_client()
        unexpected = []
        alt_https = self.create_client(True, self.config.alt_user, False)
        alt_http = self.create_client(False, self.config.alt_user, False)

        # TLS 1.2 이상만 허용하면 http 요청은 맞지 않는다
        allow = self._create_object_bucket_with(
            client, 88, key, "s3:GetObject", {"NumericGreaterThanEquals": {"s3:TlsVersion": "1.2"}}
        )
        self._check_access(
            unexpected,
            "Allow >= 1.2 https",
            True,
            lambda: alt_https.get_object(Bucket=allow, Key=key)["Body"].read(),
        )
        self._check_access(
            unexpected,
            "Allow >= 1.2 http",
            False,
            lambda: alt_http.get_object(Bucket=allow, Key=key)["Body"].read(),
        )

        # TLS 1.2 미만을 거부하면 https(1.2 이상)는 되고, http 는 1.2 미만으로 보아 막힌다
        deny = self.create_bucket(client, 88)
        client.put_object(Bucket=deny, Key=key, Body=b"content")
        self._put_policy(
            client,
            deny,
            self._statement(
                "Deny",
                "s3:GetObject",
                utils.make_arn_resource(f"{deny}/*"),
                principal="*",
                condition={"NumericLessThan": {"s3:TlsVersion": "1.2"}},
            ),
        )
        https = self.get_client_https(False)
        http = self.create_client(False, self.config.main_user, False)
        self._check_access(
            unexpected, "Deny < 1.2 https", True, lambda: https.get_object(Bucket=deny, Key=key)["Body"].read()
        )
        self._check_access(
            unexpected, "Deny < 1.2 http", False, lambda: http.get_object(Bucket=deny, Key=key)["Body"].read()
        )
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_request_object_tag(self):
        client = self.get_client()
        bucket_name = self._create_object_bucket_with(
            client,
            89,
            "existing",
            ["s3:PutObject", "s3:PutObjectTagging"],
            {"StringEquals": {"s3:RequestObjectTag/project": "a"}},
        )
        unexpected = []
        alt_client = self.get_alt_client()
        for tagging in ["project=a", "project=a&team=x", "project=b", "team=a"]:
            self._check_access(
                unexpected,
                f"PutObject {tagging}",
                tagging.startswith("project=a"),
                lambda: alt_client.put_object(Bucket=bucket_name, Key=tagging, Body=b"x", Tagging=tagging),
            )
        self._check_access(
            unexpected,
            "PutObject 태그 없음",
            False,
            lambda: alt_client.put_object(Bucket=bucket_name, Key="no-tag", Body=b"x"),
        )
        for value, allowed in [("a", True), ("b", False)]:
            self._check_access(
                unexpected,
                f"PutObjectTagging project={value}",
                allowed,
                lambda: alt_client.put_object_tagging(
                    Bucket=bucket_name, Key="existing", Tagging={"TagSet": [{"Key": "project", "Value": value}]}
                ),
            )
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_storage_class(self):
        client = self.get_client()
        bucket_name = self._create_object_bucket_with(
            client, 90, "existing", "s3:PutObject", {"StringEquals": {"s3:x-amz-storage-class": "STANDARD"}}
        )
        unexpected = []
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "STANDARD",
            True,
            lambda: alt_client.put_object(Bucket=bucket_name, Key="standard", Body=b"x", StorageClass="STANDARD"),
        )
        self._check_access(
            unexpected,
            "STANDARD_IA",
            False,
            lambda: alt_client.put_object(Bucket=bucket_name, Key="ia", Body=b"x", StorageClass="STANDARD_IA"),
        )
        self._check_access(
            unexpected, "헤더 없음", False, lambda: alt_client.put_object(Bucket=bucket_name, Key="none", Body=b"x")
        )
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_existing_tag_other_actions(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 91, "BucketOwnerEnforced")
        for key in ["public", "private"]:
            client.put_object(Bucket=bucket_name, Key=key, Body=b"x", Tagging=f"security={key}")
        condition = {"StringEquals": {"s3:ExistingObjectTag/security": "public"}}
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow",
                ["s3:GetObjectAcl", "s3:GetObjectTagging", "s3:DeleteObjectTagging"],
                utils.make_arn_resource(f"{bucket_name}/*"),
                condition=condition,
            ),
        )

        unexpected = []
        alt_client = self.get_alt_client()
        for key in ["public", "private"]:
            allowed = key == "public"
            self._check_access(
                unexpected,
                f"GetObjectAcl {key}",
                allowed,
                lambda: alt_client.get_object_acl(Bucket=bucket_name, Key=key),
            )
            self._check_access(
                unexpected,
                f"GetObjectTagging {key}",
                allowed,
                lambda: alt_client.get_object_tagging(Bucket=bucket_name, Key=key),
            )
        self._check_access(
            unexpected,
            "DeleteObjectTagging private",
            False,
            lambda: alt_client.delete_object_tagging(Bucket=bucket_name, Key="private"),
        )
        self._check_access(
            unexpected,
            "DeleteObjectTagging public",
            True,
            lambda: alt_client.delete_object_tagging(Bucket=bucket_name, Key="public"),
        )
        assert unexpected == []
        assert len(client.get_object_tagging(Bucket=bucket_name, Key="public")["TagSet"]) == 0

        # DeleteObject 에는 기존 태그 조건을 쓸 수 없다
        self._assert_malformed_policy(
            client,
            bucket_name,
            self._policy_document(
                self._statement(
                    "Allow", "s3:DeleteObject", utils.make_arn_resource(f"{bucket_name}/*"), condition=condition
                )
            ),
        )

    # endregion

    # region 액션 매핑 (AWS 실측 기준)

    def _post_anonymous(self, bucket_name: str, key: str):
        """서명 없이 POST 폼으로 key 를 올린다"""
        return net_utils.post_upload(self.create_url(bucket_name), {"key": key}, FormFile(key, "text/plain", "x"))

    @pytest.mark.tag("Action")
    def test_bucket_policy_version_tagging_actions(self):
        key = "test_bucket_policy_version_tagging_actions"
        client = self.get_client()
        tagging = {"TagSet": [{"Key": "a", "Value": "x"}]}
        unexpected = []
        # 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다.
        # 버킷마다 버전이 둘인 오브젝트를 넣고 예전 버전 ID 를 모은다
        buckets = []
        version_ids = []
        for actions in [
            ["s3:GetObjectTagging", "s3:PutObjectTagging", "s3:GetObjectAcl"],
            ["s3:GetObjectVersionTagging", "s3:PutObjectVersionTagging", "s3:GetObjectVersionAcl"],
        ]:
            bucket_name = self.create_bucket(client, 92)
            self.check_configure_versioning_retry(bucket_name, "Enabled")
            version_ids.append(client.put_object(Bucket=bucket_name, Key=key, Tagging="a=1", Body=b"1")["VersionId"])
            client.put_object(Bucket=bucket_name, Key=key, Tagging="a=2", Body=b"2")
            self._put_policy(
                client, bucket_name, self._statement("Allow", actions, utils.make_arn_resource(f"{bucket_name}/*"))
            )
            buckets.append(bucket_name)

        self._wait_policy_propagation()
        # 버전을 지정하지 않은 태그 액션만 허용하면 버전 지정 요청은 거부된다
        plain = buckets[0]
        plain_version = version_ids[0]
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected, "GetObjectTagging", True, lambda: alt_client.get_object_tagging(Bucket=plain, Key=key)
        )
        self._check_access(unexpected, "GetObjectAcl", True, lambda: alt_client.get_object_acl(Bucket=plain, Key=key))
        self._check_access(
            unexpected,
            "GetObjectTagging version",
            False,
            lambda: alt_client.get_object_tagging(Bucket=plain, Key=key, VersionId=plain_version),
        )
        self._check_access(
            unexpected,
            "PutObjectTagging version",
            False,
            lambda: alt_client.put_object_tagging(Bucket=plain, Key=key, VersionId=plain_version, Tagging=tagging),
        )
        self._check_access(
            unexpected,
            "GetObjectAcl version",
            False,
            lambda: alt_client.get_object_acl(Bucket=plain, Key=key, VersionId=plain_version),
        )

        # 버전 액션만 허용하면 반대가 된다. AWS 는 같은 연결에서 앞 버킷의 판정을 이어 쓸 수 있어 새 클라이언트로 본다
        version = buckets[1]
        version_id = version_ids[1]
        version_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "GetObjectVersionTagging",
            True,
            lambda: version_client.get_object_tagging(Bucket=version, Key=key, VersionId=version_id),
        )
        self._check_access(
            unexpected,
            "PutObjectVersionTagging",
            True,
            lambda: version_client.put_object_tagging(Bucket=version, Key=key, VersionId=version_id, Tagging=tagging),
        )
        self._check_access(
            unexpected,
            "GetObjectVersionAcl",
            True,
            lambda: version_client.get_object_acl(Bucket=version, Key=key, VersionId=version_id),
        )
        self._check_access(
            unexpected,
            "GetObjectTagging (버전 액션만)",
            False,
            lambda: version_client.get_object_tagging(Bucket=version, Key=key),
        )
        self._check_access(
            unexpected,
            "GetObjectAcl (버전 액션만)",
            False,
            lambda: version_client.get_object_acl(Bucket=version, Key=key),
        )
        assert unexpected == []

        tag_set = client.get_object_tagging(Bucket=version, Key=key, VersionId=version_id)["TagSet"]
        assert len(tag_set) == 1
        assert tag_set[0]["Value"] == "x"
        assert client.get_object_tagging(Bucket=version, Key=key)["TagSet"][0]["Value"] == "2"

    @pytest.mark.tag("Action")
    def test_bucket_policy_object_acl_actions(self):
        key = "test_bucket_policy_object_acl_actions"
        client = self.get_client()
        unexpected = []
        # 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다
        buckets = []
        for actions in [["s3:PutObject"], ["s3:GetObjectAcl", "s3:PutObjectAcl"]]:
            bucket_name = self.create_bucket(client, 93, "BucketOwnerPreferred")
            client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
            self._put_policy(
                client, bucket_name, self._statement("Allow", actions, utils.make_arn_resource(f"{bucket_name}/*"))
            )
            buckets.append(bucket_name)

        self._wait_policy_propagation()
        # PutObject 만 있어도 bucket-owner-full-control ACL 헤더를 붙인 업로드는 되고, ACL 액션은 거부된다
        put = buckets[0]
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected, "PutObject", True, lambda: alt_client.put_object(Bucket=put, Key="plain", Body=b"x")
        )
        self._check_access(
            unexpected,
            "PutObject x-amz-acl",
            True,
            lambda: alt_client.put_object(Bucket=put, Key="acl", ACL="bucket-owner-full-control", Body=b"x"),
        )
        self._check_access(
            unexpected,
            "PutObjectAcl",
            False,
            lambda: alt_client.put_object_acl(Bucket=put, Key=key, ACL="private"),
        )
        self._check_access(unexpected, "GetObjectAcl", False, lambda: alt_client.get_object_acl(Bucket=put, Key=key))

        # ACL 액션만 허용. 앞 버킷과 연결을 나누려고 새 클라이언트로 본다
        acl_bucket = buckets[1]
        acl_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "GetObject (ACL 액션만)",
            False,
            lambda: acl_client.get_object(Bucket=acl_bucket, Key=key)["Body"].read(),
        )
        self._check_access(
            unexpected,
            "GetObjectAcl (ACL 액션만)",
            True,
            lambda: acl_client.get_object_acl(Bucket=acl_bucket, Key=key),
        )
        self._check_access(
            unexpected,
            "PutObjectAcl (ACL 액션만)",
            True,
            lambda: acl_client.put_object_acl(Bucket=acl_bucket, Key=key, ACL="private"),
        )
        assert unexpected == []

        # canned ACL 의 FULL_CONTROL 은 요청한 사용자에게 주어지므로, 이제 ACL 로 읽을 수 있다
        grants = client.get_object_acl(Bucket=acl_bucket, Key=key)["Grants"]
        assert len(grants) == 1
        assert grants[0]["Grantee"]["ID"] == self.config.alt_user.id
        assert grants[0]["Permission"] == "FULL_CONTROL"
        assert self.get_body(self.get_alt_client().get_object(Bucket=acl_bucket, Key=key)) == "content"

    @pytest.mark.tag("Action")
    def test_bucket_policy_upload_part_copy(self):
        key = "test_bucket_policy_upload_part_copy"
        client = self.get_client()
        source = self.create_bucket(client, 94)
        no_policy_source = self.create_bucket(client, 94)
        target = self.create_bucket(client, 94, "BucketOwnerEnforced")
        for bucket_name in [source, no_policy_source]:
            client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self._put_policy(
            client, source, self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{source}/*"))
        )
        self._put_policy(
            client, target, self._statement("Allow", "s3:PutObject", utils.make_arn_resource(f"{target}/*"))
        )

        alt_client = self.get_alt_client()
        upload_id = alt_client.create_multipart_upload(Bucket=target, Key=key)["UploadId"]
        # 원본은 GetObject, 대상은 PutObject 가 있어야 한다
        self._assert_denied(
            lambda: alt_client.upload_part_copy(
                Bucket=target,
                Key=key,
                CopySource={"Bucket": no_policy_source, "Key": key},
                UploadId=upload_id,
                PartNumber=1,
            )
        )
        e_tag = alt_client.upload_part_copy(
            Bucket=target, Key=key, CopySource={"Bucket": source, "Key": key}, UploadId=upload_id, PartNumber=1
        )["CopyPartResult"]["ETag"]
        alt_client.complete_multipart_upload(
            Bucket=target,
            Key=key,
            UploadId=upload_id,
            MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": e_tag}]},
        )
        assert self.get_body(client.get_object(Bucket=target, Key=key)) == "content"

        # 원본에 GetObject 가 있어도 대상에 PutObject 가 없으면 거부된다
        other_upload_id = client.create_multipart_upload(Bucket=source, Key="target")["UploadId"]
        self._assert_denied(
            lambda: alt_client.upload_part_copy(
                Bucket=source,
                Key="target",
                CopySource={"Bucket": source, "Key": key},
                UploadId=other_upload_id,
                PartNumber=1,
            )
        )
        client.abort_multipart_upload(Bucket=source, Key="target", UploadId=other_upload_id)

    @pytest.mark.tag("Action")
    def test_bucket_policy_complete_multipart(self):
        client = self.get_client()
        # 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다.
        # 업로드는 모두 소유자가 시작한다
        put = self.create_bucket(client, 95, "BucketOwnerEnforced")
        upload_id = client.create_multipart_upload(Bucket=put, Key="owner")["UploadId"]
        self._put_policy(client, put, self._statement("Allow", "s3:PutObject", utils.make_arn_resource(f"{put}/*")))
        abort = self.create_bucket(client, 95, "BucketOwnerEnforced")
        abort_id = client.create_multipart_upload(Bucket=abort, Key="abort")["UploadId"]
        self._put_policy(
            client, abort, self._statement("Allow", "s3:AbortMultipartUpload", utils.make_arn_resource(f"{abort}/*"))
        )

        self._wait_policy_propagation()
        unexpected = []
        alt_client = self.get_alt_client()
        # 다른 사용자가 시작한 업로드도 PutObject 로 파트 업로드와 완료를 할 수 있다
        e_tag = alt_client.upload_part(Bucket=put, Key="owner", UploadId=upload_id, PartNumber=1, Body=b"x")["ETag"]
        # 중단은 s3:AbortMultipartUpload 가 필요하다
        self._check_access(
            unexpected,
            "AbortMultipartUpload (PutObject 만)",
            False,
            lambda: alt_client.abort_multipart_upload(Bucket=put, Key="owner", UploadId=upload_id),
        )
        self._check_access(
            unexpected,
            "CompleteMultipartUpload",
            True,
            lambda: alt_client.complete_multipart_upload(
                Bucket=put,
                Key="owner",
                UploadId=upload_id,
                MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": e_tag}]},
            ),
        )

        # 앞 버킷과 연결을 나누려고 새 클라이언트로 본다
        abort_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "UploadPart (Abort 만)",
            False,
            lambda: abort_client.upload_part(Bucket=abort, Key="abort", UploadId=abort_id, PartNumber=1, Body=b"x"),
        )
        self._check_access(
            unexpected,
            "AbortMultipartUpload",
            True,
            lambda: abort_client.abort_multipart_upload(Bucket=abort, Key="abort", UploadId=abort_id),
        )
        assert unexpected == []
        assert self.get_body(client.get_object(Bucket=put, Key="owner")) == "x"

    @pytest.mark.tag("Action")
    def test_bucket_policy_get_object_attributes(self):
        key = "test_bucket_policy_get_object_attributes"
        client = self.get_client()
        unexpected = []
        # 허용 액션과 GetObjectAttributes 가 되는지. s3:GetObject 와 s3:GetObjectAttributes 가 모두 있어야 한다
        for actions, allowed in [
            (["s3:GetObject"], False),
            (["s3:GetObjectAttributes"], False),
            (["s3:GetObject", "s3:GetObjectAttributes"], True),
        ]:
            bucket_name = self._create_object_bucket_with(client, 96, key, actions, None)
            alt_client = self.get_alt_client()
            self._check_access(
                unexpected,
                f"GetObjectAttributes {actions}",
                allowed,
                lambda: alt_client.get_object_attributes(
                    Bucket=bucket_name, Key=key, ObjectAttributes=["ETag", "ObjectSize"]
                ),
            )
        assert unexpected == []

    @pytest.mark.tag("Version")
    def test_bucket_policy_get_object_version_attributes(self):
        key = "test_bucket_policy_get_object_version_attributes"
        client = self.get_client()
        unexpected = []
        # 버전을 지정하면 s3:GetObjectVersion 과 s3:GetObjectVersionAttributes 가 모두 있어야 하고,
        # 지정하지 않으면 s3:GetObject 와 s3:GetObjectAttributes 가 모두 있어야 한다.
        # 각 항목: 허용 액션, 버전 없이 되는지, 버전을 지정하면 되는지
        cases = [
            (["s3:GetObject", "s3:GetObjectAttributes"], True, False),
            (["s3:GetObjectVersion", "s3:GetObjectVersionAttributes"], False, True),
            (["s3:GetObject", "s3:GetObjectAttributes", "s3:GetObjectVersion"], True, False),
            (["s3:GetObject", "s3:GetObjectAttributes", "s3:GetObjectVersionAttributes"], True, False),
        ]
        # 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다
        buckets = []
        version_ids = []
        for actions, _, _ in cases:
            bucket_name = self.create_bucket(client, 129)
            self.check_configure_versioning_retry(bucket_name, "Enabled")
            version_ids.append(client.put_object(Bucket=bucket_name, Key=key, Body=b"content")["VersionId"])
            self._put_policy(
                client, bucket_name, self._statement("Allow", actions, utils.make_arn_resource(f"{bucket_name}/*"))
            )
            buckets.append(bucket_name)
        self._wait_policy_propagation()
        for (actions, plain, version), bucket_name, version_id in zip(cases, buckets, version_ids):
            # AWS 는 같은 연결에서 앞 버킷의 판정을 이어 쓸 수 있어 버킷마다 새 클라이언트로 본다
            alt_client = self.get_alt_client()
            self._check_access(
                unexpected,
                f"{actions} 버전 없음",
                plain,
                lambda b=bucket_name, c=alt_client: c.get_object_attributes(Bucket=b, Key=key, ObjectAttributes=["ETag"]),
            )
            self._check_access(
                unexpected,
                f"{actions} 버전 지정",
                version,
                lambda b=bucket_name, v=version_id, c=alt_client: c.get_object_attributes(
                    Bucket=b, Key=key, VersionId=v, ObjectAttributes=["ETag"]
                ),
            )
        assert unexpected == []

    @pytest.mark.tag("Action")
    def test_bucket_policy_get_object_attributes_missing_key(self):
        key = "test_bucket_policy_get_object_attributes_missing_key"
        client = self.get_client()
        actions = ["s3:GetObject", "s3:GetObjectAttributes"]
        # 없는 키는 s3:ListBucket 이 없으면 403, 있으면 404 다
        without_list = self._create_object_bucket_with(client, 130, key, actions, None)
        with_list = self.create_bucket(client, 130, "BucketOwnerEnforced")
        self._put_policy(
            client,
            with_list,
            self._statement("Allow", actions, utils.make_arn_resource(f"{with_list}/*")),
            self._statement("Allow", "s3:ListBucket", utils.make_arn_resource(with_list)),
        )
        self._wait_policy_propagation()

        unexpected = []
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "ListBucket 없음",
            False,
            lambda: alt_client.get_object_attributes(Bucket=without_list, Key="not-exist", ObjectAttributes=["ETag"]),
        )
        assert unexpected == []
        list_client = self.get_alt_client()
        self.assert_client_error(
            lambda: list_client.get_object_attributes(Bucket=with_list, Key="not-exist", ObjectAttributes=["ETag"]),
            404,
            md.NO_SUCH_KEY,
        )

    @pytest.mark.tag("Action")
    def test_bucket_policy_bucket_config_actions_more(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 97, "BucketOwnerPreferred")
        actions = [
            "s3:GetLifecycleConfiguration",
            "s3:PutLifecycleConfiguration",
            "s3:GetEncryptionConfiguration",
            "s3:PutEncryptionConfiguration",
            "s3:GetBucketObjectLockConfiguration",
            "s3:PutBucketAcl",
        ]
        self._put_policy(client, bucket_name, self._statement("Allow", actions, utils.make_arn_resource(bucket_name)))

        alt_client = self.get_alt_client()
        self.assert_client_error(
            lambda: alt_client.get_bucket_lifecycle_configuration(Bucket=bucket_name),
            404,
            md.NO_SUCH_LIFECYCLE_CONFIGURATION,
        )
        alt_client.put_bucket_lifecycle_configuration(
            Bucket=bucket_name,
            LifecycleConfiguration={
                "Rules": [{"ID": "expire", "Filter": {"Prefix": "tmp/"}, "Status": "Enabled", "Expiration": {"Days": 1}}]
            },
        )
        # 수명주기 삭제는 PutLifecycleConfiguration 으로 판정한다
        alt_client.delete_bucket_lifecycle(Bucket=bucket_name)

        alt_client.put_bucket_encryption(
            Bucket=bucket_name,
            ServerSideEncryptionConfiguration={
                "Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]
            },
        )
        rules = alt_client.get_bucket_encryption(Bucket=bucket_name)["ServerSideEncryptionConfiguration"]["Rules"]
        assert rules[0]["ApplyServerSideEncryptionByDefault"]["SSEAlgorithm"] == "AES256"
        alt_client.delete_bucket_encryption(Bucket=bucket_name)

        self.assert_client_error(
            lambda: alt_client.get_object_lock_configuration(Bucket=bucket_name),
            404,
            md.OBJECT_LOCK_CONFIGURATION_NOT_FOUND_ERROR,
        )

        # 허용하지 않은 액션
        self._assert_denied(lambda: alt_client.get_bucket_acl(Bucket=bucket_name))
        self._assert_denied(
            lambda: alt_client.put_object_lock_configuration(
                Bucket=bucket_name, ObjectLockConfiguration={"ObjectLockEnabled": "Enabled"}
            )
        )
        self._assert_denied(lambda: alt_client.get_bucket_website(Bucket=bucket_name))

        # canned ACL 의 FULL_CONTROL 은 요청한 사용자에게 주어진다
        alt_client.put_bucket_acl(Bucket=bucket_name, ACL="private")
        grants = client.get_bucket_acl(Bucket=bucket_name)["Grants"]
        assert len(grants) == 1
        assert grants[0]["Grantee"]["ID"] == self.config.alt_user.id
        assert grants[0]["Permission"] == "FULL_CONTROL"

    @pytest.mark.tag("Action")
    def test_bucket_policy_manage_policy_by_other(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 98)
        policy = self._policy_document(
            self._statement(
                "Allow",
                ["s3:GetBucketPolicy", "s3:PutBucketPolicy", "s3:DeleteBucketPolicy"],
                utils.make_arn_resource(bucket_name),
            )
        )
        client.put_bucket_policy(Bucket=bucket_name, Policy=policy)
        stored = client.get_bucket_policy(Bucket=bucket_name)["Policy"]

        # 버킷 소유자가 아닌 사용자는 정책 권한을 받아도 405 MethodNotAllowed 다
        alt_client = self.get_alt_client()
        self.assert_client_error(lambda: alt_client.get_bucket_policy(Bucket=bucket_name), 405, md.METHOD_NOT_ALLOWED)
        self.assert_client_error(
            lambda: alt_client.put_bucket_policy(Bucket=bucket_name, Policy=policy), 405, md.METHOD_NOT_ALLOWED
        )
        self.assert_client_error(
            lambda: alt_client.delete_bucket_policy(Bucket=bucket_name), 405, md.METHOD_NOT_ALLOWED
        )
        assert json.loads(client.get_bucket_policy(Bucket=bucket_name)["Policy"]) == json.loads(stored)

    @pytest.mark.tag("Action")
    def test_bucket_policy_presigned(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 99)
        for key in ["allow/a", "deny/a"]:
            client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*")),
            self._statement("Deny", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/deny/*"), principal="*"),
        )

        # presigned URL 에도 서명한 사용자 기준으로 정책이 적용된다
        unexpected = []
        now = datetime.now(timezone.utc)
        alt_user = self.config.alt_user
        main_user = self.config.main_user
        self._check_result(
            unexpected, "alt allow/a", True, 200, self._presigned_get(alt_user, bucket_name, "allow/a", now)
        )
        self._check_result(
            unexpected, "alt deny/a", False, 200, self._presigned_get(alt_user, bucket_name, "deny/a", now)
        )
        self._check_result(
            unexpected, "owner deny/a", False, 200, self._presigned_get(main_user, bucket_name, "deny/a", now)
        )
        self._check_result(
            unexpected, "owner allow/a", True, 200, self._presigned_get(main_user, bucket_name, "allow/a", now)
        )
        assert unexpected == []

    @pytest.mark.tag("Action")
    def test_bucket_policy_post_object(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 100)
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:PutObject", utils.make_arn_resource(f"{bucket_name}/public/*"), principal="*"),
            self._statement("Deny", "s3:PutObject", utils.make_arn_resource(f"{bucket_name}/deny/*"), principal="*"),
        )

        # POST 업로드에도 정책이 적용된다
        unexpected = []
        main_user = self.config.main_user
        alt_user = self.config.alt_user
        self._check_result(unexpected, "owner allow/a", True, 204, self._post_as(main_user, bucket_name, "allow/a"))
        self._check_result(unexpected, "owner deny/a", False, 204, self._post_as(main_user, bucket_name, "deny/a"))
        self._check_result(
            unexpected, "anonymous public/a", True, 204, self._post_anonymous(bucket_name, "public/a")
        )
        self._check_result(
            unexpected, "anonymous private/a", False, 204, self._post_anonymous(bucket_name, "private/a")
        )
        self._check_result(unexpected, "alt public/a", True, 204, self._post_as(alt_user, bucket_name, "public/b"))
        assert unexpected == []

    # endregion

    # region Object Lock (AWS 실측 기준)
    # 정리 단계는 보존·Legal Hold 를 풀지 않으므로, 테스트가 끝나면 _unlock_all 로 직접 지운다.
    # COMPLIANCE 는 지울 수 없으므로 쓰지 않는다. Object Lock 헤더를 붙인 PutObject 는 체크섬 헤더가 있어야 한다.

    def _create_lock_bucket(self, client, test_id: int) -> str:
        """Object Lock 을 켠 새 버킷"""
        bucket_name = self.get_new_bucket_name(test_id)
        self._do_create_bucket(client, bucket_name, ObjectLockEnabledForBucket=True)
        return bucket_name

    def _put_locked_object(self, client, bucket_name: str, key: str) -> None:
        """소유자가 GOVERNANCE 보존(하루)을 걸어 올린 오브젝트"""
        client.put_object(
            Bucket=bucket_name,
            Key=key,
            Body=b"content",
            ObjectLockMode="GOVERNANCE",
            ObjectLockRetainUntilDate=self.get_expired_date_instant(datetime.now(timezone.utc), 1),
            ChecksumAlgorithm="CRC32",
        )

    @staticmethod
    def _unlock_all(client, bucket_name: str) -> None:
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

    @pytest.mark.tag("ObjectLock")
    def test_bucket_policy_object_lock_actions(self):
        key = "testBucketPolicyObjectLockActions"
        client = self.get_client()
        # 정책마다 버킷을 따로 만든다
        read = self._create_lock_bucket(client, 101)
        write = self._create_lock_bucket(client, 101)
        try:
            for bucket_name in [read, write]:
                self._put_locked_object(client, bucket_name, key)
                client.put_object_legal_hold(Bucket=bucket_name, Key=key, LegalHold={"Status": "OFF"})
            self._put_policy(
                client,
                read,
                self._statement(
                    "Allow",
                    ["s3:GetObjectRetention", "s3:GetObjectLegalHold"],
                    utils.make_arn_resource(f"{read}/*"),
                ),
            )
            self._put_policy(
                client,
                write,
                self._statement(
                    "Allow",
                    ["s3:PutObjectRetention", "s3:PutObjectLegalHold"],
                    utils.make_arn_resource(f"{write}/*"),
                ),
            )

            unexpected = []
            extended = self.get_expired_date_instant(datetime.now(timezone.utc), 2)
            self._wait_policy_propagation()
            for bucket_name in [read, write]:
                # 버킷마다 새 클라이언트로 본다(AWS 는 같은 연결에서 앞 판정을 이어 쓸 수 있다)
                alt_client = self.get_alt_client()
                can_read = bucket_name == read
                label = "Get 허용 " if can_read else "Put 허용 "
                self._check_access(
                    unexpected,
                    label + "GetObjectRetention",
                    can_read,
                    lambda b=bucket_name, c=alt_client: c.get_object_retention(Bucket=b, Key=key),
                )
                self._check_access(
                    unexpected,
                    label + "GetObjectLegalHold",
                    can_read,
                    lambda b=bucket_name, c=alt_client: c.get_object_legal_hold(Bucket=b, Key=key),
                )
                self._check_access(
                    unexpected,
                    label + "PutObjectLegalHold ON",
                    not can_read,
                    lambda b=bucket_name, c=alt_client: c.put_object_legal_hold(
                        Bucket=b, Key=key, LegalHold={"Status": "ON"}
                    ),
                )
                # 보존 기한 연장은 우회 권한이 없어도 된다
                self._check_access(
                    unexpected,
                    label + "PutObjectRetention 연장",
                    not can_read,
                    lambda b=bucket_name, c=alt_client: c.put_object_retention(
                        Bucket=b, Key=key, Retention={"Mode": "GOVERNANCE", "RetainUntilDate": extended}
                    ),
                )
            assert unexpected == []
            assert client.get_object_legal_hold(Bucket=write, Key=key)["LegalHold"]["Status"] == "ON"
        finally:
            self._unlock_all(client, read)
            self._unlock_all(client, write)

    @pytest.mark.tag("ObjectLock")
    def test_bucket_policy_object_lock_conditions(self):
        client = self.get_client()
        unexpected = []
        one_day = self.get_expired_date_instant(datetime.now(timezone.utc), 1)
        three_days = self.get_expired_date_instant(datetime.now(timezone.utc), 3)
        buckets = []
        try:
            # 보존 모드: GOVERNANCE 만 허용하면 보존 헤더가 없는 업로드는 키가 없어 맞지 않는다
            mode = self._create_lock_bucket(client, 102)
            buckets.append(mode)
            self._put_policy(
                client,
                mode,
                self._statement(
                    "Allow",
                    ["s3:PutObject", "s3:PutObjectRetention"],
                    utils.make_arn_resource(f"{mode}/*"),
                    condition={"StringEquals": {"s3:object-lock-mode": "GOVERNANCE"}},
                ),
            )

            # Legal Hold: OFF 만 허용
            legal_hold = self._create_lock_bucket(client, 102)
            buckets.append(legal_hold)
            self._put_policy(
                client,
                legal_hold,
                self._statement(
                    "Allow",
                    ["s3:PutObject", "s3:PutObjectLegalHold"],
                    utils.make_arn_resource(f"{legal_hold}/*"),
                    condition={"StringEquals": {"s3:object-lock-legal-hold": "OFF"}},
                ),
            )

            # 보존 기한: 이틀 뒤보다 이른 기한만 허용
            until = self._create_lock_bucket(client, 102)
            buckets.append(until)
            two_days = self.get_expired_date_instant(datetime.now(timezone.utc), 2)
            self._put_policy(
                client,
                until,
                self._statement(
                    "Allow",
                    ["s3:PutObject", "s3:PutObjectRetention"],
                    utils.make_arn_resource(f"{until}/*"),
                    condition={
                        "DateLessThan": {
                            "s3:object-lock-retain-until-date": two_days.isoformat().replace("+00:00", "Z")
                        }
                    },
                ),
            )

            # 남은 보존 일수: 5일 이하만 허용
            remaining = self._create_lock_bucket(client, 102)
            buckets.append(remaining)
            self._put_locked_object(client, remaining, "locked")
            self._put_policy(
                client,
                remaining,
                self._statement(
                    "Allow",
                    "s3:PutObjectRetention",
                    utils.make_arn_resource(f"{remaining}/*"),
                    condition={"NumericLessThanEquals": {"s3:object-lock-remaining-retention-days": "5"}},
                ),
            )

            # 버킷마다 새 클라이언트로 본다(AWS 는 같은 연결에서 앞 판정을 이어 쓸 수 있다)
            self._wait_policy_propagation()
            mode_client = self.get_alt_client()
            self._check_access(
                unexpected,
                "mode GOVERNANCE",
                True,
                lambda: mode_client.put_object(
                    Bucket=mode,
                    Key="governance",
                    Body=b"x",
                    ObjectLockMode="GOVERNANCE",
                    ObjectLockRetainUntilDate=one_day,
                    ChecksumAlgorithm="CRC32",
                ),
            )
            self._check_access(
                unexpected, "mode 없음", False, lambda: mode_client.put_object(Bucket=mode, Key="none", Body=b"x")
            )

            legal_hold_client = self.get_alt_client()
            self._check_access(
                unexpected,
                "legal-hold OFF",
                True,
                lambda: legal_hold_client.put_object(
                    Bucket=legal_hold, Key="off", Body=b"x", ObjectLockLegalHoldStatus="OFF", ChecksumAlgorithm="CRC32"
                ),
            )
            self._check_access(
                unexpected,
                "legal-hold ON",
                False,
                lambda: legal_hold_client.put_object(
                    Bucket=legal_hold, Key="on", Body=b"x", ObjectLockLegalHoldStatus="ON", ChecksumAlgorithm="CRC32"
                ),
            )
            self._check_access(
                unexpected,
                "legal-hold 없음",
                False,
                lambda: legal_hold_client.put_object(Bucket=legal_hold, Key="none", Body=b"x"),
            )

            until_client = self.get_alt_client()
            self._check_access(
                unexpected,
                "retain-until 하루 뒤",
                True,
                lambda: until_client.put_object(
                    Bucket=until,
                    Key="one",
                    Body=b"x",
                    ObjectLockMode="GOVERNANCE",
                    ObjectLockRetainUntilDate=one_day,
                    ChecksumAlgorithm="CRC32",
                ),
            )
            self._check_access(
                unexpected,
                "retain-until 사흘 뒤",
                False,
                lambda: until_client.put_object(
                    Bucket=until,
                    Key="three",
                    Body=b"x",
                    ObjectLockMode="GOVERNANCE",
                    ObjectLockRetainUntilDate=three_days,
                    ChecksumAlgorithm="CRC32",
                ),
            )

            remaining_client = self.get_alt_client()
            self._check_access(
                unexpected,
                "remaining-retention-days 3",
                True,
                lambda: remaining_client.put_object_retention(
                    Bucket=remaining, Key="locked", Retention={"Mode": "GOVERNANCE", "RetainUntilDate": three_days}
                ),
            )
            ten_days = self.get_expired_date_instant(datetime.now(timezone.utc), 10)
            self._check_access(
                unexpected,
                "remaining-retention-days 10",
                False,
                lambda: remaining_client.put_object_retention(
                    Bucket=remaining, Key="locked", Retention={"Mode": "GOVERNANCE", "RetainUntilDate": ten_days}
                ),
            )
            assert unexpected == []
        finally:
            for bucket_name in buckets:
                self._unlock_all(client, bucket_name)

    @pytest.mark.tag("ObjectLock")
    def test_bucket_policy_bypass_governance(self):
        key = "testBucketPolicyBypassGovernance"
        client = self.get_client()
        # 정책마다 버킷을 따로 만든다. 우회 권한이 없는 버킷과 있는 버킷
        no_bypass = self._create_lock_bucket(client, 103)
        bypass = self._create_lock_bucket(client, 103)
        try:
            version_ids = []
            for bucket_name in [no_bypass, bypass]:
                self._put_locked_object(client, bucket_name, key)
                version_ids.append(client.head_object(Bucket=bucket_name, Key=key)["VersionId"])
            actions = ["s3:DeleteObjectVersion", "s3:PutObjectRetention"]
            self._put_policy(
                client, no_bypass, self._statement("Allow", actions, utils.make_arn_resource(f"{no_bypass}/*"))
            )
            self._put_policy(
                client,
                bypass,
                self._statement(
                    "Allow", actions + ["s3:BypassGovernanceRetention"], utils.make_arn_resource(f"{bypass}/*")
                ),
            )

            unexpected = []
            one_hour = datetime.now(timezone.utc) + timedelta(hours=1)
            self._wait_policy_propagation()
            for i in range(2):
                # 버킷마다 새 클라이언트로 본다(AWS 는 같은 연결에서 앞 판정을 이어 쓸 수 있다)
                alt_client = self.get_alt_client()
                bucket_name = no_bypass if i == 0 else bypass
                version_id = version_ids[i]
                can_bypass = i == 1
                label = "우회 권한 있음 " if can_bypass else "우회 권한 없음 "
                # 우회 헤더가 없으면 보존 중인 버전은 누구도 지울 수 없다
                self._check_access(
                    unexpected,
                    label + "DeleteObject version",
                    False,
                    lambda b=bucket_name, v=version_id, c=alt_client: c.delete_object(Bucket=b, Key=key, VersionId=v),
                )
                self._check_access(
                    unexpected,
                    label + "PutObjectRetention 단축 + 우회",
                    can_bypass,
                    lambda b=bucket_name, v=version_id, c=alt_client: c.put_object_retention(
                        Bucket=b,
                        Key=key,
                        VersionId=v,
                        BypassGovernanceRetention=True,
                        Retention={"Mode": "GOVERNANCE", "RetainUntilDate": one_hour},
                    ),
                )
                self._check_access(
                    unexpected,
                    label + "DeleteObject version + 우회",
                    can_bypass,
                    lambda b=bucket_name, v=version_id, c=alt_client: c.delete_object(
                        Bucket=b, Key=key, VersionId=v, BypassGovernanceRetention=True
                    ),
                )
            assert unexpected == []
            assert client.list_object_versions(Bucket=bypass).get("Versions", []) == []
        finally:
            self._unlock_all(client, no_bypass)
            self._unlock_all(client, bypass)

    # endregion

    # region ACL·익명 (AWS 실측 기준)

    # AWS 가 익명 요청자에게 쓰는 canonical ID
    ANONYMOUS_CANONICAL_ID = "65a011a29cdf8ec533ec3d1ccaae921c"

    @pytest.mark.tag("ACL")
    def test_bucket_policy_deny_overrides_acl_grant(self):
        key = "testBucketPolicyDenyOverridesAclGrant"
        client = self.get_client()
        # ACL 을 쓸 수 있는 버킷에서 서브 사용자에게 버킷 WRITE, 오브젝트 FULL_CONTROL 을 준다
        bucket_name = self.create_bucket_canned_acl(client, 104)
        client.put_bucket_acl(
            Bucket=bucket_name,
            GrantFullControl=f"id={self.config.main_user.id}",
            GrantWrite=f"id={self.config.alt_user.id}",
        )
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content", GrantFullControl=f"id={self.config.alt_user.id}")
        # 정책의 Deny 는 ACL 로 받은 권한보다 앞선다
        self._put_policy(
            client,
            bucket_name,
            self._statement("Deny", ["s3:GetObject", "s3:PutObject"], utils.make_arn_resource(f"{bucket_name}/*")),
        )
        self._wait_policy_propagation()

        unexpected = []
        alt_client = self.get_alt_client()
        self._check_access(unexpected, "GetObject", False, lambda: alt_client.get_object(Bucket=bucket_name, Key=key))
        self._check_access(
            unexpected, "PutObject", False, lambda: alt_client.put_object(Bucket=bucket_name, Key="new", Body=b"x")
        )
        # 거부하지 않은 액션은 ACL 로 된다
        self._check_access(
            unexpected, "GetObjectAcl", True, lambda: alt_client.get_object_acl(Bucket=bucket_name, Key=key)
        )
        assert unexpected == []

    @pytest.mark.tag("Anonymous")
    def test_bucket_policy_anonymous_write(self):
        client = self.get_client()
        # 소유권 설정별로 익명 업로드를 허용한다
        enforced = self.create_bucket(client, 105, "BucketOwnerEnforced", None)
        writer = self.create_bucket_canned_acl(client, 105)
        for bucket_name in [enforced, writer]:
            self._put_policy(
                client,
                bucket_name,
                self._statement("Allow", "s3:PutObject", utils.make_arn_resource(f"{bucket_name}/*"), principal="*"),
            )
        self._wait_policy_propagation()

        unexpected = []
        for bucket_name in [enforced, writer]:
            label = "BucketOwnerEnforced " if bucket_name == enforced else "ObjectWriter "
            public_client = self.get_public_client()
            self._check_access(
                unexpected,
                label + "익명 PutObject",
                True,
                lambda b=bucket_name, c=public_client: c.put_object(Bucket=b, Key="anonymous", Body=b"x"),
            )
            # ObjectWriter 면 익명 사용자가 오브젝트 소유자라서 정책 없이도 읽을 수 있다
            self._check_access(
                unexpected,
                label + "익명 GetObject",
                bucket_name == writer,
                lambda b=bucket_name, c=public_client: c.get_object(Bucket=b, Key="anonymous"),
            )
        assert unexpected == []

        # BucketOwnerEnforced 면 버킷 소유자의 오브젝트가 된다
        owner = client.list_objects_v2(Bucket=enforced, FetchOwner=True)["Contents"][0]["Owner"]
        assert owner["ID"] == self.config.main_user.id
        assert self.get_body(client.get_object(Bucket=enforced, Key="anonymous")) == "x"
        # ObjectWriter 면 버킷 소유자가 아니라 익명 사용자의 오브젝트가 된다(AWS 는 익명 canonical ID)
        writer_owner = client.list_objects_v2(Bucket=writer, FetchOwner=True)["Contents"][0]["Owner"]
        assert writer_owner["ID"] != self.config.main_user.id
        if self.config.is_aws():
            assert writer_owner["ID"] == self.ANONYMOUS_CANONICAL_ID

    @pytest.mark.tag("Anonymous")
    def test_bucket_policy_anonymous_list(self):
        client = self.get_client()
        bucket_name = self.create_bucket_canned_acl(client, 106)
        for key in ["public/a", "private/b"]:
            client.put_object(Bucket=bucket_name, Key=key, Body=b"x")
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow",
                "s3:ListBucket",
                utils.make_arn_resource(bucket_name),
                principal="*",
                condition={"StringLike": {"s3:prefix": "public/*"}},
            ),
        )
        self._wait_policy_propagation()

        unexpected = []
        public_client = self.get_public_client()
        self._check_access(
            unexpected,
            "prefix=public/",
            True,
            lambda: public_client.list_objects_v2(Bucket=bucket_name, Prefix="public/"),
        )
        self._check_access(
            unexpected,
            "prefix=private/",
            False,
            lambda: public_client.list_objects_v2(Bucket=bucket_name, Prefix="private/"),
        )
        self._check_access(unexpected, "prefix 없음", False, lambda: public_client.list_objects_v2(Bucket=bucket_name))
        assert unexpected == []
        keys = self.get_keys(public_client.list_objects_v2(Bucket=bucket_name, Prefix="public/").get("Contents"))
        assert keys == ["public/a"]

    @pytest.mark.tag("Anonymous")
    def test_bucket_policy_deny_anonymous_public_acl(self):
        key = "testBucketPolicyDenyAnonymousPublicAcl"
        client = self.get_client()
        # public-read 오브젝트를 둔 버킷 두 개. 한쪽에만 Deny * 를 건다
        open_bucket = self.create_bucket_canned_acl(client, 107)
        denied = self.create_bucket_canned_acl(client, 107)
        for bucket_name in [open_bucket, denied]:
            client.put_object(Bucket=bucket_name, Key=key, Body=b"content", ACL="public-read")
        self._put_policy(
            client,
            denied,
            self._statement("Deny", "s3:GetObject", utils.make_arn_resource(f"{denied}/*"), principal="*"),
        )
        self._wait_policy_propagation()

        unexpected = []
        public_client = self.get_public_client()
        self._check_access(
            unexpected, "정책 없음 익명", True, lambda: public_client.get_object(Bucket=open_bucket, Key=key)
        )
        # Deny * 는 public-read ACL, 서브 사용자, 소유자 모두를 막는다
        denied_public = self.get_public_client()
        self._check_access(
            unexpected, "Deny * 익명", False, lambda: denied_public.get_object(Bucket=denied, Key=key)
        )
        self._check_access(
            unexpected, "Deny * 서브 사용자", False, lambda: self.get_alt_client().get_object(Bucket=denied, Key=key)
        )
        self._check_access(
            unexpected, "Deny * 소유자", False, lambda: self.get_client().get_object(Bucket=denied, Key=key)
        )
        assert unexpected == []

    # endregion

    # region API 동작·경계값 (AWS 실측 기준)

    POLICY_SIZE_LIMIT = 20480
    """정책 문서 크기 상한(바이트)"""

    def _policy_of_referer(self, bucket_name: str, referer: str) -> str:
        # Java Gson 과 같이 공백 없이 직렬화한다. AWS 는 공백을 뺀 정규화 문서로 크기를 잰다
        statement = self._deny_statement(bucket_name, Condition={"StringEquals": {"aws:Referer": referer}})
        return json.dumps({"Version": "2012-10-17", "Statement": [statement]}, separators=(",", ":"))

    def _policy_of_length(self, bucket_name: str, length: int) -> str:
        """aws:Referer 조건 값 길이를 조절해 정확히 length 바이트인 정책 문서를 만든다"""
        base = len(self._policy_of_referer(bucket_name, "").encode("utf-8"))
        policy = self._policy_of_referer(bucket_name, "x" * (length - base))
        assert len(policy.encode("utf-8")) == length
        return policy

    @staticmethod
    def _stored_policy(client, bucket_name: str):
        return json.loads(client.get_bucket_policy(Bucket=bucket_name)["Policy"])

    @pytest.mark.tag("Overwrite")
    def test_bucket_policy_overwrite(self):
        key = "testBucketPolicyOverwrite"
        client = self.get_client()
        bucket_name = self.create_bucket(client, 108)
        client.put_object(Bucket=bucket_name, Key=key, Body=b"content")
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*")),
        )
        self._wait_policy_propagation()

        unexpected = []
        first_client = self.get_alt_client()
        self._check_access(
            unexpected, "첫 정책 GetObject", True, lambda: first_client.get_object(Bucket=bucket_name, Key=key)
        )

        # 다시 넣으면 문장을 더하는 것이 아니라 정책 전체가 바뀐다
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:PutObject", utils.make_arn_resource(f"{bucket_name}/*")),
        )
        self._wait_policy_propagation()

        stored = self._stored_policy(client, bucket_name)["Statement"]
        assert len(stored) == 1
        assert stored[0]["Action"] == "s3:PutObject"

        second_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "두 번째 정책 PutObject",
            True,
            lambda: second_client.put_object(Bucket=bucket_name, Key="new", Body=b"x"),
        )
        self._check_access(
            unexpected, "두 번째 정책 GetObject", False, lambda: second_client.get_object(Bucket=bucket_name, Key=key)
        )
        assert unexpected == []

    @pytest.mark.tag("ContentMD5")
    def test_bucket_policy_content_md5(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 109)
        policy = self._policy_document(self._deny_statement(bucket_name))

        # botocore 가 Content-MD5 를 바꾸거나 빼지 않았는지 보낸 값을 기록해 확인한다
        sent = []
        client.meta.events.register(
            "before-send.s3.PutBucketPolicy", lambda request, **kwargs: sent.append(request.headers.get("Content-MD5"))
        )

        def _put(md5: str):
            return lambda: client.put_bucket_policy(Bucket=bucket_name, Policy=policy, ContentMD5=md5)

        # 본문과 다른 MD5
        other = utils.get_md5("other")
        self.assert_client_error(_put(other), 400, md.BAD_DIGEST)
        # MD5 형식이 아닌 값
        self.assert_client_error(_put("YWJj"), 400, md.INVALID_DIGEST)
        self.assert_client_error(lambda: client.get_bucket_policy(Bucket=bucket_name), 404, md.NO_SUCH_BUCKET_POLICY)

        # 맞는 MD5 면 저장된다
        correct = utils.get_md5(policy)
        _put(correct)()
        assert self._stored_policy(client, bucket_name) == json.loads(policy)
        # botocore 는 BadDigest 를 재시도해 같은 값을 한 번 더 보낼 수 있으므로 연속 중복은 하나로 본다
        values = [v.decode() if isinstance(v, bytes) else v for v in sent]
        assert [v for i, v in enumerate(values) if i == 0 or v != values[i - 1]] == [other, "YWJj", correct]

    @pytest.mark.tag("Header")
    def test_bucket_policy_confirm_remove_self(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 110)

        # x-amz-confirm-remove-self-bucket-access 를 붙여도 버킷 소유자는 정책을 넣고 바꿀 수 있다
        for confirm in [True, False]:
            policy = self._policy_document(self._deny_statement(bucket_name, Sid=f"confirm-{str(confirm).lower()}"))
            client.put_bucket_policy(Bucket=bucket_name, Policy=policy, ConfirmRemoveSelfBucketAccess=confirm)
            assert self._stored_policy(client, bucket_name) == json.loads(policy)
        client.delete_bucket_policy(Bucket=bucket_name)

    @pytest.mark.tag("Bucket")
    def test_bucket_policy_recreate_bucket(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 111)
        self._put_policy(client, bucket_name, self._deny_statement(bucket_name))
        client.delete_bucket(Bucket=bucket_name)

        # 같은 이름으로 다시 만든 버킷에는 정책이 없다. AWS 는 지운 직후 잠시 409 를 줄 수 있다
        # 다시 만든 버킷은 이미 정리 목록에 있는 이름이라 테스트 뒤에 지워진다
        attempt = 0
        while True:
            try:
                self._do_create_bucket(client, bucket_name)
                break
            except ClientError as e:
                if e.response["ResponseMetadata"]["HTTPStatusCode"] != 409 or attempt >= 30:
                    raise
                attempt += 1
                time.sleep(ACCESS_RETRY_DELAY_SECONDS)
        self.assert_client_error(lambda: client.get_bucket_policy(Bucket=bucket_name), 404, md.NO_SUCH_BUCKET_POLICY)

    @pytest.mark.tag("Max")
    def test_bucket_policy_size_boundary(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 112)

        # 20480 바이트까지 저장된다
        limit = self._policy_of_length(bucket_name, self.POLICY_SIZE_LIMIT)
        client.put_bucket_policy(Bucket=bucket_name, Policy=limit)
        assert self._stored_policy(client, bucket_name) == json.loads(limit)

        # 1 바이트 넘으면 거부된다
        self._assert_malformed_policy(client, bucket_name, self._policy_of_length(bucket_name, self.POLICY_SIZE_LIMIT + 1))

        # 크기는 공백을 뺀 정규화 문서로 잰다. 안쪽·뒤쪽 공백으로 20480 바이트를 넘겨도 저장된다
        spaced = "{" + " " * 500 + limit[1:] + " " * 200
        client.put_bucket_policy(Bucket=bucket_name, Policy=spaced)
        assert self._stored_policy(client, bucket_name) == json.loads(limit)

        # 첫 바이트가 '{' 가 아니면 크기와 상관없이 거부된다
        self._assert_malformed_policy(client, bucket_name, " " + self._policy_of_length(bucket_name, 400))
        assert self._stored_policy(client, bucket_name) == json.loads(limit)

    @pytest.mark.tag("Condition")
    def test_bucket_policy_server_side_encryption(self):
        client = self.get_client()
        # 서브 사용자의 업로드를 허용하고, 암호화 헤더 조건으로 거부하는 문장을 더한다
        not_equals = self.create_bucket(client, 113)
        is_null = self.create_bucket(client, 113)
        conditions = {
            not_equals: {"StringNotEquals": {"s3:x-amz-server-side-encryption": "AES256"}},
            is_null: {"Null": {"s3:x-amz-server-side-encryption": "true"}},
        }
        for bucket_name, condition in conditions.items():
            resource = utils.make_arn_resource(f"{bucket_name}/*")
            self._put_policy(
                client,
                bucket_name,
                self._statement("Allow", "s3:PutObject", resource),
                self._statement("Deny", "s3:PutObject", resource, condition=condition),
            )
        self._wait_policy_propagation()

        unexpected = []
        for bucket_name in conditions:
            label = "StringNotEquals " if bucket_name == not_equals else "Null "
            alt_client = self.get_alt_client()
            self._check_access(
                unexpected,
                label + "AES256",
                True,
                lambda: alt_client.put_object(
                    Bucket=bucket_name, Key="aes256", Body=b"x", ServerSideEncryption="AES256"
                ),
            )
            # 헤더가 없으면 키가 없다. StringNotEquals 는 키가 없어도 참이고, Null true 도 참이다
            self._check_access(
                unexpected,
                label + "헤더 없음",
                False,
                lambda: alt_client.put_object(Bucket=bucket_name, Key="none", Body=b"x"),
            )
        assert unexpected == []

    # endregion

    # region 추가 규칙 (AWS 실측 기준)

    def _create_any_principal_bucket_with(self, client, test_id: int, condition: dict) -> str:
        """모든 주체에 GetObject 를 허용하고 condition 으로 좁히는 정책을 넣은, 오브젝트 k 가 있는 버킷"""
        bucket_name = self.create_bucket_canned_acl(client, test_id)
        client.put_object(Bucket=bucket_name, Key="k", Body=b"x")
        self._put_policy(
            client,
            bucket_name,
            self._statement(
                "Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*"), principal="*", condition=condition
            ),
        )
        return bucket_name

    @pytest.mark.tag("Condition")
    def test_bucket_policy_principal_arn_condition(self):
        client = self.get_client()
        alt_id = self.get_wrong_owner()
        # 주체 ARN·사용자 ID 조건별로 버킷을 만든다. AWS 의 서브 사용자는 계정 root 다
        conditions = {
            "ArnEquals root": {"ArnEquals": {"aws:PrincipalArn": self._root_arn_of(alt_id)}},
            "ArnLike 계정:*": {"ArnLike": {"aws:PrincipalArn": "arn:aws:iam::" + alt_id + ":*"}},
            "ArnLike user/*": {"ArnLike": {"aws:PrincipalArn": "arn:aws:iam::" + alt_id + ":user/*"}},
            "ArnEquals 소유자 root": {"ArnEquals": {"aws:PrincipalArn": self._root_arn_of(self.get_owner())}},
            "StringEquals aws:userid": {"StringEquals": {"aws:userid": alt_id}},
        }
        allowed = ["ArnEquals root", "ArnLike 계정:*", "StringEquals aws:userid"]

        buckets = {
            label: self._create_any_principal_bucket_with(client, 114, condition)
            for label, condition in conditions.items()
        }
        self._wait_policy_propagation()

        unexpected = []
        for label, bucket_name in buckets.items():
            alt_client = self.get_alt_client()
            public_client = self.get_public_client()
            self._check_access(
                unexpected,
                label + " 서브 사용자",
                label in allowed,
                lambda b=bucket_name, c=alt_client: c.get_object(Bucket=b, Key="k"),
            )
            # 익명 요청에는 주체 ARN 이 없다
            self._check_access(
                unexpected,
                label + " 익명",
                False,
                lambda b=bucket_name, c=public_client: c.get_object(Bucket=b, Key="k"),
            )
        assert unexpected == []

    @pytest.mark.tag("Variable")
    def test_bucket_policy_variable(self):
        client = self.get_client()
        alt_id = self.get_wrong_owner()
        # Resource 의 정책 변수는 요청한 주체의 값으로 바뀐다. root 계정에는 aws:username 이 없다
        variables = ["${aws:userid}", "${aws:PrincipalAccount}", "${aws:username}"]
        buckets = {}
        for variable in variables:
            bucket_name = self.create_bucket(client, 115)
            for key in [alt_id + "/a", "other/a"]:
                client.put_object(Bucket=bucket_name, Key=key, Body=b"x")
            self._put_policy(
                client,
                bucket_name,
                self._statement(
                    "Allow",
                    "s3:GetObject",
                    utils.make_arn_resource(bucket_name + "/" + variable + "/*"),
                    principal=self._alt_account_principal(),
                ),
            )
            buckets[variable] = bucket_name
        self._wait_policy_propagation()

        unexpected = []
        for variable, bucket_name in buckets.items():
            alt_client = self.get_alt_client()
            self._check_access(
                unexpected,
                variable + " 자기 경로",
                variable != "${aws:username}",
                lambda b=bucket_name, c=alt_client: c.get_object(Bucket=b, Key=alt_id + "/a"),
            )
            self._check_access(
                unexpected,
                variable + " 다른 경로",
                False,
                lambda b=bucket_name, c=alt_client: c.get_object(Bucket=b, Key="other/a"),
            )
        assert unexpected == []

    @pytest.mark.tag("Principal")
    def test_bucket_policy_service_principal(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 116)
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        # 서버 접근 로그 버킷 정책에 쓰는 서비스 주체는 그대로 저장된다
        principal = {"Service": "logging.s3.amazonaws.com"}
        self._put_policy(client, bucket_name, self._statement("Allow", "s3:PutObject", resource, principal=principal))
        assert self._stored_principal(client, bucket_name, 0) == principal
        self._wait_policy_propagation()

        # 서비스 주체 허용은 사용자 요청에 맞지 않는다
        alt_client = self.get_alt_client()
        self._assert_denied(lambda: alt_client.put_object(Bucket=bucket_name, Key="new", Body=b"x"))

        # 없는 서비스 이름은 거부된다
        invalid = self._statement("Allow", "s3:PutObject", resource, principal={"Service": "not-a-service"})
        self._assert_malformed_policy(client, bucket_name, self._policy_document(invalid))

    @pytest.mark.tag("Sid")
    def test_bucket_policy_sid(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 117)
        # Sid 는 겹치거나 공백·기호가 있어도 저장된다
        sids = ["same", "same", "has space", "has-dash_x"]
        self._put_policy(client, bucket_name, *[self._deny_statement(bucket_name, Sid=sid) for sid in sids])

        stored = json.loads(client.get_bucket_policy(Bucket=bucket_name)["Policy"])["Statement"]
        assert [statement["Sid"] for statement in stored] == sids

    @pytest.mark.tag("Condition")
    def test_bucket_policy_ipv6(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 118)
        # 형식이 틀린 IPv6 는 거부된다
        for invalid in ["2001:db8::/129", "2001:zz8::/32"]:
            statement = self._deny_statement(bucket_name, Condition={"IpAddress": {"aws:SourceIp": invalid}})
            self._assert_malformed_policy(client, bucket_name, self._policy_document(statement))

        # IPv6 범위는 넣은 모양 그대로 저장된다. 테스트 요청은 IPv4 라 IPv6 범위와 맞지 않는다
        ranges = {
            "IPv6": "2001:db8::/32",
            "IPv6 전체": "::/0",
            "IPv4+IPv6": ["0.0.0.0/0", "2001:db8::/32"],
        }
        buckets = {}
        for label, value in ranges.items():
            target = self.create_bucket(client, 118)
            client.put_object(Bucket=target, Key="k", Body=b"x")
            condition = {"IpAddress": {"aws:SourceIp": value}}
            self._put_policy(
                client,
                target,
                self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{target}/*"), condition=condition),
            )
            stored = json.loads(client.get_bucket_policy(Bucket=target)["Policy"])["Statement"][0]
            assert stored["Condition"] == condition, label
            buckets[label] = target
        self._wait_policy_propagation()

        unexpected = []
        for label, target in buckets.items():
            alt_client = self.get_alt_client()
            self._check_access(
                unexpected,
                label,
                label == "IPv4+IPv6",
                lambda b=target, c=alt_client: c.get_object(Bucket=b, Key="k"),
            )
        assert unexpected == []

    # endregion

    # region 액션·조건 보충 (AWS 실측 기준)

    @staticmethod
    def _ignoring(error_code: str, func):
        """설정이 없어서 나는 오류(error_code)는 권한 판정을 통과한 것으로 본다"""

        def _call():
            try:
                func()
            except ClientError as e:
                if e.response["Error"]["Code"] != error_code:
                    raise

        return _call

    def _bucket_config_calls(self, client, bucket_name: str) -> dict:
        """버킷 설정 액션과 그 액션으로 판정되는 서브 사용자의 요청"""
        c = client
        b = bucket_name
        return {
            "s3:GetBucketWebsite": self._ignoring("NoSuchWebsiteConfiguration", lambda: c.get_bucket_website(Bucket=b)),
            "s3:PutBucketWebsite": lambda: c.put_bucket_website(
                Bucket=b, WebsiteConfiguration={"IndexDocument": {"Suffix": "index.html"}}
            ),
            "s3:DeleteBucketWebsite": lambda: c.delete_bucket_website(Bucket=b),
            "s3:GetBucketLogging": lambda: c.get_bucket_logging(Bucket=b),
            "s3:PutBucketLogging": lambda: c.put_bucket_logging(Bucket=b, BucketLoggingStatus={}),
            "s3:GetBucketNotification": lambda: c.get_bucket_notification_configuration(Bucket=b),
            "s3:PutBucketNotification": lambda: c.put_bucket_notification_configuration(
                Bucket=b, NotificationConfiguration={}
            ),
            "s3:GetReplicationConfiguration": self._ignoring(
                "ReplicationConfigurationNotFoundError", lambda: c.get_bucket_replication(Bucket=b)
            ),
            "s3:GetBucketOwnershipControls": lambda: c.get_bucket_ownership_controls(Bucket=b),
            "s3:PutBucketOwnershipControls": lambda: c.put_bucket_ownership_controls(
                Bucket=b, OwnershipControls={"Rules": [{"ObjectOwnership": "BucketOwnerEnforced"}]}
            ),
            "s3:GetBucketPublicAccessBlock": lambda: c.get_public_access_block(Bucket=b),
            "s3:PutBucketPublicAccessBlock": lambda: c.put_public_access_block(
                Bucket=b,
                PublicAccessBlockConfiguration={
                    "BlockPublicAcls": False,
                    "IgnorePublicAcls": False,
                    "BlockPublicPolicy": False,
                    "RestrictPublicBuckets": False,
                },
            ),
            "s3:GetBucketPolicyStatus": lambda: c.get_bucket_policy_status(Bucket=b),
            "s3:PutBucketVersioning": lambda: c.put_bucket_versioning(
                Bucket=b, VersioningConfiguration={"Status": "Enabled"}
            ),
            "s3:GetInventoryConfiguration": lambda: c.list_bucket_inventory_configurations(Bucket=b),
            "s3:PutInventoryConfiguration": lambda: c.put_bucket_inventory_configuration(
                Bucket=b,
                Id="inventory",
                InventoryConfiguration={
                    "Id": "inventory",
                    "IsEnabled": False,
                    "IncludedObjectVersions": "Current",
                    "Schedule": {"Frequency": "Daily"},
                    "Destination": {"S3BucketDestination": {"Bucket": utils.make_arn_resource(b), "Format": "CSV"}},
                },
            ),
            "s3:GetMetricsConfiguration": lambda: c.list_bucket_metrics_configurations(Bucket=b),
            "s3:PutMetricsConfiguration": lambda: c.put_bucket_metrics_configuration(
                Bucket=b, Id="metrics", MetricsConfiguration={"Id": "metrics"}
            ),
        }

    @pytest.mark.tag("Action")
    def test_bucket_policy_bucket_config_actions_extra(self):
        client = self.get_client()
        # 액션마다 그 액션 하나만 허용한 버킷을 만든다. 아무 설정 액션도 허용하지 않은 버킷과 비교한다
        none = self.create_bucket(client, 119)
        self._put_policy(client, none, self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{none}/*")))
        buckets = {}
        for action in self._bucket_config_calls(client, none):
            bucket_name = self.create_bucket(client, 119)
            self._put_policy(client, bucket_name, self._statement("Allow", action, utils.make_arn_resource(bucket_name)))
            buckets[action] = bucket_name
        self._wait_policy_propagation()

        unexpected = []
        none_calls = self._bucket_config_calls(self.get_alt_client(), none)
        for action, bucket_name in buckets.items():
            self._check_access(
                unexpected, action, True, self._bucket_config_calls(self.get_alt_client(), bucket_name)[action]
            )
            self._check_access(unexpected, action + " 허용 없음", False, none_calls[action])
        assert unexpected == []

    @pytest.mark.tag("Action")
    def test_bucket_policy_delete_bucket(self):
        client = self.get_client()
        # 다른 사용자도 s3:DeleteBucket 을 받으면 빈 버킷을 지울 수 있다
        allowed = self.create_bucket(client, 120)
        denied = self.create_bucket(client, 120)
        self._put_policy(client, allowed, self._statement("Allow", "s3:DeleteBucket", utils.make_arn_resource(allowed)))
        self._put_policy(
            client, denied, self._statement("Allow", "s3:GetObject", utils.make_arn_resource(f"{denied}/*"))
        )
        self._wait_policy_propagation()

        unexpected = []
        alt_client = self.get_alt_client()
        self._check_access(unexpected, "허용 없음", False, lambda: alt_client.delete_bucket(Bucket=denied))
        allowed_client = self.get_alt_client()
        self._check_access(
            unexpected, "DeleteBucket 허용", True, lambda: allowed_client.delete_bucket(Bucket=allowed)
        )
        assert unexpected == []
        self.assert_client_error(lambda: client.get_bucket_policy(Bucket=allowed), 404, md.NO_SUCH_BUCKET)

    @pytest.mark.tag("Action")
    def test_bucket_policy_delete_objects(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 121)
        for key in ["a/1", "b/1"]:
            client.put_object(Bucket=bucket_name, Key=key, Body=b"x")
        # DeleteObjects 는 키마다 s3:DeleteObject 로 판정한다
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:DeleteObject", utils.make_arn_resource(f"{bucket_name}/a/*")),
        )
        self._wait_policy_propagation()

        alt_client = self.get_alt_client()
        response = None
        for _ in range(ACCESS_RETRY_COUNT + 1):
            response = alt_client.delete_objects(
                Bucket=bucket_name, Delete={"Objects": [{"Key": "a/1"}, {"Key": "b/1"}]}
            )
            if response.get("Deleted"):
                break
            time.sleep(ACCESS_RETRY_DELAY_SECONDS)
        deleted = [item["Key"] for item in response.get("Deleted", [])]
        errors = [item["Key"] + " " + item["Code"] for item in response.get("Errors", [])]
        assert deleted == ["a/1"]
        assert errors == ["b/1 " + md.ACCESS_DENIED]
        assert self.get_keys(client.list_objects_v2(Bucket=bucket_name).get("Contents")) == ["b/1"]

    @pytest.mark.tag("Action")
    def test_bucket_policy_version_actions_more(self):
        client = self.get_client()
        # 버전을 지정한 요청은 버전 액션으로 판정한다
        cases = {
            "copy GetObject": ["s3:GetObject", "s3:PutObject"],
            "copy GetObjectVersion": ["s3:GetObjectVersion", "s3:PutObject"],
            "tagging DeleteObjectTagging": ["s3:DeleteObjectTagging"],
            "tagging DeleteObjectVersionTagging": ["s3:DeleteObjectVersionTagging"],
            "acl PutObjectAcl": ["s3:PutObjectAcl"],
            "acl PutObjectVersionAcl": ["s3:PutObjectVersionAcl"],
        }
        buckets = {}
        versions = {}
        for label, actions in cases.items():
            bucket_name = self.create_bucket_canned_acl(client, 122)
            client.put_bucket_versioning(Bucket=bucket_name, VersioningConfiguration={"Status": "Enabled"})
            extra = {"Tagging": "a=b"} if label.startswith("tagging") else {}
            versions[label] = client.put_object(Bucket=bucket_name, Key="k", Body=b"v1", **extra)["VersionId"]
            client.put_object(Bucket=bucket_name, Key="k", Body=b"v2", **extra)
            self._put_policy(
                client, bucket_name, self._statement("Allow", actions, utils.make_arn_resource(f"{bucket_name}/*"))
            )
            buckets[label] = bucket_name
        self._wait_policy_propagation()

        unexpected = []
        for label, bucket_name in buckets.items():
            version_id = versions[label]
            version_action = (
                label.endswith("Version") or label.endswith("VersionTagging") or label.endswith("VersionAcl")
            )
            alt_client = self.get_alt_client()
            if label.startswith("copy"):
                by_version = lambda b=bucket_name, v=version_id, c=alt_client: c.copy_object(  # noqa: E731
                    CopySource={"Bucket": b, "Key": "k", "VersionId": v}, Bucket=b, Key="copy1"
                )
                current = lambda b=bucket_name, c=alt_client: c.copy_object(  # noqa: E731
                    CopySource={"Bucket": b, "Key": "k"}, Bucket=b, Key="copy2"
                )
            elif label.startswith("tagging"):
                by_version = lambda b=bucket_name, v=version_id, c=alt_client: c.delete_object_tagging(  # noqa: E731
                    Bucket=b, Key="k", VersionId=v
                )
                current = lambda b=bucket_name, c=alt_client: c.delete_object_tagging(Bucket=b, Key="k")  # noqa: E731
            else:
                by_version = lambda b=bucket_name, v=version_id, c=alt_client: c.put_object_acl(  # noqa: E731
                    Bucket=b, Key="k", VersionId=v, ACL="private"
                )
                current = lambda b=bucket_name, c=alt_client: c.put_object_acl(  # noqa: E731
                    Bucket=b, Key="k", ACL="private"
                )
            self._check_access(unexpected, label + " 버전 지정", version_action, by_version)
            self._check_access(unexpected, label + " 최신", not version_action, current)
        assert unexpected == []

    @pytest.mark.tag("Action")
    def test_bucket_policy_copy_tagging(self):
        client = self.get_client()
        # 태그가 있는 원본을 태그째 복사하려면 s3:GetObjectTagging 과 s3:PutObjectTagging 이 모두 필요하다
        cases = {
            "Get·Put": ["s3:GetObject", "s3:PutObject"],
            "+GetObjectTagging": ["s3:GetObject", "s3:PutObject", "s3:GetObjectTagging"],
            "+PutObjectTagging": ["s3:GetObject", "s3:PutObject", "s3:PutObjectTagging"],
            "+둘 다": ["s3:GetObject", "s3:PutObject", "s3:GetObjectTagging", "s3:PutObjectTagging"],
        }
        buckets = {}
        for label, actions in cases.items():
            bucket_name = self.create_bucket(client, 123)
            client.put_object(Bucket=bucket_name, Key="tagged", Tagging="a=b", Body=b"x")
            self._put_policy(
                client, bucket_name, self._statement("Allow", actions, utils.make_arn_resource(f"{bucket_name}/*"))
            )
            buckets[label] = bucket_name
        self._wait_policy_propagation()

        unexpected = []
        for label, bucket_name in buckets.items():
            alt_client = self.get_alt_client()
            self._check_access(
                unexpected,
                label + " 태그 복사",
                label == "+둘 다",
                lambda b=bucket_name, c=alt_client: c.copy_object(
                    CopySource={"Bucket": b, "Key": "tagged"}, Bucket=b, Key="copy"
                ),
            )
            # 태그를 바꿔 넣으면(태그 없이) 태그 권한이 필요 없다
            self._check_access(
                unexpected,
                label + " 태그 REPLACE",
                True,
                lambda b=bucket_name, c=alt_client: c.copy_object(
                    CopySource={"Bucket": b, "Key": "tagged"}, Bucket=b, Key="replace", TaggingDirective="REPLACE"
                ),
            )
        assert unexpected == []
        tagged = buckets["+둘 다"]
        assert client.get_object_tagging(Bucket=tagged, Key="copy")["TagSet"] == [{"Key": "a", "Value": "b"}]

    @pytest.mark.tag("Condition")
    def test_bucket_policy_resource_account(self):
        client = self.get_client()
        # 리소스(버킷)를 가진 계정으로 판정한다
        conditions = {
            "aws:ResourceAccount 소유자": {"StringEquals": {"aws:ResourceAccount": self.get_owner()}},
            "s3:ResourceAccount 소유자": {"StringEquals": {"s3:ResourceAccount": self.get_owner()}},
            "aws:ResourceAccount 다른 계정": {"StringEquals": {"aws:ResourceAccount": self.get_wrong_owner()}},
        }
        buckets = {}
        for label, condition in conditions.items():
            bucket_name = self.create_bucket(client, 124)
            client.put_object(Bucket=bucket_name, Key="k", Body=b"x")
            self._put_policy(
                client,
                bucket_name,
                self._statement(
                    "Allow", "s3:GetObject", utils.make_arn_resource(f"{bucket_name}/*"), condition=condition
                ),
            )
            buckets[label] = bucket_name
        self._wait_policy_propagation()

        unexpected = []
        for label, bucket_name in buckets.items():
            alt_client = self.get_alt_client()
            self._check_access(
                unexpected,
                label,
                label.endswith("소유자"),
                lambda b=bucket_name, c=alt_client: c.get_object(Bucket=b, Key="k"),
            )
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_conditional_write_key(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 125)
        resource = utils.make_arn_resource(f"{bucket_name}/*")
        # s3:if-none-match 가 없는 업로드를 거부해 조건부 쓰기만 받는다
        self._put_policy(
            client,
            bucket_name,
            self._statement("Allow", "s3:PutObject", resource),
            self._statement("Deny", "s3:PutObject", resource, condition={"Null": {"s3:if-none-match": "true"}}),
        )
        self._wait_policy_propagation()

        unexpected = []
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "If-None-Match:*",
            True,
            lambda: alt_client.put_object(Bucket=bucket_name, Key="conditional", IfNoneMatch="*", Body=b"x"),
        )
        self._check_access(
            unexpected, "헤더 없음", False, lambda: alt_client.put_object(Bucket=bucket_name, Key="plain", Body=b"x")
        )
        assert unexpected == []

    @pytest.mark.tag("Condition")
    def test_bucket_policy_operators_more(self):
        client = self.get_client()
        alt_id = self.get_wrong_owner()
        conditions = {
            "ArnNotEquals 다른 계정": {"ArnNotEquals": {"aws:PrincipalArn": "arn:aws:iam::111122223333:root"}},
            "ArnNotLike 서브 사용자 계정": {"ArnNotLike": {"aws:PrincipalArn": f"arn:aws:iam::{alt_id}:*"}},
            "DateEquals 과거": {"DateEquals": {"aws:CurrentTime": "2020-01-01T00:00:00Z"}},
            "DateNotEquals 과거": {"DateNotEquals": {"aws:CurrentTime": "2020-01-01T00:00:00Z"}},
            # 키가 없으면 ForAllValues 는 참이다. 태그 없는 업로드는 허용된다
            "ForAllValues 태그 없음": {"ForAllValues:StringEquals": {"s3:RequestObjectTagKeys": ["a"]}},
            # IfExists 는 키가 없으면 참이다
            "StringNotEqualsIfExists 헤더 없음": {"StringNotEqualsIfExists": {"s3:x-amz-storage-class": "GLACIER"}},
        }
        allowed = [
            "ArnNotEquals 다른 계정",
            "DateNotEquals 과거",
            "ForAllValues 태그 없음",
            "StringNotEqualsIfExists 헤더 없음",
        ]
        put_cases = ["ForAllValues 태그 없음", "StringNotEqualsIfExists 헤더 없음"]

        buckets = {}
        for label, condition in conditions.items():
            bucket_name = self.create_bucket(client, 126)
            client.put_object(Bucket=bucket_name, Key="k", Body=b"x")
            action = "s3:PutObject" if label in put_cases else "s3:GetObject"
            self._put_policy(
                client,
                bucket_name,
                self._statement("Allow", action, utils.make_arn_resource(f"{bucket_name}/*"), condition=condition),
            )
            buckets[label] = bucket_name
        self._wait_policy_propagation()

        unexpected = []
        for label, bucket_name in buckets.items():
            alt_client = self.get_alt_client()
            if label in put_cases:
                call = lambda b=bucket_name, c=alt_client: c.put_object(Bucket=b, Key="new", Body=b"x")  # noqa: E731
            else:
                call = lambda b=bucket_name, c=alt_client: c.get_object(Bucket=b, Key="k")  # noqa: E731
            self._check_access(unexpected, label, label in allowed, call)
        assert unexpected == []

    # endregion

    # region 전역 조건 키·정책 변수 문법 (AWS 실측 기준)

    @pytest.mark.tag("Condition")
    def test_bucket_policy_global_condition_keys(self):
        client = self.get_client()
        region = self.config.region_name
        other_region = "eu-west-1" if region == "us-west-1" else "us-west-1"
        # 모든 주체에 GetObject 를 허용하고 전역 조건 키로 좁힌다
        conditions = {
            "PrincipalType Account": {"StringEquals": {"aws:PrincipalType": "Account"}},
            "PrincipalType Anonymous": {"StringEquals": {"aws:PrincipalType": "Anonymous"}},
            "PrincipalType User": {"StringEquals": {"aws:PrincipalType": "User"}},
            # 액세스 키 요청에는 MFA 키가 없다
            "MultiFactorAuthPresent Bool true": {"Bool": {"aws:MultiFactorAuthPresent": "true"}},
            "MultiFactorAuthPresent BoolIfExists false": {"BoolIfExists": {"aws:MultiFactorAuthPresent": "false"}},
            "MultiFactorAuthPresent Null true": {"Null": {"aws:MultiFactorAuthPresent": "true"}},
            "PrincipalOrgID": {"StringEquals": {"aws:PrincipalOrgID": "o-a1b2c3d4e5"}},
            "PrincipalIsAWSService false": {"Bool": {"aws:PrincipalIsAWSService": "false"}},
            "SourceArn Null true": {"Null": {"aws:SourceArn": "true"}},
            "RequestedRegion 요청 리전": {"StringEquals": {"aws:RequestedRegion": region}},
            "RequestedRegion 다른 리전": {"StringEquals": {"aws:RequestedRegion": other_region}},
        }

        # 라벨별 기대값: (서브 사용자, 익명)
        expected = {
            "PrincipalType Account": (True, False),
            "PrincipalType Anonymous": (False, True),
            "PrincipalType User": (False, False),
            "MultiFactorAuthPresent Bool true": (False, False),
            "MultiFactorAuthPresent BoolIfExists false": (True, True),
            "MultiFactorAuthPresent Null true": (True, True),
            "PrincipalOrgID": (False, False),
            "PrincipalIsAWSService false": (True, False),
            "SourceArn Null true": (True, True),
            "RequestedRegion 요청 리전": (True, True),
            "RequestedRegion 다른 리전": (False, False),
        }

        buckets = {
            label: self._create_any_principal_bucket_with(client, 127, condition)
            for label, condition in conditions.items()
        }
        self._wait_policy_propagation()

        unexpected = []
        for label, bucket_name in buckets.items():
            alt_client = self.get_alt_client()
            public_client = self.get_public_client()
            self._check_access(
                unexpected,
                label + " 서브 사용자",
                expected[label][0],
                lambda b=bucket_name, c=alt_client: c.get_object(Bucket=b, Key="k"),
            )
            self._check_access(
                unexpected,
                label + " 익명",
                expected[label][1],
                lambda b=bucket_name, c=public_client: c.get_object(Bucket=b, Key="k"),
            )
        assert unexpected == []

    @pytest.mark.tag("Variable")
    def test_bucket_policy_variable_special_chars(self):
        client = self.get_client()
        alt_id = self.get_wrong_owner()
        # ${*}·${?}·${$} 는 글자 그대로, ${키, '기본값'} 은 키가 없을 때 기본값으로 바뀐다
        cases = {
            "${*}": ["*/a", "x/a"],
            "${?}": ["?/a", "x/a"],
            "${$}": ["$/a", "x/a"],
            "${aws:username, 'guest'}": ["guest/a", "other/a"],
        }
        buckets = {}
        for variable, keys in cases.items():
            bucket_name = self.create_bucket(client, 128)
            for key in keys:
                client.put_object(Bucket=bucket_name, Key=key, Body=b"x")
            self._put_policy(
                client,
                bucket_name,
                self._statement(
                    "Allow",
                    "s3:GetObject",
                    utils.make_arn_resource(bucket_name + "/" + variable + "/*"),
                    principal=self._alt_account_principal(),
                ),
            )
            buckets[variable] = bucket_name

        # 조건 값의 정책 변수: 자기 ID 접두어만 목록을 볼 수 있다
        list_bucket = self.create_bucket(client, 128)
        self._put_policy(
            client,
            list_bucket,
            self._statement(
                "Allow",
                "s3:ListBucket",
                utils.make_arn_resource(list_bucket),
                principal=self._alt_account_principal(),
                condition={"StringLike": {"s3:prefix": "${aws:userid}/*"}},
            ),
        )
        self._wait_policy_propagation()

        unexpected = []
        for variable, bucket_name in buckets.items():
            keys = cases[variable]
            alt_client = self.get_alt_client()
            self._check_access(
                unexpected,
                variable + " " + keys[0],
                True,
                lambda b=bucket_name, c=alt_client, k=keys[0]: c.get_object(Bucket=b, Key=k),
            )
            self._check_access(
                unexpected,
                variable + " " + keys[1],
                False,
                lambda b=bucket_name, c=alt_client, k=keys[1]: c.get_object(Bucket=b, Key=k),
            )
        alt_client = self.get_alt_client()
        self._check_access(
            unexpected,
            "s3:prefix 자기 ID",
            True,
            lambda: alt_client.list_objects_v2(Bucket=list_bucket, Prefix=alt_id + "/"),
        )
        self._check_access(
            unexpected,
            "s3:prefix 다른 ID",
            False,
            lambda: alt_client.list_objects_v2(Bucket=list_bucket, Prefix="other/"),
        )
        assert unexpected == []

    # endregion
