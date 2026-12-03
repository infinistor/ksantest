/*
* Copyright (c) 2021 PSPACE, inc. KSAN Development Team ksan@pspace.co.kr
* KSAN is a suite of free software: you can redistribute it and/or modify it under the terms of
* the GNU General Public License as published by the Free Software Foundation, either version
* 3 of the License. See LICENSE for details
*
* 본 프로그램 및 관련 소스코드, 문서 등 모든 자료는 있는 그대로 제공이 됩니다.
* KSAN 프로젝트의 개발자 및 개발사는 이 프로그램을 사용한 결과에 따른 어떠한 책임도 지지 않습니다.
* KSAN 개발팀은 사전 공지, 허락, 동의 없이 KSAN 개발에 관련된 모든 결과물에 대한 LICENSE 방식을 변경 할 권리가 있습니다.
*/
package org.example.testV2;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.MalformedURLException;
import java.net.URL;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.BucketCannedACL;
import software.amazon.awssdk.services.s3.model.MetadataDirective;
import software.amazon.awssdk.services.s3.model.ObjectCannedACL;
import software.amazon.awssdk.services.s3.model.Tagging;

import org.apache.hc.core5.http.HttpStatus;
import org.example.Data.FormFile;
import org.example.Data.MainData;
import org.example.Data.MyResult;
import org.example.Data.UserData;
import org.example.Utility.NetUtils;
import org.example.auth.AWS4SignerBase;
import org.example.auth.AWS4SignerForAuthorizationHeader;
import org.example.auth.AWS4SignerForQueryParameterAuth;
import com.amazonaws.util.BinaryUtils;
import software.amazon.awssdk.services.s3.model.StorageClass;
import software.amazon.awssdk.services.s3.model.ExpirationStatus;
import software.amazon.awssdk.services.s3.model.ObjectAttributes;
import software.amazon.awssdk.services.s3.model.ObjectLockEnabled;
import software.amazon.awssdk.services.s3.model.Permission;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import java.time.Instant;
import software.amazon.awssdk.services.s3.model.ObjectLockMode;
import software.amazon.awssdk.services.s3.model.ObjectLockLegalHoldStatus;
import software.amazon.awssdk.services.s3.model.ObjectLockRetentionMode;
import org.example.Utility.Utils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import software.amazon.awssdk.services.s3.S3Client;
import static org.junit.jupiter.api.Assertions.assertNull;
import org.junit.jupiter.api.function.Executable;
import com.google.gson.JsonElement;
import com.google.gson.JsonPrimitive;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.ObjectOwnership;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

@SuppressWarnings("unchecked")
public class Policy extends TestBase {
	@Test
	@Tag("Check")
	public void testBucketPolicy() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 1);
		var key = "testBucketPolicy";
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		var resource1 = "arn:aws:s3:::" + bucketName;
		var resource2 = "arn:aws:s3:::" + bucketName + "/*";

		var policyDocument = new JsonObject();
		policyDocument.addProperty(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE);

		var statements = new JsonArray();

		var statement = new JsonObject();
		statement.addProperty(MainData.POLICY_EFFECT, MainData.POLICY_EFFECT_ALLOW);

		statement.addProperty(MainData.POLICY_PRINCIPAL, "*");
		statement.addProperty(MainData.POLICY_ACTION, "s3:ListBucket");

		var resources = new JsonArray();
		resources.add(resource1);
		resources.add(resource2);
		statement.add(MainData.POLICY_RESOURCE, resources);

		statements.add(statement);
		policyDocument.add(MainData.POLICY_STATEMENT, statements);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));

		var altClient = getAltClient();
		var response = altClient.listObjects(l -> l.bucket(bucketName));
		assertEquals(1, response.contents().size());

		var getResponse = client.getBucketPolicy(g -> g.bucket(bucketName));
		assertEquals(policyDocument, JsonParser.parseString(getResponse.policy()));
	}

	@Test
	@Tag("Check")
	public void testBucketV2Policy() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 2);
		var key = "testBucketV2Policy";
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		var resource1 = "arn:aws:s3:::" + bucketName;
		var resource2 = "arn:aws:s3:::" + bucketName + "/*";

		var policyDocument = new JsonObject();
		policyDocument.addProperty(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE);

		var statements = new JsonArray();

		var statement = new JsonObject();
		statement.addProperty(MainData.POLICY_EFFECT, MainData.POLICY_EFFECT_ALLOW);
		statement.addProperty(MainData.POLICY_PRINCIPAL, "*");
		statement.addProperty(MainData.POLICY_ACTION, "s3:ListBucket");

		var resources = new JsonArray();
		resources.add(resource1);
		resources.add(resource2);
		statement.add(MainData.POLICY_RESOURCE, resources);

		statements.add(statement);
		policyDocument.add(MainData.POLICY_STATEMENT, statements);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));

		var altClient = getAltClient();
		var response = altClient.listObjectsV2(l -> l.bucket(bucketName));
		assertEquals(1, response.contents().size());

		var getResponse = client.getBucketPolicy(g -> g.bucket(bucketName));
		assertEquals(policyDocument, JsonParser.parseString(getResponse.policy()));
	}

	@Test
	@Tag("Priority")
	public void testBucketPolicyAcl() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 3);
		var key = "testBucketPolicyAcl";
		// 오브젝트 ACL 로 인증 사용자에게 읽기를 준다
		client.putObject(p -> p.bucket(bucketName).key(key).acl(ObjectCannedACL.AUTHENTICATED_READ),
				RequestBody.fromString(key));
		assertEquals(key, getBody(getAltClient().getObject(g -> g.bucket(bucketName).key(key))));

		var principal = new JsonObject();
		principal.addProperty("AWS", "*");
		var statement = new JsonObject();
		statement.addProperty(MainData.POLICY_EFFECT, MainData.POLICY_EFFECT_DENY);
		statement.add(MainData.POLICY_PRINCIPAL, principal);
		statement.addProperty(MainData.POLICY_ACTION, "s3:GetObject");
		statement.addProperty(MainData.POLICY_RESOURCE, "arn:aws:s3:::" + bucketName + "/*");
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocumentOf(statement)));

		// ACL 이 허용해도 정책의 Deny 가 이긴다
		var altClient = getAltClient();
		assertDenied(() -> altClient.getObject(g -> g.bucket(bucketName).key(key)));
		// 정책을 지우면 ACL 대로 다시 읽을 수 있다
		client.deleteBucketPolicy(d -> d.bucket(bucketName));
		assertEquals(key, getBody(getAltClient().getObject(g -> g.bucket(bucketName).key(key))));
	}

	@Test
	@Tag("Priority")
	public void testBucketV2PolicyAcl() {

		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 4);
		var key = "testBucketV2PolicyAcl";
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		var resource1 = "arn:aws:s3:::" + bucketName;
		var resource2 = "arn:aws:s3:::" + bucketName + "/*";

		var policyDocument = new JsonObject();
		policyDocument.addProperty(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE);

		var statements = new JsonArray();

		var statement = new JsonObject();
		statement.addProperty(MainData.POLICY_EFFECT, MainData.POLICY_EFFECT_DENY);

		var principal = new JsonObject();
		principal.addProperty("AWS", "*");
		statement.add(MainData.POLICY_PRINCIPAL, principal);

		statement.addProperty(MainData.POLICY_ACTION, "s3:ListBucket");

		var resources = new JsonArray();
		resources.add(resource1);
		resources.add(resource2);
		statement.add(MainData.POLICY_RESOURCE, resources);

		statements.add(statement);
		policyDocument.add(MainData.POLICY_STATEMENT, statements);

		client.putBucketAcl(p -> p.bucket(bucketName).acl(BucketCannedACL.AUTHENTICATED_READ));
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));

		var altClient = getAltClient();
		var e = assertThrows(AwsServiceException.class, () -> altClient.listObjectsV2(l -> l.bucket(bucketName)));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.statusCode());
		assertEquals(MainData.ACCESS_DENIED, e.awsErrorDetails().errorCode());

		client.deleteBucketPolicy(d -> d.bucket(bucketName));
		client.putBucketAcl(p -> p.bucket(bucketName).acl(BucketCannedACL.PUBLIC_READ));
	}

	@Test
	@Tag("Tagging")
	public void testGetTagsAclPublic() {
		var key = "testGetTagsAclPublic";
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 5);
		createKeyWithRandomContent(client, key, 0, bucketName);

		var resource = Utils.makeArnResource(String.format("%s/%s", bucketName, key));
		var policyDocument = makeJsonPolicy("s3:GetObjectTagging", resource, null, null);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));

		var inputTagSet = Tagging.builder().tagSet(makeSimpleTagSet(10)).build();
		client.putObjectTagging(p -> p.bucket(bucketName).key(key).tagging(inputTagSet));

		var altClient = getAltClient();

		var getResponse = altClient.getObjectTagging(g -> g.bucket(bucketName).key(key));
		tagCompare(inputTagSet.tagSet(), getResponse.tagSet());
	}

	@Test
	@Tag("Tagging")
	public void testPutTagsAclPublic() {
		var key = "testPutTagsAclPublic";
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 6);
		createKeyWithRandomContent(client, key, 0, bucketName);

		var resource = Utils.makeArnResource(String.format("%s/%s", bucketName, key));
		var policyDocument = makeJsonPolicy("s3:PutObjectTagging", resource, null, null);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));

		var inputTagSet = Tagging.builder().tagSet(makeSimpleTagSet(10)).build();
		var altClient = getAltClient();
		altClient.putObjectTagging(p -> p.bucket(bucketName).key(key).tagging(inputTagSet));

		var getResponse = client.getObjectTagging(g -> g.bucket(bucketName).key(key));
		tagCompare(inputTagSet.tagSet(), getResponse.tagSet());
	}

	@Test
	@Tag("Tagging")
	public void testDeleteTagsObjPublic() {
		var key = "testDeleteTagsObjPublic";
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 7);
		createKeyWithRandomContent(client, key, 0, bucketName);

		var resource = Utils.makeArnResource(String.format("%s/%s", bucketName, key));
		var policyDocument = makeJsonPolicy("s3:DeleteObjectTagging", resource, null, null);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));

		var inputTagSet = Tagging.builder().tagSet(makeSimpleTagSet(10)).build();
		client.putObjectTagging(p -> p.bucket(bucketName).key(key).tagging(inputTagSet));

		var altClient = getAltClient();
		altClient.deleteObjectTagging(d -> d.bucket(bucketName).key(key));

		var getResponse = client.getObjectTagging(g -> g.bucket(bucketName).key(key));
		assertEquals(0, getResponse.tagSet().size());
	}

	@Test
	@Tag("TagOptions")
	public void testBucketPolicyGetObjExistingTag() {
		var publicTag = "publicTag";
		var privateTag = "privateTag";
		var invalidTag = "invalidTag";
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 8);
		createObjects(client, bucketName, List.of(publicTag, privateTag, invalidTag));

		var conditional = new JsonObject();
		conditional.addProperty("s3:ExistingObjectTag/security", "public");
		var tagConditional = new JsonObject();
		tagConditional.add("StringEquals", conditional);

		var resource = Utils.makeArnResource(String.format("%s/%s", bucketName, "*"));
		var policyDocument = makeJsonPolicy("s3:GetObject", resource, null, tagConditional);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));

		client.putObjectTagging(p -> p.bucket(bucketName).key(publicTag).tagging(t -> t.tagSet(
				software.amazon.awssdk.services.s3.model.Tag.builder().key("security").value("public").build(),
				software.amazon.awssdk.services.s3.model.Tag.builder().key("foo").value("bar").build())));

		client.putObjectTagging(p -> p.bucket(bucketName).key(privateTag).tagging(t -> t.tagSet(
				software.amazon.awssdk.services.s3.model.Tag.builder().key("security").value("private").build())));

		client.putObjectTagging(p -> p.bucket(bucketName).key(invalidTag).tagging(t -> t.tagSet(
				software.amazon.awssdk.services.s3.model.Tag.builder().key("security1").value("public").build())));

		var altClient = getAltClient();
		var getResponse = altClient.getObject(g -> g.bucket(bucketName).key(publicTag));
		assertNotNull(getResponse);

		var e = assertThrows(AwsServiceException.class,
				() -> altClient.getObject(g -> g.bucket(bucketName).key(privateTag)));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.statusCode());

		e = assertThrows(AwsServiceException.class,
				() -> altClient.getObject(g -> g.bucket(bucketName).key(invalidTag)));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.statusCode());
	}

	@Test
	@Tag("TagOptions")
	public void testBucketPolicyGetObjTaggingExistingTag() {
		var publicTag = "publicTag";
		var privateTag = "privateTag";
		var invalidTag = "invalidTag";
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 9);
		createObjects(client, bucketName, List.of(publicTag, privateTag, invalidTag));

		var conditional = new JsonObject();
		conditional.addProperty("s3:ExistingObjectTag/security", "public");
		var tagConditional = new JsonObject();
		tagConditional.add("StringEquals", conditional);

		var resource = Utils.makeArnResource(String.format("%s/%s", bucketName, "*"));
		var policyDocument = makeJsonPolicy("s3:GetObjectTagging", resource, null, tagConditional);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));

		client.putObjectTagging(p -> p.bucket(bucketName).key(publicTag).tagging(t -> t.tagSet(
				tag1 -> tag1.key("security").value("public"), tag2 -> tag2.key("foo").value("bar"))));

		client.putObjectTagging(p -> p.bucket(bucketName).key(privateTag).tagging(t -> t.tagSet(
				tag -> tag.key("security").value("private").build())));

		client.putObjectTagging(p -> p.bucket(bucketName).key(invalidTag).tagging(t -> t.tagSet(
				tag -> tag.key("security1").value("public").build())));

		var altClient = getAltClient();
		var getResponse = altClient.getObjectTagging(g -> g.bucket(bucketName).key(publicTag));
		assertNotNull(getResponse);

		var e = assertThrows(AwsServiceException.class,
				() -> altClient.getObject(g -> g.bucket(bucketName).key(publicTag)));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.statusCode());

		e = assertThrows(AwsServiceException.class,
				() -> altClient.getObjectTagging(g -> g.bucket(bucketName).key(privateTag)));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.statusCode());

		e = assertThrows(AwsServiceException.class,
				() -> altClient.getObjectTagging(g -> g.bucket(bucketName).key(invalidTag)));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.statusCode());
	}

	@Test
	@Tag("TagOptions")
	public void testBucketPolicyPutObjTaggingExistingTag() {
		var publicTag = "publicTag";
		var privateTag = "privateTag";
		var invalidTag = "invalidTag";
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 10);
		createObjects(client, bucketName, List.of(publicTag, privateTag, invalidTag));

		var conditional = new JsonObject();
		conditional.addProperty("s3:ExistingObjectTag/security", "public");
		var tagConditional = new JsonObject();
		tagConditional.add("StringEquals", conditional);

		var resource = Utils.makeArnResource(String.format("%s/%s", bucketName, "*"));
		var policyDocument = makeJsonPolicy("s3:PutObjectTagging", resource, null, tagConditional);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));

		client.putObjectTagging(p -> p.bucket(bucketName).key(publicTag).tagging(
				t -> t.tagSet(tag1 -> tag1.key("security").value("public"), tag2 -> tag2.key("foo").value("bar"))));
		client.putObjectTagging(
				p -> p.bucket(bucketName).key(privateTag)
						.tagging(t -> t.tagSet(tag -> tag.key("security").value("private"))));

		client.putObjectTagging(p -> p.bucket(bucketName).key(invalidTag)
				.tagging(t -> t.tagSet(tag -> tag.key("security1").value("public"))));

		var testTagSet = Tagging.builder()
				.tagSet(tag1 -> tag1.key("security").value("public"), tag2 -> tag2.key("foo").value("bar")).build();

		var altClient = getAltClient();
		altClient.putObjectTagging(p -> p.bucket(bucketName).key(publicTag).tagging(testTagSet));

		var e = assertThrows(AwsServiceException.class,
				() -> altClient.putObjectTagging(p -> p.bucket(bucketName).key(privateTag).tagging(testTagSet)));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.statusCode());

		altClient.putObjectTagging(p -> p.bucket(bucketName).key(publicTag)
				.tagging(t -> t.tagSet(tag -> tag.key("security").value("private").build())));

		e = assertThrows(AwsServiceException.class,
				() -> altClient.putObjectTagging(p -> p.bucket(bucketName).key(invalidTag).tagging(t -> t.tagSet(
						tag1 -> tag1.key("security").value("public"), tag2 -> tag2.key("foo").value("bar")))));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.statusCode());
	}

	@Test
	@Tag("PathOptions")
	public void testBucketPolicyPutObjCopySource() {
		var publicFoo = "public/foo";
		var publicBar = "public/bar";
		var privateFoo = "private/foo";
		var client = getClient();
		var altClient = getAltClient();
		var sourceBucketName = createBucketCannedAcl(client, 11);
		var targetBucketName = createBucketCannedAcl(client, 11);

		createObjects(client, sourceBucketName, List.of(publicFoo, publicBar, privateFoo));

		var sourceResource = Utils.makeArnResource(String.format("%s/%s", sourceBucketName, "*"));
		var policyDocument = makeJsonPolicy("s3:GetObject", sourceResource, null, null);
		client.putBucketPolicy(p -> p.bucket(sourceBucketName).policy(policyDocument.toString()));

		var conditional = new JsonObject();
		conditional.addProperty("s3:x-amz-copy-source", String.format("%s/public/*", sourceBucketName));
		var tagConditional = new JsonObject();
		tagConditional.add("StringLike", conditional);

		var resource = Utils.makeArnResource(String.format("%s/%s", targetBucketName, "*"));
		var policyDocument2 = makeJsonPolicy("s3:PutObject", resource, null, tagConditional);
		client.putBucketPolicy(p -> p.bucket(targetBucketName).policy(policyDocument2.toString()));

		var newFoo = "newFoo";
		altClient.copyObject(c -> c.sourceBucket(sourceBucketName).sourceKey(publicFoo)
				.destinationBucket(targetBucketName).destinationKey(newFoo));

		var response = altClient.getObject(g -> g.bucket(targetBucketName).key(newFoo));
		var body = getBody(response);
		assertEquals(publicFoo, body);

		var newFoo2 = "newFoo2";
		altClient.copyObject(c -> c.sourceBucket(sourceBucketName).sourceKey(publicBar)
				.destinationBucket(targetBucketName).destinationKey(newFoo2));

		response = altClient.getObject(g -> g.bucket(targetBucketName).key(newFoo2));
		body = getBody(response);
		assertEquals(publicBar, body);

		assertDenied(() -> altClient.copyObject(c -> c.sourceBucket(sourceBucketName).sourceKey(privateFoo)
				.destinationBucket(targetBucketName).destinationKey(newFoo2)));
	}

	@Test
	@Tag("MetadataOptions")
	public void testBucketPolicyPutObjCopySourceMeta() {
		var publicFoo = "public/foo";
		var publicBar = "public/bar";
		var client = getClient();
		var sourceBucketName = createBucketCannedAcl(client, 12);
		createObjects(client, sourceBucketName, List.of(publicFoo, publicBar));

		var sourceResource = Utils.makeArnResource(String.format("%s/%s", sourceBucketName, "*"));
		var policyDocument = makeJsonPolicy("s3:GetObject", sourceResource, null, null);
		client.putBucketPolicy(p -> p.bucket(sourceBucketName).policy(policyDocument.toString()));

		var targetBucketName = createBucketCannedAcl(client, 12);

		var conditional = new JsonObject();
		conditional.addProperty("s3:x-amz-metadata-directive", "COPY");
		var s3Conditional = new JsonObject();
		s3Conditional.add("StringEquals", conditional);

		var resource = Utils.makeArnResource(String.format("%s/%s", targetBucketName, "*"));
		var policyDocument2 = makeJsonPolicy("s3:PutObject", resource, null, s3Conditional);
		client.putBucketPolicy(p -> p.bucket(targetBucketName).policy(policyDocument2.toString()));

		var altClient = getAltClient();
		var newFoo = "newFoo";
		altClient.copyObject(c -> c.sourceBucket(sourceBucketName).sourceKey(publicFoo)
				.destinationBucket(targetBucketName).destinationKey(newFoo)
				.metadataDirective(MetadataDirective.COPY));

		var response = altClient.getObject(g -> g.bucket(targetBucketName).key(newFoo));
		var body = getBody(response);
		assertEquals(publicFoo, body);

		var newFoo2 = "newFoo2";
		// 지시자를 보내지 않으면 조건 키가 없어 맞지 않는다
		assertDenied(() -> altClient.copyObject(c -> c.sourceBucket(sourceBucketName).sourceKey(publicBar)
				.destinationBucket(targetBucketName).destinationKey(newFoo2)));
		assertDenied(() -> altClient.copyObject(c -> c.sourceBucket(sourceBucketName).sourceKey(publicBar)
				.destinationBucket(targetBucketName).destinationKey(newFoo2)
				.metadataDirective(MetadataDirective.REPLACE)));
	}

	@Test
	@Tag("ACLOptions")
	public void testBucketPolicyPutObjAcl() {
		var client = getClient();
		var altClient = getAltClient();
		var bucketName = createBucketCannedAcl(client, 13);

		var conditional = new JsonObject();
		conditional.addProperty("s3:x-amz-acl", "public*");
		var tagConditional = new JsonObject();
		tagConditional.add("StringLike", conditional);

		var resource = Utils.makeArnResource(String.format("%s/%s", bucketName, "*"));
		var s1 = makeJsonStatement("s3:PutObject", resource, null, null, null);
		var s2 = makeJsonStatement("s3:PutObject", resource, MainData.POLICY_EFFECT_DENY, null, tagConditional);
		var policyDocument = makeJsonPolicy(s1, s2);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));

		var key1 = "private-key";
		altClient.putObject(p -> p.bucket(bucketName).key(key1), RequestBody.fromString(key1));

		var key2 = "public-key";
		var e = assertThrows(AwsServiceException.class,
				() -> altClient.putObject(p -> p.bucket(bucketName).key(key2).acl(ObjectCannedACL.PUBLIC_READ),
						RequestBody.fromString(key2)));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.statusCode());
	}

	@Test
	@Tag("GrantOptions")
	public void testBucketPolicyPutObjGrant() {
		var client = getClient();
		var bucketName1 = createBucketCannedAcl(client, 14);
		var bucketName2 = createBucketCannedAcl(client, 14);

		var mainUserId = config.mainUser.id;
		var altUserId = config.altUser.id;

		var ownerId = "id=" + mainUserId;

		var conditional = new JsonObject();
		conditional.addProperty("s3:x-amz-grant-full-control", ownerId);
		var s3Conditional = new JsonObject();
		s3Conditional.add("StringEquals", conditional);

		var resource = Utils.makeArnResource(String.format("%s/%s", bucketName1, "*"));
		var policyDocument = makeJsonPolicy("s3:PutObject", resource, null, s3Conditional);

		var resource2 = Utils.makeArnResource(String.format("%s/%s", bucketName2, "*"));
		var policyDocument2 = makeJsonPolicy("s3:PutObject", resource2, null, null);

		client.putBucketPolicy(p -> p.bucket(bucketName1).policy(policyDocument.toString()));
		client.putBucketPolicy(p -> p.bucket(bucketName2).policy(policyDocument2.toString()));

		var altClient = getAltClient();
		var key1 = "key1";

		altClient.putObject(p -> p.bucket(bucketName1).key(key1).grantFullControl(ownerId),
				RequestBody.fromString(key1));

		var key2 = "key2";
		altClient.putObject(p -> p.bucket(bucketName2).key(key2), RequestBody.fromString(key2));

		var acl1Response = client.getObjectAcl(g -> g.bucket(bucketName1).key(key1));

		// 권한을 주지 않고 올린 오브젝트는 올린 사용자의 것이라 버킷 소유자도 ACL 을 읽을 수 없다
		assertDenied(() -> client.getObjectAcl(g -> g.bucket(bucketName2).key(key2)));

		var acl2Response = altClient.getObjectAcl(g -> g.bucket(bucketName2).key(key2));

		assertEquals(mainUserId, acl1Response.grants().get(0).grantee().id());
		assertEquals(altUserId, acl2Response.grants().get(0).grantee().id());
	}

	@Test
	@Tag("TagOptions")
	public void testBucketPolicyGetObjAclExistingTag() {
		var publicTag = "publicTag";
		var privateTag = "privateTag";
		var invalidTag = "invalidTag";
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 15);
		createObjects(client, bucketName, List.of(publicTag, privateTag, invalidTag));

		var conditional = new JsonObject();
		conditional.addProperty("s3:ExistingObjectTag/security", "public");
		var tagConditional = new JsonObject();
		tagConditional.add("StringEquals", conditional);

		var resource = Utils.makeArnResource(String.format("%s/%s", bucketName, "*"));
		var policyDocument = makeJsonPolicy("s3:GetObjectAcl", resource, null, tagConditional);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));

		client.putObjectTagging(p -> p.bucket(bucketName).key(publicTag).tagging(t -> t.tagSet(
				software.amazon.awssdk.services.s3.model.Tag.builder().key("security").value("public").build(),
				software.amazon.awssdk.services.s3.model.Tag.builder().key("foo").value("bar").build())));

		client.putObjectTagging(p -> p.bucket(bucketName).key(privateTag).tagging(t -> t.tagSet(
				software.amazon.awssdk.services.s3.model.Tag.builder().key("security").value("private").build())));

		client.putObjectTagging(p -> p.bucket(bucketName).key(invalidTag).tagging(t -> t.tagSet(
				software.amazon.awssdk.services.s3.model.Tag.builder().key("security1").value("public").build())));

		var altClient = getAltClient();
		var aclResponse = altClient.getObjectAcl(g -> g.bucket(bucketName).key(publicTag));
		assertNotNull(aclResponse);

		assertDenied(() -> altClient.getObject(g -> g.bucket(bucketName).key(publicTag)));
		// 태그 값이 다르거나 태그 키가 없으면 ACL 도 읽을 수 없다
		assertDenied(() -> altClient.getObjectAcl(g -> g.bucket(bucketName).key(privateTag)));
		assertDenied(() -> altClient.getObjectAcl(g -> g.bucket(bucketName).key(invalidTag)));
	}

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusWithAllUser() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 16);

		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET_POLICY,
				() -> client.getBucketPolicyStatus(g -> g.bucket(bucketName)));

		var resource1 = MainData.POLICY_RESOURCE_PREFIX + bucketName;
		var resource2 = MainData.POLICY_RESOURCE_PREFIX + bucketName + "/*";

		var policyDocument = new JsonObject();
		policyDocument.addProperty(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE);

		var statements = new JsonArray();

		var statement = new JsonObject();
		statement.addProperty(MainData.POLICY_EFFECT, MainData.POLICY_EFFECT_ALLOW);

		var principal = new JsonObject();
		principal.addProperty("AWS", "*");
		statement.add(MainData.POLICY_PRINCIPAL, principal);

		statement.addProperty(MainData.POLICY_ACTION, "s3:ListBucket");

		var resources = new JsonArray();
		resources.add(resource1);
		resources.add(resource2);
		statement.add(MainData.POLICY_RESOURCE, resources);

		statements.add(statement);
		policyDocument.add(MainData.POLICY_STATEMENT, statements);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));
		var response = client.getBucketPolicyStatus(g -> g.bucket(bucketName));
		assertTrue(response.policyStatus().isPublic());
	}

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusWithSpecificUserAccess() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 17);

		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET_POLICY,
				() -> client.getBucketPolicyStatus(g -> g.bucket(bucketName)));

		var resource1 = MainData.POLICY_RESOURCE_PREFIX + bucketName;
		var resource2 = MainData.POLICY_RESOURCE_PREFIX + bucketName + "/*";

		var policyDocument = new JsonObject();
		policyDocument.addProperty(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE);

		var statements = new JsonArray();

		var statement = new JsonObject();
		statement.addProperty(MainData.POLICY_EFFECT, MainData.POLICY_EFFECT_ALLOW);

		var principal = new JsonObject();
		principal.addProperty("CanonicalUser", config.mainUser.id);
		statement.add(MainData.POLICY_PRINCIPAL, principal);

		statement.addProperty(MainData.POLICY_ACTION, "s3:ListBucket");

		var resources = new JsonArray();
		resources.add(resource1);
		resources.add(resource2);
		statement.add(MainData.POLICY_RESOURCE, resources);

		statements.add(statement);
		policyDocument.add(MainData.POLICY_STATEMENT, statements);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));
		var response = client.getBucketPolicyStatus(g -> g.bucket(bucketName));
		assertFalse(response.policyStatus().isPublic());
	}

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusWithWideIPRange() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 18);

		// 너무 넓은 IP 범위를 가진 정책 (public으로 간주)
		var policyDocument = new JsonObject();
		policyDocument.addProperty(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE);

		var statements = new JsonArray();
		var statement = new JsonObject();
		statement.addProperty(MainData.POLICY_EFFECT, MainData.POLICY_EFFECT_ALLOW);
		var principal = new JsonObject();
		principal.addProperty("AWS", "*");
		statement.add(MainData.POLICY_PRINCIPAL, principal);
		statement.addProperty(MainData.POLICY_ACTION, "s3:GetObject");
		statement.addProperty(MainData.POLICY_RESOURCE, Utils.makeArnResource(String.format("%s/*", bucketName)));

		var ipAddress = new JsonObject();
		ipAddress.addProperty("aws:SourceIp", "0.0.0.0/1"); // 너무 넓은 IP 범위
		var condition = new JsonObject();
		condition.add("IpAddress", ipAddress);
		statement.add(MainData.POLICY_CONDITION, condition);

		statements.add(statement);
		policyDocument.add(MainData.POLICY_STATEMENT, statements);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));
		var response = client.getBucketPolicyStatus(g -> g.bucket(bucketName));
		assertTrue(response.policyStatus().isPublic());
	}

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusWithIPRange() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 19);

		var policyDocument = new JsonObject();
		policyDocument.addProperty(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE);

		var statements = new JsonArray();
		var statement = new JsonObject();
		statement.addProperty(MainData.POLICY_EFFECT, MainData.POLICY_EFFECT_ALLOW);

		var principal = new JsonObject();
		principal.addProperty("AWS", "*");
		statement.add(MainData.POLICY_PRINCIPAL, principal);
		statement.addProperty(MainData.POLICY_ACTION, "s3:GetObject");

		var resources = new JsonArray();
		resources.add(Utils.makeArnResource(String.format("%s/*", bucketName)));
		statement.add(MainData.POLICY_RESOURCE, resources);

		var ipAddress = new JsonObject();
		ipAddress.addProperty("aws:SourceIp", "127.0.0.1/32");
		var condition = new JsonObject();
		condition.add("IpAddress", ipAddress);
		statement.add(MainData.POLICY_CONDITION, condition);

		statements.add(statement);
		policyDocument.add(MainData.POLICY_STATEMENT, statements);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));
		var response = client.getBucketPolicyStatus(g -> g.bucket(bucketName));
		assertFalse(response.policyStatus().isPublic());
	}

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusWithTimeCondition() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 20);

		var resource = Utils.makeArnResource(String.format("%s/*", bucketName));

		var policyDocument = new JsonObject();
		policyDocument.addProperty(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE);

		var statements = new JsonArray();

		// 매우 제한적인 시간대에만 허용하는 정책 (1초)
		var allowStatement = new JsonObject();
		allowStatement.addProperty(MainData.POLICY_EFFECT, MainData.POLICY_EFFECT_ALLOW);
		var allowPrincipal = new JsonObject();
		allowPrincipal.addProperty("AWS", "*");
		allowStatement.add(MainData.POLICY_PRINCIPAL, allowPrincipal);
		allowStatement.addProperty(MainData.POLICY_ACTION, "s3:GetObject");
		allowStatement.addProperty(MainData.POLICY_RESOURCE, resource);

		// 매우 제한적인 시간 조건 추가 (1초)
		var condition = new JsonObject();
		var now = java.time.OffsetDateTime.now(java.time.ZoneOffset.UTC);

		var startTimeCondition = new JsonObject();
		startTimeCondition.addProperty("aws:CurrentTime", now.plusMinutes(10).toString());
		condition.add("DateGreaterThan", startTimeCondition);

		var endTimeCondition = new JsonObject();
		endTimeCondition.addProperty("aws:CurrentTime", now.plusMinutes(10).plusSeconds(1).toString());
		condition.add("DateLessThan", endTimeCondition);

		allowStatement.add(MainData.POLICY_CONDITION, condition);
		statements.add(allowStatement);

		policyDocument.add(MainData.POLICY_STATEMENT, statements);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));
		var response = client.getBucketPolicyStatus(g -> g.bucket(bucketName));
		assertTrue(response.policyStatus().isPublic());
	}

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusWithTagCondition() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 21);

		var resource = Utils.makeArnResource(String.format("%s/*", bucketName));

		var policyDocument = new JsonObject();
		policyDocument.addProperty(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE);

		var statements = new JsonArray();
		var statement = new JsonObject();
		statement.addProperty(MainData.POLICY_EFFECT, MainData.POLICY_EFFECT_ALLOW);

		var principal = new JsonObject();
		principal.addProperty("AWS", "*");
		statement.add(MainData.POLICY_PRINCIPAL, principal);

		statement.addProperty(MainData.POLICY_ACTION, "s3:GetObject");
		statement.addProperty(MainData.POLICY_RESOURCE, resource);

		// 태그 조건 추가
		var tagCondition = new JsonObject();
		tagCondition.addProperty("s3:ExistingObjectTag/access", "restricted");
		var condition = new JsonObject();
		condition.add("StringEquals", tagCondition);
		statement.add(MainData.POLICY_CONDITION, condition);

		statements.add(statement);
		policyDocument.add(MainData.POLICY_STATEMENT, statements);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));
		var response = client.getBucketPolicyStatus(g -> g.bucket(bucketName));
		assertTrue(response.policyStatus().isPublic());
	}

	// region 버킷 정책 API 검증
	/** 모든 주체의 GetObject 를 거부하는 문장. Deny 는 s3:GetObject 로만 한정한다(버킷 정리가 막히지 않게). */
	static JsonObject denyStatement(String bucketName) {
		var statement = new JsonObject();
		statement.addProperty(MainData.POLICY_EFFECT, MainData.POLICY_EFFECT_DENY);
		statement.addProperty(MainData.POLICY_PRINCIPAL, "*");
		statement.addProperty(MainData.POLICY_ACTION, "s3:GetObject");
		statement.addProperty(MainData.POLICY_RESOURCE, MainData.POLICY_RESOURCE_PREFIX + bucketName + "/*");
		return statement;
	}

	static String policyDocumentOf(String version, JsonObject... statements) {
		var list = new JsonArray();
		for (var statement : statements)
			list.add(statement);
		var document = new JsonObject();
		document.addProperty(MainData.POLICY_VERSION, version);
		document.add(MainData.POLICY_STATEMENT, list);
		return document.toString();
	}

	static String policyDocumentOf(JsonObject... statements) {
		return policyDocumentOf(MainData.POLICY_VERSION_DATE, statements);
	}

	static JsonObject conditionOf(String operator, String conditionKey, String value) {
		var values = new JsonObject();
		values.addProperty(conditionKey, value);
		var condition = new JsonObject();
		condition.add(operator, values);
		return condition;
	}

	static void assertMalformedPolicy(S3Client client, String bucketName, String policy) {
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.MALFORMED_POLICY,
				() -> client.putBucketPolicy(p -> p.bucket(bucketName).policy(policy)));
	}

	@Test
	@Tag("Get")
	public void testBucketPolicyGetNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 22);

		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET_POLICY,
				() -> client.getBucketPolicy(g -> g.bucket(bucketName)));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET_POLICY,
				() -> client.getBucketPolicyStatus(g -> g.bucket(bucketName)));
	}

	@Test
	@Tag("Delete")
	public void testBucketPolicyDeleteNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 23);

		// 정책이 없어도 삭제는 성공한다
		var response = client.deleteBucketPolicy(d -> d.bucket(bucketName));
		assertEquals(HttpStatus.SC_NO_CONTENT, response.sdkHttpResponse().statusCode());
	}

	@Test
	@Tag("Check")
	public void testBucketPolicyPutGetDelete() {
		var client = getClient();
		var bucketName = createBucket(client, 24);
		var statement = denyStatement(bucketName);
		statement.addProperty("Sid", "deny-get");
		var policy = policyDocumentOf(statement);
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policy));

		assertEquals(JsonParser.parseString(policy),
				JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(bucketName)).policy()));
		assertFalse(client.getBucketPolicyStatus(g -> g.bucket(bucketName)).policyStatus().isPublic());

		client.deleteBucketPolicy(d -> d.bucket(bucketName));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET_POLICY,
				() -> client.getBucketPolicy(g -> g.bucket(bucketName)));
	}

	@Test
	@Tag("ERROR")
	public void testBucketPolicyBucketNotExist() {
		var client = getClient();
		var bucketName = getNewBucketNameOnly(25);
		var policy = policyDocumentOf(denyStatement(bucketName));

		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
				() -> client.getBucketPolicy(g -> g.bucket(bucketName)));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
				() -> client.putBucketPolicy(p -> p.bucket(bucketName).policy(policy)));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
				() -> client.deleteBucketPolicy(d -> d.bucket(bucketName)));
	}

	@Test
	@Tag("Access")
	public void testBucketPolicyAccessDenied() {
		var client = getClient();
		var altClient = getAltClient();
		var bucketName = createBucket(client, 26);
		var policy = policyDocumentOf(denyStatement(bucketName));
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policy));

		assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
				() -> altClient.getBucketPolicy(g -> g.bucket(bucketName)));
		assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
				() -> altClient.putBucketPolicy(p -> p.bucket(bucketName).policy(policy)));
		assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
				() -> altClient.deleteBucketPolicy(d -> d.bucket(bucketName)));
		// 정책은 그대로 남아 있다
		assertEquals(JsonParser.parseString(policy),
				JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(bucketName)).policy()));
	}

	@Test
	@Tag("ERROR")
	public void testBucketPolicyInvalidJson() {
		var client = getClient();
		var bucketName = createBucket(client, 27);

		assertMalformedPolicy(client, bucketName, "not json");
		// Statement 가 비어 있다
		assertMalformedPolicy(client, bucketName, policyDocumentOf());
		assertMalformedPolicy(client, bucketName, policyDocumentOf("2020-01-01", denyStatement(bucketName)));
	}

	@Test
	@Tag("ERROR")
	public void testBucketPolicyInvalidElement() {
		var client = getClient();
		var bucketName = createBucket(client, 28);

		var invalidEffect = denyStatement(bucketName);
		invalidEffect.addProperty(MainData.POLICY_EFFECT, "Maybe");

		var invalidAction = denyStatement(bucketName);
		invalidAction.addProperty(MainData.POLICY_ACTION, "s3:Invalid");

		var invalidPrincipal = denyStatement(bucketName);
		var principal = new JsonObject();
		principal.addProperty("AWS", "arn:aws:iam::000000000000:user/not-exist");
		invalidPrincipal.add(MainData.POLICY_PRINCIPAL, principal);

		// 없는 조건 키
		var invalidConditionKey = denyStatement(bucketName);
		invalidConditionKey.add(MainData.POLICY_CONDITION, conditionOf("StringEquals", "s3:invalid", "value"));

		// 없는 조건 연산자
		var invalidOperator = denyStatement(bucketName);
		invalidOperator.add(MainData.POLICY_CONDITION, conditionOf("InvalidEquals", "aws:SourceIp", "1.1.1.1"));

		for (var statement : List.of(invalidEffect, invalidAction, invalidPrincipal, invalidConditionKey,
				invalidOperator))
			assertMalformedPolicy(client, bucketName, policyDocumentOf(statement));

		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET_POLICY,
				() -> client.getBucketPolicy(g -> g.bucket(bucketName)));
	}

	@Test
	@Tag("ERROR")
	public void testBucketPolicyInvalidResource() {
		var client = getClient();
		var bucketName = createBucket(client, 29);

		// 다른 버킷의 리소스
		var otherBucket = denyStatement(bucketName);
		otherBucket.addProperty(MainData.POLICY_RESOURCE, "arn:aws:s3:::other-bucket-name/*");
		assertMalformedPolicy(client, bucketName, policyDocumentOf(otherBucket));

		// 버킷 대상 액션에 오브젝트 리소스
		var bucketAction = denyStatement(bucketName);
		bucketAction.addProperty(MainData.POLICY_ACTION, "s3:ListBucket");
		assertMalformedPolicy(client, bucketName, policyDocumentOf(bucketAction));

		// Resource, Principal 누락
		for (var missing : List.of(MainData.POLICY_RESOURCE, MainData.POLICY_PRINCIPAL)) {
			var statement = denyStatement(bucketName);
			statement.remove(missing);
			assertMalformedPolicy(client, bucketName, policyDocumentOf(statement));
		}
	}

	@Test
	@Tag("Max")
	public void testBucketPolicyTooLarge() {
		var client = getClient();
		var bucketName = createBucket(client, 30);

		// 정책 문서는 20KB 까지
		var statements = new JsonObject[70];
		for (int i = 0; i < statements.length; i++) {
			statements[i] = denyStatement(bucketName);
			statements[i].addProperty("Sid", "statement" + i);
			statements[i].add(MainData.POLICY_CONDITION,
					conditionOf("StringEquals", "aws:Referer", "x".repeat(180)));
		}
		var policy = policyDocumentOf(statements);
		assertTrue(policy.length() > 20480);
		assertMalformedPolicy(client, bucketName, policy);
	}
	// endregion

	// region 정책 효과 (AWS 실측 기준)
	// 정책을 바꾼 뒤에는 새 클라이언트로 확인한다(같은 연결은 바뀌기 전 권한으로 답할 수 있다).
	// Deny 는 정리에 필요 없는 액션(GetObject, PutObject 등)으로만 건다.

	static JsonElement jsonOf(Object value) {
		if (value instanceof JsonElement element)
			return element;
		if (value instanceof List<?> list) {
			var array = new JsonArray();
			for (var item : list)
				array.add(jsonOf(item));
			return array;
		}
		return new JsonPrimitive(value.toString());
	}

	/** 항목을 바꾼 객체를 돌려준다. value 가 null 이면 그 항목을 뺀다(NotAction 등으로 바꿀 때). */
	static JsonObject with(JsonObject object, String name, Object value) {
		if (value == null)
			object.remove(name);
		else
			object.add(name, jsonOf(value));
		return object;
	}

	static JsonObject jsonObjectOf(String name, Object value) {
		return with(new JsonObject(), name, value);
	}

	static String arnOf(String resource) {
		return MainData.POLICY_RESOURCE_PREFIX + resource;
	}

	JsonObject altPrincipal() {
		return jsonObjectOf("CanonicalUser", config.altUser.id);
	}

	/** 주체가 서브 사용자인 문장을 만든다. action, resource 는 문자열이나 목록이고, null 이면 넣지 않는다. */
	JsonObject statementOf(String effect, Object action, Object resource) {
		var statement = new JsonObject();
		statement.addProperty(MainData.POLICY_EFFECT, effect);
		statement.add(MainData.POLICY_PRINCIPAL, altPrincipal());
		with(statement, MainData.POLICY_ACTION, action);
		with(statement, MainData.POLICY_RESOURCE, resource);
		return statement;
	}

	static void putPolicy(S3Client client, String bucketName, JsonObject... statements) {
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocumentOf(statements)));
	}

	static void assertDenied(Executable executable) {
		assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED, executable);
	}

	@Test
	@Tag("Effect")
	public void testBucketPolicyAllowUser() {
		var key = "testBucketPolicyAllowUser";
		var client = getClient();
		var bucketName = createBucket(client, 31);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")));
		assertFalse(client.getBucketPolicyStatus(g -> g.bucket(bucketName)).policyStatus().isPublic());

		var altClient = getAltClient();
		assertEquals("content", getBody(altClient.getObject(g -> g.bucket(bucketName).key(key))));
		assertEquals(7, altClient.headObject(h -> h.bucket(bucketName).key(key)).contentLength().intValue());
		// 허용한 액션 말고는 그대로 거부된다
		assertDenied(() -> altClient.putObject(p -> p.bucket(bucketName).key("new"), RequestBody.fromString("x")));
		assertDenied(() -> altClient.listObjectsV2(l -> l.bucket(bucketName)));
		assertDenied(() -> altClient.getObjectAcl(g -> g.bucket(bucketName).key(key)));
		assertDenied(() -> altClient.getObjectTagging(g -> g.bucket(bucketName).key(key)));
		assertDenied(() -> altClient.deleteObject(d -> d.bucket(bucketName).key(key)));
		// 목록 권한이 없으면 없는 키도 403 이다
		assertDenied(() -> altClient.getObject(g -> g.bucket(bucketName).key("not-exist")));
		// 정책에 없는 주체
		assertDenied(() -> getPublicClient().getObject(g -> g.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("Effect")
	public void testBucketPolicyDenyOverridesAllow() {
		var client = getClient();
		var bucketName = createBucket(client, 32);
		createObjects(client, bucketName, List.of("public/a", "private/a"));
		putPolicy(client, bucketName,
				statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
				statementOf("Deny", "s3:GetObject", arnOf(bucketName + "/private/*")));

		var altClient = getAltClient();
		assertEquals("public/a", getBody(altClient.getObject(g -> g.bucket(bucketName).key("public/a"))));
		assertDenied(() -> altClient.getObject(g -> g.bucket(bucketName).key("private/a")));
		// Deny 의 주체가 아닌 소유자는 읽을 수 있다
		assertEquals("private/a", getBody(getClient().getObject(g -> g.bucket(bucketName).key("private/a"))));
	}

	@Test
	@Tag("Effect")
	public void testBucketPolicyDenyOwner() {
		var key = "testBucketPolicyDenyOwner";
		var client = getClient();
		var bucketName = createBucket(client, 33);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		putPolicy(client, bucketName, with(statementOf("Deny", "s3:GetObject", arnOf(bucketName + "/*")),
				MainData.POLICY_PRINCIPAL, "*"));

		// 명시적 Deny 는 버킷 소유자에게도 적용된다
		var owner = getClient();
		assertDenied(() -> owner.getObject(g -> g.bucket(bucketName).key(key)));
		assertS3Error(HttpStatus.SC_FORBIDDEN, null, () -> owner.headObject(h -> h.bucket(bucketName).key(key)));
		assertDenied(() -> owner.copyObject(c -> c.sourceBucket(bucketName).sourceKey(key)
				.destinationBucket(bucketName).destinationKey("copy")));
		// 거부하지 않은 액션은 그대로 된다
		owner.putObject(p -> p.bucket(bucketName).key("new"), RequestBody.fromString("x"));
		assertTrue(owner.getObjectTagging(g -> g.bucket(bucketName).key(key)).tagSet().isEmpty());
	}

	@Test
	@Tag("NotAction")
	public void testBucketPolicyNotActionDeny() {
		var key = "testBucketPolicyNotActionDeny";
		var client = getClient();
		var bucketName = createBucket(client, 34);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		var resources = List.of(arnOf(bucketName), arnOf(bucketName + "/*"));
		putPolicy(client, bucketName,
				statementOf("Allow", "s3:*", resources),
				// GetObject, ListBucket 이 아닌 모든 액션을 거부
				with(statementOf("Deny", null, resources), "NotAction", List.of("s3:GetObject", "s3:ListBucket")));

		var altClient = getAltClient();
		assertEquals("content", getBody(altClient.getObject(g -> g.bucket(bucketName).key(key))));
		assertEquals(1, altClient.listObjectsV2(l -> l.bucket(bucketName)).keyCount().intValue());
		assertDenied(() -> altClient.putObject(p -> p.bucket(bucketName).key("new"), RequestBody.fromString("x")));
		assertDenied(() -> altClient.deleteObject(d -> d.bucket(bucketName).key(key)));
		assertDenied(() -> altClient.getObjectTagging(g -> g.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("NotAction")
	public void testBucketPolicyNotActionAllow() {
		var key = "testBucketPolicyNotActionAllow";
		var client = getClient();
		var bucketName = createBucket(client, 35);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		// PutObject, DeleteObject 가 아닌 모든 오브젝트 액션을 허용
		putPolicy(client, bucketName, with(statementOf("Allow", null, arnOf(bucketName + "/*")),
				"NotAction", List.of("s3:PutObject", "s3:DeleteObject")));

		var altClient = getAltClient();
		assertEquals("content", getBody(altClient.getObject(g -> g.bucket(bucketName).key(key))));
		assertTrue(altClient.getObjectTagging(g -> g.bucket(bucketName).key(key)).tagSet().isEmpty());
		assertDenied(() -> altClient.putObject(p -> p.bucket(bucketName).key("new"), RequestBody.fromString("x")));
		assertDenied(() -> altClient.deleteObject(d -> d.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("NotResource")
	public void testBucketPolicyNotResourceAllow() {
		var client = getClient();
		var bucketName = createBucket(client, 36);
		createObjects(client, bucketName, List.of("public/a", "private/a"));
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", null),
				"NotResource", arnOf(bucketName + "/private/*")));

		var altClient = getAltClient();
		assertEquals("public/a", getBody(altClient.getObject(g -> g.bucket(bucketName).key("public/a"))));
		assertDenied(() -> altClient.getObject(g -> g.bucket(bucketName).key("private/a")));
	}

	@Test
	@Tag("NotResource")
	public void testBucketPolicyNotResourceDeny() {
		var client = getClient();
		var bucketName = createBucket(client, 37);
		createObjects(client, bucketName, List.of("public/a", "private/a"));
		putPolicy(client, bucketName,
				statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
				// public/ 아래가 아닌 것은 모두 거부
				with(statementOf("Deny", "s3:GetObject", null), "NotResource", arnOf(bucketName + "/public/*")));

		var altClient = getAltClient();
		assertEquals("public/a", getBody(altClient.getObject(g -> g.bucket(bucketName).key("public/a"))));
		assertDenied(() -> altClient.getObject(g -> g.bucket(bucketName).key("private/a")));
	}

	@Test
	@Tag("NotPrincipal")
	public void testBucketPolicyNotPrincipal() {
		var key = "testBucketPolicyNotPrincipal";
		var client = getClient();
		var bucketName = createBucket(client, 38);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		var resource = arnOf(bucketName + "/*");
		// Allow 에는 NotPrincipal 을 쓸 수 없다
		var allowNotPrincipal = with(statementOf("Allow", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL, null);
		with(allowNotPrincipal, MainData.POLICY_NOT_PRINCIPAL, altPrincipal());
		assertMalformedPolicy(client, bucketName, policyDocumentOf(allowNotPrincipal));

		// 서브 사용자가 아닌 모든 주체의 GetObject 를 거부(소유자 포함)
		var deny = with(statementOf("Deny", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL, null);
		with(deny, MainData.POLICY_NOT_PRINCIPAL, altPrincipal());
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", resource), deny);

		assertEquals("content", getBody(getAltClient().getObject(g -> g.bucket(bucketName).key(key))));
		assertDenied(() -> getClient().getObject(g -> g.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("Wildcard")
	public void testBucketPolicyResourceWildcard() {
		var client = getClient();
		var bucketName = createBucket(client, 39);
		createObjects(client, bucketName,
				List.of("a1/file1.txt", "a1/file10.txt", "b1/file1.txt", "a1/sub/file2.txt", "a1/file1.TXT"));
		// * 는 0자 이상(/ 포함), ? 는 정확히 한 글자, 대소문자를 구분한다
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/a*/file?.txt")));

		var altClient = getAltClient();
		for (var key : List.of("a1/file1.txt", "a1/sub/file2.txt"))
			assertEquals(key, getBody(altClient.getObject(g -> g.bucket(bucketName).key(key))));
		for (var key : List.of("a1/file10.txt", "b1/file1.txt", "a1/file1.TXT"))
			assertDenied(() -> altClient.getObject(g -> g.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("Wildcard")
	public void testBucketPolicyActionWildcard() {
		var key = "testBucketPolicyActionWildcard";
		var client = getClient();
		var bucketName = createBucket(client, 40);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		putPolicy(client, bucketName,
				statementOf("Allow", "s3:Get*", List.of(arnOf(bucketName), arnOf(bucketName + "/*"))));

		var altClient = getAltClient();
		assertEquals("content", getBody(altClient.getObject(g -> g.bucket(bucketName).key(key))));
		assertEquals(1, altClient.getObjectAcl(g -> g.bucket(bucketName).key(key)).grants().size());
		assertTrue(altClient.getObjectTagging(g -> g.bucket(bucketName).key(key)).tagSet().isEmpty());
		assertNull(altClient.getBucketVersioning(g -> g.bucket(bucketName)).status());
		altClient.getBucketLocation(g -> g.bucket(bucketName));
		altClient.getBucketAcl(g -> g.bucket(bucketName));
		// Get 으로 시작하지 않는 액션
		assertDenied(() -> altClient.listObjectsV2(l -> l.bucket(bucketName)));
		assertDenied(() -> altClient.putObject(p -> p.bucket(bucketName).key("new"), RequestBody.fromString("x")));
	}

	@Test
	@Tag("Wildcard")
	public void testBucketPolicyActionCaseInsensitive() {
		var key = "testBucketPolicyActionCaseInsensitive";
		var client = getClient();
		var bucketName = createBucket(client, 41);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		// 액션 이름은 대소문자를 구분하지 않는다
		putPolicy(client, bucketName, statementOf("Allow", "s3:getobject", arnOf(bucketName + "/*")));
		assertEquals("content", getBody(getAltClient().getObject(g -> g.bucket(bucketName).key(key))));
	}

	@Test
	@Tag("Resource")
	public void testBucketPolicyListBucketResource() {
		var key = "testBucketPolicyListBucketResource";
		var client = getClient();
		var bucketName = createBucket(client, 42);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		putPolicy(client, bucketName, statementOf("Allow", "s3:ListBucket", arnOf(bucketName)));

		var altClient = getAltClient();
		assertEquals(1, altClient.listObjectsV2(l -> l.bucket(bucketName)).keyCount().intValue());
		assertEquals(1, altClient.listObjects(l -> l.bucket(bucketName)).contents().size());
		altClient.headBucket(h -> h.bucket(bucketName));
		// ListBucket 만으로는 읽을 수 없고, 버전·멀티파트 목록은 다른 액션이다
		assertDenied(() -> altClient.getObject(g -> g.bucket(bucketName).key(key)));
		assertDenied(() -> altClient.listObjectVersions(l -> l.bucket(bucketName)));
		assertDenied(() -> altClient.listMultipartUploads(l -> l.bucket(bucketName)));
		// 목록 권한이 있으면 없는 키는 404 다
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> altClient.getObject(g -> g.bucket(bucketName).key("not-exist")));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyListPrefixCondition() {
		var client = getClient();
		var bucketName = createBucket(client, 43);
		createObjects(client, bucketName, List.of("public/a", "private/a"));
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:ListBucket", arnOf(bucketName)),
				MainData.POLICY_CONDITION, conditionOf("StringEquals", "s3:prefix", "public/")));

		var altClient = getAltClient();
		assertEquals(1,
				altClient.listObjectsV2(l -> l.bucket(bucketName).prefix("public/")).keyCount().intValue());
		assertEquals(1, altClient.listObjects(l -> l.bucket(bucketName).prefix("public/")).contents().size());
		assertDenied(() -> altClient.listObjectsV2(l -> l.bucket(bucketName)));
		assertDenied(() -> altClient.listObjectsV2(l -> l.bucket(bucketName).prefix("public/a")));
		assertDenied(() -> altClient.listObjectsV2(l -> l.bucket(bucketName).prefix("private/")));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyListConditionKeys() {
		var client = getClient();
		var bucketName = createBucket(client, 44);
		createObjects(client, bucketName, List.of("public/a", "private/a"));
		// 조건 연산자가 여럿이면 모두 맞아야 한다
		var condition = conditionOf("StringLike", "s3:prefix", "public/*");
		with(condition, "StringEquals", jsonObjectOf("s3:delimiter", "/"));
		with(condition, "NumericLessThanEquals", jsonObjectOf("s3:max-keys", "10"));
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:ListBucket", arnOf(bucketName)),
				MainData.POLICY_CONDITION, condition));

		var altClient = getAltClient();
		var response = altClient
				.listObjectsV2(l -> l.bucket(bucketName).prefix("public/").delimiter("/").maxKeys(10));
		assertEquals(1, response.keyCount().intValue());
		assertDenied(() -> altClient.listObjectsV2(l -> l.bucket(bucketName).prefix("public/").maxKeys(10)));
		assertDenied(() -> altClient
				.listObjectsV2(l -> l.bucket(bucketName).prefix("public/").delimiter("/").maxKeys(11)));
		assertDenied(() -> altClient.listObjectsV2(l -> l.bucket(bucketName).prefix("public/").delimiter("/")));
		assertDenied(() -> altClient
				.listObjectsV2(l -> l.bucket(bucketName).prefix("private/").delimiter("/").maxKeys(10)));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyListDenyPrefix() {
		var client = getClient();
		var bucketName = createBucket(client, 45);
		createObjects(client, bucketName, List.of("public/a", "private/a"));
		var resource = arnOf(bucketName);
		putPolicy(client, bucketName,
				statementOf("Allow", "s3:ListBucket", resource),
				with(statementOf("Deny", "s3:ListBucket", resource),
						MainData.POLICY_CONDITION, conditionOf("StringLike", "s3:prefix", "private/*")));

		var altClient = getAltClient();
		assertDenied(() -> altClient.listObjectsV2(l -> l.bucket(bucketName).prefix("private/")));
		// 조건은 요청의 prefix 값만 본다. 응답에 private/ 아래 키가 들어 있어도 막지 않는다
		assertEquals(2, altClient.listObjectsV2(l -> l.bucket(bucketName)).keyCount().intValue());
		assertEquals(1, altClient.listObjectsV2(l -> l.bucket(bucketName).prefix("priv")).keyCount().intValue());
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyListMaxKeys() {
		var client = getClient();
		var bucketName = createBucket(client, 46);
		createObjects(client, bucketName, List.of("a"));
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:ListBucket", arnOf(bucketName)),
				MainData.POLICY_CONDITION, conditionOf("NumericLessThanEquals", "s3:max-keys", "10")));

		var altClient = getAltClient();
		assertEquals(1, altClient.listObjectsV2(l -> l.bucket(bucketName).maxKeys(10)).keyCount().intValue());
		assertEquals(1, altClient.listObjects(l -> l.bucket(bucketName).maxKeys(5)).contents().size());
		assertDenied(() -> altClient.listObjectsV2(l -> l.bucket(bucketName).maxKeys(11)));
		// max-keys 를 보내지 않으면 조건 키가 없어 맞지 않는다
		assertDenied(() -> altClient.listObjectsV2(l -> l.bucket(bucketName)));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicySecureTransport() {
		var key = "testBucketPolicySecureTransport";
		var client = getClient();
		var bucketName = createBucket(client, 47);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		var deny = with(statementOf("Deny", "s3:GetObject", arnOf(bucketName + "/*")), MainData.POLICY_PRINCIPAL, "*");
		with(deny, MainData.POLICY_CONDITION, conditionOf("Bool", "aws:SecureTransport", "false"));
		putPolicy(client, bucketName, deny);

		var httpClient = createClient(false, config.mainUser, false, RequestChecksumCalculation.WHEN_REQUIRED,
				ResponseChecksumValidation.WHEN_REQUIRED);
		var httpsClient = getClientHttps(false);
		assertEquals("content", getBody(httpsClient.getObject(g -> g.bucket(bucketName).key(key))));
		assertDenied(() -> httpClient.getObject(g -> g.bucket(bucketName).key(key)));
		// 거부한 액션이 아니면 http 로도 된다
		httpClient.putObject(p -> p.bucket(bucketName).key("new"), RequestBody.fromString("x"));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicySourceIp() {
		var key = "testBucketPolicySourceIp";
		var client = getClient();
		// 조건과, 서브 사용자의 GetObject 가 되는지. 192.0.2.0/24 는 문서용 대역이라 요청 주소가 될 수 없다
		var conditions = List.of(
				conditionOf("IpAddress", "aws:SourceIp", "0.0.0.0/0"),
				conditionOf("IpAddress", "aws:SourceIp", "192.0.2.0/24"),
				conditionOf("NotIpAddress", "aws:SourceIp", "192.0.2.0/24"),
				conditionOf("NotIpAddress", "aws:SourceIp", "0.0.0.0/0"),
				jsonObjectOf("IpAddress", jsonObjectOf("aws:SourceIp", List.of("192.0.2.0/24", "0.0.0.0/0"))));
		var allowed = List.of(true, false, true, false, true);
		for (int i = 0; i < conditions.size(); i++) {
			var bucketName = createBucket(client, 48);
			client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
			putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
					MainData.POLICY_CONDITION, conditions.get(i)));
			var altClient = getAltClient();
			if (allowed.get(i))
				assertEquals("content", getBody(altClient.getObject(g -> g.bucket(bucketName).key(key))));
			else
				assertDenied(() -> altClient.getObject(g -> g.bucket(bucketName).key(key)));
		}

		var bucketName = createBucket(client, 48);
		assertMalformedPolicy(client, bucketName,
				policyDocumentOf(with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
						MainData.POLICY_CONDITION, conditionOf("IpAddress", "aws:SourceIp", "not-an-ip"))));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyDenyUnencryptedPut() {
		var key = "testBucketPolicyDenyUnencryptedPut";
		var client = getClient();
		var bucketName = createBucket(client, 49);
		var deny = with(statementOf("Deny", "s3:PutObject", arnOf(bucketName + "/*")), MainData.POLICY_PRINCIPAL, "*");
		with(deny, MainData.POLICY_CONDITION,
				conditionOf("StringNotEquals", "s3:x-amz-server-side-encryption", "AES256"));
		putPolicy(client, bucketName, deny);

		var owner = getClient();
		// 헤더가 없으면 값이 AES256 이 아닌 것으로 본다
		assertDenied(() -> owner.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content")));
		owner.putObject(p -> p.bucket(bucketName).key(key).serverSideEncryption(ServerSideEncryption.AES256),
				RequestBody.fromString("content"));
		// 멀티파트 시작과 복사도 PutObject 액션이다
		assertDenied(() -> owner.createMultipartUpload(c -> c.bucket(bucketName).key("multi")));
		assertDenied(() -> owner.copyObject(c -> c.sourceBucket(bucketName).sourceKey(key)
				.destinationBucket(bucketName).destinationKey("copy")));
		owner.copyObject(c -> c.sourceBucket(bucketName).sourceKey(key).destinationBucket(bucketName)
				.destinationKey("copy").serverSideEncryption(ServerSideEncryption.AES256));
		assertEquals("content", getBody(owner.getObject(g -> g.bucket(bucketName).key("copy"))));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyNullCondition() {
		var key = "testBucketPolicyNullCondition";
		var client = getClient();
		var bucketName = createBucket(client, 50);
		// 암호화 헤더가 없는(Null) 업로드를 거부
		var deny = with(statementOf("Deny", "s3:PutObject", arnOf(bucketName + "/*")), MainData.POLICY_PRINCIPAL, "*");
		with(deny, MainData.POLICY_CONDITION, conditionOf("Null", "s3:x-amz-server-side-encryption", "true"));
		putPolicy(client, bucketName, deny);

		var owner = getClient();
		assertDenied(() -> owner.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content")));
		owner.putObject(p -> p.bucket(bucketName).key(key).serverSideEncryption(ServerSideEncryption.AES256),
				RequestBody.fromString("content"));
		assertEquals(ServerSideEncryption.AES256,
				owner.headObject(h -> h.bucket(bucketName).key(key)).serverSideEncryption());
	}

	@Test
	@Tag("Version")
	public void testBucketPolicyGetObjectVersionAction() {
		var key = "testBucketPolicyGetObjectVersionAction";
		var client = getClient();
		var bucketName = createBucket(client, 51);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var version1 = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("1")).versionId();
		var version2 = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("2")).versionId();
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")));

		var altClient = getAltClient();
		assertEquals("2", getBody(altClient.getObject(g -> g.bucket(bucketName).key(key))));
		// 버전을 지정한 조회는 s3:GetObjectVersion 이 필요하다(최신 버전이어도)
		for (var versionId : List.of(version1, version2))
			assertDenied(() -> altClient.getObject(g -> g.bucket(bucketName).key(key).versionId(versionId)));
		assertS3Error(HttpStatus.SC_FORBIDDEN, null,
				() -> altClient.headObject(h -> h.bucket(bucketName).key(key).versionId(version1)));
	}

	@Test
	@Tag("Version")
	public void testBucketPolicyVersionIdCondition() {
		var key = "testBucketPolicyVersionIdCondition";
		var client = getClient();
		var bucketName = createBucket(client, 52);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var version1 = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("1")).versionId();
		var version2 = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("2")).versionId();
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObjectVersion", arnOf(bucketName + "/*")),
				MainData.POLICY_CONDITION, conditionOf("StringEquals", "s3:VersionId", version1)));

		var altClient = getAltClient();
		assertEquals("1", getBody(altClient.getObject(g -> g.bucket(bucketName).key(key).versionId(version1))));
		assertDenied(() -> altClient.getObject(g -> g.bucket(bucketName).key(key).versionId(version2)));
		// 버전을 지정하지 않은 조회는 s3:GetObject 가 필요하다
		assertDenied(() -> altClient.getObject(g -> g.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("Version")
	public void testBucketPolicyDeleteObjectVersionAction() {
		var key = "testBucketPolicyDeleteObjectVersionAction";
		var client = getClient();
		var bucketName = createBucket(client, 53);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var versionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("1")).versionId();
		putPolicy(client, bucketName, statementOf("Allow", "s3:DeleteObject", arnOf(bucketName + "/*")));

		var altClient = getAltClient();
		// 버전을 지정한 삭제는 s3:DeleteObjectVersion 이 필요하다
		assertDenied(() -> altClient.deleteObject(d -> d.bucket(bucketName).key(key).versionId(versionId)));
		var response = altClient.deleteObjects(d -> d.bucket(bucketName)
				.delete(o -> o.objects(ObjectIdentifier.builder().key(key).versionId(versionId).build())));
		assertTrue(response.deleted().isEmpty());
		assertEquals(MainData.ACCESS_DENIED, response.errors().get(0).code());
		// 버전을 지정하지 않은 삭제(삭제 마커)는 된다
		assertTrue(altClient.deleteObject(d -> d.bucket(bucketName).key(key)).deleteMarker());
		assertEquals("1", getBody(client.getObject(g -> g.bucket(bucketName).key(key).versionId(versionId))));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyRequestObjectTagKeys() {
		var client = getClient();
		var bucketName = createBucket(client, 54, ObjectOwnership.BUCKET_OWNER_ENFORCED);
		// 요청의 태그 키가 모두 project, team 안에 있어야 한다
		putPolicy(client, bucketName,
				with(statementOf("Allow", List.of("s3:PutObject", "s3:PutObjectTagging"), arnOf(bucketName + "/*")),
						MainData.POLICY_CONDITION, jsonObjectOf("ForAllValues:StringEquals",
								jsonObjectOf("s3:RequestObjectTagKeys", List.of("project", "team")))));

		var altClient = getAltClient();
		altClient.putObject(p -> p.bucket(bucketName).key("allowed").tagging("project=a"),
				RequestBody.fromString("x"));
		// 태그가 없으면 ForAllValues 는 참이다
		altClient.putObject(p -> p.bucket(bucketName).key("no-tag"), RequestBody.fromString("x"));
		assertDenied(() -> altClient.putObject(p -> p.bucket(bucketName).key("denied").tagging("project=a&owner=b"),
				RequestBody.fromString("x")));
		var tagSet = client.getObjectTagging(g -> g.bucket(bucketName).key("allowed")).tagSet();
		assertEquals(1, tagSet.size());
		assertEquals("project", tagSet.get(0).key());
		assertEquals("a", tagSet.get(0).value());
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyPutObjectAction() {
		var key = "testBucketPolicyPutObjectAction";
		var client = getClient();
		var bucketName = createBucket(client, 55, ObjectOwnership.BUCKET_OWNER_ENFORCED);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		putPolicy(client, bucketName, statementOf("Allow", "s3:PutObject", arnOf(bucketName + "/*")));

		var altClient = getAltClient();
		altClient.putObject(p -> p.bucket(bucketName).key("new"), RequestBody.fromString("x"));
		// 멀티파트 시작·파트 업로드는 PutObject 로, 시작한 사용자는 파트 목록·중단도 할 수 있다
		var uploadId = altClient.createMultipartUpload(c -> c.bucket(bucketName).key("multi")).uploadId();
		altClient.uploadPart(u -> u.bucket(bucketName).key("multi").uploadId(uploadId).partNumber(1),
				RequestBody.fromString("x"));
		assertEquals(1,
				altClient.listParts(l -> l.bucket(bucketName).key("multi").uploadId(uploadId)).parts().size());
		altClient.abortMultipartUpload(a -> a.bucket(bucketName).key("multi").uploadId(uploadId));

		// 태그를 붙이려면 PutObjectTagging, 복사하려면 원본의 GetObject 가 필요하다
		assertDenied(() -> altClient.putObject(p -> p.bucket(bucketName).key("tagged").tagging("a=b"),
				RequestBody.fromString("x")));
		assertDenied(() -> altClient.copyObject(c -> c.sourceBucket(bucketName).sourceKey(key)
				.destinationBucket(bucketName).destinationKey("copy")));
		assertDenied(() -> altClient.listMultipartUploads(l -> l.bucket(bucketName)));
		assertDenied(() -> altClient.getObject(g -> g.bucket(bucketName).key("new")));
		assertDenied(() -> altClient.deleteObject(d -> d.bucket(bucketName).key("new")));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyMultipartListActions() {
		var key = "testBucketPolicyMultipartListActions";
		var client = getClient();
		var bucketName = createBucket(client, 56);
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)).uploadId();
		client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(1),
				RequestBody.fromString("x"));
		putPolicy(client, bucketName,
				statementOf("Allow", List.of("s3:ListMultipartUploadParts", "s3:ListBucketMultipartUploads"),
						List.of(arnOf(bucketName), arnOf(bucketName + "/*"))));

		var altClient = getAltClient();
		assertEquals(1, altClient.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadId)).parts().size());
		assertEquals(1, altClient.listMultipartUploads(l -> l.bucket(bucketName)).uploads().size());
		assertDenied(() -> altClient.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadId)));
		assertDenied(() -> altClient.uploadPart(
				u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(2), RequestBody.fromString("x")));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyBucketConfigActions() {
		var client = getClient();
		var bucketName = createBucket(client, 57);
		var actions = List.of("s3:GetBucketVersioning", "s3:GetBucketTagging", "s3:PutBucketTagging",
				"s3:GetBucketCORS", "s3:PutBucketCORS", "s3:GetBucketAcl", "s3:GetBucketLocation",
				"s3:ListBucketVersions");
		putPolicy(client, bucketName, statementOf("Allow", actions, arnOf(bucketName)));

		var altClient = getAltClient();
		assertNull(altClient.getBucketVersioning(g -> g.bucket(bucketName)).status());
		altClient.getBucketAcl(g -> g.bucket(bucketName));
		altClient.getBucketLocation(g -> g.bucket(bucketName));
		assertTrue(altClient.listObjectVersions(l -> l.bucket(bucketName)).versions().isEmpty());
		// 권한은 있고 설정이 없으면 403 이 아니라 404 다
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_TAG_SET,
				() -> altClient.getBucketTagging(g -> g.bucket(bucketName)));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_CORS_CONFIGURATION,
				() -> altClient.getBucketCors(g -> g.bucket(bucketName)));
		// 설정 삭제는 Put 액션으로 판정한다
		altClient.putBucketTagging(p -> p.bucket(bucketName).tagging(t -> t.tagSet(s -> s.key("a").value("b"))));
		var tagSet = client.getBucketTagging(g -> g.bucket(bucketName)).tagSet();
		assertEquals(1, tagSet.size());
		assertEquals("a", tagSet.get(0).key());
		assertEquals("b", tagSet.get(0).value());
		altClient.deleteBucketTagging(d -> d.bucket(bucketName));
		altClient.putBucketCors(p -> p.bucket(bucketName)
				.corsConfiguration(c -> c.corsRules(r -> r.allowedMethods("GET").allowedOrigins("*"))));
		altClient.deleteBucketCors(d -> d.bucket(bucketName));

		// 허용하지 않은 액션
		assertDenied(() -> altClient.listObjectsV2(l -> l.bucket(bucketName)));
		assertDenied(() -> altClient.putBucketVersioning(
				p -> p.bucket(bucketName).versioningConfiguration(c -> c.status(BucketVersioningStatus.ENABLED))));
		assertDenied(() -> altClient.getBucketLifecycleConfiguration(g -> g.bucket(bucketName)));
		assertDenied(() -> altClient.deleteBucket(d -> d.bucket(bucketName)));
	}

	@Test
	@Tag("Form")
	public void testBucketPolicyStatementForms() {
		var key = "testBucketPolicyStatementForms";
		var client = getClient();
		var bucketName = createBucket(client, 58);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		var resource = arnOf(bucketName + "/*");
		var statement = statementOf("Allow", "s3:GetObject", resource);

		// Statement 는 배열이 아니라 객체 하나여도 된다
		var single = with(jsonObjectOf(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE),
				MainData.POLICY_STATEMENT, statement);
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(single.toString()));
		assertEquals("content", getBody(getAltClient().getObject(g -> g.bucket(bucketName).key(key))));

		// Version 을 빼면 2008-10-17 로 저장된다
		var noVersion = jsonObjectOf(MainData.POLICY_STATEMENT, List.of(statement));
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(noVersion.toString()));
		assertEquals("2008-10-17",
				JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(bucketName)).policy()).getAsJsonObject()
						.get(MainData.POLICY_VERSION).getAsString());
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocumentOf("2008-10-17", statement)));

		// Id 와 Sid 는 그대로 돌려준다. Sid 가 겹쳐도 받는다
		var policy = jsonObjectOf(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE);
		with(policy, "Id", "policy-id");
		with(policy, MainData.POLICY_STATEMENT, List.of(
				with(statementOf("Allow", "s3:GetObject", resource), "Sid", "same"),
				with(statementOf("Allow", "s3:GetObjectTagging", resource), "Sid", "same")));
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policy.toString()));
		var actual = JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(bucketName)).policy())
				.getAsJsonObject();
		assertEquals("policy-id", actual.get("Id").getAsString());
		var actualStatements = actual.getAsJsonArray(MainData.POLICY_STATEMENT);
		var expectedActions = List.of("s3:GetObject", "s3:GetObjectTagging");
		assertEquals(expectedActions.size(), actualStatements.size());
		for (int i = 0; i < actualStatements.size(); i++) {
			var actualStatement = actualStatements.get(i).getAsJsonObject();
			assertEquals("same", actualStatement.get("Sid").getAsString());
			assertEquals(expectedActions.get(i), actualStatement.get(MainData.POLICY_ACTION).getAsString());
		}

		// 주체를 여럿 적을 수 있다
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL,
				jsonObjectOf("CanonicalUser", List.of(config.altUser.id, config.mainUser.id))));
		assertEquals("content", getBody(getAltClient().getObject(g -> g.bucket(bucketName).key(key))));
	}

	@Test
	@Tag("ERROR")
	public void testBucketPolicyInvalidStatement() {
		var client = getClient();
		var bucketName = createBucket(client, 59);
		var resource = arnOf(bucketName + "/*");
		var invalidStatements = List.of(
				// 같은 뜻의 항목을 함께 쓴다
				with(statementOf("Allow", "s3:GetObject", resource), "NotAction", "s3:PutObject"),
				with(statementOf("Allow", "s3:GetObject", resource), "NotResource", arnOf(bucketName + "/a/*")),
				with(statementOf("Deny", "s3:GetObject", resource), MainData.POLICY_NOT_PRINCIPAL, altPrincipal()),
				// 필수 항목 누락
				statementOf("Allow", null, resource),
				with(statementOf("Allow", "s3:GetObject", resource), MainData.POLICY_EFFECT, null),
				new JsonObject(),
				// 값이 잘못됐다
				with(statementOf("Allow", "s3:GetObject", resource), "Unknown", "value"),
				statementOf("Allow", List.of(), resource),
				statementOf("Allow", "ec2:RunInstances", resource),
				statementOf("Allow", "s3:GetObject", "*"),
				with(statementOf("Allow", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL,
						jsonObjectOf("CanonicalUser", "0".repeat(64))));
		for (var statement : invalidStatements)
			assertMalformedPolicy(client, bucketName, policyDocumentOf(statement));
		// 최상위가 객체가 아니다
		assertMalformedPolicy(client, bucketName, "[]");
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET_POLICY,
				() -> client.getBucketPolicy(g -> g.bucket(bucketName)));
	}

	@Test
	@Tag("Delete")
	public void testBucketPolicyDeleteRevokes() {
		var key = "testBucketPolicyDeleteRevokes";
		var client = getClient();
		var bucketName = createBucket(client, 60);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")));
		assertEquals("content", getBody(getAltClient().getObject(g -> g.bucket(bucketName).key(key))));

		client.deleteBucketPolicy(d -> d.bucket(bucketName));
		assertDenied(() -> getAltClient().getObject(g -> g.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("Effect")
	public void testBucketPolicyOtherUserWrite() {
		var key = "testBucketPolicyOtherUserWrite";
		var client = getClient();
		var bucketName = createBucket(client, 61, ObjectOwnership.BUCKET_OWNER_ENFORCED);
		putPolicy(client, bucketName, statementOf("Allow",
				List.of("s3:PutObject", "s3:GetObject", "s3:DeleteObject"), arnOf(bucketName + "/*")));

		var altClient = getAltClient();
		altClient.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		// 다른 사용자가 올린 오브젝트도 버킷 소유자의 것이다
		assertEquals("content", getBody(client.getObject(g -> g.bucket(bucketName).key(key))));
		assertEquals("content", getBody(altClient.getObject(g -> g.bucket(bucketName).key(key))));
		var response = altClient.deleteObjects(d -> d.bucket(bucketName)
				.delete(o -> o.objects(ObjectIdentifier.builder().key(key).build(),
						ObjectIdentifier.builder().key("not-exist").build())));
		assertEquals(List.of("not-exist", key), response.deleted().stream().map(d -> d.key()).sorted().toList());
		assertTrue(response.errors().isEmpty());
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> client.getObject(g -> g.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("Effect")
	public void testBucketPolicyAnonymousPrefix() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 62);
		createObjects(client, bucketName, List.of("public/a", "private/a"));
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/public/*")),
				MainData.POLICY_PRINCIPAL, "*"));
		assertTrue(client.getBucketPolicyStatus(g -> g.bucket(bucketName)).policyStatus().isPublic());

		var publicClient = getPublicClient();
		assertEquals("public/a", getBody(publicClient.getObject(g -> g.bucket(bucketName).key("public/a"))));
		assertDenied(() -> publicClient.getObject(g -> g.bucket(bucketName).key("private/a")));
		assertDenied(
				() -> publicClient.putObject(p -> p.bucket(bucketName).key("public/b"), RequestBody.fromString("x")));
		assertDenied(() -> publicClient.listObjectsV2(l -> l.bucket(bucketName)));
	}
	// endregion

	// region 주체 형식 (AWS 실측 기준)
	// AWS 의 계정 ID 자리에 KSAN 은 사용자 ID 를 쓴다(getOwner, getWrongOwner).

	static String rootArnOf(String accountId) {
		return "arn:aws:iam::" + accountId + ":root";
	}

	/** 서브 사용자를 계정 ID 로 적은 주체 */
	JsonObject altAccountPrincipal() {
		return jsonObjectOf("AWS", getWrongOwner());
	}

	/** 저장된 정책에서 index 번째 문장의 주체 */
	static JsonElement storedPrincipal(S3Client client, String bucketName, int index) {
		var policy = JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(bucketName)).policy())
				.getAsJsonObject();
		return policy.getAsJsonArray(MainData.POLICY_STATEMENT).get(index).getAsJsonObject()
				.get(MainData.POLICY_PRINCIPAL);
	}

	@Test
	@Tag("Principal")
	public void testBucketPolicyPrincipalAccountId() {
		var key = "testBucketPolicyPrincipalAccountId";
		var client = getClient();
		var bucketName = createBucket(client, 63);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
				MainData.POLICY_PRINCIPAL, altAccountPrincipal()));

		assertEquals("content", getBody(getAltClient().getObject(g -> g.bucket(bucketName).key(key))));
		assertDenied(() -> getPublicClient().getObject(g -> g.bucket(bucketName).key(key)));
		// 계정 ID 는 root ARN 으로 바뀌어 저장된다
		assertEquals(jsonObjectOf("AWS", rootArnOf(getWrongOwner())), storedPrincipal(client, bucketName, 0));
	}

	@Test
	@Tag("Principal")
	public void testBucketPolicyPrincipalRootArn() {
		var client = getClient();
		var bucketName = createBucket(client, 64);
		createObjects(client, bucketName, List.of("public/a", "private/a"));
		var resource = arnOf(bucketName + "/*");
		putPolicy(client, bucketName,
				with(statementOf("Allow", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL,
						jsonObjectOf("AWS", rootArnOf(getWrongOwner()))),
				// 소유자 계정도 root ARN 으로 거부할 수 있다
				with(statementOf("Deny", "s3:GetObject", arnOf(bucketName + "/private/*")),
						MainData.POLICY_PRINCIPAL, jsonObjectOf("AWS", rootArnOf(getOwner()))));

		var altClient = getAltClient();
		assertEquals("public/a", getBody(altClient.getObject(g -> g.bucket(bucketName).key("public/a"))));
		assertEquals("private/a", getBody(altClient.getObject(g -> g.bucket(bucketName).key("private/a"))));
		var owner = getClient();
		assertEquals("public/a", getBody(owner.getObject(g -> g.bucket(bucketName).key("public/a"))));
		assertDenied(() -> owner.getObject(g -> g.bucket(bucketName).key("private/a")));
		// root ARN 은 그대로 저장된다
		assertEquals(jsonObjectOf("AWS", rootArnOf(getWrongOwner())), storedPrincipal(client, bucketName, 0));
	}

	@Test
	@Tag("Principal")
	public void testBucketPolicyPrincipalCanonicalStored() {
		var key = "testBucketPolicyPrincipalCanonicalStored";
		var client = getClient();
		var bucketName = createBucket(client, 65);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")));

		assertEquals("content", getBody(getAltClient().getObject(g -> g.bucket(bucketName).key(key))));
		// CanonicalUser 는 계정의 root ARN 으로 바뀌어 저장된다
		assertEquals(jsonObjectOf("AWS", rootArnOf(getWrongOwner())), storedPrincipal(client, bucketName, 0));
	}

	@Test
	@Tag("Principal")
	public void testBucketPolicyPrincipalAnyForms() {
		var key = "testBucketPolicyPrincipalAnyForms";
		var client = getClient();
		// "*" 와 {"AWS": "*"} 는 같은 뜻이다
		for (var principal : List.<JsonElement>of(new JsonPrimitive("*"), jsonObjectOf("AWS", "*"))) {
			var bucketName = createBucketCannedAcl(client, 66);
			client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
			putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
					MainData.POLICY_PRINCIPAL, principal));

			assertEquals("content", getBody(getPublicClient().getObject(g -> g.bucket(bucketName).key(key))));
			assertEquals("content", getBody(getAltClient().getObject(g -> g.bucket(bucketName).key(key))));
			assertTrue(client.getBucketPolicyStatus(g -> g.bucket(bucketName)).policyStatus().isPublic());
			assertEquals(principal, storedPrincipal(client, bucketName, 0));
		}
	}

	@Test
	@Tag("Principal")
	public void testBucketPolicyPrincipalMixed() {
		var client = getClient();
		var bucketName = createBucket(client, 67);
		createObjects(client, bucketName, List.of("public/a", "private/a"));
		// 한 주체에 AWS 와 CanonicalUser 를 함께 적으면 어느 쪽이든 맞으면 된다
		var mixed = jsonObjectOf("AWS", List.of(getOwner()));
		with(mixed, "CanonicalUser", List.of(config.altUser.id));
		putPolicy(client, bucketName,
				with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")), MainData.POLICY_PRINCIPAL,
						altAccountPrincipal()),
				with(statementOf("Deny", "s3:GetObject", arnOf(bucketName + "/private/*")),
						MainData.POLICY_PRINCIPAL, mixed));

		var altClient = getAltClient();
		var owner = getClient();
		for (var reader : List.of(altClient, owner)) {
			assertEquals("public/a", getBody(reader.getObject(g -> g.bucket(bucketName).key("public/a"))));
			assertDenied(() -> reader.getObject(g -> g.bucket(bucketName).key("private/a")));
		}
		assertDenied(() -> getPublicClient().getObject(g -> g.bucket(bucketName).key("public/a")));
	}

	@Test
	@Tag("Principal")
	public void testBucketPolicyPrincipalInvalid() {
		var client = getClient();
		var bucketName = createBucket(client, 68);
		var resource = arnOf(bucketName + "/*");
		var principals = List.<JsonElement>of(
				// 없는 계정
				jsonObjectOf("AWS", "000000000000"),
				jsonObjectOf("AWS", rootArnOf("000000000000")),
				// 형식이 틀린 ARN
				jsonObjectOf("AWS", "arn:aws:iam::not-an-account:root"),
				jsonObjectOf("AWS", "arn:aws:s3:::" + bucketName),
				// 없는 IAM 사용자
				jsonObjectOf("AWS", "arn:aws:iam::" + getWrongOwner() + ":user/not-exist-user"),
				// 주체 종류 이름은 대소문자를 구분한다
				jsonObjectOf("aws", getWrongOwner()),
				jsonObjectOf("Unknown", getWrongOwner()),
				// 빈 값
				new JsonPrimitive(""),
				jsonObjectOf("AWS", List.of()),
				new JsonObject());
		// 모두 400 MalformedPolicy 여야 한다. 다르게 답한 주체를 모아 한 번에 보인다
		var unexpected = new ArrayList<String>();
		for (var principal : principals) {
			var policy = policyDocumentOf(
					with(statementOf("Allow", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL, principal));
			try {
				client.putBucketPolicy(p -> p.bucket(bucketName).policy(policy));
				unexpected.add(principal + " => 200");
				client.deleteBucketPolicy(d -> d.bucket(bucketName));
			} catch (AwsServiceException e) {
				if (e.statusCode() != HttpStatus.SC_BAD_REQUEST
						|| !MainData.MALFORMED_POLICY.equals(e.awsErrorDetails().errorCode()))
					unexpected.add(principal + " => " + e.statusCode() + " " + e.awsErrorDetails().errorCode());
			}
		}
		assertEquals(List.of(), unexpected);
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET_POLICY,
				() -> client.getBucketPolicy(g -> g.bucket(bucketName)));
	}

	@Test
	@Tag("Principal")
	public void testBucketPolicyNotPrincipalAccountId() {
		var key = "testBucketPolicyNotPrincipalAccountId";
		var client = getClient();
		var bucketName = createBucket(client, 69);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		var resource = arnOf(bucketName + "/*");
		// 서브 사용자 계정이 아닌 모든 주체의 GetObject 를 거부(소유자 포함)
		var deny = with(statementOf("Deny", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL, null);
		with(deny, MainData.POLICY_NOT_PRINCIPAL, jsonObjectOf("AWS", rootArnOf(getWrongOwner())));
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", resource),
				MainData.POLICY_PRINCIPAL, altAccountPrincipal()), deny);

		assertEquals("content", getBody(getAltClient().getObject(g -> g.bucket(bucketName).key(key))));
		assertDenied(() -> getClient().getObject(g -> g.bucket(bucketName).key(key)));
	}
	// endregion

	// region 정책 공개 판정 (AWS 실측 기준)

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusDenyOnly() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 70);
		putPolicy(client, bucketName, denyStatement(bucketName));
		assertFalse(client.getBucketPolicyStatus(g -> g.bucket(bucketName)).policyStatus().isPublic());
	}

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusAccountPrincipal() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 71);
		var resource = arnOf(bucketName + "/*");
		var principals = List.<JsonElement>of(altAccountPrincipal(), jsonObjectOf("AWS", rootArnOf(getWrongOwner())),
				altPrincipal());
		for (var principal : principals) {
			putPolicy(client, bucketName,
					with(statementOf("Allow", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL, principal));
			assertFalse(client.getBucketPolicyStatus(g -> g.bucket(bucketName)).policyStatus().isPublic());
		}
	}

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusRestrictingCondition() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 72);
		var resource = arnOf(bucketName + "/*");
		// 주체가 * 여도 접근 주체를 좁히는 조건이 있으면 공개가 아니다
		var conditions = List.of(
				conditionOf("StringEquals", "aws:SourceVpc", "vpc-12345678"),
				conditionOf("StringEquals", "aws:SourceVpce", "vpce-12345678"),
				conditionOf("StringEquals", "aws:PrincipalAccount", getWrongOwner()),
				conditionOf("StringEquals", "aws:SourceAccount", getWrongOwner()),
				// 요청 내용만 보는 조건은 누구나 맞출 수 있어 공개다
				conditionOf("StringEquals", "aws:Referer", "http://example.com"),
				conditionOf("StringEquals", "aws:UserAgent", "agent"),
				conditionOf("Bool", "aws:SecureTransport", "true"));
		var expected = List.of(false, false, false, false, true, true, true);
		// 판정이 다른 조건을 모아 한 번에 보인다
		var unexpected = new ArrayList<String>();
		for (int i = 0; i < conditions.size(); i++) {
			putPolicy(client, bucketName, with(with(statementOf("Allow", "s3:GetObject", resource),
					MainData.POLICY_PRINCIPAL, "*"), MainData.POLICY_CONDITION, conditions.get(i)));
			var isPublic = client.getBucketPolicyStatus(g -> g.bucket(bucketName)).policyStatus().isPublic();
			if (!expected.get(i).equals(isPublic))
				unexpected.add(conditions.get(i) + " => " + isPublic);
		}
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusMixed() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 73);
		var resource = arnOf(bucketName + "/*");
		// 공개 Allow 가 하나라도 있으면 Deny 가 함께 있어도 공개다
		putPolicy(client, bucketName,
				with(statementOf("Allow", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL, "*"),
				with(statementOf("Deny", "s3:GetObject", arnOf(bucketName + "/private/*")),
						MainData.POLICY_PRINCIPAL, "*"));
		assertTrue(client.getBucketPolicyStatus(g -> g.bucket(bucketName)).policyStatus().isPublic());

		// 특정 주체 Allow 와 공개 Deny 만 있으면 공개가 아니다
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", resource),
				with(statementOf("Deny", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL, "*"));
		assertFalse(client.getBucketPolicyStatus(g -> g.bucket(bucketName)).policyStatus().isPublic());
	}
	// endregion

	// region 조건 연산자 (AWS 실측 기준)
	// 여러 경우를 한 테스트에서 확인할 때는 기대와 다른 결과를 모아 한 번에 보인다.

	/** 허용을 기대한 요청이 403 AccessDenied 이면 다시 보내는 횟수와 간격(AWS 는 넣은 정책이 늦게 반영될 수 있다) */
	static final int ACCESS_RETRY_COUNT = 5;
	static final int ACCESS_RETRY_DELAY_MS = 2000;

	/** allowed 면 성공해야 하고, 아니면 403 AccessDenied 여야 한다. 다르면 unexpected 에 남긴다 */
	static void checkAccess(List<String> unexpected, String label, boolean allowed, Executable executable) {
		for (int attempt = 0;; attempt++) {
			try {
				executable.execute();
				if (!allowed)
					unexpected.add(label + " => 200");
				return;
			} catch (AwsServiceException e) {
				var denied = e.statusCode() == HttpStatus.SC_FORBIDDEN
						&& MainData.ACCESS_DENIED.equals(e.awsErrorDetails().errorCode());
				if (allowed && denied && attempt < ACCESS_RETRY_COUNT) {
					sleep(ACCESS_RETRY_DELAY_MS);
					continue;
				}
				if (allowed || !denied)
					unexpected.add(label + " => " + e.statusCode() + " " + e.awsErrorDetails().errorCode());
				return;
			} catch (Throwable e) {
				unexpected.add(label + " => " + e);
				return;
			}
		}
	}

	static void sleep(int milliseconds) {
		try {
			Thread.sleep(milliseconds);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	/** 정책이 반영되기 전에 첫 요청이 거부되면 AWS 는 그 연결에서 거부를 한동안 이어 쓰므로, 정책을 넣고 잠시 기다린다 */
	void waitPolicyPropagation() {
		if (config.isAWS())
			sleep(5000);
	}

	/** 서브 사용자에게 condition 을 붙여 ListBucket 을 허용한 새 버킷 */
	String createListBucketWith(S3Client client, int testId, JsonObject condition) {
		var bucketName = createBucket(client, testId);
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:ListBucket", arnOf(bucketName)),
				MainData.POLICY_CONDITION, condition));
		return bucketName;
	}

	/** 서브 사용자가 prefix(null 이면 보내지 않는다)로 목록을 볼 수 있는지 확인한다 */
	void checkListPrefix(List<String> unexpected, String bucketName, String label, String prefix, boolean allowed) {
		var altClient = getAltClient();
		checkAccess(unexpected, label + " prefix=" + prefix, allowed,
				() -> altClient.listObjectsV2(l -> l.bucket(bucketName).prefix(prefix)));
	}

	/** 서브 사용자가 max-keys 로 목록을 볼 수 있는지 확인한다 */
	void checkListMaxKeys(List<String> unexpected, String bucketName, String label, int maxKeys, boolean allowed) {
		var altClient = getAltClient();
		checkAccess(unexpected, label + " max-keys=" + maxKeys, allowed,
				() -> altClient.listObjectsV2(l -> l.bucket(bucketName).maxKeys(maxKeys)));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyStringOperators() {
		var client = getClient();
		var unexpected = new ArrayList<String>();

		// StringEquals 는 대소문자를 구분한다
		var bucketName = createListBucketWith(client, 74, conditionOf("StringEquals", "s3:prefix", "Public/"));
		checkListPrefix(unexpected, bucketName, "StringEquals", "Public/", true);
		checkListPrefix(unexpected, bucketName, "StringEquals", "public/", false);

		var ignoreCase = createListBucketWith(client, 74,
				conditionOf("StringEqualsIgnoreCase", "s3:prefix", "Public/"));
		for (var prefix : List.of("Public/", "public/", "PUBLIC/"))
			checkListPrefix(unexpected, ignoreCase, "StringEqualsIgnoreCase", prefix, true);
		checkListPrefix(unexpected, ignoreCase, "StringEqualsIgnoreCase", "private/", false);

		// 부정 연산자는 키가 없으면 참이다
		var notLike = createListBucketWith(client, 74, conditionOf("StringNotLike", "s3:prefix", "private*"));
		checkListPrefix(unexpected, notLike, "StringNotLike", "public/", true);
		checkListPrefix(unexpected, notLike, "StringNotLike", null, true);
		checkListPrefix(unexpected, notLike, "StringNotLike", "private/", false);
		checkListPrefix(unexpected, notLike, "StringNotLike", "private", false);

		var notEqualsIgnoreCase = createListBucketWith(client, 74,
				conditionOf("StringNotEqualsIgnoreCase", "s3:prefix", "PRIVATE/"));
		checkListPrefix(unexpected, notEqualsIgnoreCase, "StringNotEqualsIgnoreCase", "public/", true);
		checkListPrefix(unexpected, notEqualsIgnoreCase, "StringNotEqualsIgnoreCase", "private/", false);
		checkListPrefix(unexpected, notEqualsIgnoreCase, "StringNotEqualsIgnoreCase", "Private/", false);

		// StringLike 의 ? 는 정확히 한 글자다
		var like = createListBucketWith(client, 74, conditionOf("StringLike", "s3:prefix", "a?/*"));
		checkListPrefix(unexpected, like, "StringLike", "a1/", true);
		checkListPrefix(unexpected, like, "StringLike", "a1/b/", true);
		checkListPrefix(unexpected, like, "StringLike", "a12/", false);
		checkListPrefix(unexpected, like, "StringLike", "a/", false);
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyNumericOperators() {
		var client = getClient();
		var unexpected = new ArrayList<String>();
		// 연산자, 허용되는 값, 거부되는 값
		var cases = List.of(
				List.of("NumericEquals", 10, 9),
				List.of("NumericNotEquals", 9, 10),
				List.of("NumericLessThan", 9, 10),
				List.of("NumericGreaterThan", 11, 10),
				List.of("NumericGreaterThanEquals", 10, 9));
		for (var c : cases) {
			var operator = (String) c.get(0);
			var bucketName = createListBucketWith(client, 75, conditionOf(operator, "s3:max-keys", "10"));
			checkListMaxKeys(unexpected, bucketName, operator, (Integer) c.get(1), true);
			checkListMaxKeys(unexpected, bucketName, operator, (Integer) c.get(2), false);
		}
		// 숫자가 아닌 값도 저장은 되지만, 어떤 요청과도 맞지 않는다
		var invalid = createListBucketWith(client, 75, conditionOf("NumericEquals", "s3:max-keys", "ten"));
		checkListMaxKeys(unexpected, invalid, "NumericEquals ten", 10, false);
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyDateCondition() {
		var key = "testBucketPolicyDateCondition";
		var client = getClient();
		var unexpected = new ArrayList<String>();
		var now = java.time.OffsetDateTime.now(java.time.ZoneOffset.UTC);
		var past = now.minusHours(1);
		var future = now.plusHours(1);
		// 조건, 서브 사용자의 GetObject 가 되는지
		var conditions = List.of(
				conditionOf("DateLessThan", "aws:CurrentTime", future.toString()),
				conditionOf("DateGreaterThan", "aws:CurrentTime", past.toString()),
				conditionOf("DateGreaterThan", "aws:CurrentTime", future.toString()),
				conditionOf("DateLessThan", "aws:CurrentTime", past.toString()),
				// 날짜는 epoch 초로도 적을 수 있다
				conditionOf("DateGreaterThan", "aws:CurrentTime", String.valueOf(past.toEpochSecond())),
				conditionOf("NumericLessThan", "aws:EpochTime", String.valueOf(future.toEpochSecond())),
				conditionOf("NumericGreaterThan", "aws:EpochTime", String.valueOf(future.toEpochSecond())),
				// 날짜가 아닌 값도 저장은 되지만, 어떤 요청과도 맞지 않는다
				conditionOf("DateLessThan", "aws:CurrentTime", "not-a-date"));
		var allowed = List.of(true, true, false, false, true, true, false, false);
		for (int i = 0; i < conditions.size(); i++) {
			var bucketName = createBucket(client, 76);
			client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
			putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
					MainData.POLICY_CONDITION, conditions.get(i)));
			var altClient = getAltClient();
			checkAccess(unexpected, conditions.get(i).toString(), allowed.get(i),
					() -> altClient.getObject(g -> g.bucket(bucketName).key(key)).close());
		}
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyIfExists() {
		var client = getClient();
		var unexpected = new ArrayList<String>();
		// ...IfExists 는 키가 없으면 참이고, 있으면 원래 연산자대로 본다
		var bucketName = createListBucketWith(client, 77,
				conditionOf("StringEqualsIfExists", "s3:prefix", "public/"));
		checkListPrefix(unexpected, bucketName, "StringEqualsIfExists", null, true);
		checkListPrefix(unexpected, bucketName, "StringEqualsIfExists", "public/", true);
		checkListPrefix(unexpected, bucketName, "StringEqualsIfExists", "private/", false);

		var numeric = createListBucketWith(client, 77,
				conditionOf("NumericLessThanEqualsIfExists", "s3:max-keys", "10"));
		var altClient = getAltClient();
		checkAccess(unexpected, "NumericLessThanEqualsIfExists no max-keys", true,
				() -> altClient.listObjectsV2(l -> l.bucket(numeric)));
		checkListMaxKeys(unexpected, numeric, "NumericLessThanEqualsIfExists", 10, true);
		checkListMaxKeys(unexpected, numeric, "NumericLessThanEqualsIfExists", 11, false);
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyForAnyValue() {
		var client = getClient();
		var bucketName = createBucket(client, 78, ObjectOwnership.BUCKET_OWNER_ENFORCED);
		// 요청의 태그 키 가운데 하나라도 project 면 된다
		putPolicy(client, bucketName,
				with(statementOf("Allow", List.of("s3:PutObject", "s3:PutObjectTagging"), arnOf(bucketName + "/*")),
						MainData.POLICY_CONDITION, jsonObjectOf("ForAnyValue:StringEquals",
								jsonObjectOf("s3:RequestObjectTagKeys", List.of("project")))));

		var altClient = getAltClient();
		var unexpected = new ArrayList<String>();
		checkAccess(unexpected, "project", true, () -> altClient.putObject(
				p -> p.bucket(bucketName).key("one").tagging("project=a"), RequestBody.fromString("x")));
		checkAccess(unexpected, "project&owner", true, () -> altClient.putObject(
				p -> p.bucket(bucketName).key("two").tagging("project=a&owner=b"), RequestBody.fromString("x")));
		checkAccess(unexpected, "owner", false, () -> altClient.putObject(
				p -> p.bucket(bucketName).key("other").tagging("owner=b"), RequestBody.fromString("x")));
		// 태그가 없으면 ForAnyValue 는 거짓이다
		checkAccess(unexpected, "no tag", false, () -> altClient.putObject(
				p -> p.bucket(bucketName).key("no-tag"), RequestBody.fromString("x")));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyConditionValuesOr() {
		var client = getClient();
		var unexpected = new ArrayList<String>();
		// 한 키에 값이 여럿이면 어느 하나만 맞으면 된다
		var bucketName = createListBucketWith(client, 79,
				jsonObjectOf("StringEquals", jsonObjectOf("s3:prefix", List.of("a/", "b/"))));
		checkListPrefix(unexpected, bucketName, "a/,b/", "a/", true);
		checkListPrefix(unexpected, bucketName, "a/,b/", "b/", true);
		checkListPrefix(unexpected, bucketName, "a/,b/", "c/", false);

		// 한 연산자에 키가 여럿이면 모두 맞아야 한다
		var condition = jsonObjectOf("StringEquals", with(jsonObjectOf("s3:prefix", "a/"), "s3:delimiter", "/"));
		var both = createListBucketWith(client, 79, condition);
		var altClient = getAltClient();
		checkAccess(unexpected, "prefix&delimiter", true,
				() -> altClient.listObjectsV2(l -> l.bucket(both).prefix("a/").delimiter("/")));
		checkAccess(unexpected, "prefix only", false,
				() -> altClient.listObjectsV2(l -> l.bucket(both).prefix("a/")));
		checkAccess(unexpected, "delimiter only", false,
				() -> altClient.listObjectsV2(l -> l.bucket(both).delimiter("/")));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyConditionKeyCase() {
		var client = getClient();
		var unexpected = new ArrayList<String>();
		// 조건 키 이름은 대소문자를 구분하지 않는다
		var bucketName = createListBucketWith(client, 80, conditionOf("StringEquals", "S3:Prefix", "public/"));
		checkListPrefix(unexpected, bucketName, "S3:Prefix", "public/", true);
		checkListPrefix(unexpected, bucketName, "S3:Prefix", "private/", false);
		assertEquals(List.of(), unexpected);

		// 조건 연산자 이름은 대소문자를 구분한다
		var other = createBucket(client, 80);
		assertMalformedPolicy(client, other,
				policyDocumentOf(with(statementOf("Allow", "s3:ListBucket", arnOf(other)),
						MainData.POLICY_CONDITION, conditionOf("stringequals", "s3:prefix", "public/"))));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyConditionKeyAction() {
		var client = getClient();
		var bucketName = createBucket(client, 81);
		var objectResource = arnOf(bucketName + "/*");
		var bucketResource = arnOf(bucketName);
		// 액션에 쓸 수 없는 조건 키는 정책을 거부한다
		var invalid = List.of(
				with(statementOf("Allow", "s3:GetObject", objectResource), MainData.POLICY_CONDITION,
						conditionOf("StringEquals", "s3:x-amz-server-side-encryption", "AES256")),
				with(statementOf("Allow", "s3:GetObject", objectResource), MainData.POLICY_CONDITION,
						conditionOf("StringEquals", "s3:prefix", "public/")),
				with(statementOf("Allow", "s3:ListBucket", bucketResource), MainData.POLICY_CONDITION,
						conditionOf("StringEquals", "s3:x-amz-acl", "private")));
		var unexpected = new ArrayList<String>();
		for (var statement : invalid) {
			try {
				putPolicy(client, bucketName, statement);
				unexpected.add(statement + " => 200");
				client.deleteBucketPolicy(d -> d.bucket(bucketName));
			} catch (AwsServiceException e) {
				if (e.statusCode() != HttpStatus.SC_BAD_REQUEST
						|| !MainData.MALFORMED_POLICY.equals(e.awsErrorDetails().errorCode()))
					unexpected.add(statement + " => " + e.statusCode() + " " + e.awsErrorDetails().errorCode());
			}
		}
		assertEquals(List.of(), unexpected);

		// 전역 조건 키와 여러 액션에 쓸 수 있는 키는 된다
		putPolicy(client, bucketName,
				with(statementOf("Allow", List.of("s3:GetObject", "s3:PutObject"), objectResource),
						MainData.POLICY_CONDITION, conditionOf("IpAddress", "aws:SourceIp", "0.0.0.0/0")),
				with(statementOf("Allow", "s3:PutObject", objectResource), MainData.POLICY_CONDITION,
						conditionOf("StringEquals", "s3:x-amz-server-side-encryption", "AES256")));
	}
	// endregion

	// region 요청 조건 키 (AWS 실측 기준)

	/** allowed 면 successCode 여야 하고, 아니면 403 AccessDenied 여야 한다. 다르면 unexpected 에 남긴다 */
	static void checkResult(List<String> unexpected, String label, boolean allowed, int successCode,
			MyResult result) {
		var ok = allowed ? result.statusCode == successCode
				: result.statusCode == HttpStatus.SC_FORBIDDEN
						&& result.message.contains("<Code>" + MainData.ACCESS_DENIED + "</Code>");
		if (!ok)
			unexpected.add(label + " => " + result.statusCode + " " + result.getErrorCode());
	}

	/** user 가 signedAt 시각에 서명한 presigned URL 로 GetObject 를 보낸다(유효 시간 1시간) */
	MyResult presignedGet(UserData user, String bucketName, String key, Date signedAt)
			throws MalformedURLException {
		var endpoint = createURL(bucketName, key);
		var parameters = new HashMap<String, String>();
		parameters.put("X-Amz-Expires", "3600");
		var signer = new AWS4SignerForQueryParameterAuth(endpoint, "GET", "s3", config.regionName);
		var query = signer.computeSignature(new HashMap<>(), parameters, AWS4SignerBase.UNSIGNED_PAYLOAD,
				user.accessKey, user.secretKey, signedAt);
		return NetUtils.putUpload(new URL(endpoint + "?" + query), "GET", null, null);
	}

	/** user 의 SigV4 POST 폼으로 key 를 올린다 */
	MyResult postAs(UserData user, String bucketName, String key) throws MalformedURLException {
		var auth = new SigV4Post(user.accessKey, user.secretKey, config.regionName);
		var conditions = new JsonArray();
		conditions.add(jsonObjectOf("bucket", bucketName));
		conditions.add(jsonOf(List.of("starts-with", "$key", "")));
		auth.addConditions(conditions);
		var document = jsonObjectOf("expiration", getTimeToAddMinutes(100));
		document.add("conditions", conditions);
		var encoded = encodePostPolicy(document);
		var payload = new LinkedHashMap<String, String>();
		payload.put("key", key);
		payload.put("policy", encoded);
		auth.putFormFields(payload, auth.sign(encoded));
		return NetUtils.postUpload(createURL(bucketName), payload, new FormFile(key, "text/plain", "x"));
	}

	/** 서브 사용자에게 condition 을 붙여 action 을 허용한 새 버킷. key 오브젝트를 하나 넣어 둔다 */
	String createObjectBucketWith(S3Client client, int testId, String key, Object action, JsonObject condition) {
		var bucketName = createBucket(client, testId, ObjectOwnership.BUCKET_OWNER_ENFORCED);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		putPolicy(client, bucketName, with(statementOf("Allow", action, arnOf(bucketName + "/*")),
				MainData.POLICY_CONDITION, condition));
		return bucketName;
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyReferer() {
		var key = "testBucketPolicyReferer";
		var client = getClient();
		var bucketName = createObjectBucketWith(client, 82, key, "s3:GetObject",
				conditionOf("StringLike", "aws:Referer", "https://www.example.com/*"));
		var unexpected = new ArrayList<String>();
		var altClient = getAltClient();
		for (var referer : List.of("https://www.example.com/", "https://www.example.com/page.html",
				"https://example.com/", "http://www.example.com/")) {
			checkAccess(unexpected, "Referer=" + referer, referer.startsWith("https://www.example.com/"),
					() -> altClient.getObject(g -> g.bucket(bucketName).key(key)
							.overrideConfiguration(o -> o.putHeader("Referer", referer))));
		}
		checkAccess(unexpected, "Referer 없음", false, () -> altClient.getObject(g -> g.bucket(bucketName).key(key)));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyUserAgent() {
		var key = "testBucketPolicyUserAgent";
		var client = getClient();
		var bucketName = createObjectBucketWith(client, 83, key, "s3:GetObject",
				conditionOf("StringLike", "aws:UserAgent", "*policy-test-agent*"));
		var unexpected = new ArrayList<String>();
		var altClient = getAltClient();
		checkAccess(unexpected, "UserAgent=policy-test-agent/1.0", true,
				() -> altClient.getObject(g -> g.bucket(bucketName).key(key)
						.overrideConfiguration(o -> o.putHeader("User-Agent", "policy-test-agent/1.0"))));
		checkAccess(unexpected, "UserAgent=other-agent/1.0", false,
				() -> altClient.getObject(g -> g.bucket(bucketName).key(key)
						.overrideConfiguration(o -> o.putHeader("User-Agent", "other-agent/1.0"))));
		checkAccess(unexpected, "UserAgent 기본값", false, () -> altClient.getObject(g -> g.bucket(bucketName).key(key)));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyAuthType() throws MalformedURLException {
		var key = "testBucketPolicyAuthType";
		var client = getClient();
		var unexpected = new ArrayList<String>();
		var now = new Date();

		// presigned URL 은 REST-QUERY-STRING, SDK 요청은 REST-HEADER 다
		var query = createObjectBucketWith(client, 84, key, "s3:GetObject",
				conditionOf("StringEquals", "s3:authType", "REST-QUERY-STRING"));
		checkResult(unexpected, "REST-QUERY-STRING presigned", true, HttpStatus.SC_OK,
				presignedGet(config.altUser, query, key, now));
		checkAccess(unexpected, "REST-QUERY-STRING header", false,
				() -> getAltClient().getObject(g -> g.bucket(query).key(key)));

		var header = createObjectBucketWith(client, 84, key, "s3:GetObject",
				conditionOf("StringEquals", "s3:authType", "REST-HEADER"));
		checkResult(unexpected, "REST-HEADER presigned", false, HttpStatus.SC_OK,
				presignedGet(config.altUser, header, key, now));
		checkAccess(unexpected, "REST-HEADER header", true,
				() -> getAltClient().getObject(g -> g.bucket(header).key(key)));

		// 브라우저 POST 업로드는 POST 다
		var post = createObjectBucketWith(client, 84, key, "s3:PutObject",
				conditionOf("StringEquals", "s3:authType", "POST"));
		checkResult(unexpected, "POST post", true, HttpStatus.SC_NO_CONTENT, postAs(config.altUser, post, "post"));
		checkAccess(unexpected, "POST header", false,
				() -> getAltClient().putObject(p -> p.bucket(post).key("header"), RequestBody.fromString("x")));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicySignatureVersion() throws MalformedURLException {
		var key = "testBucketPolicySignatureVersion";
		var client = getClient();
		var unexpected = new ArrayList<String>();

		var v4 = createObjectBucketWith(client, 85, key, "s3:GetObject",
				conditionOf("StringEquals", "s3:signatureversion", "AWS4-HMAC-SHA256"));
		checkAccess(unexpected, "AWS4-HMAC-SHA256 header", true,
				() -> getAltClient().getObject(g -> g.bucket(v4).key(key)));
		checkResult(unexpected, "AWS4-HMAC-SHA256 presigned", true, HttpStatus.SC_OK,
				presignedGet(config.altUser, v4, key, new Date()));

		// SigV2 만 허용하면 SigV4 요청은 거부된다
		var v2 = createObjectBucketWith(client, 85, key, "s3:GetObject",
				conditionOf("StringEquals", "s3:signatureversion", "AWS"));
		checkAccess(unexpected, "AWS header", false, () -> getAltClient().getObject(g -> g.bucket(v2).key(key)));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicySignatureAge() throws MalformedURLException {
		var key = "testBucketPolicySignatureAge";
		var client = getClient();
		var unexpected = new ArrayList<String>();
		// 서명한 지 10분(밀리초)이 안 된 요청만 허용한다
		var bucketName = createObjectBucketWith(client, 86, key, "s3:GetObject",
				conditionOf("NumericLessThan", "s3:signatureAge", "600000"));
		var now = System.currentTimeMillis();
		checkResult(unexpected, "presigned 방금", true, HttpStatus.SC_OK,
				presignedGet(config.altUser, bucketName, key, new Date(now)));
		// 유효 시간(1시간) 안이지만 서명한 지 20분이 지났다
		checkResult(unexpected, "presigned 20분 전", false, HttpStatus.SC_OK,
				presignedGet(config.altUser, bucketName, key, new Date(now - 20 * 60 * 1000L)));
		// 헤더 서명 요청에는 s3:signatureAge 키가 없어 조건이 맞지 않는다
		checkAccess(unexpected, "header", false, () -> getAltClient().getObject(g -> g.bucket(bucketName).key(key)));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyContentSha256() throws MalformedURLException {
		var key = "testBucketPolicyContentSha256";
		var client = getClient();
		var bucketName = createBucket(client, 87);
		// 본문 해시를 서명하지 않은 업로드를 거부한다
		var deny = with(statementOf("Deny", "s3:PutObject", arnOf(bucketName + "/*")), MainData.POLICY_PRINCIPAL, "*");
		with(deny, MainData.POLICY_CONDITION,
				conditionOf("StringEquals", "s3:x-amz-content-sha256", AWS4SignerBase.UNSIGNED_PAYLOAD));
		putPolicy(client, bucketName, deny);

		var unexpected = new ArrayList<String>();
		var content = "content";
		var contentHash = BinaryUtils.toHex(AWS4SignerBase.hash(content));
		for (var bodyHash : List.of(AWS4SignerBase.UNSIGNED_PAYLOAD, contentHash)) {
			var endpoint = createURL(bucketName, key);
			var headers = new HashMap<String, String>();
			headers.put("x-amz-content-sha256", bodyHash);
			var signer = new AWS4SignerForAuthorizationHeader(endpoint, "PUT", "s3", config.regionName);
			headers.put("Authorization", signer.computeSignature(headers, null, bodyHash, config.mainUser.accessKey,
					config.mainUser.secretKey));
			checkResult(unexpected, "x-amz-content-sha256=" + bodyHash,
					!bodyHash.equals(AWS4SignerBase.UNSIGNED_PAYLOAD), HttpStatus.SC_OK,
					NetUtils.putUpload(endpoint, "PUT", headers, content));
		}
		assertEquals(List.of(), unexpected);
		assertEquals(content, getBody(client.getObject(g -> g.bucket(bucketName).key(key))));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyTlsVersion() {
		var key = "testBucketPolicyTlsVersion";
		var client = getClient();
		var unexpected = new ArrayList<String>();
		var altHttps = createClient(true, config.altUser, false, RequestChecksumCalculation.WHEN_REQUIRED,
				ResponseChecksumValidation.WHEN_REQUIRED);
		var altHttp = createClient(false, config.altUser, false, RequestChecksumCalculation.WHEN_REQUIRED,
				ResponseChecksumValidation.WHEN_REQUIRED);

		// TLS 1.2 이상만 허용하면 http 요청은 맞지 않는다
		var allow = createObjectBucketWith(client, 88, key, "s3:GetObject",
				conditionOf("NumericGreaterThanEquals", "s3:TlsVersion", "1.2"));
		checkAccess(unexpected, "Allow >= 1.2 https", true, () -> altHttps.getObject(g -> g.bucket(allow).key(key)));
		checkAccess(unexpected, "Allow >= 1.2 http", false, () -> altHttp.getObject(g -> g.bucket(allow).key(key)));

		// TLS 1.2 미만을 거부하면 https(1.2 이상)는 되고, http 는 1.2 미만으로 보아 막힌다
		var deny = createBucket(client, 88);
		client.putObject(p -> p.bucket(deny).key(key), RequestBody.fromString("content"));
		putPolicy(client, deny, with(with(statementOf("Deny", "s3:GetObject", arnOf(deny + "/*")),
				MainData.POLICY_PRINCIPAL, "*"), MainData.POLICY_CONDITION,
				conditionOf("NumericLessThan", "s3:TlsVersion", "1.2")));
		var https = getClientHttps(false);
		var http = createClient(false, config.mainUser, false, RequestChecksumCalculation.WHEN_REQUIRED,
				ResponseChecksumValidation.WHEN_REQUIRED);
		checkAccess(unexpected, "Deny < 1.2 https", true, () -> https.getObject(g -> g.bucket(deny).key(key)));
		checkAccess(unexpected, "Deny < 1.2 http", false, () -> http.getObject(g -> g.bucket(deny).key(key)));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyRequestObjectTag() {
		var client = getClient();
		var bucketName = createObjectBucketWith(client, 89, "existing", List.of("s3:PutObject", "s3:PutObjectTagging"),
				conditionOf("StringEquals", "s3:RequestObjectTag/project", "a"));
		var unexpected = new ArrayList<String>();
		var altClient = getAltClient();
		for (var tagging : List.of("project=a", "project=a&team=x", "project=b", "team=a")) {
			checkAccess(unexpected, "PutObject " + tagging, tagging.startsWith("project=a"),
					() -> altClient.putObject(p -> p.bucket(bucketName).key(tagging).tagging(tagging),
							RequestBody.fromString("x")));
		}
		checkAccess(unexpected, "PutObject 태그 없음", false,
				() -> altClient.putObject(p -> p.bucket(bucketName).key("no-tag"), RequestBody.fromString("x")));
		checkAccess(unexpected, "PutObjectTagging project=a", true,
				() -> altClient.putObjectTagging(p -> p.bucket(bucketName).key("existing")
						.tagging(t -> t.tagSet(s -> s.key("project").value("a")))));
		checkAccess(unexpected, "PutObjectTagging project=b", false,
				() -> altClient.putObjectTagging(p -> p.bucket(bucketName).key("existing")
						.tagging(t -> t.tagSet(s -> s.key("project").value("b")))));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyStorageClass() {
		var client = getClient();
		var bucketName = createObjectBucketWith(client, 90, "existing", "s3:PutObject",
				conditionOf("StringEquals", "s3:x-amz-storage-class", "STANDARD"));
		var unexpected = new ArrayList<String>();
		var altClient = getAltClient();
		checkAccess(unexpected, "STANDARD", true, () -> altClient.putObject(
				p -> p.bucket(bucketName).key("standard").storageClass(StorageClass.STANDARD),
				RequestBody.fromString("x")));
		checkAccess(unexpected, "STANDARD_IA", false, () -> altClient.putObject(
				p -> p.bucket(bucketName).key("ia").storageClass(StorageClass.STANDARD_IA),
				RequestBody.fromString("x")));
		checkAccess(unexpected, "헤더 없음", false,
				() -> altClient.putObject(p -> p.bucket(bucketName).key("none"), RequestBody.fromString("x")));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyExistingTagOtherActions() {
		var client = getClient();
		var bucketName = createBucket(client, 91, ObjectOwnership.BUCKET_OWNER_ENFORCED);
		for (var key : List.of("public", "private"))
			client.putObject(p -> p.bucket(bucketName).key(key).tagging("security=" + key),
					RequestBody.fromString("x"));
		putPolicy(client, bucketName,
				with(statementOf("Allow", List.of("s3:GetObjectAcl", "s3:GetObjectTagging", "s3:DeleteObjectTagging"),
						arnOf(bucketName + "/*")), MainData.POLICY_CONDITION,
						conditionOf("StringEquals", "s3:ExistingObjectTag/security", "public")));

		var unexpected = new ArrayList<String>();
		var altClient = getAltClient();
		for (var key : List.of("public", "private")) {
			var allowed = key.equals("public");
			checkAccess(unexpected, "GetObjectAcl " + key, allowed,
					() -> altClient.getObjectAcl(g -> g.bucket(bucketName).key(key)));
			checkAccess(unexpected, "GetObjectTagging " + key, allowed,
					() -> altClient.getObjectTagging(g -> g.bucket(bucketName).key(key)));
		}
		checkAccess(unexpected, "DeleteObjectTagging private", false,
				() -> altClient.deleteObjectTagging(d -> d.bucket(bucketName).key("private")));
		checkAccess(unexpected, "DeleteObjectTagging public", true,
				() -> altClient.deleteObjectTagging(d -> d.bucket(bucketName).key("public")));
		assertEquals(List.of(), unexpected);
		assertEquals(0, client.getObjectTagging(g -> g.bucket(bucketName).key("public")).tagSet().size());

		// DeleteObject 에는 기존 태그 조건을 쓸 수 없다
		assertMalformedPolicy(client, bucketName,
				policyDocumentOf(with(statementOf("Allow", "s3:DeleteObject", arnOf(bucketName + "/*")),
						MainData.POLICY_CONDITION,
						conditionOf("StringEquals", "s3:ExistingObjectTag/security", "public"))));
	}
	// endregion

	// region 액션 매핑 (AWS 실측 기준)

	/** 서명 없이 POST 폼으로 key 를 올린다 */
	MyResult postAnonymous(String bucketName, String key) throws MalformedURLException {
		var payload = new LinkedHashMap<String, String>();
		payload.put("key", key);
		return NetUtils.postUpload(createURL(bucketName), payload, new FormFile(key, "text/plain", "x"));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyVersionTaggingActions() {
		var key = "testBucketPolicyVersionTaggingActions";
		var client = getClient();
		var unexpected = new ArrayList<String>();
		// 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다.
		// 버킷마다 버전이 둘인 오브젝트를 넣고 예전 버전 ID 를 모은다
		var buckets = new ArrayList<String>();
		var versionIds = new ArrayList<String>();
		for (var actions : List.of(List.of("s3:GetObjectTagging", "s3:PutObjectTagging", "s3:GetObjectAcl"),
				List.of("s3:GetObjectVersionTagging", "s3:PutObjectVersionTagging", "s3:GetObjectVersionAcl"))) {
			var bucketName = createBucket(client, 92);
			checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
			versionIds.add(client.putObject(p -> p.bucket(bucketName).key(key).tagging("a=1"),
					RequestBody.fromString("1")).versionId());
			client.putObject(p -> p.bucket(bucketName).key(key).tagging("a=2"), RequestBody.fromString("2"));
			putPolicy(client, bucketName, statementOf("Allow", actions, arnOf(bucketName + "/*")));
			buckets.add(bucketName);
		}

		// 버전을 지정하지 않은 태그 액션만 허용하면 버전 지정 요청은 거부된다
		var plain = buckets.get(0);
		var plainVersion = versionIds.get(0);
		waitPolicyPropagation();
		var altClient = getAltClient();
		checkAccess(unexpected, "GetObjectTagging", true, () -> altClient.getObjectTagging(g -> g.bucket(plain).key(key)));
		checkAccess(unexpected, "GetObjectAcl", true, () -> altClient.getObjectAcl(g -> g.bucket(plain).key(key)));
		checkAccess(unexpected, "GetObjectTagging version", false,
				() -> altClient.getObjectTagging(g -> g.bucket(plain).key(key).versionId(plainVersion)));
		checkAccess(unexpected, "PutObjectTagging version", false,
				() -> altClient.putObjectTagging(p -> p.bucket(plain).key(key).versionId(plainVersion)
						.tagging(t -> t.tagSet(s -> s.key("a").value("x")))));
		checkAccess(unexpected, "GetObjectAcl version", false,
				() -> altClient.getObjectAcl(g -> g.bucket(plain).key(key).versionId(plainVersion)));

		// 버전 액션만 허용하면 반대가 된다. AWS 는 같은 연결에서 앞 버킷의 판정을 이어 쓸 수 있어 새 클라이언트로 본다
		var version = buckets.get(1);
		var versionId = versionIds.get(1);
		var versionClient = getAltClient();
		checkAccess(unexpected, "GetObjectVersionTagging", true,
				() -> versionClient.getObjectTagging(g -> g.bucket(version).key(key).versionId(versionId)));
		checkAccess(unexpected, "PutObjectVersionTagging", true,
				() -> versionClient.putObjectTagging(p -> p.bucket(version).key(key).versionId(versionId)
						.tagging(t -> t.tagSet(s -> s.key("a").value("x")))));
		checkAccess(unexpected, "GetObjectVersionAcl", true,
				() -> versionClient.getObjectAcl(g -> g.bucket(version).key(key).versionId(versionId)));
		checkAccess(unexpected, "GetObjectTagging (버전 액션만)", false,
				() -> versionClient.getObjectTagging(g -> g.bucket(version).key(key)));
		checkAccess(unexpected, "GetObjectAcl (버전 액션만)", false,
				() -> versionClient.getObjectAcl(g -> g.bucket(version).key(key)));
		assertEquals(List.of(), unexpected);

		var tagSet = client.getObjectTagging(g -> g.bucket(version).key(key).versionId(versionId)).tagSet();
		assertEquals(1, tagSet.size());
		assertEquals("x", tagSet.get(0).value());
		assertEquals("2", client.getObjectTagging(g -> g.bucket(version).key(key)).tagSet().get(0).value());
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyObjectAclActions() {
		var key = "testBucketPolicyObjectAclActions";
		var client = getClient();
		var unexpected = new ArrayList<String>();
		// 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다
		var buckets = new ArrayList<String>();
		for (var actions : List.of(List.of("s3:PutObject"), List.of("s3:GetObjectAcl", "s3:PutObjectAcl"))) {
			var bucketName = createBucket(client, 93, ObjectOwnership.BUCKET_OWNER_PREFERRED);
			client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
			putPolicy(client, bucketName, statementOf("Allow", actions, arnOf(bucketName + "/*")));
			buckets.add(bucketName);
		}

		// PutObject 만 있어도 bucket-owner-full-control ACL 헤더를 붙인 업로드는 되고, ACL 액션은 거부된다
		var put = buckets.get(0);
		waitPolicyPropagation();
		var altClient = getAltClient();
		checkAccess(unexpected, "PutObject", true,
				() -> altClient.putObject(p -> p.bucket(put).key("plain"), RequestBody.fromString("x")));
		checkAccess(unexpected, "PutObject x-amz-acl", true, () -> altClient.putObject(
				p -> p.bucket(put).key("acl").acl(ObjectCannedACL.BUCKET_OWNER_FULL_CONTROL),
				RequestBody.fromString("x")));
		checkAccess(unexpected, "PutObjectAcl", false,
				() -> altClient.putObjectAcl(p -> p.bucket(put).key(key).acl(ObjectCannedACL.PRIVATE)));
		checkAccess(unexpected, "GetObjectAcl", false, () -> altClient.getObjectAcl(g -> g.bucket(put).key(key)));

		// ACL 액션만 허용. 앞 버킷과 연결을 나누려고 새 클라이언트로 본다
		var aclBucket = buckets.get(1);
		var aclClient = getAltClient();
		checkAccess(unexpected, "GetObject (ACL 액션만)", false,
				() -> aclClient.getObject(g -> g.bucket(aclBucket).key(key)));
		checkAccess(unexpected, "GetObjectAcl (ACL 액션만)", true,
				() -> aclClient.getObjectAcl(g -> g.bucket(aclBucket).key(key)));
		checkAccess(unexpected, "PutObjectAcl (ACL 액션만)", true,
				() -> aclClient.putObjectAcl(p -> p.bucket(aclBucket).key(key).acl(ObjectCannedACL.PRIVATE)));
		assertEquals(List.of(), unexpected);

		// canned ACL 의 FULL_CONTROL 은 요청한 사용자에게 주어지므로, 이제 ACL 로 읽을 수 있다
		var grants = client.getObjectAcl(g -> g.bucket(aclBucket).key(key)).grants();
		assertEquals(1, grants.size());
		assertEquals(config.altUser.id, grants.get(0).grantee().id());
		assertEquals(Permission.FULL_CONTROL, grants.get(0).permission());
		assertEquals("content", getBody(getAltClient().getObject(g -> g.bucket(aclBucket).key(key))));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyUploadPartCopy() {
		var key = "testBucketPolicyUploadPartCopy";
		var client = getClient();
		var source = createBucket(client, 94);
		var noPolicySource = createBucket(client, 94);
		var target = createBucket(client, 94, ObjectOwnership.BUCKET_OWNER_ENFORCED);
		for (var bucketName : List.of(source, noPolicySource))
			client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		putPolicy(client, source, statementOf("Allow", "s3:GetObject", arnOf(source + "/*")));
		putPolicy(client, target, statementOf("Allow", "s3:PutObject", arnOf(target + "/*")));

		var altClient = getAltClient();
		var uploadId = altClient.createMultipartUpload(c -> c.bucket(target).key(key)).uploadId();
		// 원본은 GetObject, 대상은 PutObject 가 있어야 한다
		assertDenied(() -> altClient.uploadPartCopy(u -> u.sourceBucket(noPolicySource).sourceKey(key)
				.destinationBucket(target).destinationKey(key).uploadId(uploadId).partNumber(1)));
		var eTag = altClient.uploadPartCopy(u -> u.sourceBucket(source).sourceKey(key)
				.destinationBucket(target).destinationKey(key).uploadId(uploadId).partNumber(1))
				.copyPartResult().eTag();
		altClient.completeMultipartUpload(c -> c.bucket(target).key(key).uploadId(uploadId)
				.multipartUpload(m -> m.parts(p -> p.partNumber(1).eTag(eTag))));
		assertEquals("content", getBody(client.getObject(g -> g.bucket(target).key(key))));

		// 원본에 GetObject 가 있어도 대상에 PutObject 가 없으면 거부된다
		var otherUploadId = client.createMultipartUpload(c -> c.bucket(source).key("target")).uploadId();
		assertDenied(() -> altClient.uploadPartCopy(u -> u.sourceBucket(source).sourceKey(key)
				.destinationBucket(source).destinationKey("target").uploadId(otherUploadId).partNumber(1)));
		client.abortMultipartUpload(a -> a.bucket(source).key("target").uploadId(otherUploadId));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyCompleteMultipart() {
		var client = getClient();
		// 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다.
		// 업로드는 모두 소유자가 시작한다
		var put = createBucket(client, 95, ObjectOwnership.BUCKET_OWNER_ENFORCED);
		var uploadId = client.createMultipartUpload(c -> c.bucket(put).key("owner")).uploadId();
		putPolicy(client, put, statementOf("Allow", "s3:PutObject", arnOf(put + "/*")));
		var abort = createBucket(client, 95, ObjectOwnership.BUCKET_OWNER_ENFORCED);
		var abortId = client.createMultipartUpload(c -> c.bucket(abort).key("abort")).uploadId();
		putPolicy(client, abort, statementOf("Allow", "s3:AbortMultipartUpload", arnOf(abort + "/*")));

		var unexpected = new ArrayList<String>();
		waitPolicyPropagation();
		var altClient = getAltClient();
		// 다른 사용자가 시작한 업로드도 PutObject 로 파트 업로드와 완료를 할 수 있다
		var eTag = altClient.uploadPart(u -> u.bucket(put).key("owner").uploadId(uploadId).partNumber(1),
				RequestBody.fromString("x")).eTag();
		// 중단은 s3:AbortMultipartUpload 가 필요하다
		checkAccess(unexpected, "AbortMultipartUpload (PutObject 만)", false,
				() -> altClient.abortMultipartUpload(a -> a.bucket(put).key("owner").uploadId(uploadId)));
		checkAccess(unexpected, "CompleteMultipartUpload", true,
				() -> altClient.completeMultipartUpload(c -> c.bucket(put).key("owner").uploadId(uploadId)
						.multipartUpload(m -> m.parts(p -> p.partNumber(1).eTag(eTag)))));

		// 앞 버킷과 연결을 나누려고 새 클라이언트로 본다
		var abortClient = getAltClient();
		checkAccess(unexpected, "UploadPart (Abort 만)", false, () -> abortClient.uploadPart(
				u -> u.bucket(abort).key("abort").uploadId(abortId).partNumber(1), RequestBody.fromString("x")));
		checkAccess(unexpected, "AbortMultipartUpload", true,
				() -> abortClient.abortMultipartUpload(a -> a.bucket(abort).key("abort").uploadId(abortId)));
		assertEquals(List.of(), unexpected);
		assertEquals("x", getBody(client.getObject(g -> g.bucket(put).key("owner"))));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyGetObjectAttributes() {
		var key = "testBucketPolicyGetObjectAttributes";
		var client = getClient();
		var unexpected = new ArrayList<String>();
		// 허용 액션과 GetObjectAttributes 가 되는지. s3:GetObject 와 s3:GetObjectAttributes 가 모두 있어야 한다
		var cases = List.of(
				List.of(List.of("s3:GetObject"), false),
				List.of(List.of("s3:GetObjectAttributes"), false),
				List.of(List.of("s3:GetObject", "s3:GetObjectAttributes"), true));
		for (var c : cases) {
			var actions = c.get(0);
			var bucketName = createObjectBucketWith(client, 96, key, actions, null);
			var altClient = getAltClient();
			checkAccess(unexpected, "GetObjectAttributes " + actions, (Boolean) c.get(1),
					() -> altClient.getObjectAttributes(g -> g.bucket(bucketName).key(key)
							.objectAttributes(ObjectAttributes.E_TAG, ObjectAttributes.OBJECT_SIZE)));
		}
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Version")
	public void testBucketPolicyGetObjectVersionAttributes() {
		var key = "testBucketPolicyGetObjectVersionAttributes";
		var client = getClient();
		var unexpected = new ArrayList<String>();
		// 버전을 지정하면 s3:GetObjectVersion 과 s3:GetObjectVersionAttributes 가 모두 있어야 하고,
		// 지정하지 않으면 s3:GetObject 와 s3:GetObjectAttributes 가 모두 있어야 한다.
		// 각 항목: 허용 액션, 버전 없이 되는지, 버전을 지정하면 되는지
		var cases = List.of(
				List.of(List.of("s3:GetObject", "s3:GetObjectAttributes"), true, false),
				List.of(List.of("s3:GetObjectVersion", "s3:GetObjectVersionAttributes"), false, true),
				List.of(List.of("s3:GetObject", "s3:GetObjectAttributes", "s3:GetObjectVersion"), true, false),
				List.of(List.of("s3:GetObject", "s3:GetObjectAttributes", "s3:GetObjectVersionAttributes"), true, false));
		// 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다
		var buckets = new ArrayList<String>();
		var versionIds = new ArrayList<String>();
		for (var c : cases) {
			var bucketName = createBucket(client, 129);
			checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
			versionIds.add(client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"))
					.versionId());
			putPolicy(client, bucketName, statementOf("Allow", c.get(0), arnOf(bucketName + "/*")));
			buckets.add(bucketName);
		}
		waitPolicyPropagation();
		for (var i = 0; i < cases.size(); i++) {
			var c = cases.get(i);
			var bucketName = buckets.get(i);
			var versionId = versionIds.get(i);
			// AWS 는 같은 연결에서 앞 버킷의 판정을 이어 쓸 수 있어 버킷마다 새 클라이언트로 본다
			var altClient = getAltClient();
			checkAccess(unexpected, c.get(0) + " 버전 없음", (Boolean) c.get(1),
					() -> altClient.getObjectAttributes(g -> g.bucket(bucketName).key(key)
							.objectAttributes(ObjectAttributes.E_TAG)));
			checkAccess(unexpected, c.get(0) + " 버전 지정", (Boolean) c.get(2),
					() -> altClient.getObjectAttributes(g -> g.bucket(bucketName).key(key).versionId(versionId)
							.objectAttributes(ObjectAttributes.E_TAG)));
		}
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyGetObjectAttributesMissingKey() {
		var client = getClient();
		var key = "testBucketPolicyGetObjectAttributesMissingKey";
		var actions = List.of("s3:GetObject", "s3:GetObjectAttributes");
		// 없는 키는 s3:ListBucket 이 없으면 403, 있으면 404 다
		var withoutList = createObjectBucketWith(client, 130, key, actions, null);
		var withList = createBucket(client, 130, ObjectOwnership.BUCKET_OWNER_ENFORCED);
		putPolicy(client, withList, statementOf("Allow", actions, arnOf(withList + "/*")),
				statementOf("Allow", "s3:ListBucket", arnOf(withList)));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		var altClient = getAltClient();
		checkAccess(unexpected, "ListBucket 없음", false, () -> altClient.getObjectAttributes(
				g -> g.bucket(withoutList).key("not-exist").objectAttributes(ObjectAttributes.E_TAG)));
		assertEquals(List.of(), unexpected);
		var listClient = getAltClient();
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY, () -> listClient.getObjectAttributes(
				g -> g.bucket(withList).key("not-exist").objectAttributes(ObjectAttributes.E_TAG)));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyBucketConfigActionsMore() {
		var client = getClient();
		var bucketName = createBucket(client, 97, ObjectOwnership.BUCKET_OWNER_PREFERRED);
		var actions = List.of("s3:GetLifecycleConfiguration", "s3:PutLifecycleConfiguration",
				"s3:GetEncryptionConfiguration", "s3:PutEncryptionConfiguration",
				"s3:GetBucketObjectLockConfiguration", "s3:PutBucketAcl");
		putPolicy(client, bucketName, statementOf("Allow", actions, arnOf(bucketName)));

		var altClient = getAltClient();
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_LIFECYCLE_CONFIGURATION,
				() -> altClient.getBucketLifecycleConfiguration(g -> g.bucket(bucketName)));
		altClient.putBucketLifecycleConfiguration(p -> p.bucket(bucketName).lifecycleConfiguration(
				l -> l.rules(r -> r.id("expire").filter(f -> f.prefix("tmp/")).status(ExpirationStatus.ENABLED)
						.expiration(e -> e.days(1)))));
		// 수명주기 삭제는 PutLifecycleConfiguration 으로 판정한다
		altClient.deleteBucketLifecycle(d -> d.bucket(bucketName));

		altClient.putBucketEncryption(p -> p.bucket(bucketName).serverSideEncryptionConfiguration(
				s -> s.rules(r -> r.applyServerSideEncryptionByDefault(
						a -> a.sseAlgorithm(ServerSideEncryption.AES256)))));
		assertEquals(ServerSideEncryption.AES256, altClient.getBucketEncryption(g -> g.bucket(bucketName))
				.serverSideEncryptionConfiguration().rules().get(0).applyServerSideEncryptionByDefault().sseAlgorithm());
		altClient.deleteBucketEncryption(d -> d.bucket(bucketName));

		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.OBJECT_LOCK_CONFIGURATION_NOT_FOUND_ERROR,
				() -> altClient.getObjectLockConfiguration(g -> g.bucket(bucketName)));

		// 허용하지 않은 액션
		assertDenied(() -> altClient.getBucketAcl(g -> g.bucket(bucketName)));
		assertDenied(() -> altClient.putObjectLockConfiguration(p -> p.bucket(bucketName)
				.objectLockConfiguration(o -> o.objectLockEnabled(ObjectLockEnabled.ENABLED))));
		assertDenied(() -> altClient.getBucketWebsite(g -> g.bucket(bucketName)));

		// canned ACL 의 FULL_CONTROL 은 요청한 사용자에게 주어진다
		altClient.putBucketAcl(p -> p.bucket(bucketName).acl(BucketCannedACL.PRIVATE));
		var grants = client.getBucketAcl(g -> g.bucket(bucketName)).grants();
		assertEquals(1, grants.size());
		assertEquals(config.altUser.id, grants.get(0).grantee().id());
		assertEquals(Permission.FULL_CONTROL, grants.get(0).permission());
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyManagePolicyByOther() {
		var client = getClient();
		var bucketName = createBucket(client, 98);
		var statement = statementOf("Allow",
				List.of("s3:GetBucketPolicy", "s3:PutBucketPolicy", "s3:DeleteBucketPolicy"), arnOf(bucketName));
		var policy = policyDocumentOf(statement);
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policy));
		var stored = client.getBucketPolicy(g -> g.bucket(bucketName)).policy();

		// 버킷 소유자가 아닌 사용자는 정책 권한을 받아도 405 MethodNotAllowed 다
		var altClient = getAltClient();
		assertS3Error(HttpStatus.SC_METHOD_NOT_ALLOWED, MainData.METHOD_NOT_ALLOWED,
				() -> altClient.getBucketPolicy(g -> g.bucket(bucketName)));
		assertS3Error(HttpStatus.SC_METHOD_NOT_ALLOWED, MainData.METHOD_NOT_ALLOWED,
				() -> altClient.putBucketPolicy(p -> p.bucket(bucketName).policy(policy)));
		assertS3Error(HttpStatus.SC_METHOD_NOT_ALLOWED, MainData.METHOD_NOT_ALLOWED,
				() -> altClient.deleteBucketPolicy(d -> d.bucket(bucketName)));
		assertEquals(JsonParser.parseString(stored),
				JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(bucketName)).policy()));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyPresigned() throws MalformedURLException {
		var client = getClient();
		var bucketName = createBucket(client, 99);
		for (var key : List.of("allow/a", "deny/a"))
			client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
				with(statementOf("Deny", "s3:GetObject", arnOf(bucketName + "/deny/*")), MainData.POLICY_PRINCIPAL,
						"*"));

		// presigned URL 에도 서명한 사용자 기준으로 정책이 적용된다
		var unexpected = new ArrayList<String>();
		var now = new Date();
		checkResult(unexpected, "alt allow/a", true, HttpStatus.SC_OK,
				presignedGet(config.altUser, bucketName, "allow/a", now));
		checkResult(unexpected, "alt deny/a", false, HttpStatus.SC_OK,
				presignedGet(config.altUser, bucketName, "deny/a", now));
		checkResult(unexpected, "owner deny/a", false, HttpStatus.SC_OK,
				presignedGet(config.mainUser, bucketName, "deny/a", now));
		checkResult(unexpected, "owner allow/a", true, HttpStatus.SC_OK,
				presignedGet(config.mainUser, bucketName, "allow/a", now));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyPostObject() throws MalformedURLException {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 100);
		putPolicy(client, bucketName,
				with(statementOf("Allow", "s3:PutObject", arnOf(bucketName + "/public/*")), MainData.POLICY_PRINCIPAL,
						"*"),
				with(statementOf("Deny", "s3:PutObject", arnOf(bucketName + "/deny/*")), MainData.POLICY_PRINCIPAL,
						"*"));

		// POST 업로드에도 정책이 적용된다
		var unexpected = new ArrayList<String>();
		checkResult(unexpected, "owner allow/a", true, HttpStatus.SC_NO_CONTENT,
				postAs(config.mainUser, bucketName, "allow/a"));
		checkResult(unexpected, "owner deny/a", false, HttpStatus.SC_NO_CONTENT,
				postAs(config.mainUser, bucketName, "deny/a"));
		checkResult(unexpected, "anonymous public/a", true, HttpStatus.SC_NO_CONTENT,
				postAnonymous(bucketName, "public/a"));
		checkResult(unexpected, "anonymous private/a", false, HttpStatus.SC_NO_CONTENT,
				postAnonymous(bucketName, "private/a"));
		checkResult(unexpected, "alt public/a", true, HttpStatus.SC_NO_CONTENT,
				postAs(config.altUser, bucketName, "public/b"));
		assertEquals(List.of(), unexpected);
	}
	// endregion

	// region Object Lock (AWS 실측 기준)
	// 정리 단계는 보존·Legal Hold 를 풀지 않으므로, 테스트가 끝나면 unlockAll 로 직접 지운다.
	// COMPLIANCE 는 지울 수 없으므로 쓰지 않는다. Object Lock 헤더를 붙인 PutObject 는 체크섬 헤더가 있어야 한다.

	/** Object Lock 을 켠 새 버킷 */
	String createLockBucket(S3Client client, int testId) {
		var bucketName = getNewBucketName(testId);
		client.createBucket(c -> c.bucket(bucketName).objectLockEnabledForBucket(true));
		return bucketName;
	}

	/** 소유자가 GOVERNANCE 보존(하루)을 걸어 올린 오브젝트 */
	void putLockedObject(S3Client client, String bucketName, String key) {
		client.putObject(p -> p.bucket(bucketName).key(key).objectLockMode(ObjectLockMode.GOVERNANCE)
				.objectLockRetainUntilDate(getExpiredDate(Instant.now(), 1)).checksumAlgorithm(ChecksumAlgorithm.CRC32),
				RequestBody.fromString("content"));
	}

	/** 모든 버전의 Legal Hold 를 풀고 GOVERNANCE 를 우회해 지운다 */
	static void unlockAll(S3Client client, String bucketName) {
		for (var version : client.listObjectVersions(l -> l.bucket(bucketName)).versions()) {
			try {
				client.putObjectLegalHold(p -> p.bucket(bucketName).key(version.key()).versionId(version.versionId())
						.legalHold(h -> h.status(ObjectLockLegalHoldStatus.OFF)));
			} catch (AwsServiceException e) {
				// Legal Hold 를 건 적이 없으면 무시한다
			}
			client.deleteObject(d -> d.bucket(bucketName).key(version.key()).versionId(version.versionId())
					.bypassGovernanceRetention(true));
		}
	}

	@Test
	@Tag("ObjectLock")
	public void testBucketPolicyObjectLockActions() {
		var key = "testBucketPolicyObjectLockActions";
		var client = getClient();
		// 정책마다 버킷을 따로 만든다
		var read = createLockBucket(client, 101);
		var write = createLockBucket(client, 101);
		try {
			for (var bucketName : List.of(read, write)) {
				putLockedObject(client, bucketName, key);
				client.putObjectLegalHold(p -> p.bucket(bucketName).key(key)
						.legalHold(h -> h.status(ObjectLockLegalHoldStatus.OFF)));
			}
			putPolicy(client, read, statementOf("Allow", List.of("s3:GetObjectRetention", "s3:GetObjectLegalHold"),
					arnOf(read + "/*")));
			putPolicy(client, write, statementOf("Allow", List.of("s3:PutObjectRetention", "s3:PutObjectLegalHold"),
					arnOf(write + "/*")));

			var unexpected = new ArrayList<String>();
			var extended = getExpiredDate(Instant.now(), 2);
			waitPolicyPropagation();
			for (var bucketName : List.of(read, write)) {
				// 버킷마다 새 클라이언트로 본다(AWS 는 같은 연결에서 앞 판정을 이어 쓸 수 있다)
				var altClient = getAltClient();
				var canRead = bucketName.equals(read);
				var label = canRead ? "Get 허용 " : "Put 허용 ";
				checkAccess(unexpected, label + "GetObjectRetention", canRead,
						() -> altClient.getObjectRetention(g -> g.bucket(bucketName).key(key)));
				checkAccess(unexpected, label + "GetObjectLegalHold", canRead,
						() -> altClient.getObjectLegalHold(g -> g.bucket(bucketName).key(key)));
				checkAccess(unexpected, label + "PutObjectLegalHold ON", !canRead,
						() -> altClient.putObjectLegalHold(p -> p.bucket(bucketName).key(key)
								.legalHold(h -> h.status(ObjectLockLegalHoldStatus.ON))));
				// 보존 기한 연장은 우회 권한이 없어도 된다
				checkAccess(unexpected, label + "PutObjectRetention 연장", !canRead,
						() -> altClient.putObjectRetention(p -> p.bucket(bucketName).key(key).retention(
								r -> r.mode(ObjectLockRetentionMode.GOVERNANCE).retainUntilDate(extended))));
			}
			assertEquals(List.of(), unexpected);
			assertEquals(ObjectLockLegalHoldStatus.ON,
					client.getObjectLegalHold(g -> g.bucket(write).key(key)).legalHold().status());
		} finally {
			unlockAll(client, read);
			unlockAll(client, write);
		}
	}

	@Test
	@Tag("ObjectLock")
	public void testBucketPolicyObjectLockConditions() {
		var client = getClient();
		var unexpected = new ArrayList<String>();
		var oneDay = getExpiredDate(Instant.now(), 1);
		var threeDays = getExpiredDate(Instant.now(), 3);
		var buckets = new ArrayList<String>();
		try {
			// 보존 모드: GOVERNANCE 만 허용하면 보존 헤더가 없는 업로드는 키가 없어 맞지 않는다
			var mode = createLockBucket(client, 102);
			buckets.add(mode);
			putPolicy(client, mode, with(statementOf("Allow", List.of("s3:PutObject", "s3:PutObjectRetention"),
					arnOf(mode + "/*")), MainData.POLICY_CONDITION,
					conditionOf("StringEquals", "s3:object-lock-mode", "GOVERNANCE")));

			// Legal Hold: OFF 만 허용
			var legalHold = createLockBucket(client, 102);
			buckets.add(legalHold);
			putPolicy(client, legalHold, with(statementOf("Allow", List.of("s3:PutObject", "s3:PutObjectLegalHold"),
					arnOf(legalHold + "/*")), MainData.POLICY_CONDITION,
					conditionOf("StringEquals", "s3:object-lock-legal-hold", "OFF")));

			// 보존 기한: 이틀 뒤보다 이른 기한만 허용
			var until = createLockBucket(client, 102);
			buckets.add(until);
			putPolicy(client, until, with(statementOf("Allow", List.of("s3:PutObject", "s3:PutObjectRetention"),
					arnOf(until + "/*")), MainData.POLICY_CONDITION, conditionOf("DateLessThan",
							"s3:object-lock-retain-until-date", getExpiredDate(Instant.now(), 2).toString())));

			// 남은 보존 일수: 5일 이하만 허용
			var remaining = createLockBucket(client, 102);
			buckets.add(remaining);
			putLockedObject(client, remaining, "locked");
			putPolicy(client, remaining, with(statementOf("Allow", "s3:PutObjectRetention", arnOf(remaining + "/*")),
					MainData.POLICY_CONDITION,
					conditionOf("NumericLessThanEquals", "s3:object-lock-remaining-retention-days", "5")));

			// 버킷마다 새 클라이언트로 본다(AWS 는 같은 연결에서 앞 판정을 이어 쓸 수 있다)
			waitPolicyPropagation();
			var modeClient = getAltClient();
			checkAccess(unexpected, "mode GOVERNANCE", true, () -> modeClient.putObject(p -> p.bucket(mode).key("governance")
					.objectLockMode(ObjectLockMode.GOVERNANCE).objectLockRetainUntilDate(oneDay).checksumAlgorithm(ChecksumAlgorithm.CRC32),
					RequestBody.fromString("x")));
			checkAccess(unexpected, "mode 없음", false,
					() -> modeClient.putObject(p -> p.bucket(mode).key("none"), RequestBody.fromString("x")));

			var legalHoldClient = getAltClient();
			checkAccess(unexpected, "legal-hold OFF", true, () -> legalHoldClient.putObject(p -> p.bucket(legalHold)
					.key("off").objectLockLegalHoldStatus(ObjectLockLegalHoldStatus.OFF).checksumAlgorithm(ChecksumAlgorithm.CRC32), RequestBody.fromString("x")));
			checkAccess(unexpected, "legal-hold ON", false, () -> legalHoldClient.putObject(p -> p.bucket(legalHold)
					.key("on").objectLockLegalHoldStatus(ObjectLockLegalHoldStatus.ON).checksumAlgorithm(ChecksumAlgorithm.CRC32), RequestBody.fromString("x")));
			checkAccess(unexpected, "legal-hold 없음", false,
					() -> legalHoldClient.putObject(p -> p.bucket(legalHold).key("none"), RequestBody.fromString("x")));

			var untilClient = getAltClient();
			checkAccess(unexpected, "retain-until 하루 뒤", true, () -> untilClient.putObject(p -> p.bucket(until)
					.key("one").objectLockMode(ObjectLockMode.GOVERNANCE).objectLockRetainUntilDate(oneDay).checksumAlgorithm(ChecksumAlgorithm.CRC32),
					RequestBody.fromString("x")));
			checkAccess(unexpected, "retain-until 사흘 뒤", false, () -> untilClient.putObject(p -> p.bucket(until)
					.key("three").objectLockMode(ObjectLockMode.GOVERNANCE).objectLockRetainUntilDate(threeDays).checksumAlgorithm(ChecksumAlgorithm.CRC32),
					RequestBody.fromString("x")));

			var remainingClient = getAltClient();
			checkAccess(unexpected, "remaining-retention-days 3", true,
					() -> remainingClient.putObjectRetention(p -> p.bucket(remaining).key("locked").retention(
							r -> r.mode(ObjectLockRetentionMode.GOVERNANCE).retainUntilDate(threeDays))));
			checkAccess(unexpected, "remaining-retention-days 10", false,
					() -> remainingClient.putObjectRetention(p -> p.bucket(remaining).key("locked").retention(
							r -> r.mode(ObjectLockRetentionMode.GOVERNANCE)
									.retainUntilDate(getExpiredDate(Instant.now(), 10)))));
			assertEquals(List.of(), unexpected);
		} finally {
			for (var bucketName : buckets)
				unlockAll(client, bucketName);
		}
	}

	@Test
	@Tag("ObjectLock")
	public void testBucketPolicyBypassGovernance() {
		var key = "testBucketPolicyBypassGovernance";
		var client = getClient();
		// 정책마다 버킷을 따로 만든다. 우회 권한이 없는 버킷과 있는 버킷
		var noBypass = createLockBucket(client, 103);
		var bypass = createLockBucket(client, 103);
		try {
			var versionIds = new ArrayList<String>();
			for (var bucketName : List.of(noBypass, bypass)) {
				putLockedObject(client, bucketName, key);
				versionIds.add(client.headObject(h -> h.bucket(bucketName).key(key)).versionId());
			}
			var actions = List.of("s3:DeleteObjectVersion", "s3:PutObjectRetention");
			putPolicy(client, noBypass, statementOf("Allow", actions, arnOf(noBypass + "/*")));
			var withBypass = new ArrayList<>(actions);
			withBypass.add("s3:BypassGovernanceRetention");
			putPolicy(client, bypass, statementOf("Allow", withBypass, arnOf(bypass + "/*")));

			var unexpected = new ArrayList<String>();
			var oneHour = Instant.now().plusSeconds(3600);
			waitPolicyPropagation();
			for (int i = 0; i < 2; i++) {
				// 버킷마다 새 클라이언트로 본다(AWS 는 같은 연결에서 앞 판정을 이어 쓸 수 있다)
				var altClient = getAltClient();
				var bucketName = i == 0 ? noBypass : bypass;
				var versionId = versionIds.get(i);
				var canBypass = i == 1;
				var label = canBypass ? "우회 권한 있음 " : "우회 권한 없음 ";
				// 우회 헤더가 없으면 보존 중인 버전은 누구도 지울 수 없다
				checkAccess(unexpected, label + "DeleteObject version", false,
						() -> altClient.deleteObject(d -> d.bucket(bucketName).key(key).versionId(versionId)));
				checkAccess(unexpected, label + "PutObjectRetention 단축 + 우회", canBypass,
						() -> altClient.putObjectRetention(p -> p.bucket(bucketName).key(key).versionId(versionId)
								.bypassGovernanceRetention(true).retention(
										r -> r.mode(ObjectLockRetentionMode.GOVERNANCE).retainUntilDate(oneHour))));
				checkAccess(unexpected, label + "DeleteObject version + 우회", canBypass,
						() -> altClient.deleteObject(d -> d.bucket(bucketName).key(key).versionId(versionId)
								.bypassGovernanceRetention(true)));
			}
			assertEquals(List.of(), unexpected);
			assertTrue(client.listObjectVersions(l -> l.bucket(bypass)).versions().isEmpty());
		} finally {
			unlockAll(client, noBypass);
			unlockAll(client, bypass);
		}
	}
	// endregion

	// region ACL·익명 (AWS 실측 기준)

	/** AWS 가 익명 요청자에게 쓰는 canonical ID */
	static final String ANONYMOUS_CANONICAL_ID = "65a011a29cdf8ec533ec3d1ccaae921c";

	@Test
	@Tag("ACL")
	public void testBucketPolicyDenyOverridesAclGrant() {
		var key = "testBucketPolicyDenyOverridesAclGrant";
		var client = getClient();
		// ACL 을 쓸 수 있는 버킷에서 서브 사용자에게 버킷 WRITE, 오브젝트 FULL_CONTROL 을 준다
		var bucketName = createBucketCannedAcl(client, 104);
		client.putBucketAcl(p -> p.bucket(bucketName).grantFullControl("id=" + config.mainUser.id)
				.grantWrite("id=" + config.altUser.id));
		client.putObject(p -> p.bucket(bucketName).key(key).grantFullControl("id=" + config.altUser.id),
				RequestBody.fromString("content"));
		// 정책의 Deny 는 ACL 로 받은 권한보다 앞선다
		putPolicy(client, bucketName,
				statementOf("Deny", List.of("s3:GetObject", "s3:PutObject"), arnOf(bucketName + "/*")));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		var altClient = getAltClient();
		checkAccess(unexpected, "GetObject", false, () -> altClient.getObject(g -> g.bucket(bucketName).key(key)));
		checkAccess(unexpected, "PutObject", false,
				() -> altClient.putObject(p -> p.bucket(bucketName).key("new"), RequestBody.fromString("x")));
		// 거부하지 않은 액션은 ACL 로 된다
		checkAccess(unexpected, "GetObjectAcl", true, () -> altClient.getObjectAcl(g -> g.bucket(bucketName).key(key)));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Anonymous")
	public void testBucketPolicyAnonymousWrite() {
		var client = getClient();
		// 소유권 설정별로 익명 업로드를 허용한다
		var enforced = createBucket(client, 105, ObjectOwnership.BUCKET_OWNER_ENFORCED, null);
		var writer = createBucketCannedAcl(client, 105);
		for (var bucketName : List.of(enforced, writer))
			putPolicy(client, bucketName, with(statementOf("Allow", "s3:PutObject", arnOf(bucketName + "/*")),
					MainData.POLICY_PRINCIPAL, "*"));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		for (var bucketName : List.of(enforced, writer)) {
			var label = bucketName.equals(enforced) ? "BucketOwnerEnforced " : "ObjectWriter ";
			var publicClient = getPublicClient();
			checkAccess(unexpected, label + "익명 PutObject", true,
					() -> publicClient.putObject(p -> p.bucket(bucketName).key("anonymous"), RequestBody.fromString("x")));
			// ObjectWriter 면 익명 사용자가 오브젝트 소유자라서 정책 없이도 읽을 수 있다
			checkAccess(unexpected, label + "익명 GetObject", bucketName.equals(writer),
					() -> publicClient.getObject(g -> g.bucket(bucketName).key("anonymous")));
		}
		assertEquals(List.of(), unexpected);

		// BucketOwnerEnforced 면 버킷 소유자의 오브젝트가 된다
		var owner = client.listObjectsV2(l -> l.bucket(enforced).fetchOwner(true)).contents().get(0).owner();
		assertEquals(config.mainUser.id, owner.id());
		assertEquals("x", getBody(client.getObject(g -> g.bucket(enforced).key("anonymous"))));
		// ObjectWriter 면 버킷 소유자가 아니라 익명 사용자의 오브젝트가 된다(AWS 는 익명 canonical ID)
		var writerOwner = client.listObjectsV2(l -> l.bucket(writer).fetchOwner(true)).contents().get(0).owner();
		assertNotEquals(config.mainUser.id, writerOwner.id());
		if (config.isAWS())
			assertEquals(ANONYMOUS_CANONICAL_ID, writerOwner.id());
	}

	@Test
	@Tag("Anonymous")
	public void testBucketPolicyAnonymousList() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 106);
		for (var key : List.of("public/a", "private/b"))
			client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("x"));
		putPolicy(client, bucketName, with(with(statementOf("Allow", "s3:ListBucket", arnOf(bucketName)),
				MainData.POLICY_PRINCIPAL, "*"), MainData.POLICY_CONDITION,
				conditionOf("StringLike", "s3:prefix", "public/*")));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		var publicClient = getPublicClient();
		checkAccess(unexpected, "prefix=public/", true,
				() -> publicClient.listObjectsV2(l -> l.bucket(bucketName).prefix("public/")));
		checkAccess(unexpected, "prefix=private/", false,
				() -> publicClient.listObjectsV2(l -> l.bucket(bucketName).prefix("private/")));
		checkAccess(unexpected, "prefix 없음", false, () -> publicClient.listObjectsV2(l -> l.bucket(bucketName)));
		assertEquals(List.of(), unexpected);
		var keys = getKeys(publicClient.listObjectsV2(l -> l.bucket(bucketName).prefix("public/")).contents());
		assertEquals(List.of("public/a"), keys);
	}

	@Test
	@Tag("Anonymous")
	public void testBucketPolicyDenyAnonymousPublicAcl() {
		var key = "testBucketPolicyDenyAnonymousPublicAcl";
		var client = getClient();
		// public-read 오브젝트를 둔 버킷 두 개. 한쪽에만 Deny * 를 건다
		var open = createBucketCannedAcl(client, 107);
		var denied = createBucketCannedAcl(client, 107);
		for (var bucketName : List.of(open, denied))
			client.putObject(p -> p.bucket(bucketName).key(key).acl(ObjectCannedACL.PUBLIC_READ),
					RequestBody.fromString("content"));
		putPolicy(client, denied, with(statementOf("Deny", "s3:GetObject", arnOf(denied + "/*")),
				MainData.POLICY_PRINCIPAL, "*"));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		var publicClient = getPublicClient();
		checkAccess(unexpected, "정책 없음 익명", true, () -> publicClient.getObject(g -> g.bucket(open).key(key)));
		// Deny * 는 public-read ACL, 서브 사용자, 소유자 모두를 막는다
		var deniedPublic = getPublicClient();
		checkAccess(unexpected, "Deny * 익명", false, () -> deniedPublic.getObject(g -> g.bucket(denied).key(key)));
		checkAccess(unexpected, "Deny * 서브 사용자", false,
				() -> getAltClient().getObject(g -> g.bucket(denied).key(key)));
		checkAccess(unexpected, "Deny * 소유자", false, () -> getClient().getObject(g -> g.bucket(denied).key(key)));
		assertEquals(List.of(), unexpected);
	}
	// endregion

	// region API 동작·경계값 (AWS 실측 기준)

	/** 정책 문서 크기 상한(바이트) */
	static final int POLICY_SIZE_LIMIT = 20480;

	/** aws:Referer 조건 값 길이를 조절해 정확히 length 바이트인 정책 문서를 만든다 */
	static String policyOfLength(String bucketName, int length) {
		var base = policyOfReferer(bucketName, "").length();
		var policy = policyOfReferer(bucketName, "x".repeat(length - base));
		assertEquals(length, policy.length());
		return policy;
	}

	static String policyOfReferer(String bucketName, String referer) {
		return policyDocumentOf(with(denyStatement(bucketName), MainData.POLICY_CONDITION,
				conditionOf("StringEquals", "aws:Referer", referer)));
	}

	@Test
	@Tag("Overwrite")
	public void testBucketPolicyOverwrite() {
		var key = "testBucketPolicyOverwrite";
		var client = getClient();
		var bucketName = createBucket(client, 108);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		var firstClient = getAltClient();
		checkAccess(unexpected, "첫 정책 GetObject", true,
				() -> firstClient.getObject(g -> g.bucket(bucketName).key(key)));

		// 다시 넣으면 문장을 더하는 것이 아니라 정책 전체가 바뀐다
		var second = policyDocumentOf(statementOf("Allow", "s3:PutObject", arnOf(bucketName + "/*")));
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(second));
		waitPolicyPropagation();

		var stored = JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(bucketName)).policy())
				.getAsJsonObject().getAsJsonArray(MainData.POLICY_STATEMENT);
		assertEquals(1, stored.size());
		assertEquals("s3:PutObject", stored.get(0).getAsJsonObject().get(MainData.POLICY_ACTION).getAsString());

		var secondClient = getAltClient();
		checkAccess(unexpected, "두 번째 정책 PutObject", true,
				() -> secondClient.putObject(p -> p.bucket(bucketName).key("new"), RequestBody.fromString("x")));
		checkAccess(unexpected, "두 번째 정책 GetObject", false,
				() -> secondClient.getObject(g -> g.bucket(bucketName).key(key)));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("ContentMD5")
	public void testBucketPolicyContentMd5() {
		var client = getClient();
		var bucketName = createBucket(client, 109);
		var policy = policyDocumentOf(denyStatement(bucketName));

		// 본문과 다른 MD5
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.BAD_DIGEST, () -> client
				.putBucketPolicy(p -> p.bucket(bucketName).policy(policy).contentMD5(Utils.getMD5("other"))));
		// MD5 형식이 아닌 값
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_DIGEST,
				() -> client.putBucketPolicy(p -> p.bucket(bucketName).policy(policy).contentMD5("YWJj")));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET_POLICY,
				() -> client.getBucketPolicy(g -> g.bucket(bucketName)));

		// 맞는 MD5 면 저장된다
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policy).contentMD5(Utils.getMD5(policy)));
		assertEquals(JsonParser.parseString(policy),
				JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(bucketName)).policy()));
	}

	@Test
	@Tag("Header")
	public void testBucketPolicyConfirmRemoveSelf() {
		var client = getClient();
		var bucketName = createBucket(client, 110);

		// x-amz-confirm-remove-self-bucket-access 를 붙여도 버킷 소유자는 정책을 넣고 바꿀 수 있다
		for (var confirm : List.of(true, false)) {
			var statement = denyStatement(bucketName);
			statement.addProperty("Sid", "confirm-" + confirm);
			var policy = policyDocumentOf(statement);
			client.putBucketPolicy(p -> p.bucket(bucketName).policy(policy).confirmRemoveSelfBucketAccess(confirm));
			assertEquals(JsonParser.parseString(policy),
					JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(bucketName)).policy()));
		}
		client.deleteBucketPolicy(d -> d.bucket(bucketName));
	}

	@Test
	@Tag("Bucket")
	public void testBucketPolicyRecreateBucket() {
		var client = getClient();
		var bucketName = createBucket(client, 111);
		putPolicy(client, bucketName, denyStatement(bucketName));
		client.deleteBucket(d -> d.bucket(bucketName));

		// 같은 이름으로 다시 만든 버킷에는 정책이 없다. AWS 는 지운 직후 잠시 409 를 줄 수 있다
		for (int attempt = 0;; attempt++) {
			try {
				client.createBucket(c -> c.bucket(bucketName));
				break;
			} catch (AwsServiceException e) {
				if (e.statusCode() != HttpStatus.SC_CONFLICT || attempt >= 30)
					throw e;
				sleep(ACCESS_RETRY_DELAY_MS);
			}
		}
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET_POLICY,
				() -> client.getBucketPolicy(g -> g.bucket(bucketName)));
	}

	@Test
	@Tag("Max")
	public void testBucketPolicySizeBoundary() {
		var client = getClient();
		var bucketName = createBucket(client, 112);

		// 20480 바이트까지 저장된다
		var limit = policyOfLength(bucketName, POLICY_SIZE_LIMIT);
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(limit));
		assertEquals(JsonParser.parseString(limit),
				JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(bucketName)).policy()));

		// 1 바이트 넘으면 거부된다
		assertMalformedPolicy(client, bucketName, policyOfLength(bucketName, POLICY_SIZE_LIMIT + 1));

		// 크기는 공백을 뺀 정규화 문서로 잰다. 안쪽·뒤쪽 공백으로 20480 바이트를 넘겨도 저장된다
		var spaced = "{" + " ".repeat(500) + limit.substring(1) + " ".repeat(200);
		client.putBucketPolicy(p -> p.bucket(bucketName).policy(spaced));
		assertEquals(JsonParser.parseString(limit),
				JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(bucketName)).policy()));

		// 첫 바이트가 '{' 가 아니면 크기와 상관없이 거부된다
		assertMalformedPolicy(client, bucketName, " " + policyDocumentOf(denyStatement(bucketName)));
		assertEquals(JsonParser.parseString(limit),
				JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(bucketName)).policy()));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyServerSideEncryption() {
		var client = getClient();
		// 서브 사용자의 업로드를 허용하고, 암호화 헤더 조건으로 거부하는 문장을 더한다
		var notEquals = createBucket(client, 113);
		var isNull = createBucket(client, 113);
		var conditions = new LinkedHashMap<String, JsonObject>();
		conditions.put(notEquals, conditionOf("StringNotEquals", "s3:x-amz-server-side-encryption", "AES256"));
		conditions.put(isNull, conditionOf("Null", "s3:x-amz-server-side-encryption", "true"));
		for (var entry : conditions.entrySet()) {
			var bucketName = entry.getKey();
			putPolicy(client, bucketName, statementOf("Allow", "s3:PutObject", arnOf(bucketName + "/*")),
					with(statementOf("Deny", "s3:PutObject", arnOf(bucketName + "/*")), MainData.POLICY_CONDITION,
							entry.getValue()));
		}
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		for (var bucketName : conditions.keySet()) {
			var label = bucketName.equals(notEquals) ? "StringNotEquals " : "Null ";
			var altClient = getAltClient();
			checkAccess(unexpected, label + "AES256", true, () -> altClient.putObject(
					p -> p.bucket(bucketName).key("aes256").serverSideEncryption(ServerSideEncryption.AES256),
					RequestBody.fromString("x")));
			// 헤더가 없으면 키가 없다. StringNotEquals 는 키가 없어도 참이고, Null true 도 참이다
			checkAccess(unexpected, label + "헤더 없음", false,
					() -> altClient.putObject(p -> p.bucket(bucketName).key("none"), RequestBody.fromString("x")));
		}
		assertEquals(List.of(), unexpected);
	}
	// endregion

	// region 추가 규칙 (AWS 실측 기준)

	/** 모든 주체에 GetObject 를 허용하고 condition 으로 좁히는 정책을 넣은, 오브젝트 k 가 있는 버킷 */
	String createAnyPrincipalBucketWith(S3Client client, int testId, JsonObject condition) {
		var bucketName = createBucketCannedAcl(client, testId);
		client.putObject(p -> p.bucket(bucketName).key("k"), RequestBody.fromString("x"));
		putPolicy(client, bucketName, with(with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
				MainData.POLICY_PRINCIPAL, "*"), MainData.POLICY_CONDITION, condition));
		return bucketName;
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyPrincipalArnCondition() {
		var client = getClient();
		var altId = getWrongOwner();
		// 주체 ARN·사용자 ID 조건별로 버킷을 만든다. AWS 의 서브 사용자는 계정 root 다
		var conditions = new LinkedHashMap<String, JsonObject>();
		conditions.put("ArnEquals root", conditionOf("ArnEquals", "aws:PrincipalArn", rootArnOf(altId)));
		conditions.put("ArnLike 계정:*", conditionOf("ArnLike", "aws:PrincipalArn", "arn:aws:iam::" + altId + ":*"));
		conditions.put("ArnLike user/*",
				conditionOf("ArnLike", "aws:PrincipalArn", "arn:aws:iam::" + altId + ":user/*"));
		conditions.put("ArnEquals 소유자 root", conditionOf("ArnEquals", "aws:PrincipalArn", rootArnOf(getOwner())));
		conditions.put("StringEquals aws:userid", conditionOf("StringEquals", "aws:userid", altId));
		var allowed = List.of("ArnEquals root", "ArnLike 계정:*", "StringEquals aws:userid");

		var buckets = new LinkedHashMap<String, String>();
		for (var entry : conditions.entrySet())
			buckets.put(entry.getKey(), createAnyPrincipalBucketWith(client, 114, entry.getValue()));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		for (var entry : buckets.entrySet()) {
			var label = entry.getKey();
			var bucketName = entry.getValue();
			var altClient = getAltClient();
			var publicClient = getPublicClient();
			checkAccess(unexpected, label + " 서브 사용자", allowed.contains(label),
					() -> altClient.getObject(g -> g.bucket(bucketName).key("k")));
			// 익명 요청에는 주체 ARN 이 없다
			checkAccess(unexpected, label + " 익명", false,
					() -> publicClient.getObject(g -> g.bucket(bucketName).key("k")));
		}
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Variable")
	public void testBucketPolicyVariable() {
		var client = getClient();
		var altId = getWrongOwner();
		// Resource 의 정책 변수는 요청한 주체의 값으로 바뀐다. root 계정에는 aws:username 이 없다
		var variables = List.of("${aws:userid}", "${aws:PrincipalAccount}", "${aws:username}");
		var buckets = new LinkedHashMap<String, String>();
		for (var variable : variables) {
			var bucketName = createBucket(client, 115);
			for (var key : List.of(altId + "/a", "other/a"))
				client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("x"));
			var statement = statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/" + variable + "/*"));
			statement.add(MainData.POLICY_PRINCIPAL, altAccountPrincipal());
			putPolicy(client, bucketName, statement);
			buckets.put(variable, bucketName);
		}
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		for (var entry : buckets.entrySet()) {
			var variable = entry.getKey();
			var bucketName = entry.getValue();
			var altClient = getAltClient();
			checkAccess(unexpected, variable + " 자기 경로", !variable.equals("${aws:username}"),
					() -> altClient.getObject(g -> g.bucket(bucketName).key(altId + "/a")));
			checkAccess(unexpected, variable + " 다른 경로", false,
					() -> altClient.getObject(g -> g.bucket(bucketName).key("other/a")));
		}
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Principal")
	public void testBucketPolicyServicePrincipal() {
		var client = getClient();
		var bucketName = createBucket(client, 116);
		// 서버 접근 로그 버킷 정책에 쓰는 서비스 주체는 그대로 저장된다
		var principal = jsonObjectOf("Service", "logging.s3.amazonaws.com");
		var statement = statementOf("Allow", "s3:PutObject", arnOf(bucketName + "/*"));
		statement.add(MainData.POLICY_PRINCIPAL, principal);
		putPolicy(client, bucketName, statement);
		assertEquals(principal, storedPrincipal(client, bucketName, 0));
		waitPolicyPropagation();

		// 서비스 주체 허용은 사용자 요청에 맞지 않는다
		var altClient = getAltClient();
		assertDenied(() -> altClient.putObject(p -> p.bucket(bucketName).key("new"), RequestBody.fromString("x")));

		// 없는 서비스 이름은 거부된다
		var invalid = statementOf("Allow", "s3:PutObject", arnOf(bucketName + "/*"));
		invalid.add(MainData.POLICY_PRINCIPAL, jsonObjectOf("Service", "not-a-service"));
		assertMalformedPolicy(client, bucketName, policyDocumentOf(invalid));
	}

	@Test
	@Tag("Sid")
	public void testBucketPolicySid() {
		var client = getClient();
		var bucketName = createBucket(client, 117);
		// Sid 는 겹치거나 공백·기호가 있어도 저장된다
		var sids = List.of("same", "same", "has space", "has-dash_x");
		var statements = new JsonObject[sids.size()];
		for (int i = 0; i < sids.size(); i++) {
			statements[i] = denyStatement(bucketName);
			statements[i].addProperty("Sid", sids.get(i));
		}
		putPolicy(client, bucketName, statements);

		var stored = JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(bucketName)).policy())
				.getAsJsonObject().getAsJsonArray(MainData.POLICY_STATEMENT);
		var storedSids = new ArrayList<String>();
		for (var statement : stored)
			storedSids.add(statement.getAsJsonObject().get("Sid").getAsString());
		assertEquals(sids, storedSids);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyIpv6() {
		var client = getClient();
		var bucketName = createBucket(client, 118);
		// 형식이 틀린 IPv6 는 거부된다
		for (var invalid : List.of("2001:db8::/129", "2001:zz8::/32")) {
			var statement = with(denyStatement(bucketName), MainData.POLICY_CONDITION,
					conditionOf("IpAddress", "aws:SourceIp", invalid));
			assertMalformedPolicy(client, bucketName, policyDocumentOf(statement));
		}

		// IPv6 범위는 넣은 모양 그대로 저장된다. 테스트 요청은 IPv4 라 IPv6 범위와 맞지 않는다
		var ranges = new LinkedHashMap<String, Object>();
		ranges.put("IPv6", "2001:db8::/32");
		ranges.put("IPv6 전체", "::/0");
		ranges.put("IPv4+IPv6", List.of("0.0.0.0/0", "2001:db8::/32"));
		var buckets = new LinkedHashMap<String, String>();
		for (var entry : ranges.entrySet()) {
			var target = createBucket(client, 118);
			client.putObject(p -> p.bucket(target).key("k"), RequestBody.fromString("x"));
			var condition = jsonObjectOf("IpAddress", jsonObjectOf("aws:SourceIp", entry.getValue()));
			var statement = with(statementOf("Allow", "s3:GetObject", arnOf(target + "/*")),
					MainData.POLICY_CONDITION, condition);
			putPolicy(client, target, statement);
			var stored = JsonParser.parseString(client.getBucketPolicy(g -> g.bucket(target)).policy())
					.getAsJsonObject().getAsJsonArray(MainData.POLICY_STATEMENT).get(0).getAsJsonObject();
			assertEquals(condition, stored.get(MainData.POLICY_CONDITION), entry.getKey());
			buckets.put(entry.getKey(), target);
		}
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		for (var entry : buckets.entrySet()) {
			var altClient = getAltClient();
			checkAccess(unexpected, entry.getKey(), entry.getKey().equals("IPv4+IPv6"),
					() -> altClient.getObject(g -> g.bucket(entry.getValue()).key("k")));
		}
		assertEquals(List.of(), unexpected);
	}
	// endregion

	// region 액션·조건 보충 (AWS 실측 기준)

	/** 설정이 없어서 나는 오류(errorCode)는 권한 판정을 통과한 것으로 본다 */
	static Executable ignoring(String errorCode, Executable executable) {
		return () -> {
			try {
				executable.execute();
			} catch (AwsServiceException e) {
				if (!errorCode.equals(e.awsErrorDetails().errorCode()))
					throw e;
			}
		};
	}

	/** 버킷 설정 액션과 그 액션으로 판정되는 서브 사용자의 요청 */
	static LinkedHashMap<String, Executable> bucketConfigCalls(S3Client client, String bucketName) {
		var calls = new LinkedHashMap<String, Executable>();
		calls.put("s3:GetBucketWebsite",
				ignoring("NoSuchWebsiteConfiguration", () -> client.getBucketWebsite(g -> g.bucket(bucketName))));
		calls.put("s3:PutBucketWebsite", () -> client.putBucketWebsite(
				p -> p.bucket(bucketName).websiteConfiguration(w -> w.indexDocument(i -> i.suffix("index.html")))));
		calls.put("s3:DeleteBucketWebsite", () -> client.deleteBucketWebsite(d -> d.bucket(bucketName)));
		calls.put("s3:GetBucketLogging", () -> client.getBucketLogging(g -> g.bucket(bucketName)));
		calls.put("s3:PutBucketLogging", () -> client.putBucketLogging(p -> p.bucket(bucketName)
				.bucketLoggingStatus(software.amazon.awssdk.services.s3.model.BucketLoggingStatus.builder().build())));
		calls.put("s3:GetBucketNotification",
				() -> client.getBucketNotificationConfiguration(g -> g.bucket(bucketName)));
		calls.put("s3:PutBucketNotification", () -> client.putBucketNotificationConfiguration(p -> p.bucket(bucketName)
				.notificationConfiguration(software.amazon.awssdk.services.s3.model.NotificationConfiguration.builder()
						.build())));
		calls.put("s3:GetReplicationConfiguration", ignoring("ReplicationConfigurationNotFoundError",
				() -> client.getBucketReplication(g -> g.bucket(bucketName))));
		calls.put("s3:GetBucketOwnershipControls", () -> client.getBucketOwnershipControls(g -> g.bucket(bucketName)));
		calls.put("s3:PutBucketOwnershipControls", () -> client.putBucketOwnershipControls(p -> p.bucket(bucketName)
				.ownershipControls(o -> o.rules(r -> r.objectOwnership(ObjectOwnership.BUCKET_OWNER_ENFORCED)))));
		calls.put("s3:GetBucketPublicAccessBlock", () -> client.getPublicAccessBlock(g -> g.bucket(bucketName)));
		calls.put("s3:PutBucketPublicAccessBlock", () -> client.putPublicAccessBlock(p -> p.bucket(bucketName)
				.publicAccessBlockConfiguration(c -> c.blockPublicAcls(false).ignorePublicAcls(false)
						.blockPublicPolicy(false).restrictPublicBuckets(false))));
		calls.put("s3:GetBucketPolicyStatus", () -> client.getBucketPolicyStatus(g -> g.bucket(bucketName)));
		calls.put("s3:PutBucketVersioning", () -> client.putBucketVersioning(
				p -> p.bucket(bucketName).versioningConfiguration(v -> v.status(BucketVersioningStatus.ENABLED))));
		calls.put("s3:GetInventoryConfiguration",
				() -> client.listBucketInventoryConfigurations(l -> l.bucket(bucketName)));
		calls.put("s3:PutInventoryConfiguration", () -> client.putBucketInventoryConfiguration(p -> p.bucket(bucketName)
				.id("inventory").inventoryConfiguration(i -> i.id("inventory").isEnabled(false)
						.includedObjectVersions(
								software.amazon.awssdk.services.s3.model.InventoryIncludedObjectVersions.CURRENT)
						.schedule(s -> s.frequency(software.amazon.awssdk.services.s3.model.InventoryFrequency.DAILY))
						.destination(d -> d.s3BucketDestination(s -> s.bucket(arnOf(bucketName))
								.format(software.amazon.awssdk.services.s3.model.InventoryFormat.CSV))))));
		calls.put("s3:GetMetricsConfiguration", () -> client.listBucketMetricsConfigurations(l -> l.bucket(bucketName)));
		calls.put("s3:PutMetricsConfiguration", () -> client.putBucketMetricsConfiguration(
				p -> p.bucket(bucketName).id("metrics").metricsConfiguration(m -> m.id("metrics"))));
		return calls;
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyBucketConfigActionsExtra() {
		var client = getClient();
		// 액션마다 그 액션 하나만 허용한 버킷을 만든다. 아무 설정 액션도 허용하지 않은 버킷과 비교한다
		var none = createBucket(client, 119);
		putPolicy(client, none, statementOf("Allow", "s3:GetObject", arnOf(none + "/*")));
		var buckets = new LinkedHashMap<String, String>();
		for (var action : bucketConfigCalls(client, none).keySet()) {
			var bucketName = createBucket(client, 119);
			putPolicy(client, bucketName, statementOf("Allow", action, arnOf(bucketName)));
			buckets.put(action, bucketName);
		}
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		var noneClient = getAltClient();
		var noneCalls = bucketConfigCalls(noneClient, none);
		for (var entry : buckets.entrySet()) {
			var action = entry.getKey();
			checkAccess(unexpected, action, true, bucketConfigCalls(getAltClient(), entry.getValue()).get(action));
			checkAccess(unexpected, action + " 허용 없음", false, noneCalls.get(action));
		}
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyDeleteBucket() {
		var client = getClient();
		// 다른 사용자도 s3:DeleteBucket 을 받으면 빈 버킷을 지울 수 있다
		var allowed = createBucket(client, 120);
		var denied = createBucket(client, 120);
		putPolicy(client, allowed, statementOf("Allow", "s3:DeleteBucket", arnOf(allowed)));
		putPolicy(client, denied, statementOf("Allow", "s3:GetObject", arnOf(denied + "/*")));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		var altClient = getAltClient();
		checkAccess(unexpected, "허용 없음", false, () -> altClient.deleteBucket(d -> d.bucket(denied)));
		var allowedClient = getAltClient();
		checkAccess(unexpected, "DeleteBucket 허용", true, () -> allowedClient.deleteBucket(d -> d.bucket(allowed)));
		assertEquals(List.of(), unexpected);
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
				() -> client.getBucketPolicy(g -> g.bucket(allowed)));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyDeleteObjects() {
		var client = getClient();
		var bucketName = createBucket(client, 121);
		for (var key : List.of("a/1", "b/1"))
			client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("x"));
		// DeleteObjects 는 키마다 s3:DeleteObject 로 판정한다
		putPolicy(client, bucketName, statementOf("Allow", "s3:DeleteObject", arnOf(bucketName + "/a/*")));
		waitPolicyPropagation();

		var altClient = getAltClient();
		software.amazon.awssdk.services.s3.model.DeleteObjectsResponse response = null;
		for (int attempt = 0; attempt <= ACCESS_RETRY_COUNT; attempt++) {
			response = altClient.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(
					ObjectIdentifier.builder().key("a/1").build(), ObjectIdentifier.builder().key("b/1").build())));
			if (!response.deleted().isEmpty())
				break;
			sleep(ACCESS_RETRY_DELAY_MS);
		}
		var deleted = new ArrayList<String>();
		for (var object : response.deleted())
			deleted.add(object.key());
		var errors = new ArrayList<String>();
		for (var error : response.errors())
			errors.add(error.key() + " " + error.code());
		assertEquals(List.of("a/1"), deleted);
		assertEquals(List.of("b/1 " + MainData.ACCESS_DENIED), errors);
		assertEquals(List.of("b/1"), getKeys(client.listObjectsV2(l -> l.bucket(bucketName)).contents()));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyVersionActionsMore() {
		var client = getClient();
		// 버전을 지정한 요청은 버전 액션으로 판정한다
		var cases = new LinkedHashMap<String, List<String>>();
		cases.put("copy GetObject", List.of("s3:GetObject", "s3:PutObject"));
		cases.put("copy GetObjectVersion", List.of("s3:GetObjectVersion", "s3:PutObject"));
		cases.put("tagging DeleteObjectTagging", List.of("s3:DeleteObjectTagging"));
		cases.put("tagging DeleteObjectVersionTagging", List.of("s3:DeleteObjectVersionTagging"));
		cases.put("acl PutObjectAcl", List.of("s3:PutObjectAcl"));
		cases.put("acl PutObjectVersionAcl", List.of("s3:PutObjectVersionAcl"));
		var buckets = new LinkedHashMap<String, String>();
		var versions = new LinkedHashMap<String, String>();
		for (var entry : cases.entrySet()) {
			var bucketName = createBucketCannedAcl(client, 122);
			client.putBucketVersioning(
					p -> p.bucket(bucketName).versioningConfiguration(v -> v.status(BucketVersioningStatus.ENABLED)));
			var tagging = entry.getKey().startsWith("tagging") ? "a=b" : null;
			versions.put(entry.getKey(), client.putObject(p -> p.bucket(bucketName).key("k").tagging(tagging),
					RequestBody.fromString("v1")).versionId());
			client.putObject(p -> p.bucket(bucketName).key("k").tagging(tagging), RequestBody.fromString("v2"));
			putPolicy(client, bucketName, statementOf("Allow", entry.getValue(), arnOf(bucketName + "/*")));
			buckets.put(entry.getKey(), bucketName);
		}
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		for (var entry : buckets.entrySet()) {
			var label = entry.getKey();
			var bucketName = entry.getValue();
			var versionId = versions.get(label);
			var versionAction = label.endsWith("Version") || label.endsWith("VersionTagging")
					|| label.endsWith("VersionAcl");
			var altClient = getAltClient();
			Executable byVersion;
			Executable current;
			if (label.startsWith("copy")) {
				byVersion = () -> altClient.copyObject(c -> c.sourceBucket(bucketName).sourceKey("k")
						.sourceVersionId(versionId).destinationBucket(bucketName).destinationKey("copy1"));
				current = () -> altClient.copyObject(c -> c.sourceBucket(bucketName).sourceKey("k")
						.destinationBucket(bucketName).destinationKey("copy2"));
			} else if (label.startsWith("tagging")) {
				byVersion = () -> altClient.deleteObjectTagging(d -> d.bucket(bucketName).key("k").versionId(versionId));
				current = () -> altClient.deleteObjectTagging(d -> d.bucket(bucketName).key("k"));
			} else {
				byVersion = () -> altClient.putObjectAcl(
						p -> p.bucket(bucketName).key("k").versionId(versionId).acl(ObjectCannedACL.PRIVATE));
				current = () -> altClient.putObjectAcl(p -> p.bucket(bucketName).key("k").acl(ObjectCannedACL.PRIVATE));
			}
			checkAccess(unexpected, label + " 버전 지정", versionAction, byVersion);
			checkAccess(unexpected, label + " 최신", !versionAction, current);
		}
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyCopyTagging() {
		var client = getClient();
		// 태그가 있는 원본을 태그째 복사하려면 s3:GetObjectTagging 과 s3:PutObjectTagging 이 모두 필요하다
		var cases = new LinkedHashMap<String, List<String>>();
		cases.put("Get·Put", List.of("s3:GetObject", "s3:PutObject"));
		cases.put("+GetObjectTagging", List.of("s3:GetObject", "s3:PutObject", "s3:GetObjectTagging"));
		cases.put("+PutObjectTagging", List.of("s3:GetObject", "s3:PutObject", "s3:PutObjectTagging"));
		cases.put("+둘 다", List.of("s3:GetObject", "s3:PutObject", "s3:GetObjectTagging", "s3:PutObjectTagging"));
		var buckets = new LinkedHashMap<String, String>();
		for (var entry : cases.entrySet()) {
			var bucketName = createBucket(client, 123);
			client.putObject(p -> p.bucket(bucketName).key("tagged").tagging("a=b"), RequestBody.fromString("x"));
			putPolicy(client, bucketName, statementOf("Allow", entry.getValue(), arnOf(bucketName + "/*")));
			buckets.put(entry.getKey(), bucketName);
		}
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		for (var entry : buckets.entrySet()) {
			var label = entry.getKey();
			var bucketName = entry.getValue();
			var altClient = getAltClient();
			checkAccess(unexpected, label + " 태그 복사", label.equals("+둘 다"),
					() -> altClient.copyObject(c -> c.sourceBucket(bucketName).sourceKey("tagged")
							.destinationBucket(bucketName).destinationKey("copy")));
			// 태그를 바꿔 넣으면(태그 없이) 태그 권한이 필요 없다
			checkAccess(unexpected, label + " 태그 REPLACE", true,
					() -> altClient.copyObject(c -> c.sourceBucket(bucketName).sourceKey("tagged")
							.destinationBucket(bucketName).destinationKey("replace")
							.taggingDirective(software.amazon.awssdk.services.s3.model.TaggingDirective.REPLACE)));
		}
		assertEquals(List.of(), unexpected);
		var tagged = buckets.get("+둘 다");
		assertEquals(List.of(software.amazon.awssdk.services.s3.model.Tag.builder().key("a").value("b").build()),
				client.getObjectTagging(g -> g.bucket(tagged).key("copy")).tagSet());
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyResourceAccount() {
		var client = getClient();
		// 리소스(버킷)를 가진 계정으로 판정한다
		var conditions = new LinkedHashMap<String, JsonObject>();
		conditions.put("aws:ResourceAccount 소유자", conditionOf("StringEquals", "aws:ResourceAccount", getOwner()));
		conditions.put("s3:ResourceAccount 소유자", conditionOf("StringEquals", "s3:ResourceAccount", getOwner()));
		conditions.put("aws:ResourceAccount 다른 계정",
				conditionOf("StringEquals", "aws:ResourceAccount", getWrongOwner()));
		var buckets = new LinkedHashMap<String, String>();
		for (var entry : conditions.entrySet()) {
			var bucketName = createBucket(client, 124);
			client.putObject(p -> p.bucket(bucketName).key("k"), RequestBody.fromString("x"));
			putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
					MainData.POLICY_CONDITION, entry.getValue()));
			buckets.put(entry.getKey(), bucketName);
		}
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		for (var entry : buckets.entrySet()) {
			var altClient = getAltClient();
			checkAccess(unexpected, entry.getKey(), entry.getKey().endsWith("소유자"),
					() -> altClient.getObject(g -> g.bucket(entry.getValue()).key("k")));
		}
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyConditionalWriteKey() {
		var client = getClient();
		var bucketName = createBucket(client, 125);
		// s3:if-none-match 가 없는 업로드를 거부해 조건부 쓰기만 받는다
		putPolicy(client, bucketName, statementOf("Allow", "s3:PutObject", arnOf(bucketName + "/*")),
				with(statementOf("Deny", "s3:PutObject", arnOf(bucketName + "/*")), MainData.POLICY_CONDITION,
						conditionOf("Null", "s3:if-none-match", "true")));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		var altClient = getAltClient();
		checkAccess(unexpected, "If-None-Match:*", true, () -> altClient
				.putObject(p -> p.bucket(bucketName).key("conditional").ifNoneMatch("*"), RequestBody.fromString("x")));
		checkAccess(unexpected, "헤더 없음", false,
				() -> altClient.putObject(p -> p.bucket(bucketName).key("plain"), RequestBody.fromString("x")));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyOperatorsMore() {
		var client = getClient();
		var altId = getWrongOwner();
		var conditions = new LinkedHashMap<String, JsonObject>();
		conditions.put("ArnNotEquals 다른 계정",
				conditionOf("ArnNotEquals", "aws:PrincipalArn", "arn:aws:iam::111122223333:root"));
		conditions.put("ArnNotLike 서브 사용자 계정",
				conditionOf("ArnNotLike", "aws:PrincipalArn", "arn:aws:iam::" + altId + ":*"));
		conditions.put("DateEquals 과거", conditionOf("DateEquals", "aws:CurrentTime", "2020-01-01T00:00:00Z"));
		conditions.put("DateNotEquals 과거", conditionOf("DateNotEquals", "aws:CurrentTime", "2020-01-01T00:00:00Z"));
		// 키가 없으면 ForAllValues 는 참이다. 태그 없는 업로드는 허용된다
		conditions.put("ForAllValues 태그 없음",
				jsonObjectOf("ForAllValues:StringEquals", jsonObjectOf("s3:RequestObjectTagKeys", List.of("a"))));
		// IfExists 는 키가 없으면 참이다
		conditions.put("StringNotEqualsIfExists 헤더 없음",
				conditionOf("StringNotEqualsIfExists", "s3:x-amz-storage-class", "GLACIER"));
		var allowed = List.of("ArnNotEquals 다른 계정", "DateNotEquals 과거", "ForAllValues 태그 없음",
				"StringNotEqualsIfExists 헤더 없음");
		var putCases = List.of("ForAllValues 태그 없음", "StringNotEqualsIfExists 헤더 없음");

		var buckets = new LinkedHashMap<String, String>();
		for (var entry : conditions.entrySet()) {
			var bucketName = createBucket(client, 126);
			client.putObject(p -> p.bucket(bucketName).key("k"), RequestBody.fromString("x"));
			var action = putCases.contains(entry.getKey()) ? "s3:PutObject" : "s3:GetObject";
			putPolicy(client, bucketName, with(statementOf("Allow", action, arnOf(bucketName + "/*")),
					MainData.POLICY_CONDITION, entry.getValue()));
			buckets.put(entry.getKey(), bucketName);
		}
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		for (var entry : buckets.entrySet()) {
			var label = entry.getKey();
			var bucketName = entry.getValue();
			var altClient = getAltClient();
			Executable call = putCases.contains(label)
					? () -> altClient.putObject(p -> p.bucket(bucketName).key("new"), RequestBody.fromString("x"))
					: () -> altClient.getObject(g -> g.bucket(bucketName).key("k"));
			checkAccess(unexpected, label, allowed.contains(label), call);
		}
		assertEquals(List.of(), unexpected);
	}
	// endregion

	// region 전역 조건 키·정책 변수 문법 (AWS 실측 기준)

	@Test
	@Tag("Condition")
	public void testBucketPolicyGlobalConditionKeys() {
		var client = getClient();
		var region = config.regionName;
		var otherRegion = "us-west-1".equals(region) ? "eu-west-1" : "us-west-1";
		// 모든 주체에 GetObject 를 허용하고 전역 조건 키로 좁힌다
		var conditions = new LinkedHashMap<String, JsonObject>();
		conditions.put("PrincipalType Account", conditionOf("StringEquals", "aws:PrincipalType", "Account"));
		conditions.put("PrincipalType Anonymous", conditionOf("StringEquals", "aws:PrincipalType", "Anonymous"));
		conditions.put("PrincipalType User", conditionOf("StringEquals", "aws:PrincipalType", "User"));
		// 액세스 키 요청에는 MFA 키가 없다
		conditions.put("MultiFactorAuthPresent Bool true", conditionOf("Bool", "aws:MultiFactorAuthPresent", "true"));
		conditions.put("MultiFactorAuthPresent BoolIfExists false",
				conditionOf("BoolIfExists", "aws:MultiFactorAuthPresent", "false"));
		conditions.put("MultiFactorAuthPresent Null true", conditionOf("Null", "aws:MultiFactorAuthPresent", "true"));
		conditions.put("PrincipalOrgID", conditionOf("StringEquals", "aws:PrincipalOrgID", "o-a1b2c3d4e5"));
		conditions.put("PrincipalIsAWSService false", conditionOf("Bool", "aws:PrincipalIsAWSService", "false"));
		conditions.put("SourceArn Null true", conditionOf("Null", "aws:SourceArn", "true"));
		conditions.put("RequestedRegion 요청 리전", conditionOf("StringEquals", "aws:RequestedRegion", region));
		conditions.put("RequestedRegion 다른 리전", conditionOf("StringEquals", "aws:RequestedRegion", otherRegion));

		// 라벨별 기대값: {서브 사용자, 익명}
		var expected = new LinkedHashMap<String, List<Boolean>>();
		expected.put("PrincipalType Account", List.of(true, false));
		expected.put("PrincipalType Anonymous", List.of(false, true));
		expected.put("PrincipalType User", List.of(false, false));
		expected.put("MultiFactorAuthPresent Bool true", List.of(false, false));
		expected.put("MultiFactorAuthPresent BoolIfExists false", List.of(true, true));
		expected.put("MultiFactorAuthPresent Null true", List.of(true, true));
		expected.put("PrincipalOrgID", List.of(false, false));
		expected.put("PrincipalIsAWSService false", List.of(true, false));
		expected.put("SourceArn Null true", List.of(true, true));
		expected.put("RequestedRegion 요청 리전", List.of(true, true));
		expected.put("RequestedRegion 다른 리전", List.of(false, false));

		var buckets = new LinkedHashMap<String, String>();
		for (var entry : conditions.entrySet())
			buckets.put(entry.getKey(), createAnyPrincipalBucketWith(client, 127, entry.getValue()));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		for (var entry : buckets.entrySet()) {
			var label = entry.getKey();
			var bucketName = entry.getValue();
			var altClient = getAltClient();
			var publicClient = getPublicClient();
			checkAccess(unexpected, label + " 서브 사용자", expected.get(label).get(0),
					() -> altClient.getObject(g -> g.bucket(bucketName).key("k")));
			checkAccess(unexpected, label + " 익명", expected.get(label).get(1),
					() -> publicClient.getObject(g -> g.bucket(bucketName).key("k")));
		}
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Variable")
	public void testBucketPolicyVariableSpecialChars() {
		var client = getClient();
		var altId = getWrongOwner();
		// ${*}·${?}·${$} 는 글자 그대로, ${키, '기본값'} 은 키가 없을 때 기본값으로 바뀐다
		var cases = new LinkedHashMap<String, List<String>>();
		cases.put("${*}", List.of("*/a", "x/a"));
		cases.put("${?}", List.of("?/a", "x/a"));
		cases.put("${$}", List.of("$/a", "x/a"));
		cases.put("${aws:username, 'guest'}", List.of("guest/a", "other/a"));
		var buckets = new LinkedHashMap<String, String>();
		for (var entry : cases.entrySet()) {
			var bucketName = createBucket(client, 128);
			for (var key : entry.getValue())
				client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("x"));
			var statement = statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/" + entry.getKey() + "/*"));
			statement.add(MainData.POLICY_PRINCIPAL, altAccountPrincipal());
			putPolicy(client, bucketName, statement);
			buckets.put(entry.getKey(), bucketName);
		}

		// 조건 값의 정책 변수: 자기 ID 접두어만 목록을 볼 수 있다
		var listBucket = createBucket(client, 128);
		var listStatement = with(statementOf("Allow", "s3:ListBucket", arnOf(listBucket)), MainData.POLICY_CONDITION,
				conditionOf("StringLike", "s3:prefix", "${aws:userid}/*"));
		listStatement.add(MainData.POLICY_PRINCIPAL, altAccountPrincipal());
		putPolicy(client, listBucket, listStatement);
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		for (var entry : buckets.entrySet()) {
			var variable = entry.getKey();
			var bucketName = entry.getValue();
			var keys = cases.get(variable);
			var altClient = getAltClient();
			checkAccess(unexpected, variable + " " + keys.get(0), true,
					() -> altClient.getObject(g -> g.bucket(bucketName).key(keys.get(0))));
			checkAccess(unexpected, variable + " " + keys.get(1), false,
					() -> altClient.getObject(g -> g.bucket(bucketName).key(keys.get(1))));
		}
		var altClient = getAltClient();
		checkAccess(unexpected, "s3:prefix 자기 ID", true,
				() -> altClient.listObjectsV2(l -> l.bucket(listBucket).prefix(altId + "/")));
		checkAccess(unexpected, "s3:prefix 다른 ID", false,
				() -> altClient.listObjectsV2(l -> l.bucket(listBucket).prefix("other/")));
		assertEquals(List.of(), unexpected);
	}
	// endregion
}
