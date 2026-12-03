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
package org.example.test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import com.amazonaws.AmazonServiceException;
import com.amazonaws.services.s3.model.AccessControlList;
import com.amazonaws.services.s3.model.CannedAccessControlList;
import com.amazonaws.services.s3.model.CopyObjectRequest;
import com.amazonaws.services.s3.model.DeleteObjectTaggingRequest;
import com.amazonaws.services.s3.model.GetBucketPolicyStatusRequest;
import com.amazonaws.services.s3.model.GetObjectTaggingRequest;
import com.amazonaws.services.s3.model.MetadataDirective;
import com.amazonaws.services.s3.model.ObjectMetadata;
import com.amazonaws.services.s3.model.ObjectTagging;
import com.amazonaws.services.s3.model.SetBucketPolicyRequest;
import com.amazonaws.services.s3.model.SetObjectTaggingRequest;

import org.apache.hc.core5.http.HttpStatus;
import org.example.Data.MainData;
import org.example.Utility.Utils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.amazonaws.services.s3.AmazonS3;
import static org.junit.jupiter.api.Assertions.assertNull;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.function.Executable;
import com.google.gson.JsonElement;
import com.google.gson.JsonPrimitive;
import com.amazonaws.services.s3.model.AbortMultipartUploadRequest;
import com.amazonaws.services.s3.model.BucketCrossOriginConfiguration;
import com.amazonaws.services.s3.model.BucketTaggingConfiguration;
import com.amazonaws.services.s3.model.BucketVersioningConfiguration;
import com.amazonaws.services.s3.model.CORSRule;
import com.amazonaws.services.s3.model.DeleteObjectsRequest;
import com.amazonaws.services.s3.model.DeleteObjectsRequest.KeyVersion;
import com.amazonaws.services.s3.model.GetObjectMetadataRequest;
import com.amazonaws.services.s3.model.GetObjectRequest;
import com.amazonaws.services.s3.model.HeadBucketRequest;
import com.amazonaws.services.s3.model.InitiateMultipartUploadRequest;
import com.amazonaws.services.s3.model.ListMultipartUploadsRequest;
import com.amazonaws.services.s3.model.ListObjectsRequest;
import com.amazonaws.services.s3.model.ListObjectsV2Request;
import com.amazonaws.services.s3.model.ListPartsRequest;
import com.amazonaws.services.s3.model.ListVersionsRequest;
import com.amazonaws.services.s3.model.MultiObjectDeleteException;
import com.amazonaws.services.s3.model.PutObjectRequest;
import com.amazonaws.services.s3.model.SetBucketVersioningConfigurationRequest;
import com.amazonaws.services.s3.model.TagSet;
import com.amazonaws.services.s3.model.UploadPartRequest;
import com.amazonaws.services.s3.model.ownership.ObjectOwnership;
import com.amazonaws.services.s3.model.StorageClass;
import com.amazonaws.util.BinaryUtils;
import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URL;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import org.example.Data.FormFile;
import org.example.Data.MyResult;
import org.example.Data.UserData;
import org.example.Utility.NetUtils;
import org.example.auth.AWS4SignerBase;
import org.example.auth.AWS4SignerForAuthorizationHeader;
import org.example.auth.AWS4SignerForQueryParameterAuth;
import com.amazonaws.services.s3.model.BucketLifecycleConfiguration;
import com.amazonaws.services.s3.model.CompleteMultipartUploadRequest;
import com.amazonaws.services.s3.model.CopyPartRequest;
import com.amazonaws.services.s3.model.GetObjectLockConfigurationRequest;
import com.amazonaws.services.s3.model.ObjectLockConfiguration;
import com.amazonaws.services.s3.model.ObjectLockEnabled;
import com.amazonaws.services.s3.model.PartETag;
import com.amazonaws.services.s3.model.Permission;
import com.amazonaws.services.s3.model.SSEAlgorithm;
import com.amazonaws.services.s3.model.ServerSideEncryptionByDefault;
import com.amazonaws.services.s3.model.ServerSideEncryptionConfiguration;
import com.amazonaws.services.s3.model.ServerSideEncryptionRule;
import com.amazonaws.services.s3.model.SetBucketEncryptionRequest;
import com.amazonaws.services.s3.model.SetObjectLockConfigurationRequest;
import com.amazonaws.services.s3.model.lifecycle.LifecycleFilter;
import com.amazonaws.services.s3.model.lifecycle.LifecyclePrefixPredicate;
import com.amazonaws.services.s3.model.CreateBucketRequest;
import com.amazonaws.services.s3.model.DeleteVersionRequest;
import com.amazonaws.services.s3.model.GetObjectLegalHoldRequest;
import com.amazonaws.services.s3.model.GetObjectRetentionRequest;
import com.amazonaws.services.s3.model.ObjectLockLegalHold;
import com.amazonaws.services.s3.model.ObjectLockLegalHoldStatus;
import com.amazonaws.services.s3.model.ObjectLockMode;
import com.amazonaws.services.s3.model.ObjectLockRetention;
import com.amazonaws.services.s3.model.ObjectLockRetentionMode;
import com.amazonaws.services.s3.model.SetObjectLegalHoldRequest;
import com.amazonaws.services.s3.model.SetObjectRetentionRequest;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

public class Policy extends TestBase {
	@Test
	@Tag("Check")
	public void testBucketPolicy() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 1);
		var key = "testBucketPolicy";
		client.putObject(bucketName, key, key);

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

		client.setBucketPolicy(bucketName, policyDocument.toString());

		var altClient = getAltClient();
		var response = altClient.listObjects(bucketName);
		assertEquals(1, response.getObjectSummaries().size());

		var getResponse = client.getBucketPolicy(bucketName);
		assertEquals(policyDocument, JsonParser.parseString(getResponse.getPolicyText()));
	}

	@Test
	@Tag("Check")
	public void testBucketV2Policy() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 2);
		var key = "testBucketV2Policy";
		client.putObject(bucketName, key, key);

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

		client.setBucketPolicy(bucketName, policyDocument.toString());

		var altClient = getAltClient();
		var response = altClient.listObjectsV2(bucketName);
		assertEquals(1, response.getObjectSummaries().size());

		var getResponse = client.getBucketPolicy(bucketName);
		assertEquals(policyDocument, JsonParser.parseString(getResponse.getPolicyText()));
	}

	@Test
	@Tag("Priority")
	public void testBucketPolicyAcl() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 3);
		var key = "testBucketPolicyAcl";
		// 오브젝트 ACL 로 인증 사용자에게 읽기를 준다
		client.putObject(putRequestOf(bucketName, key, key, null)
				.withCannedAcl(CannedAccessControlList.AuthenticatedRead));
		assertEquals(key, getBody(getAltClient().getObject(bucketName, key).getObjectContent()));

		var principal = new JsonObject();
		principal.addProperty("AWS", "*");
		var statement = new JsonObject();
		statement.addProperty(MainData.POLICY_EFFECT, MainData.POLICY_EFFECT_DENY);
		statement.add(MainData.POLICY_PRINCIPAL, principal);
		statement.addProperty(MainData.POLICY_ACTION, "s3:GetObject");
		statement.addProperty(MainData.POLICY_RESOURCE, "arn:aws:s3:::" + bucketName + "/*");
		client.setBucketPolicy(bucketName, policyDocumentOf(statement));

		// ACL 이 허용해도 정책의 Deny 가 이긴다
		var altClient = getAltClient();
		assertDenied(() -> altClient.getObject(bucketName, key));
		// 정책을 지우면 ACL 대로 다시 읽을 수 있다
		client.deleteBucketPolicy(bucketName);
		assertEquals(key, getBody(getAltClient().getObject(bucketName, key).getObjectContent()));
	}

	@Test
	@Tag("Priority")
	public void testBucketV2PolicyAcl() {

		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 4);
		var key = "testBucketV2PolicyAcl";
		client.putObject(bucketName, key, key);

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

		client.setBucketAcl(bucketName, CannedAccessControlList.AuthenticatedRead);
		client.setBucketPolicy(bucketName, policyDocument.toString());

		var altClient = getAltClient();
		var e = assertThrows(AmazonServiceException.class, () -> altClient.listObjectsV2(bucketName));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.getStatusCode());
		assertEquals(MainData.ACCESS_DENIED, e.getErrorCode());

		client.deleteBucketPolicy(bucketName);
		client.setBucketAcl(bucketName, CannedAccessControlList.PublicRead);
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

		client.setBucketPolicy(bucketName, policyDocument.toString());

		var inputTagSet = new ObjectTagging(makeSimpleTagSet(10));
		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, key, inputTagSet));

		var altClient = getAltClient();

		var getResponse = altClient.getObjectTagging(new GetObjectTaggingRequest(bucketName, key));
		tagCompare(inputTagSet.getTagSet(), getResponse.getTagSet());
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

		client.setBucketPolicy(bucketName, policyDocument.toString());

		var inputTagSet = new ObjectTagging(makeSimpleTagSet(10));
		var altClient = getAltClient();
		altClient.setObjectTagging(new SetObjectTaggingRequest(bucketName, key, inputTagSet));

		var getResponse = client.getObjectTagging(new GetObjectTaggingRequest(bucketName, key));
		tagCompare(inputTagSet.getTagSet(), getResponse.getTagSet());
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

		client.setBucketPolicy(bucketName, policyDocument.toString());

		var inputTagSet = new ObjectTagging(makeSimpleTagSet(10));
		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, key, inputTagSet));

		var altClient = getAltClient();
		altClient.deleteObjectTagging(new DeleteObjectTaggingRequest(bucketName, key));

		var getResponse = client.getObjectTagging(new GetObjectTaggingRequest(bucketName, key));
		assertEquals(0, getResponse.getTagSet().size());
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

		client.setBucketPolicy(bucketName, policyDocument.toString());

		var tags = new ArrayList<com.amazonaws.services.s3.model.Tag>();
		tags.add(new com.amazonaws.services.s3.model.Tag("security", "public"));
		tags.add(new com.amazonaws.services.s3.model.Tag("foo", "bar"));
		var inputTagSet = new ObjectTagging(tags);

		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, publicTag, inputTagSet));

		tags.clear();
		tags.add(new com.amazonaws.services.s3.model.Tag("security", "private"));
		inputTagSet.setTagSet(tags);
		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, privateTag, inputTagSet));

		tags.clear();
		tags.add(new com.amazonaws.services.s3.model.Tag("security1", "public"));
		inputTagSet.setTagSet(tags);
		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, invalidTag, inputTagSet));

		var altClient = getAltClient();
		var getResponse = altClient.getObject(bucketName, publicTag);
		assertNotNull(getResponse);

		var e = assertThrows(AmazonServiceException.class, () -> altClient.getObject(bucketName, privateTag));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.getStatusCode());

		e = assertThrows(AmazonServiceException.class, () -> altClient.getObject(bucketName, invalidTag));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.getStatusCode());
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

		client.setBucketPolicy(bucketName, policyDocument.toString());

		var tags = new ArrayList<com.amazonaws.services.s3.model.Tag>();
		tags.add(new com.amazonaws.services.s3.model.Tag("security", "public"));
		tags.add(new com.amazonaws.services.s3.model.Tag("foo", "bar"));
		var inputTagSet = new ObjectTagging(tags);

		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, publicTag, inputTagSet));

		tags.clear();
		tags.add(new com.amazonaws.services.s3.model.Tag("security", "private"));
		inputTagSet.setTagSet(tags);
		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, privateTag, inputTagSet));

		tags.clear();
		tags.add(new com.amazonaws.services.s3.model.Tag("security1", "public"));
		inputTagSet.setTagSet(tags);
		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, invalidTag, inputTagSet));

		var altClient = getAltClient();
		var getResponse = altClient.getObjectTagging(new GetObjectTaggingRequest(bucketName, publicTag));
		assertNotNull(getResponse);

		var e = assertThrows(AmazonServiceException.class, () -> altClient.getObject(bucketName, publicTag));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.getStatusCode());

		e = assertThrows(AmazonServiceException.class,
				() -> altClient.getObjectTagging(new GetObjectTaggingRequest(bucketName, privateTag)));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.getStatusCode());

		e = assertThrows(AmazonServiceException.class,
				() -> altClient.getObjectTagging(new GetObjectTaggingRequest(bucketName, invalidTag)));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.getStatusCode());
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

		client.setBucketPolicy(bucketName, policyDocument.toString());

		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, publicTag,
				new ObjectTagging(List.of(new com.amazonaws.services.s3.model.Tag("security", "public"),
						new com.amazonaws.services.s3.model.Tag("foo", "bar")))));

		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, privateTag,
				new ObjectTagging(List.of(new com.amazonaws.services.s3.model.Tag("security", "private")))));

		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, invalidTag,
				new ObjectTagging(List.of(new com.amazonaws.services.s3.model.Tag("security1", "public")))));

		var testTagSet = new ObjectTagging(List.of(new com.amazonaws.services.s3.model.Tag("security", "public"),
				new com.amazonaws.services.s3.model.Tag("foo", "bar")));

		var altClient = getAltClient();
		altClient.setObjectTagging(new SetObjectTaggingRequest(bucketName, publicTag, testTagSet));

		var e = assertThrows(AmazonServiceException.class,
				() -> altClient.setObjectTagging(new SetObjectTaggingRequest(bucketName, privateTag, testTagSet)));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.getStatusCode());

		altClient.setObjectTagging(new SetObjectTaggingRequest(bucketName, publicTag,
				new ObjectTagging(List.of(new com.amazonaws.services.s3.model.Tag("security", "private")))));

		e = assertThrows(AmazonServiceException.class,
				() -> altClient.setObjectTagging(new SetObjectTaggingRequest(bucketName, publicTag,
						new ObjectTagging(List.of(new com.amazonaws.services.s3.model.Tag("security", "public"),
								new com.amazonaws.services.s3.model.Tag("foo", "bar"))))));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.getStatusCode());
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
		client.setBucketPolicy(sourceBucketName, policyDocument.toString());

		var conditional = new JsonObject();
		conditional.addProperty("s3:x-amz-copy-source", String.format("/%s/public/*", sourceBucketName));
		var tagConditional = new JsonObject();
		tagConditional.add("StringLike", conditional);

		var resource = Utils.makeArnResource(String.format("%s/%s", targetBucketName, "*"));
		var policyDocument2 = makeJsonPolicy("s3:PutObject", resource, null, tagConditional);
		client.setBucketPolicy(targetBucketName, policyDocument2.toString());

		var newFoo = "newFoo";
		altClient.copyObject(sourceBucketName, publicFoo, targetBucketName, newFoo);

		var response = altClient.getObject(targetBucketName, newFoo);
		var body = getBody(response.getObjectContent());
		assertEquals(publicFoo, body);

		var newFoo2 = "newFoo2";
		altClient.copyObject(sourceBucketName, publicBar, targetBucketName, newFoo2);

		response = altClient.getObject(targetBucketName, newFoo2);
		body = getBody(response.getObjectContent());
		assertEquals(publicBar, body);

		assertDenied(() -> altClient.copyObject(sourceBucketName, privateFoo, targetBucketName, newFoo2));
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
		client.setBucketPolicy(sourceBucketName, policyDocument.toString());

		var targetBucketName = createBucketCannedAcl(client, 12);

		var conditional = new JsonObject();
		conditional.addProperty("s3:x-amz-metadata-directive", "COPY");
		var s3Conditional = new JsonObject();
		s3Conditional.add("StringEquals", conditional);

		var resource = Utils.makeArnResource(String.format("%s/%s", targetBucketName, "*"));
		policyDocument = makeJsonPolicy("s3:PutObject", resource, null, s3Conditional);
		client.setBucketPolicy(targetBucketName, policyDocument.toString());

		var altClient = getAltClient();
		var newFoo = "newFoo";
		altClient.copyObject(new CopyObjectRequest(sourceBucketName, publicFoo, targetBucketName, newFoo)
				.withMetadataDirective(MetadataDirective.COPY));

		var response = altClient.getObject(targetBucketName, newFoo);
		var body = getBody(response.getObjectContent());
		assertEquals(publicFoo, body);

		var newFoo2 = "newFoo2";
		// 지시자를 보내지 않으면 조건 키가 없어 맞지 않는다
		assertDenied(() -> altClient.copyObject(sourceBucketName, publicBar, targetBucketName, newFoo2));
		assertDenied(() -> altClient.copyObject(new CopyObjectRequest(sourceBucketName, publicBar, targetBucketName,
				newFoo2).withMetadataDirective(MetadataDirective.REPLACE)));
	}

	@Test
	@Tag("ACLOptions")
	public void testBucketPolicyPutObjAcl() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 13);

		var conditional = new JsonObject();
		conditional.addProperty("s3:x-amz-acl", "public*");
		var tagConditional = new JsonObject();
		tagConditional.add("StringLike", conditional);

		var resource = Utils.makeArnResource(String.format("%s/%s", bucketName, "*"));
		var s1 = makeJsonStatement("s3:PutObject", resource, null, null, null);
		var s2 = makeJsonStatement("s3:PutObject", resource, MainData.POLICY_EFFECT_DENY, null, tagConditional);
		var policyDocument = makeJsonPolicy(s1, s2);

		client.setBucketPolicy(bucketName, policyDocument.toString());

		var altClient = getAltClient();
		var key1 = "private-key";

		altClient.putObject(bucketName, key1, key1);

		var key2 = "public-key";
		var headers = new ObjectMetadata();
		headers.setHeader("x-amz-acl", "public-read");
		headers.setContentType("text/plain");
		headers.setContentLength(key2.length());

		var e = assertThrows(AmazonServiceException.class,
				() -> altClient.putObject(bucketName, key2, createBody(key2), headers));
		assertEquals(HttpStatus.SC_FORBIDDEN, e.getStatusCode());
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

		client.setBucketPolicy(bucketName1, policyDocument.toString());
		client.setBucketPolicy(bucketName2, policyDocument2.toString());

		var altClient = getAltClient();
		var key1 = "key1";

		var headers = new ObjectMetadata();
		headers.setHeader("x-amz-grant-full-control", ownerId);
		headers.setContentType("text/plain");
		headers.setContentLength(key1.length());

		altClient.putObject(bucketName1, key1, createBody(key1), headers);

		var key2 = "key2";
		altClient.putObject(bucketName2, key2, key2);

		var acl1Response = client.getObjectAcl(bucketName1, key1);

		// 권한을 주지 않고 올린 오브젝트는 올린 사용자의 것이라 버킷 소유자도 ACL 을 읽을 수 없다
		assertDenied(() -> client.getObjectAcl(bucketName2, key2));

		var acl2Response = altClient.getObjectAcl(bucketName2, key2);

		assertEquals(mainUserId, acl1Response.getGrantsAsList().get(0).getGrantee().getIdentifier());
		assertEquals(altUserId, acl2Response.getGrantsAsList().get(0).getGrantee().getIdentifier());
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

		client.setBucketPolicy(bucketName, policyDocument.toString());

		var tags = new ArrayList<com.amazonaws.services.s3.model.Tag>();
		tags.add(new com.amazonaws.services.s3.model.Tag("security", "public"));
		tags.add(new com.amazonaws.services.s3.model.Tag("foo", "bar"));
		var inputTagSet = new ObjectTagging(tags);

		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, publicTag, inputTagSet));

		tags.clear();
		tags.add(new com.amazonaws.services.s3.model.Tag("security", "private"));
		inputTagSet.setTagSet(tags);
		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, privateTag, inputTagSet));

		tags.clear();
		tags.add(new com.amazonaws.services.s3.model.Tag("security1", "public"));
		inputTagSet.setTagSet(tags);
		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, invalidTag, inputTagSet));

		var altClient = getAltClient();
		var aclResponse = altClient.getObjectAcl(bucketName, publicTag);
		assertNotNull(aclResponse);

		assertDenied(() -> altClient.getObject(bucketName, publicTag));
		// 태그 값이 다르거나 태그 키가 없으면 ACL 도 읽을 수 없다
		assertDenied(() -> altClient.getObjectAcl(bucketName, privateTag));
		assertDenied(() -> altClient.getObjectAcl(bucketName, invalidTag));
	}

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusWithAllUser() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 16);

		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET_POLICY,
				() -> client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName)));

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

		client.setBucketPolicy(bucketName, policyDocument.toString());
		var response = client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName));
		assertTrue(response.getPolicyStatus().getIsPublic());
	}

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusWithSpecificUserAccess() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 17);

		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET_POLICY,
				() -> client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName)));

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

		client.setBucketPolicy(bucketName, policyDocument.toString());
		var response = client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName));
		assertFalse(response.getPolicyStatus().getIsPublic());
	}

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusWithWideIPRange() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 18);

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
		ipAddress.addProperty("aws:SourceIp", "0.0.0.0/1");
		var condition = new JsonObject();
		condition.add("IpAddress", ipAddress);
		statement.add(MainData.POLICY_CONDITION, condition);

		statements.add(statement);
		policyDocument.add(MainData.POLICY_STATEMENT, statements);

		client.setBucketPolicy(bucketName, policyDocument.toString());
		var response = client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName));
		assertTrue(response.getPolicyStatus().getIsPublic());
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

		client.setBucketPolicy(bucketName, policyDocument.toString());
		var response = client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName));
		assertFalse(response.getPolicyStatus().getIsPublic());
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

		// 매우 제한적인 시간대에만 허용하는 정책 (1분)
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

		client.setBucketPolicy(bucketName, policyDocument.toString());
		var response = client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName));
		assertTrue(response.getPolicyStatus().getIsPublic());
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

		client.setBucketPolicy(bucketName, policyDocument.toString());
		var response = client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName));
		assertTrue(response.getPolicyStatus().getIsPublic());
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

	static void assertMalformedPolicy(AmazonS3 client, String bucketName, String policy) {
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.MALFORMED_POLICY,
				() -> client.setBucketPolicy(bucketName, policy));
	}

	@Test
	@Tag("Get")
	public void testBucketPolicyGetNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 22);

		// SDK V1 의 getBucketPolicy 는 NoSuchBucketPolicy 를 삼키고 빈 정책을 돌려준다
		assertNull(client.getBucketPolicy(bucketName).getPolicyText());
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET_POLICY,
				() -> client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName)));
	}

	@Test
	@Tag("Delete")
	public void testBucketPolicyDeleteNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 23);

		// 정책이 없어도 삭제는 성공한다
		client.deleteBucketPolicy(bucketName);
	}

	@Test
	@Tag("Check")
	public void testBucketPolicyPutGetDelete() {
		var client = getClient();
		var bucketName = createBucket(client, 24);
		var statement = denyStatement(bucketName);
		statement.addProperty("Sid", "deny-get");
		var policy = policyDocumentOf(statement);
		client.setBucketPolicy(bucketName, policy);

		assertEquals(JsonParser.parseString(policy),
				JsonParser.parseString(client.getBucketPolicy(bucketName).getPolicyText()));
		assertFalse(client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName))
				.getPolicyStatus().getIsPublic());

		client.deleteBucketPolicy(bucketName);
		// SDK V1 의 getBucketPolicy 는 NoSuchBucketPolicy 를 삼키고 빈 정책을 돌려준다
		assertNull(client.getBucketPolicy(bucketName).getPolicyText());
	}

	@Test
	@Tag("ERROR")
	public void testBucketPolicyBucketNotExist() {
		var client = getClient();
		var bucketName = getNewBucketNameOnly(25);
		var policy = policyDocumentOf(denyStatement(bucketName));

		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET, () -> client.getBucketPolicy(bucketName));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
				() -> client.setBucketPolicy(bucketName, policy));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET, () -> client.deleteBucketPolicy(bucketName));
	}

	@Test
	@Tag("Access")
	public void testBucketPolicyAccessDenied() {
		var client = getClient();
		var altClient = getAltClient();
		var bucketName = createBucket(client, 26);
		var policy = policyDocumentOf(denyStatement(bucketName));
		client.setBucketPolicy(bucketName, policy);

		assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED, () -> altClient.getBucketPolicy(bucketName));
		assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
				() -> altClient.setBucketPolicy(bucketName, policy));
		assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
				() -> altClient.deleteBucketPolicy(bucketName));
		// 정책은 그대로 남아 있다
		assertEquals(JsonParser.parseString(policy),
				JsonParser.parseString(client.getBucketPolicy(bucketName).getPolicyText()));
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

		// 정책이 저장되지 않았다(SDK V1 은 NoSuchBucketPolicy 를 빈 정책으로 돌려준다)
		assertNull(client.getBucketPolicy(bucketName).getPolicyText());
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

	static void putPolicy(AmazonS3 client, String bucketName, JsonObject... statements) {
		client.setBucketPolicy(bucketName, policyDocumentOf(statements));
	}

	static void assertDenied(Executable executable) {
		assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED, executable);
	}

	/** 본문이 문자열인 업로드 요청. 태그·암호화 헤더를 덧붙일 때 쓴다. */
	static PutObjectRequest putRequestOf(String bucketName, String key, String body, String sseAlgorithm) {
		var bytes = body.getBytes(StandardCharsets.UTF_8);
		var metadata = new ObjectMetadata();
		metadata.setContentLength(bytes.length);
		if (sseAlgorithm != null)
			metadata.setSSEAlgorithm(sseAlgorithm);
		return new PutObjectRequest(bucketName, key, new ByteArrayInputStream(bytes), metadata);
	}

	static ObjectTagging taggingOf(String... keyValues) {
		var tags = new ArrayList<com.amazonaws.services.s3.model.Tag>();
		for (int i = 0; i < keyValues.length; i += 2)
			tags.add(new com.amazonaws.services.s3.model.Tag(keyValues[i], keyValues[i + 1]));
		return new ObjectTagging(tags);
	}

	static UploadPartRequest partRequestOf(String bucketName, String key, String uploadId, int partNumber) {
		return new UploadPartRequest().withBucketName(bucketName).withKey(key).withUploadId(uploadId)
				.withPartNumber(partNumber).withInputStream(new ByteArrayInputStream(new byte[] { 'x' }))
				.withPartSize(1);
	}

	@Test
	@Tag("Effect")
	public void testBucketPolicyAllowUser() {
		var key = "testBucketPolicyAllowUser";
		var client = getClient();
		var bucketName = createBucket(client, 31);
		client.putObject(bucketName, key, "content");
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")));
		assertFalse(client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName))
				.getPolicyStatus().getIsPublic());

		var altClient = getAltClient();
		assertEquals("content", getBody(altClient.getObject(bucketName, key).getObjectContent()));
		assertEquals(7, altClient.getObjectMetadata(bucketName, key).getContentLength());
		// 허용한 액션 말고는 그대로 거부된다
		assertDenied(() -> altClient.putObject(bucketName, "new", "x"));
		assertDenied(() -> altClient.listObjectsV2(bucketName));
		assertDenied(() -> altClient.getObjectAcl(bucketName, key));
		assertDenied(() -> altClient.getObjectTagging(new GetObjectTaggingRequest(bucketName, key)));
		assertDenied(() -> altClient.deleteObject(bucketName, key));
		// 목록 권한이 없으면 없는 키도 403 이다
		assertDenied(() -> altClient.getObject(bucketName, "not-exist"));
		// 정책에 없는 주체
		assertDenied(() -> getPublicClient().getObject(bucketName, key));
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
		assertEquals("public/a", getBody(altClient.getObject(bucketName, "public/a").getObjectContent()));
		assertDenied(() -> altClient.getObject(bucketName, "private/a"));
		// Deny 의 주체가 아닌 소유자는 읽을 수 있다
		assertEquals("private/a", getBody(getClient().getObject(bucketName, "private/a").getObjectContent()));
	}

	@Test
	@Tag("Effect")
	public void testBucketPolicyDenyOwner() {
		var key = "testBucketPolicyDenyOwner";
		var client = getClient();
		var bucketName = createBucket(client, 33);
		client.putObject(bucketName, key, "content");
		putPolicy(client, bucketName, with(statementOf("Deny", "s3:GetObject", arnOf(bucketName + "/*")),
				MainData.POLICY_PRINCIPAL, "*"));

		// 명시적 Deny 는 버킷 소유자에게도 적용된다
		var owner = getClient();
		assertDenied(() -> owner.getObject(bucketName, key));
		assertS3Error(HttpStatus.SC_FORBIDDEN, null, () -> owner.getObjectMetadata(bucketName, key));
		assertDenied(() -> owner.copyObject(bucketName, key, bucketName, "copy"));
		// 거부하지 않은 액션은 그대로 된다
		owner.putObject(bucketName, "new", "x");
		assertTrue(owner.getObjectTagging(new GetObjectTaggingRequest(bucketName, key)).getTagSet().isEmpty());
	}

	@Test
	@Tag("NotAction")
	public void testBucketPolicyNotActionDeny() {
		var key = "testBucketPolicyNotActionDeny";
		var client = getClient();
		var bucketName = createBucket(client, 34);
		client.putObject(bucketName, key, "content");
		var resources = List.of(arnOf(bucketName), arnOf(bucketName + "/*"));
		putPolicy(client, bucketName,
				statementOf("Allow", "s3:*", resources),
				// GetObject, ListBucket 이 아닌 모든 액션을 거부
				with(statementOf("Deny", null, resources), "NotAction", List.of("s3:GetObject", "s3:ListBucket")));

		var altClient = getAltClient();
		assertEquals("content", getBody(altClient.getObject(bucketName, key).getObjectContent()));
		assertEquals(1, altClient.listObjectsV2(bucketName).getKeyCount());
		assertDenied(() -> altClient.putObject(bucketName, "new", "x"));
		assertDenied(() -> altClient.deleteObject(bucketName, key));
		assertDenied(() -> altClient.getObjectTagging(new GetObjectTaggingRequest(bucketName, key)));
	}

	@Test
	@Tag("NotAction")
	public void testBucketPolicyNotActionAllow() {
		var key = "testBucketPolicyNotActionAllow";
		var client = getClient();
		var bucketName = createBucket(client, 35);
		client.putObject(bucketName, key, "content");
		// PutObject, DeleteObject 가 아닌 모든 오브젝트 액션을 허용
		putPolicy(client, bucketName, with(statementOf("Allow", null, arnOf(bucketName + "/*")),
				"NotAction", List.of("s3:PutObject", "s3:DeleteObject")));

		var altClient = getAltClient();
		assertEquals("content", getBody(altClient.getObject(bucketName, key).getObjectContent()));
		assertTrue(altClient.getObjectTagging(new GetObjectTaggingRequest(bucketName, key)).getTagSet().isEmpty());
		assertDenied(() -> altClient.putObject(bucketName, "new", "x"));
		assertDenied(() -> altClient.deleteObject(bucketName, key));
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
		assertEquals("public/a", getBody(altClient.getObject(bucketName, "public/a").getObjectContent()));
		assertDenied(() -> altClient.getObject(bucketName, "private/a"));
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
		assertEquals("public/a", getBody(altClient.getObject(bucketName, "public/a").getObjectContent()));
		assertDenied(() -> altClient.getObject(bucketName, "private/a"));
	}

	@Test
	@Tag("NotPrincipal")
	public void testBucketPolicyNotPrincipal() {
		var key = "testBucketPolicyNotPrincipal";
		var client = getClient();
		var bucketName = createBucket(client, 38);
		client.putObject(bucketName, key, "content");
		var resource = arnOf(bucketName + "/*");
		// Allow 에는 NotPrincipal 을 쓸 수 없다
		var allowNotPrincipal = with(statementOf("Allow", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL, null);
		with(allowNotPrincipal, MainData.POLICY_NOT_PRINCIPAL, altPrincipal());
		assertMalformedPolicy(client, bucketName, policyDocumentOf(allowNotPrincipal));

		// 서브 사용자가 아닌 모든 주체의 GetObject 를 거부(소유자 포함)
		var deny = with(statementOf("Deny", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL, null);
		with(deny, MainData.POLICY_NOT_PRINCIPAL, altPrincipal());
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", resource), deny);

		assertEquals("content", getBody(getAltClient().getObject(bucketName, key).getObjectContent()));
		assertDenied(() -> getClient().getObject(bucketName, key));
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
			assertEquals(key, getBody(altClient.getObject(bucketName, key).getObjectContent()));
		for (var key : List.of("a1/file10.txt", "b1/file1.txt", "a1/file1.TXT"))
			assertDenied(() -> altClient.getObject(bucketName, key));
	}

	@Test
	@Tag("Wildcard")
	public void testBucketPolicyActionWildcard() {
		var key = "testBucketPolicyActionWildcard";
		var client = getClient();
		var bucketName = createBucket(client, 40);
		client.putObject(bucketName, key, "content");
		putPolicy(client, bucketName,
				statementOf("Allow", "s3:Get*", List.of(arnOf(bucketName), arnOf(bucketName + "/*"))));

		var altClient = getAltClient();
		assertEquals("content", getBody(altClient.getObject(bucketName, key).getObjectContent()));
		assertEquals(1, altClient.getObjectAcl(bucketName, key).getGrantsAsList().size());
		assertTrue(altClient.getObjectTagging(new GetObjectTaggingRequest(bucketName, key)).getTagSet().isEmpty());
		assertEquals(BucketVersioningConfiguration.OFF,
				altClient.getBucketVersioningConfiguration(bucketName).getStatus());
		altClient.getBucketLocation(bucketName);
		altClient.getBucketAcl(bucketName);
		// Get 으로 시작하지 않는 액션
		assertDenied(() -> altClient.listObjectsV2(bucketName));
		assertDenied(() -> altClient.putObject(bucketName, "new", "x"));
	}

	@Test
	@Tag("Wildcard")
	public void testBucketPolicyActionCaseInsensitive() {
		var key = "testBucketPolicyActionCaseInsensitive";
		var client = getClient();
		var bucketName = createBucket(client, 41);
		client.putObject(bucketName, key, "content");
		// 액션 이름은 대소문자를 구분하지 않는다
		putPolicy(client, bucketName, statementOf("Allow", "s3:getobject", arnOf(bucketName + "/*")));
		assertEquals("content", getBody(getAltClient().getObject(bucketName, key).getObjectContent()));
	}

	@Test
	@Tag("Resource")
	public void testBucketPolicyListBucketResource() {
		var key = "testBucketPolicyListBucketResource";
		var client = getClient();
		var bucketName = createBucket(client, 42);
		client.putObject(bucketName, key, "content");
		putPolicy(client, bucketName, statementOf("Allow", "s3:ListBucket", arnOf(bucketName)));

		var altClient = getAltClient();
		assertEquals(1, altClient.listObjectsV2(bucketName).getKeyCount());
		assertEquals(1, altClient.listObjects(bucketName).getObjectSummaries().size());
		altClient.headBucket(new HeadBucketRequest(bucketName));
		// ListBucket 만으로는 읽을 수 없고, 버전·멀티파트 목록은 다른 액션이다
		assertDenied(() -> altClient.getObject(bucketName, key));
		assertDenied(() -> altClient.listVersions(new ListVersionsRequest().withBucketName(bucketName)));
		assertDenied(() -> altClient.listMultipartUploads(new ListMultipartUploadsRequest(bucketName)));
		// 목록 권한이 있으면 없는 키는 404 다
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> altClient.getObject(bucketName, "not-exist"));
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
		assertEquals(1, altClient.listObjectsV2(bucketName, "public/").getKeyCount());
		assertEquals(1, altClient.listObjects(bucketName, "public/").getObjectSummaries().size());
		assertDenied(() -> altClient.listObjectsV2(bucketName));
		assertDenied(() -> altClient.listObjectsV2(bucketName, "public/a"));
		assertDenied(() -> altClient.listObjectsV2(bucketName, "private/"));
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
		var response = altClient.listObjectsV2(new ListObjectsV2Request().withBucketName(bucketName)
				.withPrefix("public/").withDelimiter("/").withMaxKeys(10));
		assertEquals(1, response.getKeyCount());
		assertDenied(() -> altClient.listObjectsV2(
				new ListObjectsV2Request().withBucketName(bucketName).withPrefix("public/").withMaxKeys(10)));
		assertDenied(() -> altClient.listObjectsV2(new ListObjectsV2Request().withBucketName(bucketName)
				.withPrefix("public/").withDelimiter("/").withMaxKeys(11)));
		assertDenied(() -> altClient.listObjectsV2(
				new ListObjectsV2Request().withBucketName(bucketName).withPrefix("public/").withDelimiter("/")));
		assertDenied(() -> altClient.listObjectsV2(new ListObjectsV2Request().withBucketName(bucketName)
				.withPrefix("private/").withDelimiter("/").withMaxKeys(10)));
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
		assertDenied(() -> altClient.listObjectsV2(bucketName, "private/"));
		// 조건은 요청의 prefix 값만 본다. 응답에 private/ 아래 키가 들어 있어도 막지 않는다
		assertEquals(2, altClient.listObjectsV2(bucketName).getKeyCount());
		assertEquals(1, altClient.listObjectsV2(bucketName, "priv").getKeyCount());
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
		assertEquals(1, altClient
				.listObjectsV2(new ListObjectsV2Request().withBucketName(bucketName).withMaxKeys(10)).getKeyCount());
		assertEquals(1, altClient.listObjects(new ListObjectsRequest().withBucketName(bucketName).withMaxKeys(5))
				.getObjectSummaries().size());
		assertDenied(() -> altClient
				.listObjectsV2(new ListObjectsV2Request().withBucketName(bucketName).withMaxKeys(11)));
		// max-keys 를 보내지 않으면 조건 키가 없어 맞지 않는다
		assertDenied(() -> altClient.listObjectsV2(bucketName));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicySecureTransport() {
		var key = "testBucketPolicySecureTransport";
		var client = getClient();
		var bucketName = createBucket(client, 47);
		client.putObject(bucketName, key, "content");
		var deny = with(statementOf("Deny", "s3:GetObject", arnOf(bucketName + "/*")), MainData.POLICY_PRINCIPAL, "*");
		with(deny, MainData.POLICY_CONDITION, conditionOf("Bool", "aws:SecureTransport", "false"));
		putPolicy(client, bucketName, deny);

		var httpClient = createClient(false, config.mainUser, true, true, config.getSignatureVersion());
		var httpsClient = getClientHttps();
		assertEquals("content", getBody(httpsClient.getObject(bucketName, key).getObjectContent()));
		assertDenied(() -> httpClient.getObject(bucketName, key));
		// 거부한 액션이 아니면 http 로도 된다
		httpClient.putObject(bucketName, "new", "x");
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
			client.putObject(bucketName, key, "content");
			putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
					MainData.POLICY_CONDITION, conditions.get(i)));
			var altClient = getAltClient();
			if (allowed.get(i))
				assertEquals("content", getBody(altClient.getObject(bucketName, key).getObjectContent()));
			else
				assertDenied(() -> altClient.getObject(bucketName, key));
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
		assertDenied(() -> owner.putObject(bucketName, key, "content"));
		owner.putObject(putRequestOf(bucketName, key, "content", ObjectMetadata.AES_256_SERVER_SIDE_ENCRYPTION));
		// 멀티파트 시작과 복사도 PutObject 액션이다
		assertDenied(() -> owner.initiateMultipartUpload(new InitiateMultipartUploadRequest(bucketName, "multi")));
		assertDenied(() -> owner.copyObject(bucketName, key, bucketName, "copy"));
		var metadata = new ObjectMetadata();
		metadata.setSSEAlgorithm(ObjectMetadata.AES_256_SERVER_SIDE_ENCRYPTION);
		owner.copyObject(new CopyObjectRequest(bucketName, key, bucketName, "copy").withNewObjectMetadata(metadata));
		assertEquals("content", getBody(owner.getObject(bucketName, "copy").getObjectContent()));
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
		assertDenied(() -> owner.putObject(bucketName, key, "content"));
		owner.putObject(putRequestOf(bucketName, key, "content", ObjectMetadata.AES_256_SERVER_SIDE_ENCRYPTION));
		assertEquals(ObjectMetadata.AES_256_SERVER_SIDE_ENCRYPTION,
				owner.getObjectMetadata(bucketName, key).getSSEAlgorithm());
	}

	@Test
	@Tag("Version")
	public void testBucketPolicyGetObjectVersionAction() {
		var key = "testBucketPolicyGetObjectVersionAction";
		var client = getClient();
		var bucketName = createBucket(client, 51);
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		var version1 = client.putObject(bucketName, key, "1").getVersionId();
		var version2 = client.putObject(bucketName, key, "2").getVersionId();
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")));

		var altClient = getAltClient();
		assertEquals("2", getBody(altClient.getObject(bucketName, key).getObjectContent()));
		// 버전을 지정한 조회는 s3:GetObjectVersion 이 필요하다(최신 버전이어도)
		for (var versionId : List.of(version1, version2))
			assertDenied(() -> altClient.getObject(new GetObjectRequest(bucketName, key, versionId)));
		assertS3Error(HttpStatus.SC_FORBIDDEN, null,
				() -> altClient.getObjectMetadata(new GetObjectMetadataRequest(bucketName, key, version1)));
	}

	@Test
	@Tag("Version")
	public void testBucketPolicyVersionIdCondition() {
		var key = "testBucketPolicyVersionIdCondition";
		var client = getClient();
		var bucketName = createBucket(client, 52);
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		var version1 = client.putObject(bucketName, key, "1").getVersionId();
		var version2 = client.putObject(bucketName, key, "2").getVersionId();
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObjectVersion", arnOf(bucketName + "/*")),
				MainData.POLICY_CONDITION, conditionOf("StringEquals", "s3:VersionId", version1)));

		var altClient = getAltClient();
		assertEquals("1",
				getBody(altClient.getObject(new GetObjectRequest(bucketName, key, version1)).getObjectContent()));
		assertDenied(() -> altClient.getObject(new GetObjectRequest(bucketName, key, version2)));
		// 버전을 지정하지 않은 조회는 s3:GetObject 가 필요하다
		assertDenied(() -> altClient.getObject(bucketName, key));
	}

	@Test
	@Tag("Version")
	public void testBucketPolicyDeleteObjectVersionAction() {
		var key = "testBucketPolicyDeleteObjectVersionAction";
		var client = getClient();
		var bucketName = createBucket(client, 53);
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		var versionId = client.putObject(bucketName, key, "1").getVersionId();
		putPolicy(client, bucketName, statementOf("Allow", "s3:DeleteObject", arnOf(bucketName + "/*")));

		var altClient = getAltClient();
		// 버전을 지정한 삭제는 s3:DeleteObjectVersion 이 필요하다
		assertDenied(() -> altClient.deleteVersion(bucketName, key, versionId));
		// SDK V1 은 일부라도 실패하면 MultiObjectDeleteException 을 던진다
		var e = assertThrows(MultiObjectDeleteException.class, () -> altClient.deleteObjects(
				new DeleteObjectsRequest(bucketName).withKeys(List.of(new KeyVersion(key, versionId)))));
		assertTrue(e.getDeletedObjects().isEmpty());
		assertEquals(MainData.ACCESS_DENIED, e.getErrors().get(0).getCode());
		// 버전을 지정하지 않은 삭제(삭제 마커)는 된다. SDK V1 의 deleteObject 는 응답이 없어 버전 목록으로 확인한다
		altClient.deleteObject(bucketName, key);
		var versions = client.listVersions(new ListVersionsRequest().withBucketName(bucketName))
				.getVersionSummaries();
		assertTrue(versions.stream().anyMatch(v -> v.isLatest() && v.isDeleteMarker()));
		assertEquals("1",
				getBody(client.getObject(new GetObjectRequest(bucketName, key, versionId)).getObjectContent()));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyRequestObjectTagKeys() {
		var client = getClient();
		var bucketName = createBucket(client, 54, ObjectOwnership.BucketOwnerEnforced);
		// 요청의 태그 키가 모두 project, team 안에 있어야 한다
		putPolicy(client, bucketName,
				with(statementOf("Allow", List.of("s3:PutObject", "s3:PutObjectTagging"), arnOf(bucketName + "/*")),
						MainData.POLICY_CONDITION, jsonObjectOf("ForAllValues:StringEquals",
								jsonObjectOf("s3:RequestObjectTagKeys", List.of("project", "team")))));

		var altClient = getAltClient();
		altClient.putObject(putRequestOf(bucketName, "allowed", "x", null).withTagging(taggingOf("project", "a")));
		// 태그가 없으면 ForAllValues 는 참이다
		altClient.putObject(bucketName, "no-tag", "x");
		assertDenied(() -> altClient.putObject(
				putRequestOf(bucketName, "denied", "x", null).withTagging(taggingOf("project", "a", "owner", "b"))));
		var tagSet = client.getObjectTagging(new GetObjectTaggingRequest(bucketName, "allowed")).getTagSet();
		assertEquals(1, tagSet.size());
		assertEquals("project", tagSet.get(0).getKey());
		assertEquals("a", tagSet.get(0).getValue());
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyPutObjectAction() {
		var key = "testBucketPolicyPutObjectAction";
		var client = getClient();
		var bucketName = createBucket(client, 55, ObjectOwnership.BucketOwnerEnforced);
		client.putObject(bucketName, key, "content");
		putPolicy(client, bucketName, statementOf("Allow", "s3:PutObject", arnOf(bucketName + "/*")));

		var altClient = getAltClient();
		altClient.putObject(bucketName, "new", "x");
		// 멀티파트 시작·파트 업로드는 PutObject 로, 시작한 사용자는 파트 목록·중단도 할 수 있다
		var uploadId = altClient.initiateMultipartUpload(new InitiateMultipartUploadRequest(bucketName, "multi"))
				.getUploadId();
		altClient.uploadPart(partRequestOf(bucketName, "multi", uploadId, 1));
		assertEquals(1, altClient.listParts(new ListPartsRequest(bucketName, "multi", uploadId)).getParts().size());
		altClient.abortMultipartUpload(new AbortMultipartUploadRequest(bucketName, "multi", uploadId));

		// 태그를 붙이려면 PutObjectTagging, 복사하려면 원본의 GetObject 가 필요하다
		assertDenied(() -> altClient
				.putObject(putRequestOf(bucketName, "tagged", "x", null).withTagging(taggingOf("a", "b"))));
		assertDenied(() -> altClient.copyObject(bucketName, key, bucketName, "copy"));
		assertDenied(() -> altClient.listMultipartUploads(new ListMultipartUploadsRequest(bucketName)));
		assertDenied(() -> altClient.getObject(bucketName, "new"));
		assertDenied(() -> altClient.deleteObject(bucketName, "new"));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyMultipartListActions() {
		var key = "testBucketPolicyMultipartListActions";
		var client = getClient();
		var bucketName = createBucket(client, 56);
		var uploadId = client.initiateMultipartUpload(new InitiateMultipartUploadRequest(bucketName, key))
				.getUploadId();
		client.uploadPart(partRequestOf(bucketName, key, uploadId, 1));
		putPolicy(client, bucketName,
				statementOf("Allow", List.of("s3:ListMultipartUploadParts", "s3:ListBucketMultipartUploads"),
						List.of(arnOf(bucketName), arnOf(bucketName + "/*"))));

		var altClient = getAltClient();
		assertEquals(1, altClient.listParts(new ListPartsRequest(bucketName, key, uploadId)).getParts().size());
		assertEquals(1, altClient.listMultipartUploads(new ListMultipartUploadsRequest(bucketName))
				.getMultipartUploads().size());
		assertDenied(
				() -> altClient.abortMultipartUpload(new AbortMultipartUploadRequest(bucketName, key, uploadId)));
		assertDenied(() -> altClient.uploadPart(partRequestOf(bucketName, key, uploadId, 2)));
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
		assertEquals(BucketVersioningConfiguration.OFF,
				altClient.getBucketVersioningConfiguration(bucketName).getStatus());
		altClient.getBucketAcl(bucketName);
		altClient.getBucketLocation(bucketName);
		assertTrue(altClient.listVersions(new ListVersionsRequest().withBucketName(bucketName)).getVersionSummaries()
				.isEmpty());
		// 권한은 있고 설정이 없으면 403 이 아니라 404 다(SDK V1 은 404 를 삼키고 null 을 돌려준다)
		assertNull(altClient.getBucketTaggingConfiguration(bucketName));
		assertNull(altClient.getBucketCrossOriginConfiguration(bucketName));
		// 설정 삭제는 Put 액션으로 판정한다
		altClient.setBucketTaggingConfiguration(bucketName,
				new BucketTaggingConfiguration(List.of(new TagSet(Map.of("a", "b")))));
		assertEquals(Map.of("a", "b"), client.getBucketTaggingConfiguration(bucketName).getTagSet().getAllTags());
		altClient.deleteBucketTaggingConfiguration(bucketName);
		altClient.setBucketCrossOriginConfiguration(bucketName, new BucketCrossOriginConfiguration(List.of(
				new CORSRule().withAllowedMethods(List.of(CORSRule.AllowedMethods.GET)).withAllowedOrigins(List.of("*")))));
		altClient.deleteBucketCrossOriginConfiguration(bucketName);

		// 허용하지 않은 액션
		assertDenied(() -> altClient.listObjectsV2(bucketName));
		assertDenied(() -> altClient.setBucketVersioningConfiguration(new SetBucketVersioningConfigurationRequest(
				bucketName, new BucketVersioningConfiguration(BucketVersioningConfiguration.ENABLED))));
		assertDenied(() -> altClient.getBucketLifecycleConfiguration(bucketName));
		assertDenied(() -> altClient.deleteBucket(bucketName));
	}

	@Test
	@Tag("Form")
	public void testBucketPolicyStatementForms() {
		var key = "testBucketPolicyStatementForms";
		var client = getClient();
		var bucketName = createBucket(client, 58);
		client.putObject(bucketName, key, "content");
		var resource = arnOf(bucketName + "/*");
		var statement = statementOf("Allow", "s3:GetObject", resource);

		// Statement 는 배열이 아니라 객체 하나여도 된다
		var single = with(jsonObjectOf(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE),
				MainData.POLICY_STATEMENT, statement);
		client.setBucketPolicy(bucketName, single.toString());
		assertEquals("content", getBody(getAltClient().getObject(bucketName, key).getObjectContent()));

		// Version 을 빼면 2008-10-17 로 저장된다
		var noVersion = jsonObjectOf(MainData.POLICY_STATEMENT, List.of(statement));
		client.setBucketPolicy(bucketName, noVersion.toString());
		assertEquals("2008-10-17", JsonParser.parseString(client.getBucketPolicy(bucketName).getPolicyText())
				.getAsJsonObject().get(MainData.POLICY_VERSION).getAsString());
		client.setBucketPolicy(bucketName, policyDocumentOf("2008-10-17", statement));

		// Id 와 Sid 는 그대로 돌려준다. Sid 가 겹쳐도 받는다
		var policy = jsonObjectOf(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE);
		with(policy, "Id", "policy-id");
		with(policy, MainData.POLICY_STATEMENT, List.of(
				with(statementOf("Allow", "s3:GetObject", resource), "Sid", "same"),
				with(statementOf("Allow", "s3:GetObjectTagging", resource), "Sid", "same")));
		client.setBucketPolicy(bucketName, policy.toString());
		var actual = JsonParser.parseString(client.getBucketPolicy(bucketName).getPolicyText()).getAsJsonObject();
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
		assertEquals("content", getBody(getAltClient().getObject(bucketName, key).getObjectContent()));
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
		// 정책이 저장되지 않았다(SDK V1 은 NoSuchBucketPolicy 를 빈 정책으로 돌려준다)
		assertNull(client.getBucketPolicy(bucketName).getPolicyText());
	}

	@Test
	@Tag("Delete")
	public void testBucketPolicyDeleteRevokes() {
		var key = "testBucketPolicyDeleteRevokes";
		var client = getClient();
		var bucketName = createBucket(client, 60);
		client.putObject(bucketName, key, "content");
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")));
		assertEquals("content", getBody(getAltClient().getObject(bucketName, key).getObjectContent()));

		client.deleteBucketPolicy(bucketName);
		assertDenied(() -> getAltClient().getObject(bucketName, key));
	}

	@Test
	@Tag("Effect")
	public void testBucketPolicyOtherUserWrite() {
		var key = "testBucketPolicyOtherUserWrite";
		var client = getClient();
		var bucketName = createBucket(client, 61, ObjectOwnership.BucketOwnerEnforced);
		putPolicy(client, bucketName, statementOf("Allow",
				List.of("s3:PutObject", "s3:GetObject", "s3:DeleteObject"), arnOf(bucketName + "/*")));

		var altClient = getAltClient();
		altClient.putObject(bucketName, key, "content");
		// 다른 사용자가 올린 오브젝트도 버킷 소유자의 것이다
		assertEquals("content", getBody(client.getObject(bucketName, key).getObjectContent()));
		assertEquals("content", getBody(altClient.getObject(bucketName, key).getObjectContent()));
		// 실패한 항목이 있으면 SDK V1 은 예외를 던지므로, 정상 반환이 곧 Errors 없음이다
		var response = altClient.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(key, "not-exist"));
		assertEquals(List.of("not-exist", key),
				response.getDeletedObjects().stream().map(d -> d.getKey()).sorted().toList());
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY, () -> client.getObject(bucketName, key));
	}

	@Test
	@Tag("Effect")
	public void testBucketPolicyAnonymousPrefix() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 62);
		createObjects(client, bucketName, List.of("public/a", "private/a"));
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/public/*")),
				MainData.POLICY_PRINCIPAL, "*"));
		assertTrue(client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName))
				.getPolicyStatus().getIsPublic());

		var publicClient = getPublicClient();
		assertEquals("public/a", getBody(publicClient.getObject(bucketName, "public/a").getObjectContent()));
		assertDenied(() -> publicClient.getObject(bucketName, "private/a"));
		assertDenied(() -> publicClient.putObject(bucketName, "public/b", "x"));
		assertDenied(() -> publicClient.listObjectsV2(bucketName));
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
	static JsonElement storedPrincipal(AmazonS3 client, String bucketName, int index) {
		var policy = JsonParser.parseString(client.getBucketPolicy(bucketName).getPolicyText()).getAsJsonObject();
		return policy.getAsJsonArray(MainData.POLICY_STATEMENT).get(index).getAsJsonObject()
				.get(MainData.POLICY_PRINCIPAL);
	}

	static boolean isPublicPolicy(AmazonS3 client, String bucketName) {
		return client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName))
				.getPolicyStatus().getIsPublic();
	}

	@Test
	@Tag("Principal")
	public void testBucketPolicyPrincipalAccountId() {
		var key = "testBucketPolicyPrincipalAccountId";
		var client = getClient();
		var bucketName = createBucket(client, 63);
		client.putObject(bucketName, key, "content");
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
				MainData.POLICY_PRINCIPAL, altAccountPrincipal()));

		assertEquals("content", getBody(getAltClient().getObject(bucketName, key).getObjectContent()));
		assertDenied(() -> getPublicClient().getObject(bucketName, key));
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
		assertEquals("public/a", getBody(altClient.getObject(bucketName, "public/a").getObjectContent()));
		assertEquals("private/a", getBody(altClient.getObject(bucketName, "private/a").getObjectContent()));
		var owner = getClient();
		assertEquals("public/a", getBody(owner.getObject(bucketName, "public/a").getObjectContent()));
		assertDenied(() -> owner.getObject(bucketName, "private/a"));
		// root ARN 은 그대로 저장된다
		assertEquals(jsonObjectOf("AWS", rootArnOf(getWrongOwner())), storedPrincipal(client, bucketName, 0));
	}

	@Test
	@Tag("Principal")
	public void testBucketPolicyPrincipalCanonicalStored() {
		var key = "testBucketPolicyPrincipalCanonicalStored";
		var client = getClient();
		var bucketName = createBucket(client, 65);
		client.putObject(bucketName, key, "content");
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")));

		assertEquals("content", getBody(getAltClient().getObject(bucketName, key).getObjectContent()));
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
			client.putObject(bucketName, key, "content");
			putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
					MainData.POLICY_PRINCIPAL, principal));

			assertEquals("content", getBody(getPublicClient().getObject(bucketName, key).getObjectContent()));
			assertEquals("content", getBody(getAltClient().getObject(bucketName, key).getObjectContent()));
			assertTrue(isPublicPolicy(client, bucketName));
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
			assertEquals("public/a", getBody(reader.getObject(bucketName, "public/a").getObjectContent()));
			assertDenied(() -> reader.getObject(bucketName, "private/a"));
		}
		assertDenied(() -> getPublicClient().getObject(bucketName, "public/a"));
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
				client.setBucketPolicy(bucketName, policy);
				unexpected.add(principal + " => 200");
				client.deleteBucketPolicy(bucketName);
			} catch (AmazonServiceException e) {
				if (e.getStatusCode() != HttpStatus.SC_BAD_REQUEST
						|| !MainData.MALFORMED_POLICY.equals(e.getErrorCode()))
					unexpected.add(principal + " => " + e.getStatusCode() + " " + e.getErrorCode());
			}
		}
		assertEquals(List.of(), unexpected);
		// 정책이 저장되지 않았다(SDK V1 은 NoSuchBucketPolicy 를 빈 정책으로 돌려준다)
		assertNull(client.getBucketPolicy(bucketName).getPolicyText());
	}

	@Test
	@Tag("Principal")
	public void testBucketPolicyNotPrincipalAccountId() {
		var key = "testBucketPolicyNotPrincipalAccountId";
		var client = getClient();
		var bucketName = createBucket(client, 69);
		client.putObject(bucketName, key, "content");
		var resource = arnOf(bucketName + "/*");
		// 서브 사용자 계정이 아닌 모든 주체의 GetObject 를 거부(소유자 포함)
		var deny = with(statementOf("Deny", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL, null);
		with(deny, MainData.POLICY_NOT_PRINCIPAL, jsonObjectOf("AWS", rootArnOf(getWrongOwner())));
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", resource),
				MainData.POLICY_PRINCIPAL, altAccountPrincipal()), deny);

		assertEquals("content", getBody(getAltClient().getObject(bucketName, key).getObjectContent()));
		assertDenied(() -> getClient().getObject(bucketName, key));
	}
	// endregion

	// region 정책 공개 판정 (AWS 실측 기준)

	@Test
	@Tag("Status")
	public void testBucketPolicyStatusDenyOnly() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 70);
		putPolicy(client, bucketName, denyStatement(bucketName));
		assertFalse(isPublicPolicy(client, bucketName));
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
			assertFalse(isPublicPolicy(client, bucketName));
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
			var isPublic = isPublicPolicy(client, bucketName);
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
		assertTrue(isPublicPolicy(client, bucketName));

		// 특정 주체 Allow 와 공개 Deny 만 있으면 공개가 아니다
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", resource),
				with(statementOf("Deny", "s3:GetObject", resource), MainData.POLICY_PRINCIPAL, "*"));
		assertFalse(isPublicPolicy(client, bucketName));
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
			} catch (AmazonServiceException e) {
				var denied = e.getStatusCode() == HttpStatus.SC_FORBIDDEN
						&& MainData.ACCESS_DENIED.equals(e.getErrorCode());
				if (allowed && denied && attempt < ACCESS_RETRY_COUNT) {
					sleep(ACCESS_RETRY_DELAY_MS);
					continue;
				}
				if (allowed || !denied)
					unexpected.add(label + " => " + e.getStatusCode() + " " + e.getErrorCode());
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
	String createListBucketWith(AmazonS3 client, int testId, JsonObject condition) {
		var bucketName = createBucket(client, testId);
		putPolicy(client, bucketName, with(statementOf("Allow", "s3:ListBucket", arnOf(bucketName)),
				MainData.POLICY_CONDITION, condition));
		return bucketName;
	}

	/** 서브 사용자가 prefix(null 이면 보내지 않는다)로 목록을 볼 수 있는지 확인한다 */
	void checkListPrefix(List<String> unexpected, String bucketName, String label, String prefix, boolean allowed) {
		var altClient = getAltClient();
		checkAccess(unexpected, label + " prefix=" + prefix, allowed, () -> altClient
				.listObjectsV2(new ListObjectsV2Request().withBucketName(bucketName).withPrefix(prefix)));
	}

	/** 서브 사용자가 max-keys 로 목록을 볼 수 있는지 확인한다 */
	void checkListMaxKeys(List<String> unexpected, String bucketName, String label, int maxKeys, boolean allowed) {
		var altClient = getAltClient();
		checkAccess(unexpected, label + " max-keys=" + maxKeys, allowed, () -> altClient
				.listObjectsV2(new ListObjectsV2Request().withBucketName(bucketName).withMaxKeys(maxKeys)));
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
			client.putObject(bucketName, key, "content");
			putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
					MainData.POLICY_CONDITION, conditions.get(i)));
			var altClient = getAltClient();
			checkAccess(unexpected, conditions.get(i).toString(), allowed.get(i),
					() -> altClient.getObject(bucketName, key).close());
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
				() -> altClient.listObjectsV2(new ListObjectsV2Request().withBucketName(numeric)));
		checkListMaxKeys(unexpected, numeric, "NumericLessThanEqualsIfExists", 10, true);
		checkListMaxKeys(unexpected, numeric, "NumericLessThanEqualsIfExists", 11, false);
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyForAnyValue() {
		var client = getClient();
		var bucketName = createBucket(client, 78, ObjectOwnership.BucketOwnerEnforced);
		// 요청의 태그 키 가운데 하나라도 project 면 된다
		putPolicy(client, bucketName,
				with(statementOf("Allow", List.of("s3:PutObject", "s3:PutObjectTagging"), arnOf(bucketName + "/*")),
						MainData.POLICY_CONDITION, jsonObjectOf("ForAnyValue:StringEquals",
								jsonObjectOf("s3:RequestObjectTagKeys", List.of("project")))));

		var altClient = getAltClient();
		var unexpected = new ArrayList<String>();
		checkAccess(unexpected, "project", true, () -> altClient.putObject(
				putRequestOf(bucketName, "one", "x", null).withTagging(taggingOf("project", "a"))));
		checkAccess(unexpected, "project&owner", true, () -> altClient.putObject(
				putRequestOf(bucketName, "two", "x", null).withTagging(taggingOf("project", "a", "owner", "b"))));
		checkAccess(unexpected, "owner", false, () -> altClient.putObject(
				putRequestOf(bucketName, "other", "x", null).withTagging(taggingOf("owner", "b"))));
		// 태그가 없으면 ForAnyValue 는 거짓이다
		checkAccess(unexpected, "no tag", false,
				() -> altClient.putObject(putRequestOf(bucketName, "no-tag", "x", null)));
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
		checkAccess(unexpected, "prefix&delimiter", true, () -> altClient
				.listObjectsV2(new ListObjectsV2Request().withBucketName(both).withPrefix("a/").withDelimiter("/")));
		checkAccess(unexpected, "prefix only", false,
				() -> altClient.listObjectsV2(new ListObjectsV2Request().withBucketName(both).withPrefix("a/")));
		checkAccess(unexpected, "delimiter only", false,
				() -> altClient.listObjectsV2(new ListObjectsV2Request().withBucketName(both).withDelimiter("/")));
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
				client.deleteBucketPolicy(bucketName);
			} catch (AmazonServiceException e) {
				if (e.getStatusCode() != HttpStatus.SC_BAD_REQUEST
						|| !MainData.MALFORMED_POLICY.equals(e.getErrorCode()))
					unexpected.add(statement + " => " + e.getStatusCode() + " " + e.getErrorCode());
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
	String createObjectBucketWith(AmazonS3 client, int testId, String key, Object action, JsonObject condition) {
		var bucketName = createBucket(client, testId, ObjectOwnership.BucketOwnerEnforced);
		client.putObject(bucketName, key, "content");
		putPolicy(client, bucketName, with(statementOf("Allow", action, arnOf(bucketName + "/*")),
				MainData.POLICY_CONDITION, condition));
		return bucketName;
	}

	/** header 를 덧붙인 GetObject 요청. header 가 null 이면 덧붙이지 않는다 */
	static GetObjectRequest getRequestOf(String bucketName, String key, String header, String value) {
		var request = new GetObjectRequest(bucketName, key);
		if (header != null)
			request.putCustomRequestHeader(header, value);
		return request;
	}

	/** GetObject 를 보내고 응답 본문을 닫는다 */
	static void getObjectOf(AmazonS3 client, GetObjectRequest request) throws IOException {
		client.getObject(request).close();
	}

	/** "k1=v1&k2=v2" 형식의 태그 */
	static ObjectTagging taggingOf(String tagging) {
		var keyValues = new ArrayList<String>();
		for (var pair : tagging.split("&"))
			keyValues.addAll(List.of(pair.split("=", 2)));
		return taggingOf(keyValues.toArray(new String[0]));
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
					() -> getObjectOf(altClient, getRequestOf(bucketName, key, "Referer", referer)));
		}
		checkAccess(unexpected, "Referer 없음", false,
				() -> getObjectOf(altClient, getRequestOf(bucketName, key, null, null)));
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
		checkAccess(unexpected, "UserAgent=policy-test-agent/1.0", true, () -> getObjectOf(altClient,
				getRequestOf(bucketName, key, "User-Agent", "policy-test-agent/1.0")));
		checkAccess(unexpected, "UserAgent=other-agent/1.0", false, () -> getObjectOf(altClient,
				getRequestOf(bucketName, key, "User-Agent", "other-agent/1.0")));
		checkAccess(unexpected, "UserAgent 기본값", false,
				() -> getObjectOf(altClient, getRequestOf(bucketName, key, null, null)));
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
				() -> getObjectOf(getAltClient(), getRequestOf(query, key, null, null)));

		var header = createObjectBucketWith(client, 84, key, "s3:GetObject",
				conditionOf("StringEquals", "s3:authType", "REST-HEADER"));
		checkResult(unexpected, "REST-HEADER presigned", false, HttpStatus.SC_OK,
				presignedGet(config.altUser, header, key, now));
		checkAccess(unexpected, "REST-HEADER header", true,
				() -> getObjectOf(getAltClient(), getRequestOf(header, key, null, null)));

		// 브라우저 POST 업로드는 POST 다
		var post = createObjectBucketWith(client, 84, key, "s3:PutObject",
				conditionOf("StringEquals", "s3:authType", "POST"));
		checkResult(unexpected, "POST post", true, HttpStatus.SC_NO_CONTENT, postAs(config.altUser, post, "post"));
		checkAccess(unexpected, "POST header", false, () -> getAltClient().putObject(post, "header", "x"));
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
				() -> getObjectOf(getAltClient(), getRequestOf(v4, key, null, null)));
		checkResult(unexpected, "AWS4-HMAC-SHA256 presigned", true, HttpStatus.SC_OK,
				presignedGet(config.altUser, v4, key, new Date()));

		// SigV2 만 허용하면 SigV4 요청은 거부된다
		var v2 = createObjectBucketWith(client, 85, key, "s3:GetObject",
				conditionOf("StringEquals", "s3:signatureversion", "AWS"));
		checkAccess(unexpected, "AWS header", false,
				() -> getObjectOf(getAltClient(), getRequestOf(v2, key, null, null)));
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
		checkAccess(unexpected, "header", false,
				() -> getObjectOf(getAltClient(), getRequestOf(bucketName, key, null, null)));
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
		assertEquals(content, getBody(client.getObject(bucketName, key).getObjectContent()));
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyTlsVersion() {
		var key = "testBucketPolicyTlsVersion";
		var client = getClient();
		var unexpected = new ArrayList<String>();
		var altHttps = createClient(true, config.altUser, true, true, config.getSignatureVersion());
		var altHttp = createClient(false, config.altUser, true, true, config.getSignatureVersion());

		// TLS 1.2 이상만 허용하면 http 요청은 맞지 않는다
		var allow = createObjectBucketWith(client, 88, key, "s3:GetObject",
				conditionOf("NumericGreaterThanEquals", "s3:TlsVersion", "1.2"));
		checkAccess(unexpected, "Allow >= 1.2 https", true,
				() -> getObjectOf(altHttps, getRequestOf(allow, key, null, null)));
		checkAccess(unexpected, "Allow >= 1.2 http", false,
				() -> getObjectOf(altHttp, getRequestOf(allow, key, null, null)));

		// TLS 1.2 미만을 거부하면 https(1.2 이상)는 되고, http 는 1.2 미만으로 보아 막힌다
		var deny = createBucket(client, 88);
		client.putObject(deny, key, "content");
		putPolicy(client, deny, with(with(statementOf("Deny", "s3:GetObject", arnOf(deny + "/*")),
				MainData.POLICY_PRINCIPAL, "*"), MainData.POLICY_CONDITION,
				conditionOf("NumericLessThan", "s3:TlsVersion", "1.2")));
		var https = getClientHttps();
		var http = createClient(false, config.mainUser, true, true, config.getSignatureVersion());
		checkAccess(unexpected, "Deny < 1.2 https", true, () -> getObjectOf(https, getRequestOf(deny, key, null, null)));
		checkAccess(unexpected, "Deny < 1.2 http", false, () -> getObjectOf(http, getRequestOf(deny, key, null, null)));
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
					() -> altClient.putObject(
							putRequestOf(bucketName, tagging, "x", null).withTagging(taggingOf(tagging))));
		}
		checkAccess(unexpected, "PutObject 태그 없음", false, () -> altClient.putObject(bucketName, "no-tag", "x"));
		checkAccess(unexpected, "PutObjectTagging project=a", true, () -> altClient.setObjectTagging(
				new SetObjectTaggingRequest(bucketName, "existing", taggingOf("project", "a"))));
		checkAccess(unexpected, "PutObjectTagging project=b", false, () -> altClient.setObjectTagging(
				new SetObjectTaggingRequest(bucketName, "existing", taggingOf("project", "b"))));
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
				putRequestOf(bucketName, "standard", "x", null).withStorageClass(StorageClass.Standard)));
		checkAccess(unexpected, "STANDARD_IA", false, () -> altClient.putObject(
				putRequestOf(bucketName, "ia", "x", null).withStorageClass(StorageClass.StandardInfrequentAccess)));
		checkAccess(unexpected, "헤더 없음", false, () -> altClient.putObject(bucketName, "none", "x"));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Condition")
	public void testBucketPolicyExistingTagOtherActions() {
		var client = getClient();
		var bucketName = createBucket(client, 91, ObjectOwnership.BucketOwnerEnforced);
		for (var key : List.of("public", "private"))
			client.putObject(putRequestOf(bucketName, key, "x", null).withTagging(taggingOf("security", key)));
		putPolicy(client, bucketName,
				with(statementOf("Allow", List.of("s3:GetObjectAcl", "s3:GetObjectTagging", "s3:DeleteObjectTagging"),
						arnOf(bucketName + "/*")), MainData.POLICY_CONDITION,
						conditionOf("StringEquals", "s3:ExistingObjectTag/security", "public")));

		var unexpected = new ArrayList<String>();
		var altClient = getAltClient();
		for (var key : List.of("public", "private")) {
			var allowed = key.equals("public");
			checkAccess(unexpected, "GetObjectAcl " + key, allowed, () -> altClient.getObjectAcl(bucketName, key));
			checkAccess(unexpected, "GetObjectTagging " + key, allowed,
					() -> altClient.getObjectTagging(new GetObjectTaggingRequest(bucketName, key)));
		}
		checkAccess(unexpected, "DeleteObjectTagging private", false,
				() -> altClient.deleteObjectTagging(new DeleteObjectTaggingRequest(bucketName, "private")));
		checkAccess(unexpected, "DeleteObjectTagging public", true,
				() -> altClient.deleteObjectTagging(new DeleteObjectTaggingRequest(bucketName, "public")));
		assertEquals(List.of(), unexpected);
		assertEquals(0,
				client.getObjectTagging(new GetObjectTaggingRequest(bucketName, "public")).getTagSet().size());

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

	/** SDK V1 에는 GetObjectAttributes 가 없어 user 의 SigV4 헤더 서명으로 직접 보낸다(ETag, ObjectSize) */
	MyResult getObjectAttributesAs(UserData user, String bucketName, String key) throws MalformedURLException {
		return getObjectAttributesAs(user, bucketName, key, null);
	}

	/** versionId 가 null 이 아니면 그 버전을 조회한다 */
	MyResult getObjectAttributesAs(UserData user, String bucketName, String key, String versionId)
			throws MalformedURLException {
		var endpoint = createURL(bucketName, key);
		var parameters = new HashMap<String, String>();
		parameters.put("attributes", "");
		if (versionId != null)
			parameters.put("versionId", versionId);
		var headers = new HashMap<String, String>();
		headers.put("x-amz-content-sha256", AWS4SignerBase.EMPTY_BODY_SHA256);
		headers.put("x-amz-object-attributes", "ETag,ObjectSize");
		var signer = new AWS4SignerForAuthorizationHeader(endpoint, "GET", "s3", config.regionName);
		headers.put("Authorization", signer.computeSignature(headers, parameters, AWS4SignerBase.EMPTY_BODY_SHA256,
				user.accessKey, user.secretKey));
		var query = versionId == null ? "?attributes" : "?attributes&versionId=" + versionId;
		return NetUtils.putUpload(new URL(endpoint + query), "GET", headers, null);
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
			checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
			versionIds.add(client.putObject(putRequestOf(bucketName, key, "1", null).withTagging(taggingOf("a", "1")))
					.getVersionId());
			client.putObject(putRequestOf(bucketName, key, "2", null).withTagging(taggingOf("a", "2")));
			putPolicy(client, bucketName, statementOf("Allow", actions, arnOf(bucketName + "/*")));
			buckets.add(bucketName);
		}

		// 버전을 지정하지 않은 태그 액션만 허용하면 버전 지정 요청은 거부된다
		var plain = buckets.get(0);
		var plainVersion = versionIds.get(0);
		waitPolicyPropagation();
		var altClient = getAltClient();
		checkAccess(unexpected, "GetObjectTagging", true,
				() -> altClient.getObjectTagging(new GetObjectTaggingRequest(plain, key)));
		checkAccess(unexpected, "GetObjectAcl", true, () -> altClient.getObjectAcl(plain, key));
		checkAccess(unexpected, "GetObjectTagging version", false,
				() -> altClient.getObjectTagging(new GetObjectTaggingRequest(plain, key, plainVersion)));
		checkAccess(unexpected, "PutObjectTagging version", false, () -> altClient.setObjectTagging(
				new SetObjectTaggingRequest(plain, key, plainVersion, taggingOf("a", "x"))));
		checkAccess(unexpected, "GetObjectAcl version", false, () -> altClient.getObjectAcl(plain, key, plainVersion));

		// 버전 액션만 허용하면 반대가 된다. AWS 는 같은 연결에서 앞 버킷의 판정을 이어 쓸 수 있어 새 클라이언트로 본다
		var versionClient = getAltClient();
		var version = buckets.get(1);
		var versionId = versionIds.get(1);
		checkAccess(unexpected, "GetObjectVersionTagging", true,
				() -> versionClient.getObjectTagging(new GetObjectTaggingRequest(version, key, versionId)));
		checkAccess(unexpected, "PutObjectVersionTagging", true, () -> versionClient.setObjectTagging(
				new SetObjectTaggingRequest(version, key, versionId, taggingOf("a", "x"))));
		checkAccess(unexpected, "GetObjectVersionAcl", true, () -> versionClient.getObjectAcl(version, key, versionId));
		checkAccess(unexpected, "GetObjectTagging (버전 액션만)", false,
				() -> versionClient.getObjectTagging(new GetObjectTaggingRequest(version, key)));
		checkAccess(unexpected, "GetObjectAcl (버전 액션만)", false, () -> versionClient.getObjectAcl(version, key));
		assertEquals(List.of(), unexpected);

		var tagSet = client.getObjectTagging(new GetObjectTaggingRequest(version, key, versionId)).getTagSet();
		assertEquals(1, tagSet.size());
		assertEquals("x", tagSet.get(0).getValue());
		assertEquals("2",
				client.getObjectTagging(new GetObjectTaggingRequest(version, key)).getTagSet().get(0).getValue());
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
			var bucketName = createBucket(client, 93, ObjectOwnership.BucketOwnerPreferred);
			client.putObject(bucketName, key, "content");
			putPolicy(client, bucketName, statementOf("Allow", actions, arnOf(bucketName + "/*")));
			buckets.add(bucketName);
		}

		// PutObject 만 있어도 bucket-owner-full-control ACL 헤더를 붙인 업로드는 되고, ACL 액션은 거부된다
		var put = buckets.get(0);
		waitPolicyPropagation();
		var altClient = getAltClient();
		checkAccess(unexpected, "PutObject", true, () -> altClient.putObject(put, "plain", "x"));
		checkAccess(unexpected, "PutObject x-amz-acl", true, () -> altClient.putObject(
				putRequestOf(put, "acl", "x", null).withCannedAcl(CannedAccessControlList.BucketOwnerFullControl)));
		checkAccess(unexpected, "PutObjectAcl", false,
				() -> altClient.setObjectAcl(put, key, CannedAccessControlList.Private));
		checkAccess(unexpected, "GetObjectAcl", false, () -> altClient.getObjectAcl(put, key));

		// ACL 액션만 허용. 앞 버킷과 연결을 나누려고 새 클라이언트로 본다
		var aclClient = getAltClient();
		var aclBucket = buckets.get(1);
		checkAccess(unexpected, "GetObject (ACL 액션만)", false,
				() -> getObjectOf(aclClient, getRequestOf(aclBucket, key, null, null)));
		checkAccess(unexpected, "GetObjectAcl (ACL 액션만)", true, () -> aclClient.getObjectAcl(aclBucket, key));
		checkAccess(unexpected, "PutObjectAcl (ACL 액션만)", true,
				() -> aclClient.setObjectAcl(aclBucket, key, CannedAccessControlList.Private));
		assertEquals(List.of(), unexpected);

		// canned ACL 의 FULL_CONTROL 은 요청한 사용자에게 주어지므로, 이제 ACL 로 읽을 수 있다
		var grants = client.getObjectAcl(aclBucket, key).getGrantsAsList();
		assertEquals(1, grants.size());
		assertEquals(config.altUser.id, grants.get(0).getGrantee().getIdentifier());
		assertEquals(Permission.FullControl, grants.get(0).getPermission());
		assertEquals("content", getBody(getAltClient().getObject(aclBucket, key).getObjectContent()));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyUploadPartCopy() {
		var key = "testBucketPolicyUploadPartCopy";
		var client = getClient();
		var source = createBucket(client, 94);
		var noPolicySource = createBucket(client, 94);
		var target = createBucket(client, 94, ObjectOwnership.BucketOwnerEnforced);
		for (var bucketName : List.of(source, noPolicySource))
			client.putObject(bucketName, key, "content");
		putPolicy(client, source, statementOf("Allow", "s3:GetObject", arnOf(source + "/*")));
		putPolicy(client, target, statementOf("Allow", "s3:PutObject", arnOf(target + "/*")));

		var altClient = getAltClient();
		var uploadId = altClient.initiateMultipartUpload(new InitiateMultipartUploadRequest(target, key))
				.getUploadId();
		// 원본은 GetObject, 대상은 PutObject 가 있어야 한다
		assertDenied(() -> altClient.copyPart(new CopyPartRequest().withSourceBucketName(noPolicySource)
				.withSourceKey(key).withDestinationBucketName(target).withDestinationKey(key).withUploadId(uploadId)
				.withPartNumber(1)));
		var eTag = altClient.copyPart(new CopyPartRequest().withSourceBucketName(source).withSourceKey(key)
				.withDestinationBucketName(target).withDestinationKey(key).withUploadId(uploadId).withPartNumber(1))
				.getETag();
		altClient.completeMultipartUpload(
				new CompleteMultipartUploadRequest(target, key, uploadId, List.of(new PartETag(1, eTag))));
		assertEquals("content", getBody(client.getObject(target, key).getObjectContent()));

		// 원본에 GetObject 가 있어도 대상에 PutObject 가 없으면 거부된다
		var otherUploadId = client.initiateMultipartUpload(new InitiateMultipartUploadRequest(source, "target"))
				.getUploadId();
		assertDenied(() -> altClient.copyPart(new CopyPartRequest().withSourceBucketName(source).withSourceKey(key)
				.withDestinationBucketName(source).withDestinationKey("target").withUploadId(otherUploadId)
				.withPartNumber(1)));
		client.abortMultipartUpload(new AbortMultipartUploadRequest(source, "target", otherUploadId));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyCompleteMultipart() {
		var client = getClient();
		// 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다.
		// 업로드는 모두 소유자가 시작한다
		var put = createBucket(client, 95, ObjectOwnership.BucketOwnerEnforced);
		var uploadId = client.initiateMultipartUpload(new InitiateMultipartUploadRequest(put, "owner")).getUploadId();
		putPolicy(client, put, statementOf("Allow", "s3:PutObject", arnOf(put + "/*")));
		var abort = createBucket(client, 95, ObjectOwnership.BucketOwnerEnforced);
		var abortId = client.initiateMultipartUpload(new InitiateMultipartUploadRequest(abort, "abort")).getUploadId();
		putPolicy(client, abort, statementOf("Allow", "s3:AbortMultipartUpload", arnOf(abort + "/*")));

		var unexpected = new ArrayList<String>();
		waitPolicyPropagation();
		var altClient = getAltClient();
		// 다른 사용자가 시작한 업로드도 PutObject 로 파트 업로드와 완료를 할 수 있다
		var partETag = altClient.uploadPart(partRequestOf(put, "owner", uploadId, 1)).getPartETag();
		// 중단은 s3:AbortMultipartUpload 가 필요하다
		checkAccess(unexpected, "AbortMultipartUpload (PutObject 만)", false,
				() -> altClient.abortMultipartUpload(new AbortMultipartUploadRequest(put, "owner", uploadId)));
		checkAccess(unexpected, "CompleteMultipartUpload", true, () -> altClient.completeMultipartUpload(
				new CompleteMultipartUploadRequest(put, "owner", uploadId, List.of(partETag))));

		// 앞 버킷과 연결을 나누려고 새 클라이언트로 본다
		var abortClient = getAltClient();
		checkAccess(unexpected, "UploadPart (Abort 만)", false,
				() -> abortClient.uploadPart(partRequestOf(abort, "abort", abortId, 1)));
		checkAccess(unexpected, "AbortMultipartUpload", true,
				() -> abortClient.abortMultipartUpload(new AbortMultipartUploadRequest(abort, "abort", abortId)));
		assertEquals(List.of(), unexpected);
		assertEquals("x", getBody(client.getObject(put, "owner").getObjectContent()));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyGetObjectAttributes() throws MalformedURLException {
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
			checkResult(unexpected, "GetObjectAttributes " + actions, (Boolean) c.get(1), HttpStatus.SC_OK,
					getObjectAttributesAs(config.altUser, bucketName, key));
		}
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Version")
	public void testBucketPolicyGetObjectVersionAttributes() throws MalformedURLException {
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
			checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
			versionIds.add(client.putObject(putRequestOf(bucketName, key, "content", null)).getVersionId());
			putPolicy(client, bucketName, statementOf("Allow", c.get(0), arnOf(bucketName + "/*")));
			buckets.add(bucketName);
		}
		waitPolicyPropagation();
		for (var i = 0; i < cases.size(); i++) {
			var c = cases.get(i);
			checkResult(unexpected, c.get(0) + " 버전 없음", (Boolean) c.get(1), HttpStatus.SC_OK,
					getObjectAttributesAs(config.altUser, buckets.get(i), key));
			checkResult(unexpected, c.get(0) + " 버전 지정", (Boolean) c.get(2), HttpStatus.SC_OK,
					getObjectAttributesAs(config.altUser, buckets.get(i), key, versionIds.get(i)));
		}
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyGetObjectAttributesMissingKey() throws MalformedURLException {
		var client = getClient();
		var key = "testBucketPolicyGetObjectAttributesMissingKey";
		var actions = List.of("s3:GetObject", "s3:GetObjectAttributes");
		// 없는 키는 s3:ListBucket 이 없으면 403, 있으면 404 다
		var withoutList = createObjectBucketWith(client, 130, key, actions, null);
		var withList = createBucket(client, 130, ObjectOwnership.BucketOwnerEnforced);
		putPolicy(client, withList, statementOf("Allow", actions, arnOf(withList + "/*")),
				statementOf("Allow", "s3:ListBucket", arnOf(withList)));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		checkResult(unexpected, "ListBucket 없음", false, HttpStatus.SC_OK,
				getObjectAttributesAs(config.altUser, withoutList, "not-exist"));
		assertEquals(List.of(), unexpected);
		var result = getObjectAttributesAs(config.altUser, withList, "not-exist");
		assertEquals(HttpStatus.SC_NOT_FOUND, result.statusCode, result.message);
		assertTrue(result.message.contains("<Code>" + MainData.NO_SUCH_KEY + "</Code>"), result.message);
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyBucketConfigActionsMore() {
		var client = getClient();
		var bucketName = createBucket(client, 97, ObjectOwnership.BucketOwnerPreferred);
		var actions = List.of("s3:GetLifecycleConfiguration", "s3:PutLifecycleConfiguration",
				"s3:GetEncryptionConfiguration", "s3:PutEncryptionConfiguration",
				"s3:GetBucketObjectLockConfiguration", "s3:PutBucketAcl");
		putPolicy(client, bucketName, statementOf("Allow", actions, arnOf(bucketName)));

		var altClient = getAltClient();
		// 권한은 있고 설정이 없으면 404 다(SDK V1 은 404 를 삼키고 null 을 돌려준다)
		assertNull(altClient.getBucketLifecycleConfiguration(bucketName));
		altClient.setBucketLifecycleConfiguration(bucketName,
				new BucketLifecycleConfiguration(List.of(new BucketLifecycleConfiguration.Rule().withId("expire")
						.withFilter(new LifecycleFilter(new LifecyclePrefixPredicate("tmp/")))
						.withStatus(BucketLifecycleConfiguration.ENABLED).withExpirationInDays(1))));
		// 수명주기 삭제는 PutLifecycleConfiguration 으로 판정한다
		altClient.deleteBucketLifecycleConfiguration(bucketName);

		altClient.setBucketEncryption(new SetBucketEncryptionRequest().withBucketName(bucketName)
				.withServerSideEncryptionConfiguration(new ServerSideEncryptionConfiguration()
						.withRules(new ServerSideEncryptionRule().withApplyServerSideEncryptionByDefault(
								new ServerSideEncryptionByDefault().withSSEAlgorithm(SSEAlgorithm.AES256)))));
		assertEquals(SSEAlgorithm.AES256.getAlgorithm(), altClient.getBucketEncryption(bucketName)
				.getServerSideEncryptionConfiguration().getRules().get(0).getApplyServerSideEncryptionByDefault()
				.getSSEAlgorithm());
		altClient.deleteBucketEncryption(bucketName);

		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.OBJECT_LOCK_CONFIGURATION_NOT_FOUND_ERROR,
				() -> altClient.getObjectLockConfiguration(
						new GetObjectLockConfigurationRequest().withBucketName(bucketName)));

		// 허용하지 않은 액션
		assertDenied(() -> altClient.getBucketAcl(bucketName));
		assertDenied(() -> altClient.setObjectLockConfiguration(new SetObjectLockConfigurationRequest()
				.withBucketName(bucketName).withObjectLockConfiguration(
						new ObjectLockConfiguration().withObjectLockEnabled(ObjectLockEnabled.ENABLED))));
		assertDenied(() -> altClient.getBucketWebsiteConfiguration(bucketName));

		// canned ACL 의 FULL_CONTROL 은 요청한 사용자에게 주어진다
		altClient.setBucketAcl(bucketName, CannedAccessControlList.Private);
		var grants = client.getBucketAcl(bucketName).getGrantsAsList();
		assertEquals(1, grants.size());
		assertEquals(config.altUser.id, grants.get(0).getGrantee().getIdentifier());
		assertEquals(Permission.FullControl, grants.get(0).getPermission());
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyManagePolicyByOther() {
		var client = getClient();
		var bucketName = createBucket(client, 98);
		var statement = statementOf("Allow",
				List.of("s3:GetBucketPolicy", "s3:PutBucketPolicy", "s3:DeleteBucketPolicy"), arnOf(bucketName));
		var policy = policyDocumentOf(statement);
		client.setBucketPolicy(bucketName, policy);
		var stored = client.getBucketPolicy(bucketName).getPolicyText();

		// 버킷 소유자가 아닌 사용자는 정책 권한을 받아도 405 MethodNotAllowed 다
		var altClient = getAltClient();
		assertS3Error(HttpStatus.SC_METHOD_NOT_ALLOWED, MainData.METHOD_NOT_ALLOWED,
				() -> altClient.getBucketPolicy(bucketName));
		assertS3Error(HttpStatus.SC_METHOD_NOT_ALLOWED, MainData.METHOD_NOT_ALLOWED,
				() -> altClient.setBucketPolicy(bucketName, policy));
		assertS3Error(HttpStatus.SC_METHOD_NOT_ALLOWED, MainData.METHOD_NOT_ALLOWED,
				() -> altClient.deleteBucketPolicy(bucketName));
		assertEquals(JsonParser.parseString(stored),
				JsonParser.parseString(client.getBucketPolicy(bucketName).getPolicyText()));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyPresigned() throws MalformedURLException {
		var client = getClient();
		var bucketName = createBucket(client, 99);
		for (var key : List.of("allow/a", "deny/a"))
			client.putObject(bucketName, key, "content");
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
	// COMPLIANCE 는 지울 수 없으므로 쓰지 않는다. Object Lock 헤더를 붙인 PutObject 는 Content-MD5 가 있어야 한다.

	/**
	 * V2 getExpiredDate(Instant.now(), days) 와 같은 날짜. AWS 에서는 하루를 더하고 자정으로 자른다.
	 * (V1 getExpiredDate(Date, int) 는 AWS 에서 days 를 두 번 더하므로 조건 경계값이 맞지 않는다)
	 */
	Date lockDate(int days) {
		var date = Instant.now().plus(Duration.ofDays(days));
		if (config.isAWS())
			date = date.plus(Duration.ofDays(1)).truncatedTo(ChronoUnit.DAYS);
		return Date.from(date);
	}

	/** Object Lock 을 켠 새 버킷 */
	String createLockBucket(AmazonS3 client, int testId) {
		var bucketName = getNewBucketName(testId);
		client.createBucket(new CreateBucketRequest(bucketName).withObjectLockEnabledForBucket(true));
		return bucketName;
	}

	/** Content-MD5 를 넣은 업로드 요청(Object Lock 헤더를 붙이려면 필요하다) */
	static PutObjectRequest lockPutRequest(String bucketName, String key, String content) {
		var metadata = new ObjectMetadata();
		metadata.setContentType("text/plain");
		metadata.setContentLength(content.length());
		metadata.setContentMD5(Utils.getMD5(content));
		return new PutObjectRequest(bucketName, key,
				new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)), metadata);
	}

	/** 소유자가 GOVERNANCE 보존(하루)을 걸어 올린 오브젝트 */
	void putLockedObject(AmazonS3 client, String bucketName, String key) {
		client.putObject(lockPutRequest(bucketName, key, "content").withObjectLockMode(ObjectLockMode.GOVERNANCE)
				.withObjectLockRetainUntilDate(lockDate(1)));
	}

	static ObjectLockRetention governanceUntil(Date date) {
		return new ObjectLockRetention().withMode(ObjectLockRetentionMode.GOVERNANCE).withRetainUntilDate(date);
	}

	static SetObjectLegalHoldRequest legalHoldRequest(String bucketName, String key,
			ObjectLockLegalHoldStatus status) {
		return new SetObjectLegalHoldRequest().withBucketName(bucketName).withKey(key)
				.withLegalHold(new ObjectLockLegalHold().withStatus(status));
	}

	/** 모든 버전의 Legal Hold 를 풀고 GOVERNANCE 를 우회해 지운다 */
	static void unlockAll(AmazonS3 client, String bucketName) {
		for (var version : client.listVersions(new ListVersionsRequest().withBucketName(bucketName))
				.getVersionSummaries()) {
			try {
				client.setObjectLegalHold(legalHoldRequest(bucketName, version.getKey(), ObjectLockLegalHoldStatus.OFF)
						.withVersionId(version.getVersionId()));
			} catch (AmazonServiceException e) {
				// Legal Hold 를 건 적이 없으면 무시한다
			}
			client.deleteVersion(new DeleteVersionRequest(bucketName, version.getKey(), version.getVersionId())
					.withBypassGovernanceRetention(true));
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
				client.setObjectLegalHold(legalHoldRequest(bucketName, key, ObjectLockLegalHoldStatus.OFF));
			}
			putPolicy(client, read, statementOf("Allow", List.of("s3:GetObjectRetention", "s3:GetObjectLegalHold"),
					arnOf(read + "/*")));
			putPolicy(client, write, statementOf("Allow", List.of("s3:PutObjectRetention", "s3:PutObjectLegalHold"),
					arnOf(write + "/*")));

			var unexpected = new ArrayList<String>();
			var extended = lockDate(2);
			waitPolicyPropagation();
			for (var bucketName : List.of(read, write)) {
				// 버킷마다 새 클라이언트로 본다(AWS 는 같은 연결에서 앞 판정을 이어 쓸 수 있다)
				var altClient = getAltClient();
				var canRead = bucketName.equals(read);
				var label = canRead ? "Get 허용 " : "Put 허용 ";
				checkAccess(unexpected, label + "GetObjectRetention", canRead, () -> altClient.getObjectRetention(
						new GetObjectRetentionRequest().withBucketName(bucketName).withKey(key)));
				checkAccess(unexpected, label + "GetObjectLegalHold", canRead, () -> altClient.getObjectLegalHold(
						new GetObjectLegalHoldRequest().withBucketName(bucketName).withKey(key)));
				checkAccess(unexpected, label + "PutObjectLegalHold ON", !canRead, () -> altClient
						.setObjectLegalHold(legalHoldRequest(bucketName, key, ObjectLockLegalHoldStatus.ON)));
				// 보존 기한 연장은 우회 권한이 없어도 된다
				checkAccess(unexpected, label + "PutObjectRetention 연장", !canRead,
						() -> altClient.setObjectRetention(new SetObjectRetentionRequest().withBucketName(bucketName)
								.withKey(key).withRetention(governanceUntil(extended))));
			}
			assertEquals(List.of(), unexpected);
			assertEquals(ObjectLockLegalHoldStatus.ON.toString(), client.getObjectLegalHold(
					new GetObjectLegalHoldRequest().withBucketName(write).withKey(key)).getLegalHold().getStatus());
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
		var oneDay = lockDate(1);
		var threeDays = lockDate(3);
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
							"s3:object-lock-retain-until-date", lockDate(2).toInstant().toString())));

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
			checkAccess(unexpected, "mode GOVERNANCE", true, () -> modeClient.putObject(lockPutRequest(mode,
					"governance", "x").withObjectLockMode(ObjectLockMode.GOVERNANCE)
					.withObjectLockRetainUntilDate(oneDay)));
			checkAccess(unexpected, "mode 없음", false, () -> modeClient.putObject(mode, "none", "x"));

			var legalHoldClient = getAltClient();
			checkAccess(unexpected, "legal-hold OFF", true, () -> legalHoldClient.putObject(
					lockPutRequest(legalHold, "off", "x").withObjectLockLegalHoldStatus(ObjectLockLegalHoldStatus.OFF)));
			checkAccess(unexpected, "legal-hold ON", false, () -> legalHoldClient.putObject(
					lockPutRequest(legalHold, "on", "x").withObjectLockLegalHoldStatus(ObjectLockLegalHoldStatus.ON)));
			checkAccess(unexpected, "legal-hold 없음", false, () -> legalHoldClient.putObject(legalHold, "none", "x"));

			var untilClient = getAltClient();
			checkAccess(unexpected, "retain-until 하루 뒤", true, () -> untilClient.putObject(lockPutRequest(until,
					"one", "x").withObjectLockMode(ObjectLockMode.GOVERNANCE).withObjectLockRetainUntilDate(oneDay)));
			checkAccess(unexpected, "retain-until 사흘 뒤", false, () -> untilClient.putObject(lockPutRequest(until,
					"three", "x").withObjectLockMode(ObjectLockMode.GOVERNANCE)
					.withObjectLockRetainUntilDate(threeDays)));

			var remainingClient = getAltClient();
			checkAccess(unexpected, "remaining-retention-days 3", true,
					() -> remainingClient.setObjectRetention(new SetObjectRetentionRequest().withBucketName(remaining)
							.withKey("locked").withRetention(governanceUntil(threeDays))));
			checkAccess(unexpected, "remaining-retention-days 10", false,
					() -> remainingClient.setObjectRetention(new SetObjectRetentionRequest().withBucketName(remaining)
							.withKey("locked").withRetention(governanceUntil(lockDate(10)))));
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
				versionIds.add(client.getObjectMetadata(bucketName, key).getVersionId());
			}
			var actions = List.of("s3:DeleteObjectVersion", "s3:PutObjectRetention");
			putPolicy(client, noBypass, statementOf("Allow", actions, arnOf(noBypass + "/*")));
			var withBypass = new ArrayList<>(actions);
			withBypass.add("s3:BypassGovernanceRetention");
			putPolicy(client, bypass, statementOf("Allow", withBypass, arnOf(bypass + "/*")));

			var unexpected = new ArrayList<String>();
			var oneHour = Date.from(Instant.now().plusSeconds(3600));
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
						() -> altClient.deleteVersion(bucketName, key, versionId));
				checkAccess(unexpected, label + "PutObjectRetention 단축 + 우회", canBypass,
						() -> altClient.setObjectRetention(new SetObjectRetentionRequest().withBucketName(bucketName)
								.withKey(key).withVersionId(versionId).withBypassGovernanceRetention(true)
								.withRetention(governanceUntil(oneHour))));
				checkAccess(unexpected, label + "DeleteObject version + 우회", canBypass,
						() -> altClient.deleteVersion(new DeleteVersionRequest(bucketName, key, versionId)
								.withBypassGovernanceRetention(true)));
			}
			assertEquals(List.of(), unexpected);
			assertTrue(client.listVersions(new ListVersionsRequest().withBucketName(bypass)).getVersionSummaries()
					.isEmpty());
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
		var bucketAcl = new AccessControlList();
		bucketAcl.setOwner(client.getBucketAcl(bucketName).getOwner());
		bucketAcl.grantPermission(config.mainUser.toGrantee(), Permission.FullControl);
		bucketAcl.grantPermission(config.altUser.toGrantee(), Permission.Write);
		client.setBucketAcl(bucketName, bucketAcl);
		var objectAcl = new AccessControlList();
		objectAcl.grantPermission(config.altUser.toGrantee(), Permission.FullControl);
		client.putObject(putRequestOf(bucketName, key, "content", null).withAccessControlList(objectAcl));
		// 정책의 Deny 는 ACL 로 받은 권한보다 앞선다
		putPolicy(client, bucketName,
				statementOf("Deny", List.of("s3:GetObject", "s3:PutObject"), arnOf(bucketName + "/*")));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		var altClient = getAltClient();
		checkAccess(unexpected, "GetObject", false, () -> altClient.getObject(bucketName, key));
		checkAccess(unexpected, "PutObject", false, () -> altClient.putObject(bucketName, "new", "x"));
		// 거부하지 않은 액션은 ACL 로 된다
		checkAccess(unexpected, "GetObjectAcl", true, () -> altClient.getObjectAcl(bucketName, key));
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Anonymous")
	public void testBucketPolicyAnonymousWrite() {
		var client = getClient();
		// 소유권 설정별로 익명 업로드를 허용한다
		var enforced = createBucket(client, 105, ObjectOwnership.BucketOwnerEnforced, null);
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
					() -> publicClient.putObject(bucketName, "anonymous", "x"));
			// ObjectWriter 면 익명 사용자가 오브젝트 소유자라서 정책 없이도 읽을 수 있다
			checkAccess(unexpected, label + "익명 GetObject", bucketName.equals(writer),
					() -> publicClient.getObject(bucketName, "anonymous"));
		}
		assertEquals(List.of(), unexpected);

		// BucketOwnerEnforced 면 버킷 소유자의 오브젝트가 된다
		var owner = client.listObjectsV2(new ListObjectsV2Request().withBucketName(enforced).withFetchOwner(true))
				.getObjectSummaries().get(0).getOwner();
		assertEquals(config.mainUser.id, owner.getId());
		assertEquals("x", getBody(client.getObject(enforced, "anonymous").getObjectContent()));
		// ObjectWriter 면 버킷 소유자가 아니라 익명 사용자의 오브젝트가 된다(AWS 는 익명 canonical ID)
		var writerOwner = client.listObjectsV2(new ListObjectsV2Request().withBucketName(writer).withFetchOwner(true))
				.getObjectSummaries().get(0).getOwner();
		assertNotEquals(config.mainUser.id, writerOwner.getId());
		if (config.isAWS())
			assertEquals(ANONYMOUS_CANONICAL_ID, writerOwner.getId());
	}

	@Test
	@Tag("Anonymous")
	public void testBucketPolicyAnonymousList() {
		var client = getClient();
		var bucketName = createBucketCannedAcl(client, 106);
		for (var key : List.of("public/a", "private/b"))
			client.putObject(bucketName, key, "x");
		putPolicy(client, bucketName, with(with(statementOf("Allow", "s3:ListBucket", arnOf(bucketName)),
				MainData.POLICY_PRINCIPAL, "*"), MainData.POLICY_CONDITION,
				conditionOf("StringLike", "s3:prefix", "public/*")));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		var publicClient = getPublicClient();
		checkAccess(unexpected, "prefix=public/", true, () -> publicClient
				.listObjectsV2(new ListObjectsV2Request().withBucketName(bucketName).withPrefix("public/")));
		checkAccess(unexpected, "prefix=private/", false, () -> publicClient
				.listObjectsV2(new ListObjectsV2Request().withBucketName(bucketName).withPrefix("private/")));
		checkAccess(unexpected, "prefix 없음", false, () -> publicClient.listObjectsV2(bucketName));
		assertEquals(List.of(), unexpected);
		var keys = getKeys(publicClient
				.listObjectsV2(new ListObjectsV2Request().withBucketName(bucketName).withPrefix("public/"))
				.getObjectSummaries());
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
			client.putObject(putRequestOf(bucketName, key, "content", null)
					.withCannedAcl(CannedAccessControlList.PublicRead));
		putPolicy(client, denied, with(statementOf("Deny", "s3:GetObject", arnOf(denied + "/*")),
				MainData.POLICY_PRINCIPAL, "*"));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		var publicClient = getPublicClient();
		checkAccess(unexpected, "정책 없음 익명", true, () -> publicClient.getObject(open, key));
		// Deny * 는 public-read ACL, 서브 사용자, 소유자 모두를 막는다
		var deniedPublic = getPublicClient();
		checkAccess(unexpected, "Deny * 익명", false, () -> deniedPublic.getObject(denied, key));
		checkAccess(unexpected, "Deny * 서브 사용자", false, () -> getAltClient().getObject(denied, key));
		checkAccess(unexpected, "Deny * 소유자", false, () -> getClient().getObject(denied, key));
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

	/** header 를 직접 덧붙인 PutBucketPolicy 요청. SDK 가 붙이는 같은 이름의 헤더보다 앞선다 */
	static SetBucketPolicyRequest setPolicyRequestOf(String bucketName, String policy, String header, String value) {
		var request = new SetBucketPolicyRequest(bucketName, policy);
		request.putCustomRequestHeader(header, value);
		return request;
	}

	@Test
	@Tag("Overwrite")
	public void testBucketPolicyOverwrite() {
		var key = "testBucketPolicyOverwrite";
		var client = getClient();
		var bucketName = createBucket(client, 108);
		client.putObject(bucketName, key, "content");
		putPolicy(client, bucketName, statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")));
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		var firstClient = getAltClient();
		checkAccess(unexpected, "첫 정책 GetObject", true, () -> firstClient.getObject(bucketName, key).close());

		// 다시 넣으면 문장을 더하는 것이 아니라 정책 전체가 바뀐다
		var second = policyDocumentOf(statementOf("Allow", "s3:PutObject", arnOf(bucketName + "/*")));
		client.setBucketPolicy(bucketName, second);
		waitPolicyPropagation();

		var stored = JsonParser.parseString(client.getBucketPolicy(bucketName).getPolicyText()).getAsJsonObject()
				.getAsJsonArray(MainData.POLICY_STATEMENT);
		assertEquals(1, stored.size());
		assertEquals("s3:PutObject", stored.get(0).getAsJsonObject().get(MainData.POLICY_ACTION).getAsString());

		var secondClient = getAltClient();
		checkAccess(unexpected, "두 번째 정책 PutObject", true, () -> secondClient.putObject(bucketName, "new", "x"));
		checkAccess(unexpected, "두 번째 정책 GetObject", false,
				() -> secondClient.getObject(bucketName, key).close());
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("ContentMD5")
	public void testBucketPolicyContentMd5() {
		var client = getClient();
		var bucketName = createBucket(client, 109);
		var policy = policyDocumentOf(denyStatement(bucketName));

		// 본문과 다른 MD5. SDK V1 은 Content-MD5 를 스스로 계산해 붙이므로 사용자 헤더로 덮어쓴다
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.BAD_DIGEST, () -> client
				.setBucketPolicy(setPolicyRequestOf(bucketName, policy, "Content-MD5", Utils.getMD5("other"))));
		// MD5 형식이 아닌 값
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_DIGEST,
				() -> client.setBucketPolicy(setPolicyRequestOf(bucketName, policy, "Content-MD5", "YWJj")));
		// SDK V1 의 getBucketPolicy 는 NoSuchBucketPolicy 를 삼키고 빈 정책을 돌려준다
		assertNull(client.getBucketPolicy(bucketName).getPolicyText());

		// 맞는 MD5 면 저장된다
		client.setBucketPolicy(setPolicyRequestOf(bucketName, policy, "Content-MD5", Utils.getMD5(policy)));
		assertEquals(JsonParser.parseString(policy),
				JsonParser.parseString(client.getBucketPolicy(bucketName).getPolicyText()));
	}

	@Test
	@Tag("Header")
	public void testBucketPolicyConfirmRemoveSelf() {
		var client = getClient();
		var bucketName = createBucket(client, 110);

		// x-amz-confirm-remove-self-bucket-access 를 붙여도 버킷 소유자는 정책을 넣고 바꿀 수 있다.
		// SDK V1 은 true 일 때만 헤더를 붙이므로 직접 넣는다
		for (var confirm : List.of(true, false)) {
			var statement = denyStatement(bucketName);
			statement.addProperty("Sid", "confirm-" + confirm);
			var policy = policyDocumentOf(statement);
			client.setBucketPolicy(setPolicyRequestOf(bucketName, policy, "x-amz-confirm-remove-self-bucket-access",
					String.valueOf(confirm)));
			assertEquals(JsonParser.parseString(policy),
					JsonParser.parseString(client.getBucketPolicy(bucketName).getPolicyText()));
		}
		client.deleteBucketPolicy(bucketName);
	}

	@Test
	@Tag("Bucket")
	public void testBucketPolicyRecreateBucket() {
		var client = getClient();
		var bucketName = createBucket(client, 111);
		putPolicy(client, bucketName, denyStatement(bucketName));
		client.deleteBucket(bucketName);

		// 같은 이름으로 다시 만든 버킷에는 정책이 없다. AWS 는 지운 직후 잠시 409 를 줄 수 있다
		for (int attempt = 0;; attempt++) {
			try {
				client.createBucket(bucketName);
				break;
			} catch (AmazonServiceException e) {
				if (e.getStatusCode() != HttpStatus.SC_CONFLICT || attempt >= 30)
					throw e;
				sleep(ACCESS_RETRY_DELAY_MS);
			}
		}
		// SDK V1 의 getBucketPolicy 는 NoSuchBucketPolicy 를 삼키고 빈 정책을 돌려준다
		assertNull(client.getBucketPolicy(bucketName).getPolicyText());
	}

	@Test
	@Tag("Max")
	public void testBucketPolicySizeBoundary() {
		var client = getClient();
		var bucketName = createBucket(client, 112);

		// 20480 바이트까지 저장된다
		var limit = policyOfLength(bucketName, POLICY_SIZE_LIMIT);
		client.setBucketPolicy(bucketName, limit);
		assertEquals(JsonParser.parseString(limit),
				JsonParser.parseString(client.getBucketPolicy(bucketName).getPolicyText()));

		// 1 바이트 넘으면 거부된다
		assertMalformedPolicy(client, bucketName, policyOfLength(bucketName, POLICY_SIZE_LIMIT + 1));

		// 크기는 공백을 뺀 정규화 문서로 잰다. 안쪽·뒤쪽 공백으로 20480 바이트를 넘겨도 저장된다
		var spaced = "{" + " ".repeat(500) + limit.substring(1) + " ".repeat(200);
		client.setBucketPolicy(bucketName, spaced);
		assertEquals(JsonParser.parseString(limit),
				JsonParser.parseString(client.getBucketPolicy(bucketName).getPolicyText()));

		// 첫 바이트가 '{' 가 아니면 크기와 상관없이 거부된다
		assertMalformedPolicy(client, bucketName, " " + policyDocumentOf(denyStatement(bucketName)));
		assertEquals(JsonParser.parseString(limit),
				JsonParser.parseString(client.getBucketPolicy(bucketName).getPolicyText()));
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
					putRequestOf(bucketName, "aes256", "x", ObjectMetadata.AES_256_SERVER_SIDE_ENCRYPTION)));
			// 헤더가 없으면 키가 없다. StringNotEquals 는 키가 없어도 참이고, Null true 도 참이다
			checkAccess(unexpected, label + "헤더 없음", false, () -> altClient.putObject(bucketName, "none", "x"));
		}
		assertEquals(List.of(), unexpected);
	}
	// endregion

	// region 추가 규칙 (AWS 실측 기준)

	/** 모든 주체에 GetObject 를 허용하고 condition 으로 좁히는 정책을 넣은, 오브젝트 k 가 있는 버킷 */
	String createAnyPrincipalBucketWith(AmazonS3 client, int testId, JsonObject condition) {
		var bucketName = createBucketCannedAcl(client, testId);
		client.putObject(bucketName, "k", "x");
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
					() -> altClient.getObject(bucketName, "k").close());
			// 익명 요청에는 주체 ARN 이 없다
			checkAccess(unexpected, label + " 익명", false, () -> publicClient.getObject(bucketName, "k").close());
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
				client.putObject(bucketName, key, "x");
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
					() -> altClient.getObject(bucketName, altId + "/a").close());
			checkAccess(unexpected, variable + " 다른 경로", false,
					() -> altClient.getObject(bucketName, "other/a").close());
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
		assertDenied(() -> altClient.putObject(bucketName, "new", "x"));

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

		var stored = JsonParser.parseString(client.getBucketPolicy(bucketName).getPolicyText()).getAsJsonObject()
				.getAsJsonArray(MainData.POLICY_STATEMENT);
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
			client.putObject(target, "k", "x");
			var condition = jsonObjectOf("IpAddress", jsonObjectOf("aws:SourceIp", entry.getValue()));
			var statement = with(statementOf("Allow", "s3:GetObject", arnOf(target + "/*")),
					MainData.POLICY_CONDITION, condition);
			putPolicy(client, target, statement);
			var stored = JsonParser.parseString(client.getBucketPolicy(target).getPolicyText()).getAsJsonObject()
					.getAsJsonArray(MainData.POLICY_STATEMENT).get(0).getAsJsonObject();
			assertEquals(condition, stored.get(MainData.POLICY_CONDITION), entry.getKey());
			buckets.put(entry.getKey(), target);
		}
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		for (var entry : buckets.entrySet()) {
			var altClient = getAltClient();
			checkAccess(unexpected, entry.getKey(), entry.getKey().equals("IPv4+IPv6"),
					() -> altClient.getObject(entry.getValue(), "k").close());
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
			} catch (AmazonServiceException e) {
				if (!errorCode.equals(e.getErrorCode()))
					throw e;
			}
		};
	}

	/** 버킷 설정 액션과 그 액션으로 판정되는 서브 사용자의 요청 */
	static LinkedHashMap<String, Executable> bucketConfigCalls(AmazonS3 client, String bucketName) {
		var calls = new LinkedHashMap<String, Executable>();
		calls.put("s3:GetBucketWebsite",
				ignoring("NoSuchWebsiteConfiguration", () -> client.getBucketWebsiteConfiguration(bucketName)));
		calls.put("s3:PutBucketWebsite", () -> client.setBucketWebsiteConfiguration(bucketName,
				new com.amazonaws.services.s3.model.BucketWebsiteConfiguration("index.html")));
		calls.put("s3:DeleteBucketWebsite", () -> client.deleteBucketWebsiteConfiguration(bucketName));
		calls.put("s3:GetBucketLogging", () -> client.getBucketLoggingConfiguration(bucketName));
		calls.put("s3:PutBucketLogging", () -> client.setBucketLoggingConfiguration(
				new com.amazonaws.services.s3.model.SetBucketLoggingConfigurationRequest(bucketName,
						new com.amazonaws.services.s3.model.BucketLoggingConfiguration())));
		calls.put("s3:GetBucketNotification", () -> client.getBucketNotificationConfiguration(bucketName));
		calls.put("s3:PutBucketNotification", () -> client.setBucketNotificationConfiguration(bucketName,
				new com.amazonaws.services.s3.model.BucketNotificationConfiguration()));
		calls.put("s3:GetReplicationConfiguration", ignoring("ReplicationConfigurationNotFoundError",
				() -> client.getBucketReplicationConfiguration(bucketName)));
		calls.put("s3:GetBucketOwnershipControls", () -> client.getBucketOwnershipControls(
				new com.amazonaws.services.s3.model.GetBucketOwnershipControlsRequest()
						.withBucketName(bucketName)));
		calls.put("s3:PutBucketOwnershipControls", () -> client.setBucketOwnershipControls(
				new com.amazonaws.services.s3.model.SetBucketOwnershipControlsRequest()
						.withBucketName(bucketName)
						.withOwnershipControls(new com.amazonaws.services.s3.model.ownership.OwnershipControls()
								.withRules(List.of(new com.amazonaws.services.s3.model.ownership.OwnershipControlsRule()
										.withOwnership(ObjectOwnership.BucketOwnerEnforced))))));
		calls.put("s3:GetBucketPublicAccessBlock", () -> client.getPublicAccessBlock(
				new com.amazonaws.services.s3.model.GetPublicAccessBlockRequest().withBucketName(bucketName)));
		calls.put("s3:PutBucketPublicAccessBlock", () -> client.setPublicAccessBlock(
				new com.amazonaws.services.s3.model.SetPublicAccessBlockRequest().withBucketName(bucketName)
						.withPublicAccessBlockConfiguration(
								new com.amazonaws.services.s3.model.PublicAccessBlockConfiguration()
										.withBlockPublicAcls(false).withIgnorePublicAcls(false)
										.withBlockPublicPolicy(false).withRestrictPublicBuckets(false))));
		calls.put("s3:GetBucketPolicyStatus",
				() -> client.getBucketPolicyStatus(new GetBucketPolicyStatusRequest().withBucketName(bucketName)));
		calls.put("s3:PutBucketVersioning", () -> client.setBucketVersioningConfiguration(
				new SetBucketVersioningConfigurationRequest(bucketName,
						new BucketVersioningConfiguration(BucketVersioningConfiguration.ENABLED))));
		calls.put("s3:GetInventoryConfiguration", () -> client.listBucketInventoryConfigurations(
				new com.amazonaws.services.s3.model.ListBucketInventoryConfigurationsRequest()
						.withBucketName(bucketName)));
		calls.put("s3:PutInventoryConfiguration", () -> client.setBucketInventoryConfiguration(bucketName,
				new com.amazonaws.services.s3.model.inventory.InventoryConfiguration().withId("inventory")
						.withEnabled(false)
						.withIncludedObjectVersions(
								com.amazonaws.services.s3.model.inventory.InventoryIncludedObjectVersions.Current)
						.withSchedule(new com.amazonaws.services.s3.model.inventory.InventorySchedule()
								.withFrequency(com.amazonaws.services.s3.model.inventory.InventoryFrequency.Daily))
						.withDestination(new com.amazonaws.services.s3.model.inventory.InventoryDestination()
								.withS3BucketDestination(
										new com.amazonaws.services.s3.model.inventory.InventoryS3BucketDestination()
												.withBucketArn(arnOf(bucketName))
												.withFormat(com.amazonaws.services.s3.model.inventory.InventoryFormat.CSV)))));
		calls.put("s3:GetMetricsConfiguration", () -> client.listBucketMetricsConfigurations(
				new com.amazonaws.services.s3.model.ListBucketMetricsConfigurationsRequest().withBucketName(bucketName)));
		calls.put("s3:PutMetricsConfiguration", () -> client.setBucketMetricsConfiguration(bucketName,
				new com.amazonaws.services.s3.model.metrics.MetricsConfiguration().withId("metrics")));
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
		checkAccess(unexpected, "허용 없음", false, () -> altClient.deleteBucket(denied));
		var allowedClient = getAltClient();
		checkAccess(unexpected, "DeleteBucket 허용", true, () -> allowedClient.deleteBucket(allowed));
		assertEquals(List.of(), unexpected);
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET, () -> client.getBucketPolicy(allowed));
	}

	@Test
	@Tag("Action")
	public void testBucketPolicyDeleteObjects() {
		var client = getClient();
		var bucketName = createBucket(client, 121);
		for (var key : List.of("a/1", "b/1"))
			client.putObject(bucketName, key, "x");
		// DeleteObjects 는 키마다 s3:DeleteObject 로 판정한다
		putPolicy(client, bucketName, statementOf("Allow", "s3:DeleteObject", arnOf(bucketName + "/a/*")));
		waitPolicyPropagation();

		var altClient = getAltClient();
		var deleted = new ArrayList<String>();
		var errors = new ArrayList<String>();
		for (int attempt = 0; attempt <= ACCESS_RETRY_COUNT; attempt++) {
			deleted.clear();
			errors.clear();
			var request = new DeleteObjectsRequest(bucketName).withKeys("a/1", "b/1");
			try {
				for (var object : altClient.deleteObjects(request).getDeletedObjects())
					deleted.add(object.getKey());
			} catch (MultiObjectDeleteException e) {
				// SDK v1 은 Errors 가 하나라도 있으면 예외로 알린다
				for (var object : e.getDeletedObjects())
					deleted.add(object.getKey());
				for (var error : e.getErrors())
					errors.add(error.getKey() + " " + error.getCode());
			}
			if (!deleted.isEmpty())
				break;
			sleep(ACCESS_RETRY_DELAY_MS);
		}
		assertEquals(List.of("a/1"), deleted);
		assertEquals(List.of("b/1 " + MainData.ACCESS_DENIED), errors);
		assertEquals(List.of("b/1"), getKeys(client.listObjectsV2(bucketName).getObjectSummaries()));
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
			client.setBucketVersioningConfiguration(new SetBucketVersioningConfigurationRequest(bucketName,
					new BucketVersioningConfiguration(BucketVersioningConfiguration.ENABLED)));
			var tagged = entry.getKey().startsWith("tagging");
			var first = putRequestOf(bucketName, "k", "v1", null);
			var second = putRequestOf(bucketName, "k", "v2", null);
			if (tagged) {
				first.setTagging(taggingOf("a", "b"));
				second.setTagging(taggingOf("a", "b"));
			}
			versions.put(entry.getKey(), client.putObject(first).getVersionId());
			client.putObject(second);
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
				byVersion = () -> altClient
						.copyObject(new CopyObjectRequest(bucketName, "k", versionId, bucketName, "copy1"));
				current = () -> altClient.copyObject(bucketName, "k", bucketName, "copy2");
			} else if (label.startsWith("tagging")) {
				byVersion = () -> altClient
						.deleteObjectTagging(new DeleteObjectTaggingRequest(bucketName, "k").withVersionId(versionId));
				current = () -> altClient.deleteObjectTagging(new DeleteObjectTaggingRequest(bucketName, "k"));
			} else {
				byVersion = () -> altClient.setObjectAcl(new com.amazonaws.services.s3.model.SetObjectAclRequest(
						bucketName, "k", versionId, CannedAccessControlList.Private));
				current = () -> altClient.setObjectAcl(bucketName, "k", CannedAccessControlList.Private);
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
			client.putObject(putRequestOf(bucketName, "tagged", "x", null).withTagging(taggingOf("a", "b")));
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
					() -> altClient.copyObject(bucketName, "tagged", bucketName, "copy"));
			// 태그를 바꿔 넣으면(태그 없이) 태그 권한이 필요 없다
			checkAccess(unexpected, label + " 태그 REPLACE", true, () -> {
				var request = new CopyObjectRequest(bucketName, "tagged", bucketName, "replace");
				// SDK v1 은 태그 없이 REPLACE 만 보낼 수 없어 헤더를 직접 넣는다
				request.putCustomRequestHeader("x-amz-tagging-directive", "REPLACE");
				altClient.copyObject(request);
			});
		}
		assertEquals(List.of(), unexpected);
		var tagged = buckets.get("+둘 다");
		var tags = new ArrayList<String>();
		for (var tag : client.getObjectTagging(new GetObjectTaggingRequest(tagged, "copy")).getTagSet())
			tags.add(tag.getKey() + "=" + tag.getValue());
		assertEquals(List.of("a=b"), tags);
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
			client.putObject(bucketName, "k", "x");
			putPolicy(client, bucketName, with(statementOf("Allow", "s3:GetObject", arnOf(bucketName + "/*")),
					MainData.POLICY_CONDITION, entry.getValue()));
			buckets.put(entry.getKey(), bucketName);
		}
		waitPolicyPropagation();

		var unexpected = new ArrayList<String>();
		for (var entry : buckets.entrySet()) {
			var altClient = getAltClient();
			checkAccess(unexpected, entry.getKey(), entry.getKey().endsWith("소유자"),
					() -> altClient.getObject(entry.getValue(), "k").close());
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
		checkAccess(unexpected, "If-None-Match:*", true, () -> {
			// SDK v1 PutObject 에는 If-None-Match 가 없어 헤더를 직접 넣는다
			var request = putRequestOf(bucketName, "conditional", "x", null);
			request.putCustomRequestHeader("If-None-Match", "*");
			altClient.putObject(request);
		});
		checkAccess(unexpected, "헤더 없음", false, () -> altClient.putObject(bucketName, "plain", "x"));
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
			client.putObject(bucketName, "k", "x");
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
					? () -> altClient.putObject(bucketName, "new", "x")
					: () -> altClient.getObject(bucketName, "k").close();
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
					() -> altClient.getObject(bucketName, "k").close());
			checkAccess(unexpected, label + " 익명", expected.get(label).get(1),
					() -> publicClient.getObject(bucketName, "k").close());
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
				client.putObject(bucketName, key, "x");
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
					() -> altClient.getObject(bucketName, keys.get(0)).close());
			checkAccess(unexpected, variable + " " + keys.get(1), false,
					() -> altClient.getObject(bucketName, keys.get(1)).close());
		}
		var altClient = getAltClient();
		checkAccess(unexpected, "s3:prefix 자기 ID", true,
				() -> altClient.listObjectsV2(
						new ListObjectsV2Request().withBucketName(listBucket).withPrefix(altId + "/")));
		checkAccess(unexpected, "s3:prefix 다른 ID", false,
				() -> altClient.listObjectsV2(
						new ListObjectsV2Request().withBucketName(listBucket).withPrefix("other/")));
		assertEquals(List.of(), unexpected);
	}
	// endregion
}
