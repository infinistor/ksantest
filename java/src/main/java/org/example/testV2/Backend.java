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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.time.Instant;
import java.net.MalformedURLException;
import java.net.URL;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Executors;

import org.example.Data.BackendHeaders;
import org.example.Data.MainData;
import org.example.Data.MultipartUploadV2Data;
import org.example.Data.MyResult;
import org.example.Data.UserData;
import org.example.Utility.CheckSum;
import org.example.Utility.NetUtils;
import org.example.Utility.Utils;
import org.example.auth.AWS4SignerBase;
import org.example.auth.AWS4SignerForAuthorizationHeader;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;

import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.SdkPojo;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.ChecksumMode;
import software.amazon.awssdk.services.s3.model.ChecksumType;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.MetadataDirective;
import software.amazon.awssdk.services.s3.model.ObjectAttributes;
import software.amazon.awssdk.services.s3.model.ObjectCannedACL;
import software.amazon.awssdk.services.s3.model.ObjectLockLegalHoldStatus;
import software.amazon.awssdk.services.s3.model.ObjectLockMode;
import software.amazon.awssdk.services.s3.model.ObjectLockRetention;
import software.amazon.awssdk.services.s3.model.ObjectLockRetentionMode;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.Permission;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ReplicationStatus;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.StorageClass;
import software.amazon.awssdk.services.s3.model.Tag;
import software.amazon.awssdk.services.s3.model.Tagging;

public class Backend extends TestBase {
	/**
	 * 복제 시 원본 GetObject 응답에서 대상으로 넘어오는 체크섬 알고리즘 목록
	 */
	static final List<ChecksumAlgorithm> REPLICATION_CHECKSUMS = List.of(
			ChecksumAlgorithm.CRC32,
			ChecksumAlgorithm.CRC32_C,
			ChecksumAlgorithm.CRC64_NVME,
			ChecksumAlgorithm.SHA1,
			ChecksumAlgorithm.SHA256);

	/**
	 * 복제 상태 갱신 API 의 객체 이름. GW 는 Backend 헤더 + PUT + 이 이름 + x-amz-replication-status 헤더를 이 API 로 처리한다.
	 */
	static final String REPLICATION_STATUS_KEY = "-";

	/**
	 * Backend 헤더를 사용하여 오브젝트를 업로드할 수 있는지 확인
	 */
	public void testPutObject() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 1);
		var key = "testPutObject";
		var content = "test content";

		// Backend 클라이언트로 업로드
		var response = backendClient.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
		assertEquals(200, response.sdkHttpResponse().statusCode());

		// 일반 클라이언트로 다운로드하여 확인
		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		var body = getBody(getResponse);
		assertEquals(content, body);
	}

	/**
	 * Backend 헤더를 사용하여 오브젝트를 다운로드할 수 있는지 확인
	 */
	public void testGetObject() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 2);
		var key = "testGetObject";
		var content = "test content";

		// 일반 클라이언트로 업로드
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));

		// Backend 클라이언트로 다운로드
		var response = backendClient.getObject(g -> g.bucket(bucketName).key(key));
		var body = getBody(response);
		assertEquals(content, body);
	}

	/**
	 * Backend 헤더를 사용하여 오브젝트를 삭제할 수 있는지 확인
	 */
	public void testDeleteObject() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 3);
		var key = "testDeleteObject";
		var content = "test content";

		// 일반 클라이언트로 업로드
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));

		// Backend 클라이언트로 삭제
		var response = backendClient.deleteObject(d -> d.bucket(bucketName).key(key));
		assertEquals(204, response.sdkHttpResponse().statusCode());

		// 일반 클라이언트로 오브젝트 목록 확인
		var listResponse = client.listObjectsV2(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.contents().size());
	}

	/**
	 * Backend 헤더를 사용하여 오브젝트를 복사할 수 있는지 확인
	 */
	public void testCopyObject() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var sourceBucket = createBucket(client, 4);
		var targetBucket = createBucket(client, 4);
		var sourceKey = "sourceKey";
		var targetKey = "targetKey";
		var content = "test content";

		// 일반 클라이언트로 소스 오브젝트 업로드
		client.putObject(p -> p.bucket(sourceBucket).key(sourceKey), RequestBody.fromString(content));

		// Backend 클라이언트로 복사
		var response = backendClient.copyObject(c -> c
				.sourceBucket(sourceBucket)
				.sourceKey(sourceKey)
				.destinationBucket(targetBucket)
				.destinationKey(targetKey));
		assertEquals(200, response.sdkHttpResponse().statusCode());

		// 일반 클라이언트로 타겟 오브젝트 확인
		var getResponse = client.getObject(g -> g.bucket(targetBucket).key(targetKey));
		var body = getBody(getResponse);
		assertEquals(content, body);
	}

	/**
	 * Backend 헤더를 사용하여 멀티파트 업로드를 수행할 수 있는지 확인
	 */
	public void testMultipartUpload() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 5);
		var key = "testMultipartUpload";
		var size = 10 * MainData.MB;

		// Backend 클라이언트로 멀티파트 업로드
		var uploadData = setupMultipartUpload(backendClient, bucketName, key, size, DEFAULT_PART_SIZE);
		var completeResponse = backendClient
				.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
						.multipartUpload(p -> p.parts(uploadData.parts)));
		var versionId = completeResponse.versionId();

		// 일반 클라이언트로 확인
		var response = client.headObject(h -> h.bucket(bucketName).key(key).versionId(versionId));
		assertEquals(size, response.contentLength());

		checkContentUsingRange(bucketName, key, uploadData.getBody(), MainData.MB);
	}

	/**
	 * Backend 헤더를 사용하여 오브젝트 ACL을 설정할 수 있는지 확인
	 */
	public void testPutObjectAcl() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucketCannedAcl(client, 6);
		var key = "testPutObjectAcl";
		var content = "test content";

		// 일반 클라이언트로 업로드
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));

		// Backend 클라이언트로 ACL 설정
		var response = backendClient.putObjectAcl(p -> p.bucket(bucketName).key(key).acl(ObjectCannedACL.PUBLIC_READ));
		assertEquals(200, response.sdkHttpResponse().statusCode());

		// 일반 클라이언트로 ACL 확인
		var aclResponse = client.getObjectAcl(g -> g.bucket(bucketName).key(key));
		assertEquals(2, aclResponse.grants().size());
	}

	/**
	 * Backend 헤더를 사용하여 오브젝트 ACL을 조회할 수 있는지 확인
	 */
	public void testGetObjectAcl() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucketCannedAcl(client, 7);
		var key = "testGetObjectAcl";
		var content = "test content";

		// 일반 클라이언트로 업로드 및 ACL 설정
		client.putObject(p -> p.bucket(bucketName).key(key).acl(ObjectCannedACL.PUBLIC_READ),
				RequestBody.fromString(content));

		// Backend 클라이언트로 ACL 조회
		var response = backendClient.getObjectAcl(g -> g.bucket(bucketName).key(key));
		assertEquals(2, response.grants().size());
	}

	/**
	 * Backend 헤더를 사용하여 오브젝트 태그를 설정할 수 있는지 확인
	 */
	public void testPutObjectTagging() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 8);
		var key = "testPutObjectTagging";
		var content = "test content";

		// 일반 클라이언트로 업로드
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));

		// Backend 클라이언트로 태그 설정
		var tag = Tag.builder().key("test-key").value("testValue").build();
		var tagging = Tagging.builder().tagSet(tag).build();
		var response = backendClient.putObjectTagging(p -> p.bucket(bucketName).key(key).tagging(tagging));
		assertEquals(200, response.sdkHttpResponse().statusCode());

		// 일반 클라이언트로 태그 확인
		var getResponse = client.getObjectTagging(g -> g.bucket(bucketName).key(key));
		assertEquals(1, getResponse.tagSet().size());
		assertEquals("test-key", getResponse.tagSet().get(0).key());
		assertEquals("testValue", getResponse.tagSet().get(0).value());
	}

	/**
	 * Backend 헤더를 사용하여 오브젝트 태그를 조회할 수 있는지 확인
	 */
	public void testGetObjectTagging() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 9);
		var key = "testGetObjectTagging";
		var content = "test content";
		var tag = Tag.builder().key("test-key").value("testValue").build();

		// 일반 클라이언트로 업로드 및 태그 설정
		var tagging = Tagging.builder().tagSet(tag).build();
		client.putObject(p -> p.bucket(bucketName).key(key).tagging(tagging), RequestBody.fromString(content));

		// Backend 클라이언트로 태그 조회
		var response = backendClient.getObjectTagging(g -> g.bucket(bucketName).key(key));
		assertEquals(1, response.tagSet().size());
		assertEquals("test-key", response.tagSet().get(0).key());
		assertEquals("testValue", response.tagSet().get(0).value());
	}

	/**
	 * Backend 헤더를 사용하여 오브젝트 태그를 삭제할 수 있는지 확인
	 */
	public void testDeleteObjectTagging() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 10);
		var key = "testDeleteObjectTagging";
		var content = "test content";
		var tag = Tag.builder().key("test-key").value("testValue").build();

		// 일반 클라이언트로 업로드 및 태그 설정
		var tagging = Tagging.builder().tagSet(tag).build();
		client.putObject(p -> p.bucket(bucketName).key(key).tagging(tagging), RequestBody.fromString(content));

		// Backend 클라이언트로 태그 삭제
		var response = backendClient.deleteObjectTagging(d -> d.bucket(bucketName).key(key));
		assertEquals(204, response.sdkHttpResponse().statusCode());

		// 일반 클라이언트로 태그 확인
		var getResponse = client.getObjectTagging(g -> g.bucket(bucketName).key(key));
		assertEquals(0, getResponse.tagSet().size());
	}

	/**
	 * [Versioning] PutObject가 정상 동작하는지 확인
	 */
	public void testPutObjectVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 11);
		var key = "testPutObjectVersioning";
		var content = "test content";

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// Backend 클라이언트로 업로드
		var response = backendClient.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
		assertEquals(200, response.sdkHttpResponse().statusCode());

		// 일반 클라이언트로 다운로드하여 확인
		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		var body = getBody(getResponse);
		assertEquals(content, body);
	}

	/**
	 * [Versioning] PutObject 버전 정보 추가시 정상 동작 확인
	 */
	public void testPutObjectVersioningWithVersionId() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 12);
		var key = "testPutObjectVersioningWithVersionIdSource";
		var key2 = "testPutObjectVersioningWithVersionIdTarget";
		var content = "test content";
		var content2 = "test content2";

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
		var versionId = putResponse.versionId();

		// Backend 클라이언트로 업로드
		var response = backendClient.putObject(
				p -> p.bucket(bucketName).key(key2)
						.overrideConfiguration(o -> o
								.putHeader(BackendHeaders.IFS_VERSION_ID, versionId)
								.putHeader(BackendHeaders.KSAN_VERSION_ID, versionId)),
				RequestBody.fromString(content2));
		assertEquals(200, response.sdkHttpResponse().statusCode());

		// 일반 클라이언트로 다운로드하여 버전 정보가 일치하는지 확인
		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key2).versionId(versionId));
		var body = getBody(getResponse);
		assertEquals(content2, body);
		assertEquals(versionId, getResponse.response().versionId());
	}

	/**
	 * [Versioning] GetObject가 정상 동작하는지 확인
	 */
	public void testGetObjectVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 13);
		var key = "testGetObjectVersioning";
		var content = "test content";

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
		var versionId = putResponse.versionId();

		// Backend 클라이언트로 다운로드
		var response = backendClient.getObject(g -> g.bucket(bucketName).key(key).versionId(versionId));
		var body = getBody(response);
		assertEquals(content, body);
	}

	/**
	 * [Versioning] DeleteObject가 정상 동작하는지 확인
	 */
	public void testDeleteObjectVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 14);
		var key = "testDeleteObjectVersioning";
		var content = "test content";

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
		var versionId = putResponse.versionId();

		// Backend 클라이언트로 삭제 (삭제 마커 생성)
		var response = backendClient.deleteObject(d -> d.bucket(bucketName).key(key));
		assertEquals(204, response.sdkHttpResponse().statusCode());

		// 일반 클라이언트로 버전 목록 확인 (삭제 마커가 생성됨)
		var listResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(1, listResponse.deleteMarkers().size());

		// Backend 클라이언트로 버전 포함하여 삭제
		var deleteResponse = backendClient.deleteObject(d -> d.bucket(bucketName).key(key).versionId(versionId));
		assertEquals(204, deleteResponse.sdkHttpResponse().statusCode());

		// 일반 클라이언트로 버전 목록 확인
		listResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.versions().size());
		assertEquals(1, listResponse.deleteMarkers().size());
	}

	/**
	 * [Versioning] DeleteObjects가 정상 동작하는지 확인
	 */
	public void testDeleteObjectsVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 15);
		var methodName = "testDeleteObjectsVersioning";
		var keyNames = java.util.List.of(
				methodName + "-0",
				methodName + "-1",
				methodName + "-2",
				methodName + "-3",
				methodName + "-4");
		var content = "test content";

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 5개의 파일을 일반 클라이언트로 업로드
		var versionIds = new java.util.HashMap<String, String>();
		for (var key : keyNames) {
			var putResponse = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
			versionIds.put(key, putResponse.versionId());
		}

		// Backend 클라이언트로 DeleteObjects 삭제 (삭제 마커 생성)
		var objectList = getKeyVersions(keyNames);
		var deleteResponse = backendClient.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList)));
		assertEquals(5, deleteResponse.deleted().size());

		// 일반 클라이언트로 버전 목록 확인 (삭제 마커가 생성됨)
		var listResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(5, listResponse.deleteMarkers().size());
		assertEquals(5, listResponse.versions().size());

		// Backend 클라이언트로 버전 정보 포함하여 DeleteObjects로 삭제
		var deleteList = new java.util.ArrayList<software.amazon.awssdk.services.s3.model.ObjectIdentifier>();

		// 모든 버전을 삭제 리스트에 추가
		for (var version : listResponse.versions()) {
			deleteList.add(software.amazon.awssdk.services.s3.model.ObjectIdentifier.builder()
					.key(version.key())
					.versionId(version.versionId())
					.build());
		}

		// 모든 삭제 마커를 삭제 리스트에 추가
		for (var deleteMarker : listResponse.deleteMarkers()) {
			deleteList.add(software.amazon.awssdk.services.s3.model.ObjectIdentifier.builder()
					.key(deleteMarker.key())
					.versionId(deleteMarker.versionId())
					.build());
		}

		var finalDeleteResponse = backendClient
				.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(deleteList)));
		assertEquals(10, finalDeleteResponse.deleted().size());

		// 일반 클라이언트로 버전 목록 확인 (모두 삭제됨)
		listResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.versions().size());
		assertEquals(0, listResponse.deleteMarkers().size());
	}

	/**
	 * [Versioning] HeadObject가 정상 동작하는지 확인
	 */
	public void testHeadObjectVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 16);
		var key = "testHeadObjectVersioning";
		var content = "test content";

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
		var versionId = putResponse.versionId();

		// Backend 클라이언트로 헤더 조회
		var response = backendClient.headObject(h -> h.bucket(bucketName).key(key).versionId(versionId));
		assertEquals(200, response.sdkHttpResponse().statusCode());
		assertEquals(content.length(), response.contentLength());
		assertEquals(versionId, response.versionId());
	}

	/**
	 * [Versioning] CopyObject가 정상 동작하는지 확인
	 */
	public void testCopyObjectVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var sourceBucket = createBucket(client, 17);
		var targetBucket = createBucket(client, 17);
		var sourceKey = "sourceKey";
		var sourceKey2 = "sourceKey2";
		var targetKey = "targetKey";
		var content = "test content";

		// 소스 버킷에 버저닝 활성화
		checkConfigureVersioningRetry(sourceBucket, BucketVersioningStatus.ENABLED);
		// 타겟 버킷에 버저닝 활성화
		checkConfigureVersioningRetry(targetBucket, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 소스 오브젝트 업로드 및 복사
		var putResponse = client.putObject(p -> p.bucket(sourceBucket).key(sourceKey), RequestBody.fromString(content));
		var sourceVid = putResponse.versionId();

		var copyResponse = client.copyObject(c -> c
				.sourceBucket(sourceBucket)
				.sourceKey(sourceKey)
				.sourceVersionId(sourceVid)
				.destinationBucket(sourceBucket)
				.destinationKey(sourceKey2));
		var targetVid = copyResponse.versionId();

		// Backend 클라이언트로 복사
		backendClient.copyObject(c -> c
				.sourceBucket(sourceBucket)
				.sourceKey(sourceKey2)
				.destinationBucket(targetBucket)
				.destinationKey(targetKey)
				.sourceVersionId(targetVid)
				.overrideConfiguration(o -> o
						.putHeader(BackendHeaders.IFS_VERSION_ID, targetVid)
						.putHeader(BackendHeaders.KSAN_VERSION_ID, targetVid)));

		// 일반 클라이언트로 타겟 오브젝트 확인
		var getResponse = client.getObject(g -> g.bucket(targetBucket).key(targetKey));
		var body = getBody(getResponse);
		assertEquals(content, body);
		assertEquals(targetVid, getResponse.response().versionId());
	}

	/**
	 * [Versioning] MultipartUpload가 정상 동작하는지 확인
	 */
	public void testMultipartUploadVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 18);
		var key = "testMultipartUploadVersioning";
		var size = 10 * MainData.MB;

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// Backend 클라이언트로 멀티파트 업로드
		var uploadData = setupMultipartUpload(backendClient, bucketName, key, size, DEFAULT_PART_SIZE);
		var completeResponse = backendClient
				.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
						.multipartUpload(p -> p.parts(uploadData.parts)));
		var versionId = completeResponse.versionId();

		// 일반 클라이언트로 확인
		var response = client.headObject(h -> h.bucket(bucketName).key(key).versionId(versionId));
		assertEquals(size, response.contentLength());

		checkContentUsingRange(bucketName, key, uploadData.getBody(), MainData.MB);
	}

	/**
	 * [Versioning] PutObjectAcl가 정상 동작하는지 확인
	 */
	public void testPutObjectAclVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucketCannedAcl(client, 19);
		var key = "testPutObjectAclVersioning";
		var content = "test content";

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
		var versionId = putResponse.versionId();

		// Backend 클라이언트로 ACL 설정
		var response = backendClient
				.putObjectAcl(p -> p.bucket(bucketName).key(key).versionId(versionId).acl(ObjectCannedACL.PUBLIC_READ));
		assertEquals(200, response.sdkHttpResponse().statusCode());

		// 일반 클라이언트로 ACL 확인
		var aclResponse = client.getObjectAcl(g -> g.bucket(bucketName).key(key).versionId(versionId));
		assertEquals(2, aclResponse.grants().size());
	}

	/**
	 * [Versioning] GetObjectAcl가 정상 동작하는지 확인
	 */
	public void testGetObjectAclVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucketCannedAcl(client, 20);
		var key = "testGetObjectAclVersioning";
		var content = "test content";

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드 및 ACL 설정
		client.putObject(p -> p.bucket(bucketName).key(key).acl(ObjectCannedACL.PUBLIC_READ),
				RequestBody.fromString(content));

		// Backend 클라이언트로 ACL 조회
		var response = backendClient.getObjectAcl(g -> g.bucket(bucketName).key(key));
		assertEquals(2, response.grants().size());
	}

	/**
	 * [Versioning] PutObjectTagging가 정상 동작하는지 확인
	 */
	public void testPutObjectTaggingVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 21);
		var key = "testPutObjectTaggingVersioning";
		var content = "test content";

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));

		// Backend 클라이언트로 태그 설정
		var tag = Tag.builder().key("test-key").value("testValue").build();
		var tagging = Tagging.builder().tagSet(tag).build();
		var response = backendClient.putObjectTagging(p -> p.bucket(bucketName).key(key).tagging(tagging));
		assertEquals(200, response.sdkHttpResponse().statusCode());

		// 일반 클라이언트로 태그 확인
		var getResponse = client.getObjectTagging(g -> g.bucket(bucketName).key(key));
		assertEquals(1, getResponse.tagSet().size());
		assertEquals("test-key", getResponse.tagSet().get(0).key());
		assertEquals("testValue", getResponse.tagSet().get(0).value());
	}

	/**
	 * [Versioning] GetObjectTagging가 정상 동작하는지 확인
	 */
	public void testGetObjectTaggingVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 22);
		var key = "testGetObjectTaggingVersioning";
		var content = "test content";
		var tag = Tag.builder().key("test-key").value("testValue").build();

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드 및 태그 설정
		var tagging = Tagging.builder().tagSet(tag).build();
		client.putObject(p -> p.bucket(bucketName).key(key).tagging(tagging), RequestBody.fromString(content));

		// Backend 클라이언트로 태그 조회
		var response = backendClient.getObjectTagging(g -> g.bucket(bucketName).key(key));
		assertEquals(1, response.tagSet().size());
		assertEquals("test-key", response.tagSet().get(0).key());
		assertEquals("testValue", response.tagSet().get(0).value());
	}

	/**
	 * [Versioning] DeleteObjectTagging가 정상 동작하는지 확인
	 */
	public void testDeleteObjectTaggingVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 23);
		var key = "testDeleteObjectTaggingVersioning";
		var content = "test content";
		var tag = Tag.builder().key("test-key").value("testValue").build();

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드 및 태그 설정
		var tagging = Tagging.builder().tagSet(tag).build();
		client.putObject(p -> p.bucket(bucketName).key(key).tagging(tagging), RequestBody.fromString(content));

		// Backend 클라이언트로 태그 삭제
		var response = backendClient.deleteObjectTagging(d -> d.bucket(bucketName).key(key));
		assertEquals(204, response.sdkHttpResponse().statusCode());

		// 일반 클라이언트로 태그 확인
		var getResponse = client.getObjectTagging(g -> g.bucket(bucketName).key(key));
		assertEquals(0, getResponse.tagSet().size());
	}

	/**
	 * [Versioning] PutObjectRetention가 정상 동작하는지 확인
	 */
	public void testPutObjectRetentionVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = getNewBucketName(24);
		var key = "testPutObjectRetentionVersioning";
		var content = "test content";

		// 버킷 생성
		client.createBucket(c -> c.bucket(bucketName).objectLockEnabledForBucket(true));

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));

		// Backend 클라이언트로 보존 설정
		var retainUntilDate = getExpiredDate(Instant.now(), 1);
		var response = backendClient.putObjectRetention(p -> p.bucket(bucketName).key(key)
				.retention(r -> r.mode(ObjectLockRetentionMode.GOVERNANCE).retainUntilDate(retainUntilDate))
				.bypassGovernanceRetention(true));
		assertEquals(200, response.sdkHttpResponse().statusCode());

		client.deleteObject(
				d -> d.bucket(bucketName).key(key).versionId(putResponse.versionId()).bypassGovernanceRetention(true));
	}

	/**
	 * [Versioning] GetObjectRetention가 정상 동작하는지 확인
	 */
	public void testGetObjectRetentionVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = getNewBucketName(25);
		var key = "testGetObjectRetentionVersioning";
		var content = "test content";

		// 버킷 생성
		client.createBucket(c -> c.bucket(bucketName).objectLockEnabledForBucket(true));

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));

		// Backend 클라이언트로 보존 설정 조회
		// Object Lock이 활성화되지 않은 경우 예외 발생
		assertThrows(AwsServiceException.class,
				() -> backendClient.getObjectRetention(g -> g.bucket(bucketName).key(key)));
	}

	/**
	 * [Versioning] PutObjectRetention 후 GetObjectRetention으로 조회가 정상 동작하는지 확인
	 */
	public void testPutAndGetObjectRetentionVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = getNewBucketName(26);
		var key = "testPutAndGetObjectRetentionVersioning";
		var content = "test content";

		// 버킷 생성
		client.createBucket(c -> c.bucket(bucketName).objectLockEnabledForBucket(true));

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));

		// Backend 클라이언트로 보존 설정
		var retainUntilDate = getExpiredDate(Instant.now(), 1);
		var putRetentionResponse = backendClient.putObjectRetention(p -> p.bucket(bucketName).key(key)
				.retention(r -> r.mode(ObjectLockRetentionMode.GOVERNANCE).retainUntilDate(retainUntilDate))
				.bypassGovernanceRetention(true));
		assertEquals(200, putRetentionResponse.sdkHttpResponse().statusCode());

		// Backend 클라이언트로 보존 설정 조회
		var getRetentionResponse = backendClient.getObjectRetention(g -> g.bucket(bucketName).key(key));
		assertEquals(200, getRetentionResponse.sdkHttpResponse().statusCode());
		assertEquals(ObjectLockRetentionMode.GOVERNANCE, getRetentionResponse.retention().mode());
		assertEquals(retainUntilDate, getRetentionResponse.retention().retainUntilDate());

		// 정리
		client.deleteObject(
				d -> d.bucket(bucketName).key(key).versionId(putResponse.versionId()).bypassGovernanceRetention(true));
	}

	/**
	 * PutObject 복제가 정상 동작하는지 확인
	 */
	public void testPutObjectReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var sourceBucketName = createBucket(client, 27);
		var targetBucketName = createBucket(client, 27);
		var key = "testBackendReplication";
		var content = "test content";

		// 버저닝 활성화
		checkConfigureVersioningRetry(sourceBucketName, BucketVersioningStatus.ENABLED);
		checkConfigureVersioningRetry(targetBucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(sourceBucketName).key(key), RequestBody.fromString(content));
		var versionId = putResponse.versionId();

		// Backend 클라이언트로 복사
		backendPutObject(backendClient, sourceBucketName, key, targetBucketName, key, versionId);

		// 일반 클라이언트로 확인
		var getResponse = client.getObject(g -> g.bucket(targetBucketName).key(key));
		var body = getBody(getResponse);
		assertEquals(content, body);
		assertEquals(versionId, getResponse.response().versionId());
		// 복제본은 REPLICA 로 표시되고 원본의 수정 시각을 그대로 갖는다
		assertEquals(ReplicationStatus.REPLICA, getResponse.response().replicationStatus());
		var sourceResponse = client.headObject(h -> h.bucket(sourceBucketName).key(key).versionId(versionId));
		assertEquals(sourceResponse.lastModified(), getResponse.response().lastModified());
	}

	/**
	 * PutObject 태그가 복제되는지 확인
	 */
	public void testPutObjectWithTaggingReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var sourceBucketName = createBucket(client, 28);
		var targetBucketName = createBucket(client, 28);
		var key = "testBackendReplicationTagging";
		var content = "test content";
		var tagging = Tagging.builder().tagSet(Tag.builder().key("test-key").value("testValue").build()).build();

		// 버저닝 활성화
		checkConfigureVersioningRetry(sourceBucketName, BucketVersioningStatus.ENABLED);
		checkConfigureVersioningRetry(targetBucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(sourceBucketName).key(key).tagging(tagging),
				RequestBody.fromString(content));
		var versionId = putResponse.versionId();

		// Backend 클라이언트로 복사
		backendPutObject(backendClient, sourceBucketName, key, targetBucketName, key, versionId);

		// 일반 클라이언트로 확인
		var getResponse = client.getObject(g -> g.bucket(targetBucketName).key(key));
		var body = getBody(getResponse);
		assertEquals(content, body);
		assertEquals(versionId, getResponse.response().versionId());

		var tagResponse = client.getObjectTagging(g -> g.bucket(targetBucketName).key(key));
		tagCompare(tagging.tagSet(), tagResponse.tagSet());
	}

	/**
	 * PutObject 헤더와 메타데이터가 복제되는지 확인
	 */
	public void testPutObjectWithMetadataReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var sourceBucketName = createBucket(client, 29);
		var targetBucketName = createBucket(client, 29);
		var key = "testBackendReplicationMetadata";
		var content = "test content";
		var metadata = new HashMap<String, String>();
		metadata.put("test-key", "testValue");

		// 버저닝 활성화
		checkConfigureVersioningRetry(sourceBucketName, BucketVersioningStatus.ENABLED);
		checkConfigureVersioningRetry(targetBucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(sourceBucketName).key(key).metadata(metadata),
				RequestBody.fromString(content));
		var versionId = putResponse.versionId();

		// Backend 클라이언트로 복사
		backendPutObject(backendClient, sourceBucketName, key, targetBucketName, key, versionId);

		// 일반 클라이언트로 확인
		var getResponse = client.getObject(g -> g.bucket(targetBucketName).key(key));
		var body = getBody(getResponse);
		assertEquals(content, body);
		assertEquals(versionId, getResponse.response().versionId());
		assertEquals(metadata, getResponse.response().metadata());
	}

	/**
	 * CopyObject 복제가 정상 동작하는지 확인
	 */
	public void testCopyObjectReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucket = createBucket(client, 30);
		var sourceKey = "sourceKey";
		var sourceKey2 = "sourceKey2";
		var targetKey = "targetKey";
		var content = "test content";

		// 버킷에 버저닝 활성화
		checkConfigureVersioningRetry(bucket, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 소스 오브젝트 업로드 및 복사
		var putResponse = client.putObject(p -> p.bucket(bucket).key(sourceKey), RequestBody.fromString(content));
		var sourceVid = putResponse.versionId();

		var copyResponse = client.copyObject(c -> c
				.sourceBucket(bucket)
				.sourceKey(sourceKey)
				.sourceVersionId(sourceVid)
				.destinationBucket(bucket)
				.destinationKey(sourceKey2));
		var targetVid = copyResponse.versionId();

		// Backend 클라이언트로 복사
		backendCopyObject(backendClient, bucket, sourceKey2, bucket, targetKey, targetVid, targetVid);

		// 일반 클라이언트로 타겟 오브젝트 확인
		var getResponse = client.getObject(g -> g.bucket(bucket).key(targetKey));
		var body = getBody(getResponse);
		assertEquals(content, body);
		assertEquals(targetVid, getResponse.response().versionId());
	}

	/**
	 * CopyObject 태그가 복제되는지 확인
	 */
	public void testCopyObjectWithTaggingReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucket = createBucket(client, 31);
		var sourceKey = "sourceKey";
		var sourceKey2 = "sourceKey2";
		var targetKey = "targetKey";
		var content = "test content";
		var tagging = Tagging.builder().tagSet(Tag.builder().key("test-key").value("testValue").build()).build();

		// 버킷에 버저닝 활성화
		checkConfigureVersioningRetry(bucket, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 소스 오브젝트 업로드 및 복사
		var putResponse = client.putObject(p -> p.bucket(bucket).key(sourceKey).tagging(tagging),
				RequestBody.fromString(content));
		var sourceVid = putResponse.versionId();

		var copyResponse = client.copyObject(c -> c
				.sourceBucket(bucket)
				.sourceKey(sourceKey)
				.sourceVersionId(sourceVid)
				.destinationBucket(bucket)
				.destinationKey(sourceKey2));
		var targetVid = copyResponse.versionId();

		// Backend 클라이언트로 복사
		backendCopyObject(backendClient, bucket, sourceKey2, bucket, targetKey, targetVid, targetVid);

		// 일반 클라이언트로 타겟 오브젝트 확인
		var getResponse = client.getObject(g -> g.bucket(bucket).key(targetKey));
		var body = getBody(getResponse);
		assertEquals(content, body);
		assertEquals(targetVid, getResponse.response().versionId());

		var tagResponse = client.getObjectTagging(g -> g.bucket(bucket).key(targetKey));
		tagCompare(tagging.tagSet(), tagResponse.tagSet());
	}

	/**
	 * CopyObject 헤더와 메타데이터가 복제되는지 확인
	 */
	public void testCopyObjectWithMetadataReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucket = createBucket(client, 32);
		var sourceKey = "sourceKey";
		var sourceKey2 = "sourceKey2";
		var targetKey = "targetKey";
		var content = "test content";
		var metadata = new HashMap<String, String>();
		metadata.put("test-key", "testValue");

		// 버킷에 버저닝 활성화
		checkConfigureVersioningRetry(bucket, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 소스 오브젝트 업로드 및 복사
		var putResponse = client.putObject(p -> p.bucket(bucket).key(sourceKey).metadata(metadata),
				RequestBody.fromString(content));
		var sourceVid = putResponse.versionId();

		var copyResponse = client.copyObject(c -> c
				.sourceBucket(bucket)
				.sourceKey(sourceKey)
				.sourceVersionId(sourceVid)
				.destinationBucket(bucket)
				.destinationKey(sourceKey2));
		var targetVid = copyResponse.versionId();

		// Backend 클라이언트로 복사
		backendCopyObject(backendClient, bucket, sourceKey2, bucket, targetKey, targetVid, targetVid);

		// 일반 클라이언트로 타겟 오브젝트 확인
		var getResponse = client.getObject(g -> g.bucket(bucket).key(targetKey));
		var body = getBody(getResponse);
		assertEquals(content, body);
		assertEquals(targetVid, getResponse.response().versionId());
		assertEquals(metadata, getResponse.response().metadata());
	}

	/**
	 * CopyObject 메타데이터가 Replace되었을 경우 복제되는지 확인
	 */
	public void testCopyObjectMetadataReplaceReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucket = createBucket(client, 33);
		var sourceKey = "sourceKey";
		var sourceKey2 = "sourceKey2";
		var targetKey = "targetKey";
		var content = "test content";
		var metadata = new HashMap<String, String>();
		metadata.put("test-key", "testValue");
		var metadata2 = new HashMap<String, String>();
		metadata2.put("test-key2", "testValue2");

		// 버킷에 버저닝 활성화
		checkConfigureVersioningRetry(bucket, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 소스 오브젝트 업로드 및 복사
		var putResponse = client.putObject(p -> p.bucket(bucket).key(sourceKey).metadata(metadata),
				RequestBody.fromString(content));
		var sourceVid = putResponse.versionId();

		var copyResponse = client.copyObject(c -> c
				.sourceBucket(bucket)
				.sourceKey(sourceKey)
				.sourceVersionId(sourceVid)
				.destinationBucket(bucket)
				.destinationKey(sourceKey2)
				.metadata(metadata2)
				.metadataDirective(MetadataDirective.REPLACE));
		var targetVid = copyResponse.versionId();

		// Backend 클라이언트로 복사
		backendCopyObject(backendClient, bucket, sourceKey2, bucket, targetKey, targetVid, targetVid);

		// 일반 클라이언트로 타겟 오브젝트 확인
		var getResponse = client.getObject(g -> g.bucket(bucket).key(targetKey));
		var body = getBody(getResponse);
		assertEquals(content, body);
		assertEquals(targetVid, getResponse.response().versionId());
		assertEquals(metadata2, getResponse.response().metadata());
	}

	/**
	 * MultipartUpload 복제가 정상 동작하는지 확인
	 */
	public void testMultipartUploadReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 34);
		var sourceKey = "testMultipartUploadReplicationSource";
		var targetKey = "testMultipartUploadReplicationTarget";

		var size = 10 * MainData.MB;

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 멀티파트 업로드
		var uploadData = setupMultipartUpload(client, bucketName, sourceKey, size, DEFAULT_PART_SIZE);
		var completeResponse = client
				.completeMultipartUpload(c -> c.bucket(bucketName).key(sourceKey).uploadId(uploadData.uploadId)
						.multipartUpload(p -> p.parts(uploadData.parts)));
		var versionId = completeResponse.versionId();

		// Backend 클라이언트로 멀티파트 업로드
		backendMultipartUpload(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

		// 일반 클라이언트로 타겟 오브젝트 확인
		var getResponse = client.headObject(g -> g.bucket(bucketName).key(targetKey).versionId(versionId));
		assertEquals(size, getResponse.contentLength());
		assertEquals(versionId, getResponse.versionId());
		// 복제본은 REPLICA 로 표시된다
		assertEquals(ReplicationStatus.REPLICA, getResponse.replicationStatus());

		checkContentUsingRange(bucketName, targetKey, versionId, uploadData.getBody(), MainData.MB);
	}

	/**
	 * MultipartUpload 태그가 복제되는지 확인
	 */
	public void testMultipartUploadWithTaggingReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 35);
		var sourceKey = "testMultipartUploadTaggingReplicationSource";
		var targetKey = "testMultipartUploadTaggingReplicationTarget";

		var size = 10 * MainData.MB;
		var tagging = Tagging.builder().tagSet(Tag.builder().key("test-key").value("testValue").build()).build();

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 멀티파트 업로드 (태그 포함)
		var initUploadData = new MultipartUploadV2Data();
		var createResponse = client.createMultipartUpload(c -> c
				.bucket(bucketName)
				.key(sourceKey)
				.tagging(tagging));
		initUploadData.uploadId = createResponse.uploadId();
		var uploadData = multipartUpload(client, bucketName, sourceKey, size, DEFAULT_PART_SIZE, initUploadData);

		var completeResponse = client
				.completeMultipartUpload(c -> c.bucket(bucketName).key(sourceKey).uploadId(uploadData.uploadId)
						.multipartUpload(p -> p.parts(uploadData.parts)));
		var versionId = completeResponse.versionId();

		// 일반 클라이언트로 태그 확인
		var tagResponse = client.getObjectTagging(g -> g.bucket(bucketName).key(sourceKey));
		tagCompare(tagging.tagSet(), tagResponse.tagSet());

		// Backend 클라이언트로 멀티파트 업로드
		backendMultipartUpload(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

		// 일반 클라이언트로 타겟 오브젝트 확인
		var getResponse = client.headObject(g -> g.bucket(bucketName).key(targetKey).versionId(versionId));
		assertEquals(size, getResponse.contentLength());
		assertEquals(versionId, getResponse.versionId());

		// 태그 확인
		tagResponse = client.getObjectTagging(g -> g.bucket(bucketName).key(targetKey));
		tagCompare(tagging.tagSet(), tagResponse.tagSet());

		checkContentUsingRange(bucketName, targetKey, versionId, uploadData.getBody(), MainData.MB);
	}

	/**
	 * MultipartUpload 헤더와 메타데이터가 복제되는지 확인
	 */
	public void testMultipartUploadWithMetadataReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 36);
		var sourceKey = "testMultipartUploadMetadataReplicationSource";
		var targetKey = "testMultipartUploadMetadataReplicationTarget";

		var size = 10 * MainData.MB;
		var metadata = new HashMap<String, String>();
		metadata.put("test-key", "testValue");

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 멀티파트 업로드 (메타데이터 포함)
		var uploadData = setupMultipartUpload(client, bucketName, sourceKey, size, DEFAULT_PART_SIZE, metadata);
		var completeResponse = client
				.completeMultipartUpload(c -> c.bucket(bucketName).key(sourceKey).uploadId(uploadData.uploadId)
						.multipartUpload(p -> p.parts(uploadData.parts)));
		var versionId = completeResponse.versionId();

		// 일반 클라이언트로 메타데이터 확인
		var metadataResponse = client.headObject(g -> g.bucket(bucketName).key(sourceKey));
		assertEquals(metadata, metadataResponse.metadata());

		// Backend 클라이언트로 멀티파트 업로드
		backendMultipartUpload(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

		// 일반 클라이언트로 타겟 오브젝트 확인
		var getResponse = client.headObject(g -> g.bucket(bucketName).key(targetKey).versionId(versionId));
		assertEquals(size, getResponse.contentLength());
		assertEquals(versionId, getResponse.versionId());
		assertEquals(metadata, getResponse.metadata());

		checkContentUsingRange(bucketName, targetKey, versionId, uploadData.getBody(), MainData.MB);
	}

	/**
	 * PutObjectAcl 복제가 정상 동작하는지 확인
	 */
	public void testPutObjectAclReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucketCannedAcl(client, 37);
		var sourceKey = "testPutObjectAclReplicationSource";
		var targetKey = "testPutObjectAclReplicationTarget";
		var content = "test content";

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(bucketName).key(sourceKey), RequestBody.fromString(content));
		var versionId = putResponse.versionId();

		// 일반 클라이언트로 ACL 변경
		client.putObjectAcl(p -> p.bucket(bucketName).key(sourceKey).acl(ObjectCannedACL.PUBLIC_READ));

		// Backend 클라이언트로 복사
		backendPutObject(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

		// Backend 클라이언트로 ACL 설정
		backendPutObjectAcl(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

		// 일반 클라이언트로 복제 확인
		var getResponse = client.getObject(g -> g.bucket(bucketName).key(targetKey));
		var body = getBody(getResponse);
		assertEquals(content, body);
		assertEquals(versionId, getResponse.response().versionId());

		// ACL 확인
		var aclResponse = client.getObjectAcl(g -> g.bucket(bucketName).key(targetKey));
		assertEquals(2, aclResponse.grants().size());
		checkAcl(createPublicAcl(Permission.READ), aclResponse);
	}

	/**
	 * putObjectTagging 복제가 정상 동작하는지 확인
	 */
	public void testPutObjectTaggingReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 38);
		var sourceKey = "testPutObjectTaggingReplicationSource";
		var targetKey = "testPutObjectTaggingReplicationTarget";
		var content = "test content";
		var tagging = Tagging.builder().tagSet(Tag.builder().key("test-key").value("testValue").build()).build();

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(bucketName).key(sourceKey).tagging(tagging),
				RequestBody.fromString(content));
		var versionId = putResponse.versionId();

		// Backend 클라이언트로 복사
		backendPutObject(backendClient, bucketName, sourceKey, bucketName, targetKey,
				versionId);

		// Backend 클라이언트로 태그 설정
		backendPutObjectTagging(backendClient, bucketName, sourceKey, bucketName,
				targetKey, versionId);

		// 일반 클라이언트로 복제 확인
		var getResponse = client.getObject(g -> g.bucket(bucketName).key(targetKey));
		var body = getBody(getResponse);
		assertEquals(content, body);
		assertEquals(versionId, getResponse.response().versionId());

		// 태그 확인
		var tagResponse = client.getObjectTagging(g -> g.bucket(bucketName).key(targetKey));
		tagCompare(tagging.tagSet(), tagResponse.tagSet());
	}

	/**
	 * deleteObject 복제가 정상 동작하는지 확인
	 */
	public void testDeleteObjectReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 39);
		var sourceKey = "testDeleteObjectReplicationSource";
		var targetKey = "testDeleteObjectReplicationTarget";
		var content = "test content";

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(bucketName).key(sourceKey), RequestBody.fromString(content));
		var versionId = putResponse.versionId();

		// Backend 클라이언트로 복사
		backendPutObject(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

		// 일반 클라이언트로 삭제
		var deleteResponse = client.deleteObject(d -> d.bucket(bucketName).key(sourceKey));
		var markerVersionId = deleteResponse.versionId();

		// Backend 클라이언트로 삭제
		backendDeleteObject(backendClient, bucketName, targetKey, markerVersionId);

		// 일반 클라이언트로 DeleteMarker 확인
		var listResponse = client.listObjectVersions(l -> l.bucket(bucketName));

		assertEquals(2, listResponse.deleteMarkers().size());
		assertEquals(markerVersionId, listResponse.deleteMarkers().get(0).versionId());
		assertEquals(markerVersionId, listResponse.deleteMarkers().get(1).versionId());

		assertEquals(2, listResponse.versions().size());
		assertEquals(versionId, listResponse.versions().get(0).versionId());
		assertEquals(versionId, listResponse.versions().get(1).versionId());
	}

	/**
	 * deleteObjectTagging 복제가 정상 동작하는지 확인
	 */
	public void testDeleteObjectTaggingReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 40);
		var sourceKey = "testDeleteObjectTaggingReplicationSource";
		var targetKey = "testDeleteObjectTaggingReplicationTarget";
		var content = "test content";
		var tagging = Tagging.builder().tagSet(Tag.builder().key("test-key").value("testValue").build()).build();

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(bucketName).key(sourceKey), RequestBody.fromString(content));
		var versionId = putResponse.versionId();

		// Backend 클라이언트로 복사
		backendPutObject(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

		// 일반 클라이언트로 태그 설정
		client.putObjectTagging(p -> p.bucket(bucketName).key(sourceKey).tagging(tagging));

		// Backend 클라이언트로 태그 복사
		backendPutObjectTagging(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

		// 일반 클라이언트로 태그 확인
		var tagResponse = client.getObjectTagging(g -> g.bucket(bucketName).key(targetKey));
		tagCompare(tagging.tagSet(), tagResponse.tagSet());

		var tagResponse2 = client.getObjectTagging(g -> g.bucket(bucketName).key(sourceKey));
		tagCompare(tagging.tagSet(), tagResponse2.tagSet());

		// 일반 클라이언트로 태그 삭제
		client.deleteObjectTagging(d -> d.bucket(bucketName).key(targetKey));

		// Backend 클라이언트로 태그 삭제
		backendDeleteObjectTagging(backendClient, bucketName, targetKey, versionId);

		// 일반 클라이언트로 태그 확인
		var tagResponse3 = client.getObjectTagging(g -> g.bucket(bucketName).key(sourceKey));
		tagCompare(tagging.tagSet(), tagResponse3.tagSet());

		var tagResponse4 = client.getObjectTagging(g -> g.bucket(bucketName).key(targetKey));
		assertEquals(0, tagResponse4.tagSet().size());
	}

	/**
	 * [Versioning] Backend 헤더로 체크섬 값을 지정해 업로드하면 일반 업로드와 같이 체크섬이 저장되는지 확인
	 */
	public void testPutObjectChecksumVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 41);

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		for (var checksum : REPLICATION_CHECKSUMS) {
			var key = "client/" + checksum.name();
			var backendKey = "backend/" + checksum.name();
			var value = CheckSum.calculateChecksum(checksum, key);
			var backendValue = CheckSum.calculateChecksum(checksum, backendKey);

			// 대조군: 일반 클라이언트로 업로드하면 체크섬이 저장된다
			client.putObject(p -> {
				p.bucket(bucketName).key(key);
				CheckSum.setChecksum(p, checksum, value);
			}, RequestBody.fromString(key));
			checkStoredChecksum(client, bucketName, key, null, checksum, value);

			// Backend 클라이언트로 업로드
			backendClient.putObject(p -> {
				p.bucket(bucketName).key(backendKey);
				CheckSum.setChecksum(p, checksum, backendValue);
			}, RequestBody.fromString(backendKey));
			checkStoredChecksum(client, bucketName, backendKey, null, checksum, backendValue);
		}
	}

	/**
	 * [Versioning] 복제와 같이 원본 버전 ID와 체크섬 값을 지정해 Backend 헤더로 업로드하면 체크섬이 보존되는지 확인
	 */
	public void testPutObjectChecksumVersioningWithVersionId() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 42);

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		for (var checksum : REPLICATION_CHECKSUMS) {
			var sourceKey = "source/" + checksum.name();
			var targetKey = "target/" + checksum.name();
			var content = "test content";
			var value = CheckSum.calculateChecksum(checksum, content);

			// 일반 클라이언트로 업로드
			var putResponse = client.putObject(p -> {
				p.bucket(bucketName).key(sourceKey);
				CheckSum.setChecksum(p, checksum, value);
			}, RequestBody.fromString(content));
			var versionId = putResponse.versionId();
			checkStoredChecksum(client, bucketName, sourceKey, versionId, checksum, value);

			// Backend 클라이언트로 원본과 같은 버전 ID, 체크섬 값을 지정해 업로드
			backendClient.putObject(p -> {
				p.bucket(bucketName).key(targetKey)
						.overrideConfiguration(o -> o
								.putHeader(BackendHeaders.IFS_VERSION_ID, versionId)
								.putHeader(BackendHeaders.KSAN_VERSION_ID, versionId));
				CheckSum.setChecksum(p, checksum, value);
			}, RequestBody.fromString(content));
			checkStoredChecksum(client, bucketName, targetKey, versionId, checksum, value);
		}
	}

	/**
	 * [Versioning] Backend 헤더로 FULL_OBJECT 체크섬을 지정해 멀티파트 업로드하면 일반 업로드와 같이 체크섬이 저장되는지 확인
	 */
	public void testMultipartUploadChecksumVersioning() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 43);

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		for (var checksum : CheckSum.FULL_OBJECT_ALGORITHMS) {
			var key = "client/" + checksum.name();
			var backendKey = "backend/" + checksum.name();

			// 대조군: 일반 클라이언트로 업로드하면 체크섬이 저장된다
			var body = checksumMultipartUpload(client, bucketName, key, checksum);
			checkStoredChecksum(client, bucketName, key, null, checksum, CheckSum.calculateChecksum(checksum, body));

			// Backend 클라이언트로 업로드
			var backendBody = checksumMultipartUpload(backendClient, bucketName, backendKey, checksum);
			checkStoredChecksum(client, bucketName, backendKey, null, checksum,
					CheckSum.calculateChecksum(checksum, backendBody));
		}
	}

	/**
	 * FULL_OBJECT 체크섬을 지정해 파트 2개로 멀티파트 업로드하고 업로드한 본문을 반환
	 */
	String checksumMultipartUpload(S3Client client, String bucketName,
			String key, ChecksumAlgorithm checksum) {
		var uploadData = new MultipartUploadV2Data();
		var createResponse = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)
				.checksumType(ChecksumType.FULL_OBJECT).checksumAlgorithm(checksum));
		uploadData.uploadId = createResponse.uploadId();

		for (var part : Utils.generateRandomString(6 * MainData.MB, 5 * MainData.MB)) {
			uploadData.appendBody(part);
			var partResponse = client.uploadPart(u -> CheckSum.applyChecksum(u.bucket(bucketName).key(key)
					.uploadId(uploadData.uploadId).partNumber(uploadData.nextPartNumber()), checksum, part),
					RequestBody.fromString(part));
			uploadData.addPart(checksum, partResponse);
		}

		client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
				.checksumType(ChecksumType.FULL_OBJECT).multipartUpload(p -> p.parts(uploadData.parts)));
		return uploadData.getBody();
	}

	/**
	 * [Versioning] 복제기와 같이 원본 체크섬 헤더(객체 전체 값)를 멀티파트 시작 요청에 복사하고 파트를 다르게 나눠
	 * Backend 헤더로 업로드해도 성공하는지 확인 (COMPOSITE, FULL_OBJECT)
	 */
	public void testMultipartUploadChecksumReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 47);

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		for (var type : List.of(ChecksumType.COMPOSITE, ChecksumType.FULL_OBJECT)) {
			var algorithms = type == ChecksumType.COMPOSITE ? CheckSum.COMPOSITE_ALGORITHMS
					: CheckSum.FULL_OBJECT_ALGORITHMS;
			for (var checksum : REPLICATION_CHECKSUMS) {
				if (!algorithms.contains(checksum))
					continue;
				var sourceKey = "source/" + type + "/" + checksum.name();
				var targetKey = "target/" + type + "/" + checksum.name();

				// 일반 클라이언트로 6MB + 5MB 멀티파트 업로드
				var uploadData = new MultipartUploadV2Data();
				uploadData.uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(sourceKey)
						.checksumType(type).checksumAlgorithm(checksum)).uploadId();
				for (var part : Utils.generateRandomString(6 * MainData.MB, 5 * MainData.MB)) {
					uploadData.appendBody(part);
					var partResponse = client.uploadPart(u -> CheckSum.applyChecksum(u.bucket(bucketName).key(sourceKey)
							.uploadId(uploadData.uploadId).partNumber(uploadData.nextPartNumber()), checksum, part),
							RequestBody.fromString(part));
					uploadData.addPart(checksum, partResponse);
				}
				var completeResponse = client.completeMultipartUpload(c -> c.bucket(bucketName).key(sourceKey)
						.uploadId(uploadData.uploadId).checksumType(type)
						.multipartUpload(p -> p.parts(uploadData.parts)));
				var versionId = completeResponse.versionId();
				var body = uploadData.getBody();
				var value = type == ChecksumType.COMPOSITE
						? CheckSum.calculateChecksumByBase64(checksum,
								uploadData.parts.stream().map(p -> CheckSum.getChecksum(p, checksum)).toList())
						: CheckSum.calculateChecksum(checksum, body);
				checkStoredChecksum(client, bucketName, sourceKey, versionId, checksum, value);

				// 복제기와 같이 Backend 클라이언트로 원본을 HEAD 하고 체크섬 헤더를 멀티파트 시작 요청에 복사
				var head = backendClient.headObject(h -> h.bucket(bucketName).key(sourceKey).versionId(versionId));
				var targetUploadId = backendClient.createMultipartUpload(c -> c.bucket(bucketName).key(targetKey)
						.overrideConfiguration(o -> head.sdkHttpResponse().headers().forEach((name, values) -> {
							if (name.toLowerCase().startsWith("x-amz-checksum-"))
								o.putHeader(name, values.get(0));
						}))).uploadId();

				// 원본과 다른 경계(5MB 단위)로 나눠 체크섬 없이 업로드
				var targetParts = new MultipartUploadV2Data();
				for (var start = 0; start < body.length(); start += 5 * MainData.MB) {
					var part = body.substring(start, Math.min(start + 5 * MainData.MB, body.length()));
					var partNumber = targetParts.nextPartNumber();
					var partResponse = backendClient.uploadPart(u -> u.bucket(bucketName).key(targetKey)
							.uploadId(targetUploadId).partNumber(partNumber), RequestBody.fromString(part));
					targetParts.addPart(partNumber, partResponse.eTag());
				}
				backendClient.completeMultipartUpload(c -> c.bucket(bucketName).key(targetKey).uploadId(targetUploadId)
						.multipartUpload(p -> p.parts(targetParts.parts))
						.overrideConfiguration(o -> o
								.putHeader(BackendHeaders.IFS_VERSION_ID, versionId)
								.putHeader(BackendHeaders.KSAN_VERSION_ID, versionId)));

				// 업로드가 성공하고 내용이 같다. 대상 체크섬은 보지 않는다
				var getResponse = client.getObject(g -> g.bucket(bucketName).key(targetKey).versionId(versionId));
				assertEquals(body, getBody(getResponse), targetKey);
			}
		}
	}

	/**
	 * GOVERNANCE 보존을 bypass + 빈 Retention 으로 제거하면 복제 대상의 보존도 제거되는지 확인
	 */
	public void testPutObjectRetentionRemoveReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = getNewBucketName(44);
		var sourceKey = "testPutObjectRetentionRemoveReplicationSource";
		var targetKey = "testPutObjectRetentionRemoveReplicationTarget";
		var content = "test content";
		var retention = ObjectLockRetention.builder().mode(ObjectLockRetentionMode.GOVERNANCE)
				.retainUntilDate(getExpiredDate(Instant.now(), 1)).build();
		var empty = ObjectLockRetention.builder().build();

		// 버킷 생성
		client.createBucket(c -> c.bucket(bucketName).objectLockEnabledForBucket(true));

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var putResponse = client.putObject(p -> p.bucket(bucketName).key(sourceKey), RequestBody.fromString(content));
		var versionId = putResponse.versionId();

		try {
			// Backend 클라이언트로 복사
			backendPutObject(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

			// 원본에 GOVERNANCE 보존 설정 후 Backend 클라이언트로 보존 복제
			client.putObjectRetention(p -> p.bucket(bucketName).key(sourceKey).retention(retention));
			backendPutObjectRetention(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);
			var targetResponse = client.getObjectRetention(g -> g.bucket(bucketName).key(targetKey).versionId(versionId));
			assertEquals(retention.mode(), targetResponse.retention().mode());
			assertEquals(retention.retainUntilDate(), targetResponse.retention().retainUntilDate());

			// bypass 없이 빈 Retention 으로 제거하면 거부
			var e = assertThrows(AwsServiceException.class,
					() -> client.putObjectRetention(p -> p.bucket(bucketName).key(sourceKey).retention(empty)));
			assertEquals(403, e.statusCode());
			assertEquals(MainData.ACCESS_DENIED, e.awsErrorDetails().errorCode());

			// bypass + 빈 Retention 으로 원본 보존 제거
			client.putObjectRetention(p -> p.bucket(bucketName).key(sourceKey).retention(empty)
					.bypassGovernanceRetention(true));
			assertNoRetention(client, bucketName, sourceKey, versionId);

			// Backend 클라이언트로 보존 제거 복제
			backendPutObjectRetention(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);
			assertNoRetention(client, bucketName, targetKey, versionId);

			// 제거 뒤 다시 설정한 보존도 복제
			client.putObjectRetention(p -> p.bucket(bucketName).key(sourceKey).retention(retention));
			backendPutObjectRetention(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);
			var againResponse = client.getObjectRetention(g -> g.bucket(bucketName).key(targetKey).versionId(versionId));
			assertEquals(retention.mode(), againResponse.retention().mode());
			assertEquals(retention.retainUntilDate(), againResponse.retention().retainUntilDate());
		} finally {
			// 정리
			for (var key : List.of(sourceKey, targetKey))
				client.deleteObject(d -> d.bucket(bucketName).key(key).versionId(versionId)
						.bypassGovernanceRetention(true));
		}
	}

	/**
	 * 복제 상태 갱신 요청(PUT /{bucket}/-)으로 원본의 x-amz-replication-status 가 COMPLETED, FAILED 로 바뀌는지 확인
	 */
	public void testPutObjectReplicationStatus() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 45);
		var key = "testPutObjectReplicationStatus";

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드. 갱신 전에는 복제 상태가 없다
		var versionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key)).versionId();
		assertEquals(null, client.headObject(h -> h.bucket(bucketName).key(key).versionId(versionId)).replicationStatus());

		var objects = List.of(ObjectIdentifier.builder().key(key).versionId(versionId).build(),
				ObjectIdentifier.builder().key("not-exist-key").versionId(versionId).build());

		// Backend 클라이언트로 COMPLETED 기록. 없는 객체가 섞여 있어도 200
		var response = backendPutReplicationStatus(backendClient, bucketName,
				BackendHeaders.HEADER_REPLICATION_STATUS_COMPLETED, objects);
		assertEquals(200, response.sdkHttpResponse().statusCode());
		assertEquals(ReplicationStatus.COMPLETED,
				client.headObject(h -> h.bucket(bucketName).key(key).versionId(versionId)).replicationStatus());
		assertEquals(ReplicationStatus.COMPLETED,
				client.getObject(g -> g.bucket(bucketName).key(key).versionId(versionId)).response().replicationStatus());

		// Backend 클라이언트로 FAILED 기록
		backendPutReplicationStatus(backendClient, bucketName, BackendHeaders.HEADER_REPLICATION_STATUS_FAILED, objects);
		assertEquals(ReplicationStatus.FAILED,
				client.headObject(h -> h.bucket(bucketName).key(key).versionId(versionId)).replicationStatus());

		// 갱신 요청이 "-" 객체나 새 버전을 만들지 않는다
		var listResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(1, listResponse.versions().size());
		assertEquals(key, listResponse.versions().get(0).key());
		assertEquals(versionId, listResponse.versions().get(0).versionId());
	}

	/**
	 * 복제 상태 갱신 요청에 REPLICA 상태나 빈 ObjectList 를 보내면 InvalidArgument 로 거부되는지 확인
	 */
	public void testPutObjectReplicationStatusInvalid() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 46);
		var key = "testPutObjectReplicationStatusInvalid";

		// 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 일반 클라이언트로 업로드
		var versionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key)).versionId();
		var objects = List.of(ObjectIdentifier.builder().key(key).versionId(versionId).build());

		// REPLICA 는 갱신할 수 없다
		var e = assertThrows(AwsServiceException.class, () -> backendPutReplicationStatus(backendClient, bucketName,
				BackendHeaders.HEADER_REPLICATION_STATUS_REPLICA, objects));
		assertEquals(400, e.statusCode());
		assertEquals(MainData.INVALID_ARGUMENT, e.awsErrorDetails().errorCode());

		// 빈 ObjectList 는 거부된다
		e = assertThrows(AwsServiceException.class, () -> backendPutReplicationStatus(backendClient, bucketName,
				BackendHeaders.HEADER_REPLICATION_STATUS_COMPLETED, List.of()));
		assertEquals(400, e.statusCode());
		assertEquals(MainData.INVALID_ARGUMENT, e.awsErrorDetails().errorCode());

		// 복제 상태는 그대로 없고, "-" 객체도 만들어지지 않는다
		assertEquals(null, client.headObject(h -> h.bucket(bucketName).key(key).versionId(versionId)).replicationStatus());
		var listResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(1, listResponse.versions().size());
		assertEquals(key, listResponse.versions().get(0).key());
	}

	// region 복제 외 백엔드 요청과 요청 판별 (KSAN 송신기 동작 기준)

	/**
	 * 수명주기 삭제(Backend DeleteObjects)는 보존·Legal Hold 가 걸린 버전을 지우지 못하고, 잠기지 않은 버전만 지우는지 확인
	 */
	public void testLifecycleDeleteObjectsObjectLock() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var lifecycleClient = getBackendClient(BackendHeaders.LIFECYCLE_HEADERS);
		var bucketName = getNewBucketName(48);
		client.createBucket(c -> c.bucket(bucketName).objectLockEnabledForBucket(true));
		var until = getExpiredDate(Instant.now(), 1);
		var content = "test content";
		var versions = new ArrayList<ObjectIdentifier>();
		try {
			versions.add(ObjectIdentifier.builder().key("retention")
					.versionId(client.putObject(p -> p.bucket(bucketName).key("retention")
							.objectLockMode(ObjectLockMode.GOVERNANCE).objectLockRetainUntilDate(until),
							RequestBody.fromString(content)).versionId())
					.build());
			versions.add(ObjectIdentifier.builder().key("legal-hold")
					.versionId(client.putObject(p -> p.bucket(bucketName).key("legal-hold")
							.objectLockLegalHoldStatus(ObjectLockLegalHoldStatus.ON),
							RequestBody.fromString(content)).versionId())
					.build());
			versions.add(ObjectIdentifier.builder().key("free")
					.versionId(client.putObject(p -> p.bucket(bucketName).key("free"),
							RequestBody.fromString(content)).versionId())
					.build());

			var response = lifecycleClient.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(versions)));
			assertEquals(List.of("free"), response.deleted().stream().map(d -> d.key()).toList());
			var errors = new HashMap<String, String>();
			response.errors().forEach(e -> errors.put(e.key(), e.code()));
			assertEquals(Map.of("retention", MainData.ACCESS_DENIED, "legal-hold", MainData.ACCESS_DENIED), errors);

			var remains = client.listObjectVersions(l -> l.bucket(bucketName)).versions();
			assertEquals(List.of("legal-hold", "retention"), remains.stream().map(v -> v.key()).sorted().toList());
		} finally {
			removeLockedVersions(client, bucketName);
		}
	}

	/**
	 * 수명주기 만료(버전 지정 없는 Backend DeleteObjects)는 보존이 걸린 오브젝트에도 삭제 마커를 만드는지 확인.
	 * Object Lock 은 버전 삭제만 막고 삭제 마커 생성은 막지 않는다(일반 DeleteObjects 와 같다).
	 */
	public void testLifecycleExpireLockedCurrentVersion() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var lifecycleClient = getBackendClient(BackendHeaders.LIFECYCLE_HEADERS);
		var bucketName = getNewBucketName(49);
		client.createBucket(c -> c.bucket(bucketName).objectLockEnabledForBucket(true));
		var key = "testLifecycleExpireLockedCurrentVersion";
		var until = getExpiredDate(Instant.now(), 1);
		try {
			var versionId = client.putObject(p -> p.bucket(bucketName).key(key)
					.objectLockMode(ObjectLockMode.GOVERNANCE).objectLockRetainUntilDate(until),
					RequestBody.fromString("test content")).versionId();

			var response = lifecycleClient.deleteObjects(d -> d.bucket(bucketName)
					.delete(o -> o.objects(ObjectIdentifier.builder().key(key).build())));
			assertEquals(List.of(), response.errors().stream().map(e -> e.key() + " " + e.code()).toList());
			assertEquals(1, response.deleted().size());
			assertEquals(true, response.deleted().get(0).deleteMarker());

			var listResponse = client.listObjectVersions(l -> l.bucket(bucketName));
			assertEquals(1, listResponse.deleteMarkers().size());
			// 잠긴 버전은 그대로 남는다
			assertEquals(List.of(versionId), listResponse.versions().stream().map(v -> v.versionId()).toList());
		} finally {
			removeLockedVersions(client, bucketName);
		}
	}

	/**
	 * 수명주기의 미완료 멀티파트 정리(Backend AbortMultipartUpload)로 사용자의 업로드가 중단되는지 확인
	 */
	public void testLifecycleAbortMultipartUpload() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var lifecycleClient = getBackendClient(BackendHeaders.LIFECYCLE_HEADERS);
		var bucketName = createBucket(client, 50);
		var key = "testLifecycleAbortMultipartUpload";

		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)).uploadId();
		client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(1),
				RequestBody.fromString("a".repeat(MainData.KB)));

		var response = lifecycleClient.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadId));
		assertEquals(204, response.sdkHttpResponse().statusCode());
		assertEquals(0, client.listMultipartUploads(l -> l.bucket(bucketName)).uploads().size());

		// 이미 중단된 업로드는 NoSuchUpload
		var e = assertThrows(AwsServiceException.class,
				() -> lifecycleClient.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadId)));
		assertEquals(404, e.statusCode());
		assertEquals(MainData.NO_SUCH_UPLOAD, e.awsErrorDetails().errorCode());
	}

	/**
	 * 버전 관리를 쓰지 않는 버킷에 복제가 아닌 백엔드 PUT(로그 전달)을 하면 null 버전 하나로 덮어쓰는지 확인
	 */
	public void testPutObjectBackendUnversioned() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var loggingClient = getBackendClient(BackendHeaders.LOGGING_HEADERS);
		var bucketName = createBucket(client, 51);
		var key = "testPutObjectBackendUnversioned";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("user content"));
		loggingClient.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("first"));
		loggingClient.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("second"));

		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals("second", getBody(getResponse));

		var versions = client.listObjectVersions(l -> l.bucket(bucketName)).versions();
		assertEquals(List.of(key + " " + BackendHeaders.S3_NULL_VERSION),
				versions.stream().map(v -> v.key() + " " + v.versionId()).toList());
	}

	/**
	 * 버전 관리가 Enabled 가 아닌 버킷에는 복제 PUT 이 BadRequest 로 거부되는지 확인
	 */
	public void testPutObjectReplicationVersioningNotEnabled() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 52);
		var key = "testPutObjectReplicationVersioningNotEnabled";

		// 버전 관리 미사용
		var e = assertThrows(AwsServiceException.class, () -> backendClient
				.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("test content")));
		assertEquals(400, e.statusCode());
		assertEquals(MainData.BAD_REQUEST, e.awsErrorDetails().errorCode());

		// 버전 관리 중지
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.SUSPENDED);
		e = assertThrows(AwsServiceException.class, () -> backendClient
				.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("test content")));
		assertEquals(400, e.statusCode());
		assertEquals(MainData.BAD_REQUEST, e.awsErrorDetails().errorCode());
		assertEquals(0, client.listObjectVersions(l -> l.bucket(bucketName)).versions().size());
	}

	/**
	 * 같은 버전 ID 로 복제를 다시 보내면(재시도) 버전이 늘지 않고 내용만 바뀌는지 확인
	 */
	public void testPutObjectReplicationSameVersionId() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 53);
		var sourceKey = "testPutObjectReplicationSameVersionIdSource";
		var targetKey = "testPutObjectReplicationSameVersionIdTarget";

		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var versionId = client.putObject(p -> p.bucket(bucketName).key(sourceKey), RequestBody.fromString("first"))
				.versionId();

		for (var content : List.of("first", "second"))
			backendClient.putObject(p -> p.bucket(bucketName).key(targetKey)
					.overrideConfiguration(o -> o
							.putHeader(BackendHeaders.IFS_VERSION_ID, versionId)
							.putHeader(BackendHeaders.KSAN_VERSION_ID, versionId)),
					RequestBody.fromString(content));

		var getResponse = client.getObject(g -> g.bucket(bucketName).key(targetKey).versionId(versionId));
		assertEquals("second", getBody(getResponse));

		var versions = client.listObjectVersions(l -> l.bucket(bucketName).prefix(targetKey)).versions();
		assertEquals(List.of(versionId + " " + "second".length()),
				versions.stream().map(v -> v.versionId() + " " + v.size()).toList());
	}

	/**
	 * 백엔드 헤더는 백엔드 키로 서명한 요청에서만 통하는지 확인
	 */
	public void testBackendHeaderAuthentication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var bucketName = createBucket(client, 54);
		var key = "testBackendHeaderAuthentication";
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("test content"));

		// 일반 사용자 키 + 백엔드 헤더(backend·admin 네 가지, GW 모드와 무관): 백엔드 키 목록에 없는 키라 거부
		for (var header : List.of(BackendHeaders.KSAN_BACKEND, BackendHeaders.IFS_BACKEND,
				BackendHeaders.KSAN_ADMIN, BackendHeaders.IFS_ADMIN)) {
			var userClient = createHeaderClient(config.mainUser, Map.of(header, BackendHeaders.HEADER_DATA));
			var e = assertThrows(AwsServiceException.class,
					() -> userClient.getObject(g -> g.bucket(bucketName).key(key)), header);
			assertEquals(403, e.statusCode(), header);
			assertEquals(MainData.INVALID_ACCESS_KEY_ID, e.awsErrorDetails().errorCode(), header);
			e = assertThrows(AwsServiceException.class, () -> userClient
					.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("changed")), header);
			assertEquals(403, e.statusCode(), header);
			assertEquals(MainData.INVALID_ACCESS_KEY_ID, e.awsErrorDetails().errorCode(), header);
		}

		// 백엔드 키 + 백엔드 헤더 없음: 일반 사용자 키 목록에 없는 키라 거부
		var noHeaderClient = createHeaderClient(config.backendUser, Map.of());
		var e = assertThrows(AwsServiceException.class,
				() -> noHeaderClient.getObject(g -> g.bucket(bucketName).key(key)));
		assertEquals(403, e.statusCode());
		assertEquals(MainData.INVALID_ACCESS_KEY_ID, e.awsErrorDetails().errorCode());

		// 서명 없는 요청 + 백엔드 헤더: 헤더를 무시하고 익명 요청으로 처리
		var anonymousClient = createHeaderClient(null, Map.of(BackendHeaders.KSAN_BACKEND, BackendHeaders.HEADER_DATA));
		e = assertThrows(AwsServiceException.class,
				() -> anonymousClient.getObject(g -> g.bucket(bucketName).key(key)));
		assertEquals(403, e.statusCode());
		assertEquals(MainData.ACCESS_DENIED, e.awsErrorDetails().errorCode());

		// 복제 헤더만으로는 백엔드 요청이 되지 않는다(일반 요청으로 처리)
		var replicationOnlyClient = createHeaderClient(config.mainUser,
				Map.of(BackendHeaders.KSAN_REPLICATION, BackendHeaders.HEADER_DATA));
		replicationOnlyClient.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("test content"));

		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals("test content", getBody(getResponse));
	}

	/**
	 * 일반 사용자 요청의 버전 ID 헤더(x-ksan-version-id, x-ifs-version-id)는 무시하고 최신 버전을 돌려주는지 확인
	 */
	public void testVersionIdHeaderIgnoredForUser() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var bucketName = createBucket(client, 55);
		var key = "testVersionIdHeaderIgnoredForUser";

		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var oldVersionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("first"))
				.versionId();
		var newVersionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("second"))
				.versionId();

		for (var header : List.of(BackendHeaders.KSAN_VERSION_ID, BackendHeaders.IFS_VERSION_ID)) {
			var userClient = createHeaderClient(config.mainUser, Map.of(header, oldVersionId));
			var getResponse = userClient.getObject(g -> g.bucket(bucketName).key(key));
			var versionId = getResponse.response().versionId();
			assertEquals("second", getBody(getResponse), header);
			assertEquals(newVersionId, versionId, header);
		}
	}

	/**
	 * 백엔드 단건 DeleteObject 도 보존·Legal Hold 가 걸린 버전은 지우지 못하고, 잠기지 않은 버전만 지우는지 확인
	 * (Backend DeleteObjects 와 같다)
	 */
	public void testBackendDeleteObjectObjectLock() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var lifecycleClient = getBackendClient(BackendHeaders.LIFECYCLE_HEADERS);
		var bucketName = getNewBucketName(56);
		client.createBucket(c -> c.bucket(bucketName).objectLockEnabledForBucket(true));
		var until = getExpiredDate(Instant.now(), 1);
		var content = "test content";
		var versions = new HashMap<String, String>();
		try {
			versions.put("retention", client.putObject(p -> p.bucket(bucketName).key("retention")
					.objectLockMode(ObjectLockMode.GOVERNANCE).objectLockRetainUntilDate(until),
					RequestBody.fromString(content)).versionId());
			versions.put("legal-hold", client.putObject(p -> p.bucket(bucketName).key("legal-hold")
					.objectLockLegalHoldStatus(ObjectLockLegalHoldStatus.ON),
					RequestBody.fromString(content)).versionId());
			versions.put("free", client.putObject(p -> p.bucket(bucketName).key("free"),
					RequestBody.fromString(content)).versionId());

			for (var key : List.of("retention", "legal-hold")) {
				var e = assertThrows(AwsServiceException.class, () -> lifecycleClient
						.deleteObject(d -> d.bucket(bucketName).key(key).versionId(versions.get(key))), key);
				assertEquals(403, e.statusCode(), key);
				assertEquals(MainData.ACCESS_DENIED, e.awsErrorDetails().errorCode(), key);
			}
			var response = lifecycleClient
					.deleteObject(d -> d.bucket(bucketName).key("free").versionId(versions.get("free")));
			assertEquals(204, response.sdkHttpResponse().statusCode());

			var remains = client.listObjectVersions(l -> l.bucket(bucketName)).versions();
			assertEquals(List.of("legal-hold", "retention"), remains.stream().map(v -> v.key()).sorted().toList());
		} finally {
			removeLockedVersions(client, bucketName);
		}
	}

	/**
	 * 버전 지정 액션(s3:GetObjectVersion, s3:DeleteObjectVersion)을 허용받지 못한 사용자가 버전 ID 헤더를 붙여도
	 * 옛 버전을 읽거나 지우지 못하고, 헤더 없는 요청과 같게 처리되는지 확인
	 */
	public void testVersionIdHeaderIgnoredWithPolicy() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var altClient = getAltClient();
		var bucketName = createBucket(client, 57);
		var key = "testVersionIdHeaderIgnoredWithPolicy";

		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var oldVersionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("first"))
				.versionId();
		var newVersionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("second"))
				.versionId();

		var policyDocument = new JsonObject();
		policyDocument.addProperty(MainData.POLICY_VERSION, MainData.POLICY_VERSION_DATE);

		var statements = new JsonArray();

		var statement = new JsonObject();
		statement.addProperty(MainData.POLICY_EFFECT, MainData.POLICY_EFFECT_ALLOW);

		var principal = new JsonObject();
		principal.addProperty("CanonicalUser", config.altUser.id);
		statement.add(MainData.POLICY_PRINCIPAL, principal);

		var actions = new JsonArray();
		actions.add("s3:GetObject");
		actions.add("s3:DeleteObject");
		statement.add(MainData.POLICY_ACTION, actions);

		statement.addProperty(MainData.POLICY_RESOURCE, Utils.makeArnResource(String.format("%s/*", bucketName)));

		statements.add(statement);
		policyDocument.add(MainData.POLICY_STATEMENT, statements);

		client.putBucketPolicy(p -> p.bucket(bucketName).policy(policyDocument.toString()));

		// 쿼리로 버전을 지정하면 버전 지정 액션이 필요하다
		var e = assertThrows(AwsServiceException.class,
				() -> altClient.getObject(g -> g.bucket(bucketName).key(key).versionId(oldVersionId)));
		assertEquals(403, e.statusCode());
		assertEquals(MainData.ACCESS_DENIED, e.awsErrorDetails().errorCode());
		e = assertThrows(AwsServiceException.class,
				() -> altClient.deleteObject(d -> d.bucket(bucketName).key(key).versionId(oldVersionId)));
		assertEquals(403, e.statusCode());
		assertEquals(MainData.ACCESS_DENIED, e.awsErrorDetails().errorCode());

		// 헤더는 무시된다: 조회는 최신 버전
		for (var header : List.of(BackendHeaders.KSAN_VERSION_ID, BackendHeaders.IFS_VERSION_ID)) {
			var headerClient = createHeaderClient(config.altUser, Map.of(header, oldVersionId));
			var getResponse = headerClient.getObject(g -> g.bucket(bucketName).key(key));
			var versionId = getResponse.response().versionId();
			assertEquals("second", getBody(getResponse), header);
			assertEquals(newVersionId, versionId, header);
		}

		// 헤더는 무시된다: 삭제는 삭제 마커를 만들고 옛 버전은 남는다
		var headerClient = createHeaderClient(config.altUser, Map.of(BackendHeaders.KSAN_VERSION_ID, oldVersionId));
		var deleteResponse = headerClient.deleteObject(d -> d.bucket(bucketName).key(key));
		assertEquals(true, deleteResponse.deleteMarker());

		var listResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(1, listResponse.deleteMarkers().size());
		assertEquals(List.of(oldVersionId, newVersionId).stream().sorted().toList(),
				listResponse.versions().stream().map(v -> v.versionId()).sorted().toList());
	}

	// endregion

	// region 복제기가 읽고 쓰는 백엔드 API 응답 (GW KsanGetObject·KsanHeadObject·KsanCreateMultipartUpload)

	/**
	 * Backend GetObject·HeadObject 가 일반 GetObject·HeadObject(ChecksumMode ENABLED)와 같은
	 * x-amz-checksum-&lt;알고리즘&gt;, x-amz-checksum-type 응답 헤더를 돌려주는지 확인.
	 * 수정 전 GW 의 KsanGetObject·KsanHeadObject 는 체크섬 헤더를 돌려주지 않아 복제본에 체크섬이 옮겨지지 않았다
	 * (replication-usage TC11). 11.151 에서 2026-12-03 오전 FAIL, 같은 날 16시 통과.
	 * 단일 PUT 체크섬이므로 Backend 응답에는 x-amz-checksum-type: FULL_OBJECT 도 요구한다
	 * (일반 GetObject 의 x-amz-checksum-type 은 이 케이스에서 보지 않는다).
	 */
	public void testBackendGetHeadObjectChecksumHeaders() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 58);

		// 복제 원본과 같이 버저닝 활성화
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		var failures = new ArrayList<String>();
		for (var checksum : REPLICATION_CHECKSUMS) {
			var key = "checksum/" + checksum.name();
			var value = CheckSum.calculateChecksum(checksum, key);
			var putResponse = client.putObject(p -> {
				p.bucket(bucketName).key(key);
				CheckSum.setChecksum(p, checksum, value);
			}, RequestBody.fromString(key));
			var versionId = putResponse.versionId();
			var checksumHeader = "x-amz-checksum-" + checksum.toString().toLowerCase();

			// 대조군: 일반 GetObject·HeadObject(ChecksumMode ENABLED)
			var getHeaders = getChecksumHeaders(client.getObject(g -> g.bucket(bucketName).key(key)
					.versionId(versionId).checksumMode(ChecksumMode.ENABLED)).response().sdkHttpResponse()
					.headers());
			var headHeaders = getChecksumHeaders(client.headObject(h -> h.bucket(bucketName).key(key)
					.versionId(versionId).checksumMode(ChecksumMode.ENABLED)).sdkHttpResponse().headers());
			assertEquals(value, getHeaders.get(checksumHeader), key + " 일반 GetObject " + checksumHeader);
			assertEquals(value, headHeaders.get(checksumHeader), key + " 일반 HeadObject " + checksumHeader);

			// Backend GetObject·HeadObject 도 같은 체크섬 헤더를 돌려줘야 한다
			var backendGetHeaders = getChecksumHeaders(backendClient.getObject(g -> g.bucket(bucketName).key(key)
					.versionId(versionId).checksumMode(ChecksumMode.ENABLED)).response().sdkHttpResponse()
					.headers());
			var backendHeadHeaders = getChecksumHeaders(backendClient.headObject(h -> h.bucket(bucketName).key(key)
					.versionId(versionId).checksumMode(ChecksumMode.ENABLED)).sdkHttpResponse().headers());
			// 단일 PUT 체크섬은 FULL_OBJECT 다. 일반 GetObject 가 x-amz-checksum-type 을 빠뜨려도 Backend 에는 요구한다
			var expected = Map.of(checksumHeader, value, "x-amz-checksum-type", ChecksumType.FULL_OBJECT.toString());
			if (!expected.equals(backendGetHeaders))
				failures.add(String.format("%s Backend GetObject(KsanGetObject): 기대 %s, 실제 %s (일반 GetObject %s)",
						key, new java.util.TreeMap<>(expected), backendGetHeaders, getHeaders));
			if (!expected.equals(backendHeadHeaders))
				failures.add(String.format("%s Backend HeadObject(KsanHeadObject): 기대 %s, 실제 %s (일반 HeadObject %s)",
						key, new java.util.TreeMap<>(expected), backendHeadHeaders, headHeaders));
		}

		assertEquals(List.of(), failures,
				"Backend GetObject·HeadObject 의 x-amz-checksum-* 응답이 일반 요청과 다름"
						+ " (GW KsanGetObject·KsanHeadObject 체크섬 헤더 누락, replication-usage TC11)");
	}

	/**
	 * 응답 헤더 중 x-amz-checksum-* 만 이름을 소문자로 바꿔 모은다
	 */
	static Map<String, String> getChecksumHeaders(Map<String, List<String>> headers) {
		var result = new java.util.TreeMap<String, String>();
		headers.forEach((name, values) -> {
			var lower = name.toLowerCase();
			if (lower.startsWith("x-amz-checksum-") && !values.isEmpty())
				result.put(lower, values.get(0));
		});
		return result;
	}

	/**
	 * 복제 암호화 행렬에서 원본·대상 한 칸
	 */
	record EncryptionCase(String label, boolean sse) {
	}

	static final List<EncryptionCase> ENCRYPTION_CASES = List.of(new EncryptionCase("일반", false),
			new EncryptionCase("SSE", true));

	/**
	 * [Replication] 복제기와 같이 Backend PutObject(원본 GetObject 응답 헤더를 옮김)로 복제할 때
	 * 원본(일반·SSE-S3) × 대상 버킷(일반·기본 암호화 SSE-S3) 4가지 모두 암호화와 내용이 맞는지 확인.
	 * 원본이 SSE 이거나 대상 버킷에 기본 암호화가 있으면 복제본은 AES256, 둘 다 아니면 암호화하지 않는다.
	 * 2026-12-03 11.151: 4칸 모두 통과.
	 */
	public void testBackendPutObjectEncryptionReplication() {
		checkBackendEncryptionReplication("PutObject", 60);
	}

	/**
	 * [Replication] Backend CopyObject(원본 버전 ID 지정)로 복제할 때
	 * 원본(일반·SSE-S3) × 대상 버킷(일반·기본 암호화 SSE-S3) 4가지 모두 암호화와 내용이 맞는지 확인.
	 * 복제 CopyObject 는 일반 CopyObject 와 같이 동작해야 하므로, 같은 원본을 일반 클라이언트로 같은 대상 버킷에
	 * 복사한 결과의 암호화를 기대값으로 쓴다. CopyObject 는 원본 SSE 를 이어받지 않고 요청 헤더·대상 버킷 기본 암호화를 따른다
	 * (AWS 와 같고, 11.151 일반 CopyObject 도 SSE→일반은 암호화하지 않는다).
	 */
	public void testBackendCopyObjectEncryptionReplication() {
		checkBackendEncryptionReplication("CopyObject", 61);
	}

	/**
	 * [Replication] 복제기와 같이 Backend 멀티파트 업로드(원본 HeadObject 응답 헤더를 CreateMultipartUpload 에 옮김)로
	 * 복제할 때 원본(일반·SSE-S3 멀티파트) × 대상 버킷(일반·기본 암호화 SSE-S3) 4가지 모두 암호화와 내용이 맞는지 확인.
	 * 원본이 SSE 이거나 대상 버킷에 기본 암호화가 있으면 복제본은 AES256, 둘 다 아니면 암호화하지 않는다.
	 * replication-usage TC23(SSE 없는 멀티파트 → 기본 암호화 버킷)이 이 행렬의 일반→SSE 칸이다.
	 * 수정 전 GW 는 KsanCreateMultipartUpload 가 SSE 헤더 없을 때 버킷 기본 암호화를 적용하지 않아, 일반→SSE 칸의
	 * 복제본에 암호화 표시가 없고 GetObject 내용도 원본과 달랐다(6291456바이트 → 약 5956000바이트).
	 * 11.151 에서 2026-12-03 오전 FAIL, 같은 날 16시 4칸 모두 통과.
	 */
	public void testBackendMultipartUploadEncryptionReplication() {
		checkBackendEncryptionReplication("MultipartUpload", 59);
	}

	/**
	 * 원본 버킷에 일반·SSE-S3 오브젝트를 하나씩 올리고, 일반 대상 버킷과 기본 암호화(SSE-S3) 대상 버킷에
	 * operation(PutObject·CopyObject·MultipartUpload) 방식의 Backend 요청으로 복제해 4가지 결과를 한 번에 확인한다.
	 */
	void checkBackendEncryptionReplication(String operation, int testId) {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var multipart = operation.equals("MultipartUpload");
		var sourceBucketName = createBucket(client, testId);
		var targetBucketNames = new HashMap<Boolean, String>();
		targetBucketNames.put(false, createBucket(client, testId));
		targetBucketNames.put(true, createBucket(client, testId));

		// 버저닝 활성화, SSE 대상 버킷은 기본 암호화(SSE-S3)
		checkConfigureVersioningRetry(sourceBucketName, BucketVersioningStatus.ENABLED);
		for (var targetBucketName : targetBucketNames.values())
			checkConfigureVersioningRetry(targetBucketName, BucketVersioningStatus.ENABLED);
		client.putBucketEncryption(p -> p.bucket(targetBucketNames.get(true)).serverSideEncryptionConfiguration(
				s -> s.rules(r -> r.applyServerSideEncryptionByDefault(
						d -> d.sseAlgorithm(ServerSideEncryption.AES256)))));

		var failures = new ArrayList<String>();
		for (var source : ENCRYPTION_CASES) {
			// 일반 클라이언트로 원본 업로드 (멀티파트는 5MB + 1MB)
			var sourceKey = "source-" + source.label();
			var sse = source.sse() ? ServerSideEncryption.AES256 : null;
			String body;
			String versionId;
			if (multipart) {
				var parts = Utils.generateRandomString(6 * MainData.MB, 5 * MainData.MB);
				body = String.join("", parts);
				var uploadId = client.createMultipartUpload(c -> c.bucket(sourceBucketName).key(sourceKey)
						.serverSideEncryption(sse)).uploadId();
				var uploadData = new MultipartUploadV2Data();
				for (var part : parts) {
					var partNumber = uploadData.nextPartNumber();
					var partResponse = client.uploadPart(u -> u.bucket(sourceBucketName).key(sourceKey)
							.uploadId(uploadId).partNumber(partNumber), RequestBody.fromString(part));
					uploadData.addPart(partNumber, partResponse.eTag());
				}
				versionId = client.completeMultipartUpload(c -> c.bucket(sourceBucketName).key(sourceKey)
						.uploadId(uploadId).multipartUpload(p -> p.parts(uploadData.parts))).versionId();
			} else {
				body = Utils.randomTextToLong(10 * MainData.KB);
				versionId = client.putObject(p -> p.bucket(sourceBucketName).key(sourceKey).serverSideEncryption(sse),
						RequestBody.fromString(body)).versionId();
			}
			// 대조군: 원본 암호화 상태
			var sourceHead = client.headObject(h -> h.bucket(sourceBucketName).key(sourceKey).versionId(versionId));
			assertEquals(sse, sourceHead.serverSideEncryption(), sourceKey + " 원본 x-amz-server-side-encryption");

			for (var target : ENCRYPTION_CASES) {
				var targetBucketName = targetBucketNames.get(target.sse());
				var targetKey = source.label() + "-to-" + target.label();
				var label = String.format("%s→%s(%s)", source.label(), target.label(), operation);
				try {
					switch (operation) {
						case "PutObject" -> backendPutObject(backendClient, sourceBucketName, sourceKey,
								targetBucketName, targetKey, versionId);
						case "CopyObject" -> backendCopyObject(backendClient, sourceBucketName, sourceKey,
								targetBucketName, targetKey, versionId, versionId);
						default -> backendMultipartUpload(backendClient, sourceBucketName, sourceKey,
								targetBucketName, targetKey, versionId);
					}
				} catch (AwsServiceException e) {
					failures.add(String.format("%s: Backend 요청 실패 %d %s", label, e.statusCode(),
							e.awsErrorDetails().errorCode()));
					continue;
				}

				// 복제 PUT·멀티파트는 원본 헤더(SSE 포함)를 옮기므로 원본 SSE 또는 대상 기본 암호화를 따른다.
				// 복제 CopyObject 는 일반 CopyObject 결과와 같아야 한다
				ServerSideEncryption expected;
				if (operation.equals("CopyObject")) {
					var userKey = targetKey + "-user";
					client.copyObject(c -> c.sourceBucket(sourceBucketName).sourceKey(sourceKey)
							.sourceVersionId(versionId).destinationBucket(targetBucketName).destinationKey(userKey));
					expected = client.headObject(h -> h.bucket(targetBucketName).key(userKey)).serverSideEncryption();
				} else
					expected = source.sse() || target.sse() ? ServerSideEncryption.AES256 : null;
				var targetHead = client.headObject(h -> h.bucket(targetBucketName).key(targetKey).versionId(versionId));
				if (targetHead.serverSideEncryption() != expected)
					failures.add(String.format("%s: x-amz-server-side-encryption 기대 %s, 실제 %s", label, expected,
							targetHead.serverSideEncryptionAsString()));
				var targetBody = getBody(client.getObject(g -> g.bucket(targetBucketName).key(targetKey)
						.versionId(versionId)));
				if (!body.equals(targetBody))
					failures.add(String.format("%s: 내용 기대 %d바이트 MD5 %s, 실제 %d바이트 MD5 %s", label, body.length(),
							Utils.getMD5(body), targetBody.length(), Utils.getMD5(targetBody)));
			}
		}

		assertEquals(List.of(), failures, String.format("Backend %s 복제의 암호화·내용이 기대와 다름"
				+ " (PUT·멀티파트: 원본이 SSE 이거나 대상 버킷에 기본 암호화가 있으면 AES256, CopyObject: 일반 CopyObject 와 같아야 함."
				+ " GW Ksan* 백엔드 API 문제)",
				operation));
	}

	// endregion

	// region 원본 파트 구성대로 복제 (Backend GetObjectAttributes)

	/**
	 * 원본 멀티파트 파트 크기. 복제기 PartSize(기본 1GB, 11.151 은 MultipartSize 5MB)와 다른 경계이고 마지막만 5MB 미만이다
	 */
	static final List<Integer> LAYOUT_PART_SIZES = List.of(5 * MainData.MB, 7 * MainData.MB, 5 * MainData.MB + 1,
			MainData.MB - 17);

	/**
	 * GetObjectAttributes ObjectParts 이어 받기를 보려고 한 번에 받을 파트 수를 일부러 작게 준다
	 */
	static final int LAYOUT_MAX_PARTS = 2;

	/**
	 * 원본 체크섬 조합. algorithm 이 null 이면 체크섬 없이 올린다
	 */
	record LayoutCase(ChecksumAlgorithm algorithm, ChecksumType type) {
		String label() {
			return algorithm == null ? "none" : type + "/" + algorithm;
		}
	}

	/**
	 * 체크섬 없음 + COMPOSITE(CRC32·CRC32C·SHA1·SHA256) + FULL_OBJECT(CRC32·CRC32C·CRC64NVME)
	 */
	static List<LayoutCase> layoutCases() {
		var cases = new ArrayList<LayoutCase>();
		cases.add(new LayoutCase(null, null));
		for (var type : List.of(ChecksumType.COMPOSITE, ChecksumType.FULL_OBJECT)) {
			var algorithms = type == ChecksumType.COMPOSITE ? CheckSum.COMPOSITE_ALGORITHMS
					: CheckSum.FULL_OBJECT_ALGORITHMS;
			for (var checksum : REPLICATION_CHECKSUMS)
				if (algorithms.contains(checksum))
					cases.add(new LayoutCase(checksum, type));
		}
		return cases;
	}

	/**
	 * 일반 클라이언트로 LAYOUT_PART_SIZES 대로 멀티파트 업로드하고 {versionId, 본문}을 돌려준다
	 */
	String[] uploadLayoutSource(S3Client client, String bucketName, String key, LayoutCase layout) {
		var uploadData = new MultipartUploadV2Data();
		uploadData.uploadId = client.createMultipartUpload(c -> {
			c.bucket(bucketName).key(key);
			if (layout.algorithm() != null)
				c.checksumType(layout.type()).checksumAlgorithm(layout.algorithm());
		}).uploadId();
		for (var size : LAYOUT_PART_SIZES) {
			var part = Utils.randomTextToLong(size);
			uploadData.appendBody(part);
			var partNumber = uploadData.nextPartNumber();
			if (layout.algorithm() == null) {
				var partResponse = client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
						.partNumber(partNumber), RequestBody.fromString(part));
				uploadData.addPart(partNumber, partResponse.eTag());
			} else {
				var partResponse = client.uploadPart(u -> CheckSum.applyChecksum(u.bucket(bucketName).key(key)
						.uploadId(uploadData.uploadId).partNumber(partNumber), layout.algorithm(), part),
						RequestBody.fromString(part));
				uploadData.addPart(layout.algorithm(), partResponse);
			}
		}
		var versionId = client.completeMultipartUpload(c -> {
			c.bucket(bucketName).key(key).uploadId(uploadData.uploadId).multipartUpload(p -> p.parts(uploadData.parts));
			if (layout.type() != null)
				c.checksumType(layout.type());
		}).versionId();
		return new String[] { versionId, uploadData.getBody() };
	}

	/**
	 * 체크섬 값들을 "알고리즘=값" 으로 (Checksum·ObjectPart·HeadObjectResponse 공용). 없으면 빈 문자열
	 */
	static String checksumText(SdkPojo pojo) {
		var values = new ArrayList<String>();
		for (var algorithm : REPLICATION_CHECKSUMS) {
			var value = CheckSum.getChecksum(pojo, algorithm);
			if (value != null)
				values.add(algorithm + "=" + value);
		}
		return String.join(",", values);
	}

	/**
	 * GetObjectAttributes(ETag·Checksum·ObjectParts·ObjectSize)를 비교용 맵으로.
	 * ObjectParts 는 maxParts 단위로 NextPartNumberMarker 를 따라 끝까지 이어 받고, 파트는 "번호:크기:체크섬" 이다
	 */
	static Map<String, Object> objectAttributes(S3Client client, String bucketName, String key, String versionId,
			int maxParts) {
		var result = new LinkedHashMap<String, Object>();
		var parts = new ArrayList<String>();
		Integer marker = null;
		for (var page = 1;; page++) {
			var partNumberMarker = marker;
			var response = client.getObjectAttributes(g -> {
				g.bucket(bucketName).key(key).versionId(versionId).maxParts(maxParts).objectAttributes(
						ObjectAttributes.E_TAG, ObjectAttributes.CHECKSUM, ObjectAttributes.OBJECT_PARTS,
						ObjectAttributes.OBJECT_SIZE);
				if (partNumberMarker != null)
					g.partNumberMarker(partNumberMarker);
			});
			if (page == 1) {
				result.put("ETag", response.eTag() == null ? null : response.eTag().replace("\"", ""));
				result.put("ObjectSize", response.objectSize());
				var checksum = response.checksum();
				result.put("Checksum", checksum == null ? null : checksumText(checksum));
				result.put("ChecksumType", checksum == null ? null : checksum.checksumTypeAsString());
			}
			var objectParts = response.objectParts();
			if (objectParts == null)
				break;
			result.putIfAbsent("TotalPartsCount", objectParts.totalPartsCount());
			for (var part : objectParts.parts())
				parts.add(part.partNumber() + ":" + part.size() + ":" + checksumText(part));
			if (!Boolean.TRUE.equals(objectParts.isTruncated()) || objectParts.nextPartNumberMarker() == null
					|| page >= 100)
				break;
			marker = objectParts.nextPartNumberMarker();
		}
		result.put("Parts", parts);
		return result;
	}

	/**
	 * HeadObject partNumber=1..N 의 "번호:Content-Length:x-amz-mp-parts-count". N 은 partNumber=1 의 파트 수
	 */
	static List<String> partHeads(S3Client client, String bucketName, String key, String versionId) {
		var heads = new ArrayList<String>();
		var first = client.headObject(h -> h.bucket(bucketName).key(key).versionId(versionId).partNumber(1));
		var count = first.partsCount() == null ? 1 : first.partsCount();
		heads.add("1:" + first.contentLength() + ":" + first.partsCount());
		for (var number = 2; number <= count; number++) {
			var partNumber = number;
			var head = client.headObject(h -> h.bucket(bucketName).key(key).versionId(versionId).partNumber(partNumber));
			heads.add(partNumber + ":" + head.contentLength() + ":" + head.partsCount());
		}
		return heads;
	}

	/**
	 * 올린 본문과 LAYOUT_PART_SIZES 로 만든 실제 파트 구성 "번호:크기:알고리즘=파트 체크섬" (체크섬 없음은 "번호:크기:")
	 */
	static List<String> layoutParts(String body, LayoutCase layout) {
		var parts = new ArrayList<String>();
		var offset = 0;
		for (var index = 0; index < LAYOUT_PART_SIZES.size(); index++) {
			var size = LAYOUT_PART_SIZES.get(index);
			var part = body.substring(offset, offset + size);
			offset += size;
			parts.add((index + 1) + ":" + size + ":" + (layout.algorithm() == null ? ""
					: layout.algorithm() + "=" + CheckSum.calculateChecksum(layout.algorithm(), part)));
		}
		return parts;
	}

	/**
	 * [Replication] 복제기가 원본 파트 구성을 읽을 Backend GetObjectAttributes 가 일반 요청과 같은 값을 돌려주는지 확인.
	 * 원본은 파트 크기가 고르지 않은 멀티파트(5MB·7MB·5MB+1·1MB-17)를 체크섬 없음·COMPOSITE·FULL_OBJECT 조합마다
	 * 하나씩 올리고, ObjectParts 는 max-parts 2 로 이어 받아 비교한다.
	 * 파트 목록만은 일반 요청과 같거나 실제 올린 구성과 같으면 된다. 일반 요청(AWS 와 같음)은 COMPOSITE 에만 파트 목록을
	 * 주지만, 11.151 Backend 요청은 체크섬 없음·FULL_OBJECT 에도 실제 파트 크기·파트 체크섬을 준다(2026-12-04,
	 * 복제기가 모든 유형의 파트 경계를 알 수 있어 그대로 받는다).
	 * 2026-12-04 11.151: 통과.
	 */
	public void testBackendGetObjectAttributesParts() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 62);

		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		var failures = new ArrayList<String>();
		for (var layout : layoutCases()) {
			var key = "source/" + layout.label();
			var source = uploadLayoutSource(client, bucketName, key, layout);
			var versionId = source[0];
			var actualParts = layoutParts(source[1], layout);

			// 대조군: 일반 GetObjectAttributes. COMPOSITE 는 실제 파트 구성을 그대로 준다
			var expected = objectAttributes(client, bucketName, key, versionId, LAYOUT_MAX_PARTS);
			assertEquals(LAYOUT_PART_SIZES.size(), expected.get("TotalPartsCount"), key + " 일반 TotalPartsCount");
			if (layout.type() == ChecksumType.COMPOSITE)
				assertEquals(actualParts, expected.get("Parts"), key + " 일반 ObjectParts");

			Map<String, Object> got;
			try {
				got = objectAttributes(backendClient, bucketName, key, versionId, LAYOUT_MAX_PARTS);
			} catch (AwsServiceException e) {
				failures.add(String.format("%s Backend GetObjectAttributes 실패 %d %s", key, e.statusCode(),
						e.awsErrorDetails().errorCode()));
				continue;
			}
			// 파트 목록 외에는 일반 요청과 같아야 한다
			var expectedRest = new LinkedHashMap<>(expected);
			var gotRest = new LinkedHashMap<>(got);
			expectedRest.remove("Parts");
			gotRest.remove("Parts");
			if (!expectedRest.equals(gotRest))
				failures.add(String.format("%s Backend GetObjectAttributes: 기대 %s, 실제 %s", key, expectedRest, gotRest));
			var gotParts = got.get("Parts");
			if (!gotParts.equals(expected.get("Parts")) && !gotParts.equals(actualParts))
				failures.add(String.format("%s Backend ObjectParts: 일반 %s 또는 실제 구성 %s 이어야 하는데 %s", key,
						expected.get("Parts"), actualParts, gotParts));
		}

		assertEquals(List.of(), failures, "Backend GetObjectAttributes 가 일반 요청과 다름"
				+ " (복제기가 원본 파트 구성을 읽을 수 없음)");
	}

	/**
	 * [Replication] Backend HeadObject 에 partNumber 를 주면 일반 HeadObject 와 같이 그 파트의 크기와
	 * x-amz-mp-parts-count 를 돌려주는지 확인(원본은 testBackendGetObjectAttributesParts 와 같은 고르지 않은 파트).
	 * 2026-12-04 11.151: FAIL. KsanHeadObject 가 partNumber 를 무시하고 객체 전체 크기(18874352)를 돌려주며
	 * x-amz-mp-parts-count 가 없다. 복제기가 파트 경계를 Backend GetObjectAttributes 로 읽으면 쓰지 않는 경로지만,
	 * HeadObject partNumber 로 읽으면 원본 파트 구성을 알 수 없다.
	 */
	public void testBackendHeadObjectPartNumber() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 64);

		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		var failures = new ArrayList<String>();
		for (var layout : List.of(new LayoutCase(null, null),
				new LayoutCase(ChecksumAlgorithm.CRC32, ChecksumType.COMPOSITE),
				new LayoutCase(ChecksumAlgorithm.CRC32, ChecksumType.FULL_OBJECT))) {
			var key = "source/" + layout.label();
			var versionId = uploadLayoutSource(client, bucketName, key, layout)[0];

			// 대조군: 일반 HeadObject partNumber
			var expected = partHeads(client, bucketName, key, versionId);
			assertEquals(LAYOUT_PART_SIZES.size(), expected.size(), key + " 일반 HeadObject partNumber 수");
			try {
				var got = partHeads(backendClient, bucketName, key, versionId);
				if (!expected.equals(got))
					failures.add(String.format("%s Backend HeadObject partNumber: 기대 %s, 실제 %s", key, expected, got));
			} catch (AwsServiceException e) {
				failures.add(String.format("%s Backend HeadObject partNumber 실패 %d %s", key, e.statusCode(),
						e.awsErrorDetails().errorCode()));
			}
		}

		assertEquals(List.of(), failures, "Backend HeadObject partNumber 가 일반 HeadObject 와 다름"
				+ " (\"번호:Content-Length:x-amz-mp-parts-count\", GW KsanHeadObject partNumber 무시)");
	}

	/**
	 * [Replication] 원본 파트 구성대로 복제하는 복제기와 같이 Backend 요청만으로 멀티파트 복제하면
	 * 복제본의 ETag·체크섬(알고리즘·값·ChecksumType)·파트 수·파트별 크기·체크섬·내용이 원본과 같은지 확인.
	 * 순서: 파트 경계·파트 체크섬을 Backend GetObjectAttributes ObjectParts(COMPOSITE)로, 파트 목록이 없으면
	 * (FULL_OBJECT·체크섬 없음) Backend HeadObject partNumber 로 정함 → Backend HeadObject 헤더를 옮기고 체크섬
	 * 알고리즘·타입을 지정해 CreateMultipartUpload → 파트마다 Backend 범위 GetObject → 파트 체크섬을 붙여 UploadPart
	 * → 버전 ID 헤더로 Complete.
	 * Backend GetObjectAttributes 가 실패하면 실패로 적고, 업로드 쪽을 계속 보려고 일반 GetObjectAttributes·HeadObject 로
	 * 구성을 읽는다. 지금 복제기(PartSize 로 다시 잘라 올림)와 달리 원본과 같은 구성이어야 통과한다
	 * (replication-usage MP01 과 같은 기준).
	 * 2026-12-04 11.151: 8개 조합 모두 통과. Backend GetObjectAttributes 가 모든 유형에 파트 목록을 줘서
	 * Backend HeadObject partNumber(testBackendHeadObjectPartNumber FAIL)는 쓰지 않았다. GW 쪽은 이 방식의 복제를 이미 받는다.
	 */
	public void testBackendMultipartUploadLayoutReplication() {
		assumeFalse(config.isAWS());
		var client = getClient();
		var backendClient = getBackendClient();
		var bucketName = createBucket(client, 63);

		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		var failures = new ArrayList<String>();
		for (var layout : layoutCases()) {
			var sourceKey = "source/" + layout.label();
			var targetKey = "target/" + layout.label();
			var source = uploadLayoutSource(client, bucketName, sourceKey, layout);
			var versionId = source[0];

			try {
				backendLayoutMultipartUpload(client, backendClient, bucketName, sourceKey, bucketName, targetKey,
						versionId, failures);
			} catch (AwsServiceException e) {
				failures.add(String.format("%s Backend 멀티파트 복제 실패 %d %s", targetKey, e.statusCode(),
						e.awsErrorDetails().errorCode()));
				continue;
			}

			// 일반 클라이언트로 원본·복제본 비교
			var expected = objectAttributes(client, bucketName, sourceKey, versionId, LAYOUT_MAX_PARTS);
			var got = objectAttributes(client, bucketName, targetKey, versionId, LAYOUT_MAX_PARTS);
			if (!expected.equals(got))
				failures.add(String.format("%s GetObjectAttributes: 원본 %s, 복제본 %s", targetKey, expected, got));
			var expectedHeads = partHeads(client, bucketName, sourceKey, versionId);
			var gotHeads = partHeads(client, bucketName, targetKey, versionId);
			if (!expectedHeads.equals(gotHeads))
				failures.add(String.format("%s HeadObject partNumber: 원본 %s, 복제본 %s", targetKey, expectedHeads,
						gotHeads));
			var expectedChecksum = checksumText(client.headObject(h -> h.bucket(bucketName).key(sourceKey)
					.versionId(versionId).checksumMode(ChecksumMode.ENABLED)));
			var gotChecksum = checksumText(client.headObject(h -> h.bucket(bucketName).key(targetKey)
					.versionId(versionId).checksumMode(ChecksumMode.ENABLED)));
			if (!expectedChecksum.equals(gotChecksum))
				failures.add(String.format("%s HeadObject 체크섬: 원본 %s, 복제본 %s", targetKey, expectedChecksum,
						gotChecksum));
			var body = getBody(client.getObject(g -> g.bucket(bucketName).key(targetKey).versionId(versionId)));
			if (!source[1].equals(body))
				failures.add(String.format("%s 내용: 기대 %d바이트 MD5 %s, 실제 %d바이트 MD5 %s", targetKey,
						source[1].length(), Utils.getMD5(source[1]), body.length(), Utils.getMD5(body)));
		}

		assertEquals(List.of(), failures, "원본 파트 구성대로 한 Backend 멀티파트 복제본이 원본과 다름");
	}

	/**
	 * 원본 파트 구성대로 복제하는 복제기와 같이 Backend 요청만으로 멀티파트 복제한다.
	 * Backend GetObjectAttributes 가 실패하면 failures 에 적고 일반 클라이언트(client)로 구성을 읽는다.
	 */
	void backendLayoutMultipartUpload(S3Client client, S3Client backendClient, String sourceBucketName,
			String sourceKey, String targetBucketName, String targetKey, String versionId, List<String> failures) {
		Map<String, Object> attributes;
		var layoutClient = backendClient; // 파트 구성을 읽는 클라이언트
		try {
			attributes = objectAttributes(backendClient, sourceBucketName, sourceKey, versionId, 1000);
		} catch (AwsServiceException e) {
			failures.add(String.format("%s Backend GetObjectAttributes 실패 %d %s (일반 요청으로 구성을 읽어 계속)", sourceKey,
					e.statusCode(), e.awsErrorDetails().errorCode()));
			layoutClient = client;
			attributes = objectAttributes(client, sourceBucketName, sourceKey, versionId, 1000);
		}
		// 체크섬 알고리즘·타입: "CRC32=값" 의 알고리즘과 ChecksumType
		var checksumValue = (String) attributes.get("Checksum");
		var algorithm = checksumValue == null || checksumValue.isEmpty() ? null
				: ChecksumAlgorithm.fromValue(checksumValue.substring(0, checksumValue.indexOf('=')));
		var type = attributes.get("ChecksumType") == null ? null
				: ChecksumType.fromValue((String) attributes.get("ChecksumType"));

		// 파트 경계: ObjectParts 가 있으면 그 크기·체크섬, 없으면 HeadObject partNumber 크기
		var sizes = new ArrayList<Long>();
		var partChecksums = new ArrayList<String>();
		@SuppressWarnings("unchecked")
		var parts = (List<String>) attributes.get("Parts");
		if (!parts.isEmpty()) {
			for (var part : parts) {
				var fields = part.split(":", 3);
				sizes.add(Long.parseLong(fields[1]));
				partChecksums.add(fields[2].isEmpty() ? null : fields[2].substring(fields[2].indexOf('=') + 1));
			}
		} else {
			for (var partHead : partHeads(layoutClient, sourceBucketName, sourceKey, versionId)) {
				sizes.add(Long.parseLong(partHead.split(":")[1]));
				partChecksums.add(null);
			}
		}

		// 원본 HeadObject 헤더(메타데이터·체크섬 헤더 포함)를 옮기고 체크섬 알고리즘·타입을 지정해 시작
		var head = backendClient.headObject(h -> h.bucket(sourceBucketName).key(sourceKey).versionId(versionId));
		var initRequestConfig = AwsRequestOverrideConfiguration.builder();
		backendCopyHeaders(head.sdkHttpResponse().headers(), initRequestConfig);
		var uploadId = backendClient.createMultipartUpload(c -> {
			c.bucket(targetBucketName).key(targetKey).metadata(head.metadata())
					.overrideConfiguration(initRequestConfig.build());
			if (algorithm != null)
				c.checksumAlgorithm(algorithm).checksumType(type);
		}).uploadId();

		var completedParts = new ArrayList<CompletedPart>();
		long offset = 0;
		for (var index = 0; index < sizes.size(); index++) {
			var partNumber = index + 1;
			var range = "bytes=" + offset + "-" + (offset + sizes.get(index) - 1);
			offset += sizes.get(index);
			var part = getBody(backendClient.getObject(g -> g.bucket(sourceBucketName).key(sourceKey)
					.versionId(versionId).range(range)));
			// 파트 체크섬: ObjectParts 값, 없으면(FULL_OBJECT) 파트 내용으로 계산
			var partChecksum = algorithm == null ? null
					: partChecksums.get(index) != null ? partChecksums.get(index)
							: CheckSum.calculateChecksum(algorithm, part);
			var partResponse = backendClient.uploadPart(u -> {
				u.bucket(targetBucketName).key(targetKey).uploadId(uploadId).partNumber(partNumber);
				if (partChecksum != null)
					CheckSum.setChecksum(u, algorithm, partChecksum);
			}, RequestBody.fromString(part));
			var completed = CompletedPart.builder().partNumber(partNumber).eTag(partResponse.eTag());
			if (partChecksum != null)
				CheckSum.setChecksum(completed, algorithm, partChecksum);
			completedParts.add(completed.build());
		}
		backendClient.completeMultipartUpload(c -> {
			c.bucket(targetBucketName).key(targetKey).uploadId(uploadId)
					.multipartUpload(p -> p.parts(completedParts))
					.overrideConfiguration(o -> o
							.putHeader(BackendHeaders.IFS_VERSION_ID, versionId)
							.putHeader(BackendHeaders.KSAN_VERSION_ID, versionId));
			if (type != null)
				c.checksumType(type);
		});
	}

	// endregion

	/**
	 * 복제기가 아닌 송신기(수명주기·로그 전달)와 같은 헤더를 붙인 백엔드 클라이언트
	 */
	S3Client getBackendClient(Map<String, String> headers) {
		return createHeaderClient(config.backendUser, headers);
	}

	/**
	 * 모든 요청에 주어진 헤더를 붙이는 클라이언트. user 가 null 이면 서명하지 않는다.
	 */
	S3Client createHeaderClient(UserData user, Map<String, String> headers) {
		var builder = createClientBuilder(config.isSecure, user, true, RequestChecksumCalculation.WHEN_REQUIRED,
				ResponseChecksumValidation.WHEN_REQUIRED);
		var headerInterceptor = new ExecutionInterceptor() {
			@Override
			public SdkHttpRequest modifyHttpRequest(Context.ModifyHttpRequest context,
					ExecutionAttributes executionAttributes) {
				var request = context.httpRequest().toBuilder();
				headers.forEach(request::putHeader);
				return request.build();
			}
		};
		return builder.overrideConfiguration(builder.overrideConfiguration().toBuilder()
				.addExecutionInterceptor(headerInterceptor).build()).build();
	}

	/**
	 * 보존·Legal Hold 가 걸린 버전까지 모두 지운다(버킷 정리가 실패하지 않게)
	 */
	void removeLockedVersions(S3Client client, String bucketName) {
		var response = client.listObjectVersions(l -> l.bucket(bucketName));
		var items = new ArrayList<ObjectIdentifier>();
		response.versions()
				.forEach(v -> items.add(ObjectIdentifier.builder().key(v.key()).versionId(v.versionId()).build()));
		response.deleteMarkers()
				.forEach(m -> items.add(ObjectIdentifier.builder().key(m.key()).versionId(m.versionId()).build()));
		for (var item : items) {
			try {
				client.putObjectLegalHold(p -> p.bucket(bucketName).key(item.key()).versionId(item.versionId())
						.legalHold(h -> h.status(ObjectLockLegalHoldStatus.OFF)));
			} catch (AwsServiceException e) {
				// Legal Hold 가 없는 버전·삭제 마커는 넘어간다
			}
			client.deleteObject(d -> d.bucket(bucketName).key(item.key()).versionId(item.versionId())
					.bypassGovernanceRetention(true));
		}
	}

	/**
	 * 수명주기 전이·복원에서 쓰는 아카이브 스토리지 클래스. 사용자 디스크 풀에 GLACIER 풀이 있어야 한다.
	 * 이 클래스로 옮기는 첫 요청이 400 이면 GLACIER 풀이 없는 것으로 보고 건너뛴다.
	 */
	static final String STORAGE_MOVE_ARCHIVE_CLASS = "GLACIER";

	/**
	 * storagemove 에 StorageClass 가 없거나 비어 있으면 400 이고 오브젝트가 그대로인지 확인
	 */
	public void testBackendStorageMoveNoStorageClass() throws MalformedURLException {
		assumeFalse(config.isAWS());
		var client = getClient();
		var bucketName = createBucket(client, 65);
		var key = "testBackendStorageMoveNoStorageClass";
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
		var before = client.headObject(h -> h.bucket(bucketName).key(key));

		assertStorageMoveStatus(400, backendStorageMove(bucketName, key, null, null), "StorageClass 없음");
		assertStorageMoveStatus(400, backendStorageMove(bucketName, key, "", null), "StorageClass 빈 값");

		assertObjectUnchanged(client, bucketName, key, null, before, key);
	}

	/**
	 * storagemove 에 사용자 디스크 풀에 없는 StorageClass 를 주면 400 이고 오브젝트가 그대로인지 확인
	 */
	public void testBackendStorageMoveUnknownStorageClass() throws MalformedURLException {
		assumeFalse(config.isAWS());
		var client = getClient();
		var bucketName = createBucket(client, 66);
		var key = "testBackendStorageMoveUnknownStorageClass";
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
		var before = client.headObject(h -> h.bucket(bucketName).key(key));

		assertStorageMoveStatus(400, backendStorageMove(bucketName, key, "NOT_EXIST_CLASS", null), "없는 클래스");

		assertObjectUnchanged(client, bucketName, key, null, before, key);
	}

	/**
	 * 이미 STANDARD 인 오브젝트에 StorageClass=STANDARD 로 두 번 보내면 둘 다 200 이고 아무것도 바뀌지 않는지 확인
	 */
	public void testBackendStorageMoveSameClass() throws MalformedURLException {
		assumeFalse(config.isAWS());
		var client = getClient();
		var bucketName = createBucket(client, 67);
		var key = "testBackendStorageMoveSameClass";
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
		var before = client.headObject(h -> h.bucket(bucketName).key(key));

		for (var i = 1; i <= 2; i++) {
			assertStorageMoveStatus(200, backendStorageMove(bucketName, key, "STANDARD", null), i + "번째");
			assertObjectUnchanged(client, bucketName, key, null, before, key);
		}
	}

	/**
	 * StorageClass 로 옮기면 HeadObject 의 StorageClass 가 그 값이 되고, 같은 요청을 다시 보내도 200 이고 그대로인지 확인
	 * (GW 수정 전에는 StorageClass 를 보지 않고 STANDARD↔GLACIER 를 뒤집는다)
	 */
	public void testBackendStorageMoveArchive() throws MalformedURLException {
		assumeFalse(config.isAWS());
		var client = getClient();
		var bucketName = createBucket(client, 68);
		var key = "testBackendStorageMoveArchive";
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
		var before = client.headObject(h -> h.bucket(bucketName).key(key));

		for (var i = 1; i <= 2; i++) {
			var result = backendStorageMove(bucketName, key, STORAGE_MOVE_ARCHIVE_CLASS, null);
			if (i == 1)
				assumeArchivePool(result);
			assertStorageMoveStatus(200, result, i + "번째");
			var head = client.headObject(h -> h.bucket(bucketName).key(key));
			assertEquals(STORAGE_MOVE_ARCHIVE_CLASS, head.storageClassAsString(), i + "번째");
			assertEquals(before.eTag(), head.eTag(), i + "번째");
			assertEquals(before.contentLength(), head.contentLength(), i + "번째");
		}

		// STANDARD 로 되돌리면 내용도 그대로 읽힌다
		assertStorageMoveStatus(200, backendStorageMove(bucketName, key, "STANDARD", null), "STANDARD 로 복귀");
		var head = client.headObject(h -> h.bucket(bucketName).key(key));
		assertTrue(head.storageClass() == null || head.storageClass() == StorageClass.STANDARD,
				String.valueOf(head.storageClassAsString()));
		assertEquals(before.eTag(), head.eTag());
		assertEquals(key, getBody(client.getObject(g -> g.bucket(bucketName).key(key))));
	}

	/**
	 * 버전 관리 버킷에서 비현재 버전을 옮겨도 현재 버전이 그대로인지 확인
	 */
	public void testBackendStorageMoveNoncurrentVersion() throws MalformedURLException {
		assumeFalse(config.isAWS());
		var client = getClient();
		var bucketName = createBucket(client, 69);
		var key = "testBackendStorageMoveNoncurrentVersion";
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var oldVersionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("old"))
				.versionId();
		var currentVersionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("current"))
				.versionId();
		var current = client.headObject(h -> h.bucket(bucketName).key(key));

		var result = backendStorageMove(bucketName, key, STORAGE_MOVE_ARCHIVE_CLASS, oldVersionId);
		assumeArchivePool(result);
		assertStorageMoveStatus(200, result, "비현재 버전 이동");

		// 옮긴 비현재 버전만 클래스가 바뀐다
		var moved = client.headObject(h -> h.bucket(bucketName).key(key).versionId(oldVersionId));
		assertEquals(STORAGE_MOVE_ARCHIVE_CLASS, moved.storageClassAsString());
		assertEquals(oldVersionId, moved.versionId());

		// 현재 버전은 그대로다
		assertObjectUnchanged(client, bucketName, key, null, current, "current");
		assertEquals(currentVersionId, client.headObject(h -> h.bucket(bucketName).key(key)).versionId());
		var versions = client.listObjectVersions(l -> l.bucket(bucketName)).versions();
		assertEquals(2, versions.size());
		for (var version : versions)
			assertEquals(version.versionId().equals(currentVersionId), version.isLatest(), version.versionId());
	}

	/**
	 * 버전 관리 버킷에서 삭제 마커 버전에 storagemove 를 보내면 200(아무것도 하지 않음)이고 버전 목록이 그대로인지 확인
	 */
	public void testBackendStorageMoveDeleteMarker() throws MalformedURLException {
		assumeFalse(config.isAWS());
		var client = getClient();
		var bucketName = createBucket(client, 70);
		var key = "testBackendStorageMoveDeleteMarker";
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var versionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key)).versionId();
		var markerVersionId = client.deleteObject(d -> d.bucket(bucketName).key(key)).versionId();
		var before = client.headObject(h -> h.bucket(bucketName).key(key).versionId(versionId));

		var result = backendStorageMove(bucketName, key, STORAGE_MOVE_ARCHIVE_CLASS, markerVersionId);
		assumeArchivePool(result);
		assertStorageMoveStatus(200, result, "삭제 마커");

		// 삭제 마커가 여전히 최신이고 이전 버전도 그대로다
		var response = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(1, response.deleteMarkers().size());
		assertEquals(markerVersionId, response.deleteMarkers().get(0).versionId());
		assertTrue(response.deleteMarkers().get(0).isLatest());
		assertEquals(1, response.versions().size());
		assertObjectUnchanged(client, bucketName, key, versionId, before, key);
	}

	/**
	 * 이동 중 경합 테스트의 오브젝트 크기. storagemove 가 충분히 오래 걸려 그 사이에 다른 요청이 끼어들 수 있어야 한다.
	 */
	static final int STORAGE_MOVE_RACE_SIZE = 256 * MainData.MB;
	/**
	 * 이동과 다른 요청이 겹치지 않으면 다시 시도하는 횟수
	 */
	static final int STORAGE_MOVE_RACE_ATTEMPTS = 3;
	/**
	 * storagemove 를 보낸 뒤 다른 요청을 보내기까지 기다리는 시간. GW 가 원본 메타를 읽은 뒤에 끼어들게 한다.
	 */
	static final long STORAGE_MOVE_RACE_DELAY_MS = 500;

	/**
	 * storagemove 가 진행되는 동안 같은 오브젝트를 지우면, 이동이 끝난 뒤에도 오브젝트가 다시 생기지 않는지 확인
	 * (storagemove 응답은 404 여도 된다. GW 수정 전에는 이동이 지운 오브젝트를 GLACIER 로 다시 넣는다)
	 */
	public void testBackendStorageMoveDeleteDuringMove() throws Exception {
		assumeFalse(config.isAWS());
		var client = getClient();
		var bucketName = createBucket(client, 71);
		var key = "testBackendStorageMoveDeleteDuringMove";
		var data = new byte[STORAGE_MOVE_RACE_SIZE];

		var overlapped = false;
		for (var attempt = 1; attempt <= STORAGE_MOVE_RACE_ATTEMPTS && !overlapped; attempt++) {
			client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromBytes(data));
			overlapped = runDuringStorageMove(bucketName, key,
					() -> client.deleteObject(d -> d.bucket(bucketName).key(key)));
		}
		assumeTrue(overlapped, "storagemove 와 DeleteObject 가 " + STORAGE_MOVE_RACE_ATTEMPTS + "번 모두 겹치지 않았다");

		// 지운 오브젝트가 다시 생기지 않는다
		var e = assertThrows(AwsServiceException.class, () -> client.headObject(h -> h.bucket(bucketName).key(key)));
		assertEquals(404, e.statusCode());
		var response = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(0, response.versions().size(), String.valueOf(response.versions()));
		assertEquals(0, response.deleteMarkers().size());
	}

	/**
	 * 버전 관리 없는 버킷에서 storagemove 가 진행되는 동안 같은 키에 다른 내용을 올리면, 이동이 끝난 뒤 새 내용이 남는지 확인
	 * (GW 수정 전에는 이동이 처음 읽은 옛 메타를 다시 넣어 새 내용을 덮어쓸 수 있다)
	 */
	public void testBackendStorageMoveOverwriteDuringMove() throws Exception {
		assumeFalse(config.isAWS());
		var client = getClient();
		var bucketName = createBucket(client, 72);
		var key = "testBackendStorageMoveOverwriteDuringMove";
		var data = new byte[STORAGE_MOVE_RACE_SIZE];
		var newContent = "new content";
		var newETag = new AtomicReference<String>();

		var overlapped = false;
		for (var attempt = 1; attempt <= STORAGE_MOVE_RACE_ATTEMPTS && !overlapped; attempt++) {
			client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromBytes(data));
			overlapped = runDuringStorageMove(bucketName, key, () -> newETag.set(client
					.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(newContent)).eTag()));
		}
		assumeTrue(overlapped, "storagemove 와 PutObject 가 " + STORAGE_MOVE_RACE_ATTEMPTS + "번 모두 겹치지 않았다");

		// 이동이 끝난 뒤에도 새로 올린 내용이 남는다
		var head = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(newETag.get(), head.eTag());
		assertEquals(newContent.length(), head.contentLength().longValue());
		assertEquals(newContent, getBody(client.getObject(g -> g.bucket(bucketName).key(key))));
		assertEquals(1, client.listObjectVersions(l -> l.bucket(bucketName)).versions().size());
	}

	/**
	 * storagemove(GLACIER) 를 다른 스레드에서 보내고, STORAGE_MOVE_RACE_DELAY_MS 뒤 그때까지 응답이 없으면 action 을 실행한다.
	 * action 이 storagemove 응답보다 먼저 끝났으면(이동 도중에 끼어들었으면) true 를 돌려준다.
	 */
	boolean runDuringStorageMove(String bucketName, String key, Runnable action) throws Exception {
		var executor = Executors.newSingleThreadExecutor();
		try {
			var move = executor.submit(() -> backendStorageMove(bucketName, key, STORAGE_MOVE_ARCHIVE_CLASS, null));
			Thread.sleep(STORAGE_MOVE_RACE_DELAY_MS);
			if (move.isDone()) {
				assumeArchivePool(move.get());
				return false;
			}
			action.run();
			var overlapped = !move.isDone();
			var result = move.get(10, TimeUnit.MINUTES);
			assumeArchivePool(result);
			assertTrue(result.statusCode < 500, "storagemove : " + result.statusCode + " " + result.message);
			return overlapped;
		} finally {
			executor.shutdownNow();
		}
	}

	/**
	 * 수명주기 송신기(KsanClient.storageMove)와 같이 Backend 헤더를 붙여 POST /{bucket}/{key}?storagemove 를 보낸다.
	 * storageClass·versionId 가 null 이면 해당 쿼리를 빼고, 빈 문자열이면 빈 값으로 보낸다.
	 * 버전 ID 는 GW 가 읽는 versionId 로 보낸다(수명주기 KsanClient 는 VersionId 로 보내 GW 가 읽지 못한다).
	 */
	MyResult backendStorageMove(String bucketName, String key, String storageClass, String versionId)
			throws MalformedURLException {
		var query = new LinkedHashMap<String, String>();
		query.put("storagemove", "");
		query.put("encoding-type", "url");
		if (storageClass != null)
			query.put("StorageClass", storageClass);
		if (versionId != null)
			query.put("versionId", versionId);

		var queryString = new StringBuilder();
		for (var entry : query.entrySet()) {
			if (queryString.length() > 0)
				queryString.append('&');
			queryString.append(entry.getKey());
			if (!entry.getKey().equals("storagemove"))
				queryString.append('=').append(NetUtils.urlEncode(entry.getValue(), false));
		}
		var endpoint = new URL(createURL(bucketName, key) + "?" + queryString);

		var headers = new HashMap<String, String>();
		headers.put(AWS4SignerBase.X_AMZ_CONTENT_SHA256, AWS4SignerBase.EMPTY_BODY_SHA256);
		headers.put(BackendHeaders.KSAN_BACKEND, BackendHeaders.HEADER_DATA);
		headers.put(BackendHeaders.KSAN_LIFECYCLE, BackendHeaders.HEADER_DATA);
		var signer = new AWS4SignerForAuthorizationHeader(endpoint, "POST", "s3", config.regionName);
		headers.put("Authorization", signer.computeSignature(headers, query, AWS4SignerBase.EMPTY_BODY_SHA256,
				config.backendUser.accessKey, config.backendUser.secretKey));
		headers.put(BackendHeaders.HEADER_USER_AGENT, BackendHeaders.HEADER_USER_AGENT_LIFECYCLE);
		return NetUtils.putUpload(endpoint, "POST", headers, "");
	}

	/**
	 * STORAGE_MOVE_ARCHIVE_CLASS 로 옮기는 요청이 400 이면 사용자 디스크 풀에 GLACIER 풀이 없는 것으로 보고 건너뛴다.
	 */
	static void assumeArchivePool(MyResult result) {
		assertNotNull(result, "storagemove 응답 없음");
		assumeTrue(result.statusCode != 400, "사용자 디스크 풀에 " + STORAGE_MOVE_ARCHIVE_CLASS + " 풀이 없다 : "
				+ result.message);
	}

	static void assertStorageMoveStatus(int expected, MyResult result, String message) {
		assertNotNull(result, message);
		assertEquals(expected, result.statusCode, message + " : " + result.message);
	}

	/**
	 * 오브젝트(버전)의 ETag·크기·수정 시각·버전 ID·StorageClass·내용이 before 와 같은지 확인
	 */
	void assertObjectUnchanged(S3Client client, String bucketName, String key, String versionId,
			HeadObjectResponse before, String content) {
		var head = client.headObject(h -> h.bucket(bucketName).key(key).versionId(versionId));
		assertEquals(before.eTag(), head.eTag());
		assertEquals(before.contentLength(), head.contentLength());
		assertEquals(before.lastModified(), head.lastModified());
		assertEquals(before.versionId(), head.versionId());
		assertEquals(before.storageClassAsString(), head.storageClassAsString());
		assertEquals(content, getBody(client.getObject(g -> g.bucket(bucketName).key(key).versionId(versionId))));
	}

	/**
	 * 복제기와 같이 원본 객체들의 복제 상태를 갱신한다.
	 * PUT /{bucket}/- 에 x-amz-replication-status 헤더와 {"ObjectList":[{"path","versionId"}]} 본문을 보낸다.
	 */
	PutObjectResponse backendPutReplicationStatus(S3Client backendClient, String bucketName, String status,
			List<ObjectIdentifier> objects) {
		var body = new StringBuilder("{\"ObjectList\":[");
		for (var i = 0; i < objects.size(); i++) {
			if (i > 0)
				body.append(',');
			body.append(String.format("{\"path\":\"%s\",\"versionId\":\"%s\"}", objects.get(i).key(),
					objects.get(i).versionId()));
		}
		body.append("]}");

		return backendClient.putObject(p -> p.bucket(bucketName).key(REPLICATION_STATUS_KEY)
				.overrideConfiguration(o -> o
						.putHeader(BackendHeaders.HEADER_REPLICATION_STATUS, status)
						.putHeader(BackendHeaders.KSAN_REPLICATION, BackendHeaders.HEADER_DATA)),
				RequestBody.fromString(body.toString()));
	}

	/**
	 * 복제기와 같이 원본 보존을 읽어 대상에 설정한다. 원본에 보존이 없으면 빈 Retention 으로 대상 보존을 제거한다.
	 * 복제기는 bypass 헤더를 보내지 않는다(Backend 요청은 GOVERNANCE 보존을 bypass 없이 바꿀 수 있다).
	 */
	void backendPutObjectRetention(S3Client backendClient, String sourceBucketName, String sourceKey,
			String targetBucketName, String targetKey, String versionId) {
		ObjectLockRetention retention;
		try {
			retention = backendClient.getObjectRetention(
					g -> g.bucket(sourceBucketName).key(sourceKey).versionId(versionId)).retention();
		} catch (AwsServiceException e) {
			assertEquals(MainData.NO_SUCH_OBJECT_LOCK_CONFIGURATION, e.awsErrorDetails().errorCode());
			retention = ObjectLockRetention.builder().build();
		}
		var target = retention;
		var response = backendClient.putObjectRetention(p -> p.bucket(targetBucketName).key(targetKey)
				.versionId(versionId).retention(target));
		assertEquals(200, response.sdkHttpResponse().statusCode());
	}

	/**
	 * GetObjectRetention 이 NoSuchObjectLockConfiguration(404) 인지 확인
	 */
	void assertNoRetention(S3Client client, String bucketName, String key, String versionId) {
		var e = assertThrows(AwsServiceException.class,
				() -> client.getObjectRetention(g -> g.bucket(bucketName).key(key).versionId(versionId)));
		assertEquals(404, e.statusCode(), key);
		assertEquals(MainData.NO_SUCH_OBJECT_LOCK_CONFIGURATION, e.awsErrorDetails().errorCode(), key);
	}

	/**
	 * 일반 클라이언트로 HeadObject(ChecksumMode=ENABLED)해 저장된 체크섬이 기대값과 같은지 확인
	 */
	void checkStoredChecksum(S3Client client, String bucketName, String key,
			String versionId, ChecksumAlgorithm checksum, String expected) {
		var response = client.headObject(h -> h.bucket(bucketName).key(key).versionId(versionId)
				.checksumMode(ChecksumMode.ENABLED));
		assertEquals(expected, CheckSum.getChecksum(response, checksum), String.format("%s %s 체크섬", key, checksum));
		if (versionId != null)
			assertEquals(versionId, response.versionId());
	}
}
