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

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CompletionException;

import org.apache.hc.core5.http.HttpStatus;
import org.example.Data.MainData;
import org.example.Data.MultipartUploadV2Data;
import org.example.Utility.CheckSum;
import org.example.Utility.Utils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.ChecksumType;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.InvalidRequestException;
import software.amazon.awssdk.services.s3.model.NoSuchUploadException;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListMultipartUploadsResponse;
import org.junit.jupiter.api.function.Executable;

public class Multipart extends TestBase {
	@Test
	@Tag("ERROR")
	public void testMultipartUploadEmpty() {
		var client = getClient();
		var bucketName = createBucket(client, 1);
		var key = "testMultipartUploadEmpty";
		var size = 0;

		var uploadData = setupMultipartUpload(client, bucketName, key, size);
		var e = assertThrows(AwsServiceException.class,
				() -> client
						.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
								.multipartUpload(p -> p.parts(uploadData.parts))));
		assertEquals(HttpStatus.SC_BAD_REQUEST, e.statusCode());
		assertEquals(MainData.MALFORMED_XML, e.awsErrorDetails().errorCode());

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadData.uploadId));
	}

	@Test
	@Tag("Check")
	public void testMultipartUploadSmall() {
		var client = getClient();
		var bucketName = createBucket(client, 2);
		var key = "testMultipartUploadSmall";
		var size = 1;

		var uploadData = setupMultipartUpload(client, bucketName, key, size);
		client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
				.multipartUpload(p -> p.parts(uploadData.parts)));
		var response = client.headObject(g -> g.bucket(bucketName).key(key));
		assertEquals(size, response.contentLength());

	}

	@Test
	@Tag("Copy")
	public void testMultipartCopySmall() {
		var sourceKey = "foo";
		var targetKey = "testMultipartCopySmall";
		var size = 1;

		var client = getClient();
		var sourceBucketName = createKeyWithRandomContent(client, 3, sourceKey, 0);
		var targetBucketName = createBucket(client, 3);

		var uploadData = multipartCopy(sourceBucketName, sourceKey, targetBucketName, targetKey, size, client, 0, null);
		client.completeMultipartUpload(c -> c.bucket(targetBucketName).key(targetKey).uploadId(uploadData.uploadId)
				.multipartUpload(p -> p.parts(uploadData.parts)));

		var response = client.headObject(g -> g.bucket(targetBucketName).key(targetKey));
		assertEquals(size, response.contentLength());

	}

	@Test
	@Tag("ERROR")
	public void testMultipartCopyInvalidRange() {
		var client = getClient();
		var sourceKey = "source";
		var bucketName = createKeyWithRandomContent(client, 4, sourceKey, 5);

		var targetKey = "testMultipartCopyInvalidRange";
		var response = client.createMultipartUpload(c -> c.bucket(bucketName).key(targetKey));
		var uploadId = response.uploadId();

		var e = assertThrows(AwsServiceException.class,
				() -> client.uploadPartCopy(
						c -> c.sourceBucket(bucketName).sourceKey(sourceKey).destinationBucket(bucketName)
								.destinationKey(targetKey)
								.uploadId(uploadId).partNumber(1).copySourceRange("bytes=0-21")));

		assertTrue(e.statusCode() == HttpStatus.SC_BAD_REQUEST || e.statusCode() == 416);
		assertEquals(MainData.INVALID_ARGUMENT, e.awsErrorDetails().errorCode());

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(targetKey).uploadId(uploadId));
	}

	@Test
	@Tag("Range")
	public void testMultipartCopyWithoutRange() {
		var client = getClient();
		var sourceKey = "source";
		var sourceBucketName = createKeyWithRandomContent(client, 5, sourceKey, 10);
		var targetBucketName = createBucket(client, 5);
		var targetKey = "testMultipartCopyWithoutRange";

		var initResponse = client
				.createMultipartUpload(c -> c.bucket(targetBucketName).key(targetKey));
		var uploadId = initResponse.uploadId();
		var parts = new ArrayList<CompletedPart>();

		var copyResponse = client.uploadPartCopy(c -> c.sourceBucket(sourceBucketName).sourceKey(sourceKey)
				.destinationBucket(targetBucketName).destinationKey(targetKey).uploadId(uploadId).partNumber(1)
				.copySourceRange("bytes=0-9"));
		parts.add(CompletedPart.builder().partNumber(1).eTag(copyResponse.copyPartResult().eTag()).build());
		client.completeMultipartUpload(c -> c.bucket(targetBucketName).key(targetKey).uploadId(uploadId)
				.multipartUpload(p -> p.parts(parts)));

		var response = client.headObject(g -> g.bucket(targetBucketName).key(targetKey));
		assertEquals(10, response.contentLength());
	}

	@Test
	@Tag("SpecialNames")
	public void testMultipartCopySpecialNames() {
		var sourceKeys = List.of(" ", "_", "__", "?versionId");
		var targetKey = "testMultipartCopySpecialNames";
		var size = 10 * MainData.MB;
		var client = getClient();
		var sourceBucketName = createBucket(client, 6);
		var targetBucketName = createBucket(client, 6);

		for (var sourceKey : sourceKeys) {
			createKeyWithRandomContent(client, sourceKey, size, sourceBucketName);
			var uploadData = multipartCopy(client, sourceBucketName, sourceKey, targetBucketName, targetKey, size,
					null);
			client.completeMultipartUpload(
					c -> c.bucket(targetBucketName).key(targetKey).uploadId(uploadData.uploadId)
							.multipartUpload(p -> p.parts(uploadData.parts)));
			var response = client.headObject(g -> g.bucket(targetBucketName).key(targetKey));
			assertEquals(size, response.contentLength());
			checkCopyContentUsingRange(sourceBucketName, sourceKey, targetBucketName, targetKey, MainData.MB);
		}

	}

	@Test
	@Tag("Put")
	public void testMultipartUpload() {
		var key = "testMultipartUpload";
		var size = 50 * MainData.MB;
		var metadata = new HashMap<String, String>();
		metadata.put("foo", "bar");
		var client = getClient();
		var bucketName = createBucket(client, 7);

		var uploadData = setupMultipartUpload(client, bucketName, key, size, metadata);
		client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
				.multipartUpload(p -> p.parts(uploadData.parts)));

		var listResponse = client.listObjectsV2(l -> l.bucket(bucketName));
		var objectCount = listResponse.keyCount();
		assertEquals(1, objectCount);
		var bytesUsed = getBytesUsed(listResponse);
		assertEquals(size, bytesUsed);

		var getResponse = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(metadata, getResponse.metadata());

		var body = uploadData.getBody();

		checkContentUsingRange(bucketName, key, body, MainData.MB);
		checkContentUsingRange(bucketName, key, body, 10L * MainData.MB);
		checkContentUsingRandomRange(bucketName, key, body, 100);
	}

	@Test
	@Tag("Copy")
	public void testMultipartCopyVersioned() {
		var targetKey = "testMultipartCopyVersioned";
		var sourceKey = "foo";
		var size = 15 * MainData.MB;
		var client = getClient();
		var sourceBucketName = createBucket(client, 8);
		var targetBucketName = createBucket(client, 8);

		checkConfigureVersioningRetry(sourceBucketName, BucketVersioningStatus.ENABLED);

		createKeyWithRandomContent(client, sourceKey, size, sourceBucketName);
		createKeyWithRandomContent(client, sourceKey, size, sourceBucketName);
		createKeyWithRandomContent(client, sourceKey, size, sourceBucketName);

		var versionIds = new ArrayList<String>();
		var listResponse = client.listObjectVersions(l -> l.bucket(sourceBucketName));
		for (var version : listResponse.versions())
			versionIds.add(version.versionId());

		for (var versionId : versionIds) {
			var uploadData = multipartCopy(sourceBucketName, sourceKey, targetBucketName, targetKey, size, null, 0,
					versionId);
			client.completeMultipartUpload(
					c -> c.bucket(targetBucketName).key(targetKey).uploadId(uploadData.uploadId)
							.multipartUpload(p -> p.parts(uploadData.parts)));
			var response = client.headObject(g -> g.bucket(targetBucketName).key(targetKey));
			assertEquals(size, response.contentLength());
			checkCopyContent(sourceBucketName, sourceKey, targetBucketName, targetKey, versionId);
		}

	}

	@Test
	@Tag("Duplicate")
	public void testMultipartUploadResendPart() {
		var key = "testMultipartUploadResendPart";
		var size = 50 * MainData.MB;
		var client = getClient();
		var bucketName = createBucket(client, 9);

		checkUploadMultipartResend(bucketName, key, size, List.of(0));
		checkUploadMultipartResend(bucketName, key, size, List.of(1));
		checkUploadMultipartResend(bucketName, key, size, List.of(2));
		checkUploadMultipartResend(bucketName, key, size, List.of(1, 2));
		checkUploadMultipartResend(bucketName, key, size, List.of(0, 1, 2, 3, 4, 5));

	}

	@Test
	@Tag("Put")
	public void testMultipartUploadMultipleSizes() {
		var key = "testMultipartUploadMultipleSizes";
		var client = getClient();
		var bucketName = createBucket(client, 10);

		var sizeList = List.of(5 * MainData.MB, 5 * MainData.MB + 100 * MainData.KB,
				5 * MainData.MB + 600 * MainData.KB, 10 * MainData.MB, 10 * MainData.MB + 100 * MainData.KB,
				10 * MainData.MB + 600 * MainData.KB);

		for (var size : sizeList) {
			var uploadData = setupMultipartUpload(client, bucketName, key, size);
			client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
					.multipartUpload(p -> p.parts(uploadData.parts)));
		}

	}

	@Test
	@Tag("Copy")
	public void testMultipartCopyMultipleSizes() {
		var sourceKey = "source";
		var targetKey = "testMultipartCopyMultipleSizes";
		var client = getClient();
		var sourceBucketName = createKeyWithRandomContent(client, 11, sourceKey, 12 * MainData.MB);
		var targetBucketName = createBucket(client, 11);

		var sizeList = List.of(5 * MainData.MB, 5 * MainData.MB + 100 * MainData.KB,
				5 * MainData.MB + 600 * MainData.KB, 10 * MainData.MB, 10 * MainData.MB + 100 * MainData.KB,
				10 * MainData.MB + 600 * MainData.KB);

		for (var size : sizeList) {
			var uploadData = multipartCopy(client, sourceBucketName, sourceKey, targetBucketName, targetKey, size,
					null);
			client.completeMultipartUpload(
					c -> c.bucket(targetBucketName).key(targetKey).uploadId(uploadData.uploadId)
							.multipartUpload(p -> p.parts(uploadData.parts)));
			checkCopyContentUsingRange(sourceBucketName, sourceKey, targetBucketName, targetKey);
		}

	}

	@Test
	@Tag("ERROR")
	public void testMultipartUploadSizeTooSmall() {
		var key = "testMultipartUploadSizeTooSmall";
		var client = getClient();
		var bucketName = createBucket(client, 12);
		var content = Utils.randomTextToLong(10 * MainData.KB);

		var initResponse = client.createMultipartUpload(c -> c.bucket(bucketName).key(key));
		var uploadId = initResponse.uploadId();
		var parts = new ArrayList<CompletedPart>();

		for (int i = 0; i < 10; i++) {
			var partNumber = i + 1;
			var partResponse = client.uploadPart(
					u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(partNumber),
					RequestBody.fromString(content));
			parts.add(CompletedPart.builder().partNumber(partNumber).eTag(partResponse.eTag()).build());
		}

		var e = assertThrows(AwsServiceException.class,
				() -> client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadId)
						.multipartUpload(p -> p.parts(parts))));
		assertEquals(HttpStatus.SC_BAD_REQUEST, e.statusCode());
		assertEquals(MainData.ENTITY_TOO_SMALL, e.awsErrorDetails().errorCode());

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadId));
	}

	@Test
	@Tag("Check")
	public void testMultipartUploadContents() {
		var bucketName = createBucket(13);
		doTestMultipartUploadContents(bucketName, "testMultipartUploadContents", 3);

	}

	@Test
	@Tag("OverWrite")
	public void testMultipartUploadOverwriteExistingObject() {
		var key = "testMultipartUploadOverwriteExistingObject";
		var partCount = 2;
		var client = getClient();
		var bucketName = createBucket(client, 14);
		var content = Utils.randomTextToLong(5 * MainData.MB);

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));

		var initResponse = client.createMultipartUpload(c -> c.bucket(bucketName).key(key));
		var uploadId = initResponse.uploadId();
		var parts = new ArrayList<CompletedPart>();
		var totalContent = new StringBuilder();

		for (int i = 0; i < partCount; i++) {
			var partNumber = i + 1;
			var partResponse = client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId)
					.partNumber(partNumber), RequestBody.fromString(content));
			parts.add(CompletedPart.builder().partNumber(partNumber).eTag(partResponse.eTag()).build());
			totalContent.append(content);
		}

		client.completeMultipartUpload(
				c -> c.bucket(bucketName).key(key).uploadId(uploadId).multipartUpload(p -> p.parts(parts)));

		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		var body = getBody(response);
		assertTrue(totalContent.toString().equals(body), MainData.NOT_MATCHED);

	}

	@Test
	@Tag("OverWrite")
	public void testPutObjectOverwriteMultipartUpload() {
		var key = "testPutObjectOverwriteMultipartUpload";
		var multipartSize = 10 * MainData.MB;
		var client = getClient();
		var bucketName = createBucket(client, 48);
		var content = Utils.randomTextToLong(1 * MainData.MB);

		var uploadData = setupMultipartUpload(client, bucketName, key, multipartSize);
		client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
				.multipartUpload(p -> p.parts(uploadData.parts)));

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));

		var headResponse = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(content.length(), headResponse.contentLength());

		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		var body = getBody(response);
		assertEquals(content.length(), body.length());
		assertTrue(content.equals(body), MainData.NOT_MATCHED);

		checkContentUsingRange(bucketName, key, content, MainData.KB);
	}

	@Test
	@Tag("Cancel")
	public void testAbortMultipartUpload() {
		var key = "testAbortMultipartUpload";
		var size = 10 * MainData.MB;
		var client = getClient();
		var bucketName = createBucket(client, 15);

		var uploadData = setupMultipartUpload(client, bucketName, key, size);
		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadData.uploadId));

		var headResponse = client.listObjectsV2(l -> l.bucket(bucketName));
		var objectCount = headResponse.keyCount();
		assertEquals(0, objectCount);
		var bytesUsed = getBytesUsed(headResponse);
		assertEquals(0, bytesUsed);

	}

	@Test
	@Tag("ERROR")
	public void testAbortMultipartUploadNotFound() {
		var key = "testAbortMultipartUploadNotFound";
		var client = getClient();
		var bucketName = createBucket(client, 16);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.empty());

		var e = assertThrows(AwsServiceException.class,
				() -> client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId("nonexistent")));
		assertEquals(HttpStatus.SC_NOT_FOUND, e.statusCode());
		assertEquals(MainData.NO_SUCH_UPLOAD, e.awsErrorDetails().errorCode());

	}

	@Test
	@Tag("List")
	public void testListMultipartUpload() {
		var key = "testListMultipartUpload";
		var key2 = "testListMultipartUpload2";
		var client = getClient();
		var bucketName = createBucket(client, 17);

		var uploadData1 = setupMultipartUpload(client, bucketName, key, 5 * MainData.MB);
		var uploadData2 = setupMultipartUpload(client, bucketName, key, 6 * MainData.MB);
		var uploadData3 = setupMultipartUpload(client, bucketName, key2, 5 * MainData.MB);

		var uploadIds = List.of(uploadData1.uploadId, uploadData2.uploadId, uploadData3.uploadId);

		var response = client.listMultipartUploads(l -> l.bucket(bucketName));
		var getUploadIds = new ArrayList<String>();

		for (var uploadData : response.uploads()) {
			getUploadIds.add(uploadData.uploadId());
		}

		for (var uploadId : uploadIds) {
			assertTrue(getUploadIds.contains(uploadId));
		}

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadIds.get(0)));
		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadIds.get(1)));
		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key2).uploadId(uploadIds.get(2)));
	}

	@Test
	@Tag("ERROR")
	public void testMultipartUploadMissingPart() {
		var key = "testMultipartUploadMissingPart";
		var body = "test";
		var client = getClient();
		var bucketName = createBucket(client, 18);

		var initResponse = client.createMultipartUpload(c -> c.bucket(bucketName).key(key));
		var uploadId = initResponse.uploadId();

		var parts = new ArrayList<CompletedPart>();
		var partResponse = client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(1),
				RequestBody.fromString(body));
		parts.add(CompletedPart.builder().partNumber(9999).eTag(partResponse.eTag()).build());

		var e = assertThrows(AwsServiceException.class, () -> client.completeMultipartUpload(
				c -> c.bucket(bucketName).key(key).uploadId(uploadId).multipartUpload(p -> p.parts(parts))));

		assertEquals(HttpStatus.SC_BAD_REQUEST, e.statusCode());
		assertEquals(MainData.INVALID_PART, e.awsErrorDetails().errorCode());

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadId));
	}

	@Test
	@Tag("ERROR")
	public void testMultipartUploadIncorrectEtag() {
		var key = "testMultipartUploadIncorrectEtag";
		var client = getClient();
		var bucketName = createBucket(client, 19);

		var initResponse = client.createMultipartUpload(c -> c.bucket(bucketName).key(key));
		var uploadId = initResponse.uploadId();

		var parts = new ArrayList<CompletedPart>();
		client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(1),
				RequestBody.fromString("test"));
		parts.add(CompletedPart.builder().partNumber(1).eTag("ffffffffffffffffffffffffffffffff").build());

		var e = assertThrows(AwsServiceException.class, () -> client
				.completeMultipartUpload(
						c -> c.bucket(bucketName).key(key).uploadId(uploadId)
								.multipartUpload(p -> p.parts(parts))));

		assertEquals(HttpStatus.SC_BAD_REQUEST, e.statusCode());
		assertEquals(MainData.INVALID_PART, e.awsErrorDetails().errorCode());

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadId));
	}

	@Test
	@Tag("Overwrite")
	public void testAtomicMultipartUploadWrite() {
		var client = getClient();
		var bucketName = createBucket(client, 20);
		var key = "testAtomicMultipartUploadWrite";
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		var initResponse = client.createMultipartUpload(c -> c.bucket(bucketName).key(key));
		var uploadId = initResponse.uploadId();

		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		var body = getBody(response);
		assertEquals("bar", body);

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadId));

		response = client.getObject(g -> g.bucket(bucketName).key(key));
		body = getBody(response);
		assertEquals("bar", body);

	}

	@Test
	@Tag("List")
	public void testMultipartUploadList() {
		var key = "testMultipartUploadList";
		var size = 50 * MainData.MB;
		var client = getClient();
		var bucketName = createBucket(client, 21);

		var uploadData = setupMultipartUpload(client, bucketName, key, size);

		var response = client.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadData.uploadId));
		partsETagCompare(uploadData.parts, response.parts());

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadData.uploadId));

	}

	@Test
	@Tag("Cancel")
	public void testAbortMultipartUploadList() {
		var key = "testAbortMultipartUploadList";
		var size = 10 * MainData.MB;
		var client = getClient();
		var bucketName = createBucket(client, 22);

		var uploadData = setupMultipartUpload(client, bucketName, key, size);
		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadData.uploadId));

		var listResponse = client.listMultipartUploads(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.uploads().size());

	}

	@Test
	@Tag("Copy")
	public void testMultipartCopyMany() {
		var sourceKey = "testMultipartCopyMany";
		var size = 10 * MainData.MB;
		var client = getClient();
		var bucketName = createBucket(client, 23);
		var body = new StringBuilder();

		var uploadData = setupMultipartUpload(client, bucketName, sourceKey, size);
		client.completeMultipartUpload(c -> c.bucket(bucketName).key(sourceKey).uploadId(uploadData.uploadId)
				.multipartUpload(p -> p.parts(uploadData.parts)));
		body.append(uploadData.body);
		checkContentUsingRange(bucketName, sourceKey, body.toString(), MainData.MB);

		var targetKey1 = "testMultipartCopyMany1";
		var uploadData2 = multipartCopy(bucketName, sourceKey, bucketName, targetKey1, size, client, 0, null);
		var copyData1 = multipartUpload(client, bucketName, targetKey1, size, uploadData2);
		client.completeMultipartUpload(c -> c.bucket(bucketName).key(targetKey1).uploadId(copyData1.uploadId)
				.multipartUpload(p -> p.parts(copyData1.parts)));
		body.append(copyData1.body);
		checkContentUsingRange(bucketName, targetKey1, body.toString(), MainData.MB);

		var targetKey2 = "testMultipartCopyMany2";
		var uploadData3 = multipartCopy(bucketName, targetKey1, bucketName, targetKey2, size * 2, client, 0, null);
		var copyData2 = multipartUpload(client, bucketName, targetKey2, size, uploadData3);
		client.completeMultipartUpload(c -> c.bucket(bucketName).key(targetKey2).uploadId(copyData2.uploadId)
				.multipartUpload(p -> p.parts(copyData2.parts)));

		body.append(copyData2.body);
		checkContentUsingRange(bucketName, targetKey2, body.toString(), MainData.MB);

	}

	@Test
	@Tag("List")
	public void testMultipartListParts() {
		var key = "testMultipartListParts";
		var size = 50 * MainData.MB;
		var client = getClient();
		var bucketName = createBucket(client, 24);

		var uploadData = setupMultipartUpload(client, bucketName, key, size, 1 * MainData.MB);

		var index = 0;
		while (true) {
			var partNumber = index;
			var response = client.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
					.maxParts(10).partNumberMarker(partNumber));

			assertEquals(10, response.parts().size());
			partsETagCompare(uploadData.parts.subList(index, index + 10), response.parts());
			if (Boolean.TRUE.equals(response.isTruncated())) {
				index = response.nextPartNumberMarker();
			} else {
				break;
			}
		}

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadData.uploadId));
	}

	@Test
	@Tag("checksum")
	public void testMultipartUploadChecksumUseChunkEncoding() {
		record TestConfig(
				RequestChecksumCalculation requestOption,
				ResponseChecksumValidation responseOption,
				ChecksumType checksumType,
				List<ChecksumAlgorithm> checksums) {
		}

		var bucketName = createBucket(25);

		// FULL_OBJECT와 COMPOSITE 타입의 체크섬 알고리즘 정의
		var fullObjectChecksums = CheckSum.FULL_OBJECT_ALGORITHMS;
		var compositeChecksums = CheckSum.COMPOSITE_ALGORITHMS;

		var configs = List.of(
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.FULL_OBJECT, fullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.FULL_OBJECT, fullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.FULL_OBJECT, fullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.FULL_OBJECT, fullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.COMPOSITE, compositeChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.COMPOSITE, compositeChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.COMPOSITE, compositeChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.COMPOSITE, compositeChecksums));

		for (var config : configs) {
			var client = getClient(true, config.requestOption, config.responseOption);
			var asyncClient = getAsyncClient(true, config.requestOption, config.responseOption);

			for (var checksum : config.checksums) {
				var prefix = String.format("req_%s/resp_%s",
						config.requestOption().name(),
						config.responseOption().name());

				var key = prefix + "/sync/" + config.checksumType().name().toLowerCase() + "/" + checksum.name();
				var asyncKey = prefix + "/async/" + config.checksumType().name().toLowerCase() + "/" + checksum.name();

				multipartUpload(client, bucketName, key, config.checksumType, checksum);
				multipartUpload(asyncClient, bucketName, asyncKey, config.checksumType, checksum);
			}
		}
	}

	@Test
	@Tag("checksum")
	public void testMultipartUploadChecksum() {
		record TestConfig(
				RequestChecksumCalculation requestOption,
				ResponseChecksumValidation responseOption,
				ChecksumType checksumType,
				List<ChecksumAlgorithm> checksums) {
		}

		var bucketName = createBucket(26);

		// FULL_OBJECT와 COMPOSITE 타입의 체크섬 알고리즘 정의
		var fullObjectChecksums = CheckSum.FULL_OBJECT_ALGORITHMS;
		var compositeChecksums = CheckSum.COMPOSITE_ALGORITHMS;

		var configs = List.of(
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.FULL_OBJECT, fullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.FULL_OBJECT, fullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.FULL_OBJECT, fullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.FULL_OBJECT, fullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.COMPOSITE, compositeChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.COMPOSITE, compositeChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.COMPOSITE, compositeChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.COMPOSITE, compositeChecksums));

		for (var config : configs) {
			var client = getClient(false, config.requestOption, config.responseOption);
			var asyncClient = getAsyncClient(false, config.requestOption, config.responseOption);

			for (var checksum : config.checksums) {
				var prefix = String.format("req_%s/resp_%s",
						config.requestOption().name(),
						config.responseOption().name());

				var key = prefix + "/sync/" + config.checksumType().name().toLowerCase() + "/" + checksum.name();
				var asyncKey = prefix + "/async/" + config.checksumType().name().toLowerCase() + "/" + checksum.name();

				multipartUpload(client, bucketName, key, config.checksumType, checksum);
				multipartUpload(asyncClient, bucketName, asyncKey, config.checksumType, checksum);
			}
		}
	}

	@Test
	@Tag("checksum-failure")
	public void testMultipartUploadChecksumFailure() {
		record TestConfig(
				RequestChecksumCalculation requestOption,
				ResponseChecksumValidation responseOption,
				ChecksumType checksumType,
				List<ChecksumAlgorithm> checksums) {
		}

		var bucketName = createBucket(27);

		// FULL_OBJECT 타입에서 지원되지 않는 체크섬 알고리즘 (CRC 계열 이외 전체)
		var unsupportedFullObjectChecksums = List.of(
				ChecksumAlgorithm.SHA1,
				ChecksumAlgorithm.SHA256,
				ChecksumAlgorithm.MD5,
				ChecksumAlgorithm.SHA512,
				ChecksumAlgorithm.XXHASH64,
				ChecksumAlgorithm.XXHASH3,
				ChecksumAlgorithm.XXHASH128);

		// COMPOSITE 타입에서 지원되지 않는 체크섬 알고리즘
		var unsupportedCompositeChecksums = List.of(
				ChecksumAlgorithm.CRC64_NVME);

		var configs = List.of(
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.FULL_OBJECT, unsupportedFullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.FULL_OBJECT, unsupportedFullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.FULL_OBJECT, unsupportedFullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.FULL_OBJECT, unsupportedFullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.COMPOSITE, unsupportedCompositeChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.COMPOSITE, unsupportedCompositeChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.COMPOSITE, unsupportedCompositeChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.COMPOSITE, unsupportedCompositeChecksums));

		for (var config : configs) {
			var client = getClient(true, config.requestOption, config.responseOption);
			var asyncClient = getAsyncClient(true, config.requestOption, config.responseOption);

			for (var checksum : config.checksums) {
				var prefix = String.format("req_%s/resp_%s",
						config.requestOption().name(),
						config.responseOption().name());

				var key = prefix + "/sync/" + config.checksumType().name().toLowerCase() + "/" + checksum.name();
				var asyncKey = prefix + "/async/" + config.checksumType().name().toLowerCase() + "/" + checksum.name();

				var e = assertThrows(InvalidRequestException.class,
						() -> multipartUpload(client, bucketName, key, config.checksumType, checksum));
				assertEquals(HttpStatus.SC_BAD_REQUEST, e.statusCode());
				assertEquals(MainData.INVALID_REQUEST, e.awsErrorDetails().errorCode());

				var e2 = assertThrows(CompletionException.class,
						() -> multipartUpload(asyncClient, bucketName, asyncKey, config.checksumType, checksum));
				var e3 = (AwsServiceException) e2.getCause();
				assertEquals(HttpStatus.SC_BAD_REQUEST, e3.statusCode());
				assertEquals(MainData.INVALID_REQUEST, e3.awsErrorDetails().errorCode());
			}
		}
	}

	@Test
	@Tag("checksum")
	public void testMultipartCopyChecksum() {
		record TestConfig(
				RequestChecksumCalculation requestOption,
				ResponseChecksumValidation responseOption,
				ChecksumType checksumType,
				List<ChecksumAlgorithm> checksums) {
		}

		var bucketName = createBucket(28);

		// FULL_OBJECT와 COMPOSITE 타입의 체크섬 알고리즘 정의
		var fullObjectChecksums = CheckSum.FULL_OBJECT_ALGORITHMS;
		var compositeChecksums = CheckSum.COMPOSITE_ALGORITHMS;

		var configs = List.of(
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.FULL_OBJECT, fullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.FULL_OBJECT, fullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.FULL_OBJECT, fullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.FULL_OBJECT, fullObjectChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.COMPOSITE, compositeChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.COMPOSITE, compositeChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_REQUIRED,
						ChecksumType.COMPOSITE, compositeChecksums),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_SUPPORTED,
						ChecksumType.COMPOSITE, compositeChecksums));

		for (var config : configs) {
			var client = getClient(true, config.requestOption, config.responseOption);
			var asyncClient = getAsyncClient(true, config.requestOption, config.responseOption);

			for (var checksum : config.checksums) {
				var prefix = String.format("req_%s/resp_%s",
						config.requestOption().name(),
						config.responseOption().name());

				var key = prefix + "/sync/" + config.checksumType().name().toLowerCase() + "/" + checksum.name();
				var asyncKey = prefix + "/async/" + config.checksumType().name().toLowerCase() + "/" + checksum.name();

				multipartUpload(client, bucketName, key, config.checksumType, checksum);
				multipartCopy(client, bucketName, key, bucketName, key, checksum);
				multipartUpload(asyncClient, bucketName, asyncKey, config.checksumType, checksum);
				multipartCopy(asyncClient, bucketName, asyncKey, bucketName, asyncKey, checksum);
			}
		}
	}

	@Test
	@Tag("checksum")
	public void testcreateMultipartUploadEmptyChecksumAlgorithm() {
		var client = getClient();
		var bucketName = createBucket(client, 29);
		var key = "testcreateMultipartUploadEmptyChecksumAlgorithm";
		var checksumType = ChecksumType.FULL_OBJECT;

		var e = assertThrows(InvalidRequestException.class,
				() -> client.createMultipartUpload(c -> c
						.bucket(bucketName)
						.key(key)
						.checksumType(checksumType)));
		assertEquals(HttpStatus.SC_BAD_REQUEST, e.statusCode());
		assertEquals(MainData.INVALID_REQUEST, e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("checksum")
	public void testcreateMultipartUploadEmptyChecksumType() {
		var client = getClient();
		var bucketName = createBucket(client, 30);
		var key = "testcreateMultipartUploadEmptyChecksumType";
		var size = 10 * MainData.MB;
		var partSize = 5 * MainData.MB;
		var checksumType = ChecksumType.COMPOSITE;
		var checksum = ChecksumAlgorithm.CRC32;
		var uploadData = new MultipartUploadV2Data();

		var createResponse = client.createMultipartUpload(c -> c
				.bucket(bucketName)
				.key(key)
				.checksumAlgorithm(checksum));
		uploadData.uploadId = createResponse.uploadId();

		var parts = Utils.generateRandomString(size, partSize);

		for (var Part : parts) {
			uploadData.appendBody(Part);
			var partResponse = client.uploadPart(u -> u
					.bucket(bucketName)
					.key(key)
					.uploadId(uploadData.uploadId)
					.checksumAlgorithm(checksum)
					.partNumber(uploadData.nextPartNumber()),
					RequestBody.fromString(Part));
			checksumCompare(checksum, Part, partResponse);
			uploadData.addPart(checksum, partResponse);
		}

		var completeResponse = client.completeMultipartUpload(c -> c
				.bucket(bucketName)
				.key(key)
				.uploadId(uploadData.uploadId)
				.checksumType(checksumType)
				.multipartUpload(p -> p.parts(uploadData.parts)));

		checksumCompare(checksum, uploadData, completeResponse);
	}

	@Test
	@Tag("If Match")
	// 소스 오브젝트와 일치하는 copy-source-if-match 조건으로 UploadPartCopy 성공 확인
	public void testUploadPartCopyIfMatchGood() {
		var client = getClient();
		var bucketName = createBucket(client, 31);
		var source = "testUploadPartCopyIfMatchGoodSource";
		var target = "testUploadPartCopyIfMatchGoodTarget";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(source), RequestBody.fromString(source)).eTag();
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(target)).uploadId();

		var partResponse = client.uploadPartCopy(c -> c.sourceBucket(bucketName).sourceKey(source)
				.copySourceIfMatch(eTag)
				.destinationBucket(bucketName).destinationKey(target).uploadId(uploadId).partNumber(1));

		client.completeMultipartUpload(c -> c.bucket(bucketName).key(target).uploadId(uploadId)
				.multipartUpload(p -> p.parts(CompletedPart.builder().partNumber(1)
						.eTag(partResponse.copyPartResult().eTag()).build())));

		var response = client.getObject(g -> g.bucket(bucketName).key(target));
		assertEquals(source, getBody(response));
	}

	@Test
	@Tag("If Match")
	// 소스 오브젝트와 일치하지 않는 copy-source-if-match 조건으로 UploadPartCopy 시 412 실패 확인
	public void testUploadPartCopyIfMatchFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 32);
		var source = "testUploadPartCopyIfMatchFailedSource";
		var target = "testUploadPartCopyIfMatchFailedTarget";

		client.putObject(p -> p.bucket(bucketName).key(source), RequestBody.fromString(source));
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(target)).uploadId();

		var e = assertThrows(AwsServiceException.class,
				() -> client.uploadPartCopy(c -> c.sourceBucket(bucketName).sourceKey(source)
						.copySourceIfMatch("ABC")
						.destinationBucket(bucketName).destinationKey(target).uploadId(uploadId).partNumber(1)));

		assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e.statusCode());
		assertEquals(MainData.PRECONDITION_FAILED, e.awsErrorDetails().errorCode());

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(target).uploadId(uploadId));
	}

	@Test
	@Tag("If Match")
	// 소스 오브젝트와 일치하지 않는 copy-source-if-none-match 조건으로 UploadPartCopy 성공 확인
	public void testUploadPartCopyIfNoneMatchGood() {
		var client = getClient();
		var bucketName = createBucket(client, 33);
		var source = "testUploadPartCopyIfNoneMatchGoodSource";
		var target = "testUploadPartCopyIfNoneMatchGoodTarget";

		client.putObject(p -> p.bucket(bucketName).key(source), RequestBody.fromString(source));
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(target)).uploadId();

		var partResponse = client.uploadPartCopy(c -> c.sourceBucket(bucketName).sourceKey(source)
				.copySourceIfNoneMatch("ABC")
				.destinationBucket(bucketName).destinationKey(target).uploadId(uploadId).partNumber(1));

		client.completeMultipartUpload(c -> c.bucket(bucketName).key(target).uploadId(uploadId)
				.multipartUpload(p -> p.parts(CompletedPart.builder().partNumber(1)
						.eTag(partResponse.copyPartResult().eTag()).build())));

		var response = client.getObject(g -> g.bucket(bucketName).key(target));
		assertEquals(source, getBody(response));
	}

	@Test
	@Tag("If Match")
	// 소스 오브젝트와 일치하는 copy-source-if-none-match 조건으로 UploadPartCopy 시 412 실패 확인
	public void testUploadPartCopyIfNoneMatchFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 34);
		var source = "testUploadPartCopyIfNoneMatchFailedSource";
		var target = "testUploadPartCopyIfNoneMatchFailedTarget";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(source), RequestBody.fromString(source)).eTag();
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(target)).uploadId();

		var e = assertThrows(AwsServiceException.class,
				() -> client.uploadPartCopy(c -> c.sourceBucket(bucketName).sourceKey(source)
						.copySourceIfNoneMatch(eTag)
						.destinationBucket(bucketName).destinationKey(target).uploadId(uploadId).partNumber(1)));

		assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e.statusCode());
		assertEquals(MainData.PRECONDITION_FAILED, e.awsErrorDetails().errorCode());

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(target).uploadId(uploadId));
	}

	@Test
	@Tag("IfMatch")
	@Tag("IfNoneMatch")
	// UploadPartCopy 요청에 If-Match와 If-None-Match를 함께 지정하면 501로 거부되는지 확인
	public void testUploadPartCopyIfMatchAndIfNoneMatch() {
		var client = getClient();
		var bucketName = createBucket(client, 35);
		var source = "testUploadPartCopyIfMatchAndIfNoneMatchSource";
		var target = "testUploadPartCopyIfMatchAndIfNoneMatchTarget";

		client.putObject(p -> p.bucket(bucketName).key(source), RequestBody.fromString(source));
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(target)).uploadId();

		var e = assertThrows(AwsServiceException.class,
				() -> client.uploadPartCopy(c -> c.sourceBucket(bucketName).sourceKey(source)
						.destinationBucket(bucketName).destinationKey(target).uploadId(uploadId).partNumber(1)
						.overrideConfiguration(o -> o.putHeader("If-Match", "ABC").putHeader("If-None-Match", "DEF"))));

		assertEquals(HttpStatus.SC_NOT_IMPLEMENTED, e.statusCode());
		assertEquals(MainData.NOT_IMPLEMENTED, e.awsErrorDetails().errorCode());

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(target).uploadId(uploadId));
	}

	@Test
	@Tag("IfMatch")
	@Tag("IfNoneMatch")
	// UploadPartCopy 요청에 If-Match와 If-None-Match: * 를 함께 지정하면 501로 거부되는지 확인
	public void testUploadPartCopyIfMatchAndIfNoneMatchAny() {
		var client = getClient();
		var bucketName = createBucket(client, 36);
		var source = "testUploadPartCopyIfMatchAndIfNoneMatchAnySource";
		var target = "testUploadPartCopyIfMatchAndIfNoneMatchAnyTarget";

		client.putObject(p -> p.bucket(bucketName).key(source), RequestBody.fromString(source));
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(target)).uploadId();

		var e = assertThrows(AwsServiceException.class,
				() -> client.uploadPartCopy(c -> c.sourceBucket(bucketName).sourceKey(source)
						.destinationBucket(bucketName).destinationKey(target).uploadId(uploadId).partNumber(1)
						.overrideConfiguration(o -> o.putHeader("If-Match", "ABC").putHeader("If-None-Match", "*"))));

		assertEquals(HttpStatus.SC_NOT_IMPLEMENTED, e.statusCode());
		assertEquals(MainData.NOT_IMPLEMENTED, e.awsErrorDetails().errorCode());

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(target).uploadId(uploadId));
	}

	@Test
	@Tag("If Match")
	// 소스 오브젝트 업로드 이전 시간의 copy-source-if-modified-since 조건으로 UploadPartCopy 성공 확인
	public void testUploadPartCopyIfModifiedSinceGood() {
		var client = getClient();
		var bucketName = createBucket(client, 37);
		var source = "testUploadPartCopyIfModifiedSinceGoodSource";
		var target = "testUploadPartCopyIfModifiedSinceGoodTarget";

		client.putObject(p -> p.bucket(bucketName).key(source), RequestBody.fromString(source));
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(target)).uploadId();

		var days = LocalDateTime.of(1994, 9, 29, 19, 43, 31).toInstant(ZoneOffset.UTC);

		var partResponse = client.uploadPartCopy(c -> c.sourceBucket(bucketName).sourceKey(source)
				.copySourceIfModifiedSince(days)
				.destinationBucket(bucketName).destinationKey(target).uploadId(uploadId).partNumber(1));

		client.completeMultipartUpload(c -> c.bucket(bucketName).key(target).uploadId(uploadId)
				.multipartUpload(p -> p.parts(CompletedPart.builder().partNumber(1)
						.eTag(partResponse.copyPartResult().eTag()).build())));

		var response = client.getObject(g -> g.bucket(bucketName).key(target));
		assertEquals(source, getBody(response));
	}

	@Test
	@Tag("If Match")
	// 소스 오브젝트 업로드 이후 시간의 copy-source-if-modified-since 조건으로 UploadPartCopy 시 412 실패 확인
	public void testUploadPartCopyIfModifiedSinceFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 38);
		var source = "testUploadPartCopyIfModifiedSinceFailedSource";
		var target = "testUploadPartCopyIfModifiedSinceFailedTarget";

		client.putObject(p -> p.bucket(bucketName).key(source), RequestBody.fromString(source));
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(target)).uploadId();

		// 미래 날짜는 RFC 7232에 따라 무시되므로 업로드 시간 + 1초를 지정하고 1초 대기
		var lastModified = client.headObject(h -> h.bucket(bucketName).key(source)).lastModified();
		var after = lastModified.plus(1, ChronoUnit.SECONDS);

		delay(1000);

		var e = assertThrows(AwsServiceException.class,
				() -> client.uploadPartCopy(c -> c.sourceBucket(bucketName).sourceKey(source)
						.copySourceIfModifiedSince(after)
						.destinationBucket(bucketName).destinationKey(target).uploadId(uploadId).partNumber(1)));

		assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e.statusCode());
		assertEquals(MainData.PRECONDITION_FAILED, e.awsErrorDetails().errorCode());

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(target).uploadId(uploadId));
	}

	@Test
	@Tag("If Match")
	// 소스 오브젝트 업로드 이후 시간의 copy-source-if-unmodified-since 조건으로 UploadPartCopy 성공 확인
	public void testUploadPartCopyIfUnmodifiedSinceGood() {
		var client = getClient();
		var bucketName = createBucket(client, 39);
		var source = "testUploadPartCopyIfUnmodifiedSinceGoodSource";
		var target = "testUploadPartCopyIfUnmodifiedSinceGoodTarget";

		client.putObject(p -> p.bucket(bucketName).key(source), RequestBody.fromString(source));
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(target)).uploadId();

		var days = LocalDateTime.of(2100, 9, 29, 19, 43, 31).toInstant(ZoneOffset.UTC);

		var partResponse = client.uploadPartCopy(c -> c.sourceBucket(bucketName).sourceKey(source)
				.copySourceIfUnmodifiedSince(days)
				.destinationBucket(bucketName).destinationKey(target).uploadId(uploadId).partNumber(1));

		client.completeMultipartUpload(c -> c.bucket(bucketName).key(target).uploadId(uploadId)
				.multipartUpload(p -> p.parts(CompletedPart.builder().partNumber(1)
						.eTag(partResponse.copyPartResult().eTag()).build())));

		var response = client.getObject(g -> g.bucket(bucketName).key(target));
		assertEquals(source, getBody(response));
	}

	@Test
	@Tag("If Match")
	// 소스 오브젝트 업로드 이전 시간의 copy-source-if-unmodified-since 조건으로 UploadPartCopy 시 412 실패 확인
	public void testUploadPartCopyIfUnmodifiedSinceFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 40);
		var source = "testUploadPartCopyIfUnmodifiedSinceFailedSource";
		var target = "testUploadPartCopyIfUnmodifiedSinceFailedTarget";

		client.putObject(p -> p.bucket(bucketName).key(source), RequestBody.fromString(source));
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(target)).uploadId();

		var days = LocalDateTime.of(1994, 9, 29, 19, 43, 31).toInstant(ZoneOffset.UTC);

		var e = assertThrows(AwsServiceException.class,
				() -> client.uploadPartCopy(c -> c.sourceBucket(bucketName).sourceKey(source)
						.copySourceIfUnmodifiedSince(days)
						.destinationBucket(bucketName).destinationKey(target).uploadId(uploadId).partNumber(1)));

		assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e.statusCode());
		assertEquals(MainData.PRECONDITION_FAILED, e.awsErrorDetails().errorCode());

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(target).uploadId(uploadId));
	}

	@Test
	@Tag("IfMatch")
	// 대상 오브젝트와 일치하는 If-Match 조건으로 CompleteMultipartUpload 덮어쓰기 성공 확인
	public void testCompleteMultipartUploadIfMatchGood() {
		var client = getClient();
		var bucketName = createBucket(client, 41);
		var key = "testCompleteMultipartUploadIfMatchGood";
		var size = 5 * MainData.MB;

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("old")).eTag();

		var uploadData = setupMultipartUpload(client, bucketName, key, size);
		client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
				.multipartUpload(p -> p.parts(uploadData.parts)).ifMatch(eTag));

		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(uploadData.getBody(), getBody(response));
	}

	@Test
	@Tag("IfMatch")
	// 대상 오브젝트와 일치하지 않는 If-Match 조건으로 CompleteMultipartUpload 시 412 실패 확인
	public void testCompleteMultipartUploadIfMatchFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 42);
		var key = "testCompleteMultipartUploadIfMatchFailed";
		var size = 5 * MainData.MB;

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("old"));

		var uploadData = setupMultipartUpload(client, bucketName, key, size);
		var e = assertThrows(AwsServiceException.class,
				() -> client.completeMultipartUpload(c -> c.bucket(bucketName).key(key)
						.uploadId(uploadData.uploadId)
						.multipartUpload(p -> p.parts(uploadData.parts))
						.ifMatch("ABCDEFGHIJKLMNOPQRSTUVWXYZ")));

		// CompleteMultipartUpload는 처리 시작 후 실패할 경우 200 OK 본문에 에러가 포함될 수 있음
		assertTrue(e.statusCode() == HttpStatus.SC_PRECONDITION_FAILED || e.statusCode() == HttpStatus.SC_OK,
				"statusCode: " + e.statusCode());
		assertEquals(MainData.PRECONDITION_FAILED, e.awsErrorDetails().errorCode());

		// 덮어쓰기 되지 않았는지 확인
		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals("old", getBody(response));
	}

	@Test
	@Tag("IfNoneMatch")
	// 존재하지 않는 키에 If-None-Match: * 조건으로 CompleteMultipartUpload 성공 확인
	public void testCompleteMultipartUploadIfNoneMatchGood() {
		var client = getClient();
		var bucketName = createBucket(client, 43);
		var key = "testCompleteMultipartUploadIfNoneMatchGood";
		var size = 5 * MainData.MB;

		var uploadData = setupMultipartUpload(client, bucketName, key, size);
		client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
				.multipartUpload(p -> p.parts(uploadData.parts)).ifNoneMatch("*"));

		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(uploadData.getBody(), getBody(response));
	}

	@Test
	@Tag("IfNoneMatch")
	// 이미 존재하는 키에 If-None-Match: * 조건으로 CompleteMultipartUpload 시 412 실패 확인
	public void testCompleteMultipartUploadIfNoneMatchFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 44);
		var key = "testCompleteMultipartUploadIfNoneMatchFailed";
		var size = 5 * MainData.MB;

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("old"));

		var uploadData = setupMultipartUpload(client, bucketName, key, size);
		var e = assertThrows(AwsServiceException.class,
				() -> client.completeMultipartUpload(c -> c.bucket(bucketName).key(key)
						.uploadId(uploadData.uploadId)
						.multipartUpload(p -> p.parts(uploadData.parts))
						.ifNoneMatch("*")));

		// CompleteMultipartUpload는 처리 시작 후 실패할 경우 200 OK 본문에 에러가 포함될 수 있음
		assertTrue(e.statusCode() == HttpStatus.SC_PRECONDITION_FAILED || e.statusCode() == HttpStatus.SC_OK,
				"statusCode: " + e.statusCode());
		assertEquals(MainData.PRECONDITION_FAILED, e.awsErrorDetails().errorCode());

		// 덮어쓰기 되지 않았는지 확인
		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals("old", getBody(response));
	}

	@Test
	@Tag("IfMatch")
	@Tag("IfNoneMatch")
	// If-Match와 If-None-Match를 함께 지정하면 501로 거부되는지 확인
	public void testCompleteMultipartUploadIfMatchAndIfNoneMatch() {
		var client = getClient();
		var bucketName = createBucket(client, 45);
		var key = "testCompleteMultipartUploadIfMatchAndIfNoneMatch";
		var size = 5 * MainData.MB;

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("old")).eTag();

		var uploadData = setupMultipartUpload(client, bucketName, key, size);
		var e = assertThrows(AwsServiceException.class,
				() -> client.completeMultipartUpload(c -> c.bucket(bucketName).key(key)
						.uploadId(uploadData.uploadId)
						.multipartUpload(p -> p.parts(uploadData.parts))
						.ifMatch(eTag).ifNoneMatch(eTag)));
		assertEquals(HttpStatus.SC_NOT_IMPLEMENTED, e.statusCode());
		assertEquals(MainData.NOT_IMPLEMENTED, e.awsErrorDetails().errorCode());

		// 덮어쓰기 되지 않았는지 확인
		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals("old", getBody(response));
	}

	@Test
	@Tag("IfMatch")
	@Tag("IfNoneMatch")
	// If-Match와 If-None-Match: * 를 함께 지정하면 501로 거부되는지 확인
	public void testCompleteMultipartUploadIfMatchAndIfNoneMatchAny() {
		var client = getClient();
		var bucketName = createBucket(client, 46);
		var key = "testCompleteMultipartUploadIfMatchAndIfNoneMatchAny";
		var size = 5 * MainData.MB;

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("old")).eTag();

		var uploadData = setupMultipartUpload(client, bucketName, key, size);
		var e = assertThrows(AwsServiceException.class,
				() -> client.completeMultipartUpload(c -> c.bucket(bucketName).key(key)
						.uploadId(uploadData.uploadId)
						.multipartUpload(p -> p.parts(uploadData.parts))
						.ifMatch(eTag).ifNoneMatch("*")));
		assertEquals(HttpStatus.SC_NOT_IMPLEMENTED, e.statusCode());
		assertEquals(MainData.NOT_IMPLEMENTED, e.awsErrorDetails().errorCode());

		// 덮어쓰기 되지 않았는지 확인
		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals("old", getBody(response));
	}

	@Test
	@Tag("Cancel")
	public void testMultipartUploadAbortDuringUpload() {
		var client = getClient();
		var bucketName = createBucket(client, 47);
		var key = "testMultipartUploadAbortDuringUpload";
		var partBody = Utils.randomTextToLong(5 * MainData.MB);

		var initResponse = client.createMultipartUpload(c -> c.bucket(bucketName).key(key));
		var uploadId = initResponse.uploadId();

		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadId));

		var e = assertThrows(NoSuchUploadException.class,
				() -> client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(1),
						RequestBody.fromString(partBody)));
		assertEquals(HttpStatus.SC_NOT_FOUND, e.statusCode());
		assertEquals(MainData.NO_SUCH_UPLOAD, e.awsErrorDetails().errorCode());
	}

	private static final String DIGITS = "0123456789";

	private record SmallUpload(String uploadId, List<String> eTags) {
	}

	private static CompletedPart part(int partNumber, String eTag) {
		return CompletedPart.builder().partNumber(partNumber).eTag(eTag).build();
	}

	/** 10바이트짜리 파트를 count 개 올리고 업로드 ID 와 ETag 목록을 돌려준다. */
	private SmallUpload uploadSmallParts(S3Client client, String bucketName, String key, int count) {
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)).uploadId();
		var eTags = new ArrayList<String>();
		for (var number = 1; number <= count; number++) {
			var partNumber = number;
			eTags.add(client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(partNumber),
					RequestBody.fromString(DIGITS)).eTag());
		}
		return new SmallUpload(uploadId, eTags);
	}

	private static byte[] filledBytes(char value, int size) {
		var bytes = new byte[size];
		java.util.Arrays.fill(bytes, (byte) value);
		return bytes;
	}

	@Test
	@Tag("ERROR")
	public void testUploadPartInvalidPartNumber() {
		var key = "testUploadPartInvalidPartNumber";
		var client = getClient();
		var bucketName = createBucket(client, 49);
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)).uploadId();
		// 파트 번호는 1~10000
		for (var partNumber : List.of(0, 10001)) {
			assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT,
					() -> client.uploadPart(
							u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(partNumber),
							RequestBody.fromString("content")));
		}
		client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(10000),
				RequestBody.fromString("content"));
		var parts = client.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadId)).parts();
		assertEquals(List.of(10000), parts.stream().map(p -> p.partNumber()).toList());
	}

	@Test
	@Tag("ERROR")
	public void testUploadPartNoSuchUpload() {
		var key = "testUploadPartNoSuchUpload";
		var client = getClient();
		var bucketName = createBucket(client, 50);
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)).uploadId();
		// 없는 업로드 ID, 다른 키의 업로드 ID
		for (var target : List.of(List.of(key, "invalid"), List.of(key + "_other", uploadId))) {
			var targetKey = target.get(0);
			var targetUploadId = target.get(1);
			assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_UPLOAD,
					() -> client.uploadPart(
							u -> u.bucket(bucketName).key(targetKey).uploadId(targetUploadId).partNumber(1),
							RequestBody.fromString("content")));
			assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_UPLOAD,
					() -> client.listParts(l -> l.bucket(bucketName).key(targetKey).uploadId(targetUploadId)));
		}
	}

	@Test
	@Tag("ContentMD5")
	public void testUploadPartContentMd5Mismatch() {
		var key = "testUploadPartContentMd5Mismatch";
		var client = getClient();
		var bucketName = createBucket(client, 51);
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)).uploadId();
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.BAD_DIGEST,
				() -> client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(1)
						.contentMD5(Utils.getMD5("other")), RequestBody.fromString("content")));
		assertEquals(0, client.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadId)).parts().size());
	}

	@Test
	@Tag("Access")
	public void testMultipartAccessDenied() {
		var key = "testMultipartAccessDenied";
		var client = getClient();
		var altClient = getAltClient();
		var bucketName = createBucket(client, 52);
		var upload = uploadSmallParts(client, bucketName, key, 1);
		var uploadId = upload.uploadId();
		var denied = List.<Executable>of(
				() -> altClient.createMultipartUpload(c -> c.bucket(bucketName).key(key)),
				() -> altClient.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(2),
						RequestBody.fromString("content")),
				() -> altClient.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadId)),
				() -> altClient.listMultipartUploads(l -> l.bucket(bucketName)),
				() -> altClient.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadId)
						.multipartUpload(m -> m.parts(part(1, upload.eTags().get(0))))),
				() -> altClient.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadId)));
		for (var request : denied)
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED, request);
		// 업로드는 그대로 남아 있다
		var parts = client.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadId)).parts();
		assertEquals(List.of(1), parts.stream().map(p -> p.partNumber()).toList());
	}

	@Test
	@Tag("ERROR")
	public void testMultipartBucketNotExist() {
		var client = getClient();
		var bucketName = getNewBucketNameOnly(53);
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
				() -> client.createMultipartUpload(c -> c.bucket(bucketName).key("key")));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
				() -> client.listMultipartUploads(l -> l.bucket(bucketName)));
	}

	@Test
	@Tag("StorageClass")
	public void testMultipartInvalidStorageClass() {
		var client = getClient();
		var bucketName = createBucket(client, 54);
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_STORAGE_CLASS,
				() -> client.createMultipartUpload(c -> c.bucket(bucketName).key("key").storageClass("INVALID")));
		assertEquals(0, client.listMultipartUploads(l -> l.bucket(bucketName)).uploads().size());
	}

	@Test
	@Tag("List")
	public void testListPartsMaxParts() {
		var key = "testListPartsMaxParts";
		var client = getClient();
		var bucketName = createBucket(client, 55);
		var uploadId = uploadSmallParts(client, bucketName, key, 3).uploadId();

		var response = client.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadId));
		assertEquals(List.of(1, 2, 3), response.parts().stream().map(p -> p.partNumber()).toList());
		assertEquals(false, response.isTruncated());
		assertEquals(1000, response.maxParts());

		response = client.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadId).maxParts(2));
		assertEquals(List.of(1, 2), response.parts().stream().map(p -> p.partNumber()).toList());
		assertEquals(true, response.isTruncated());
		assertEquals(2, response.nextPartNumberMarker());

		response = client.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadId).partNumberMarker(2));
		assertEquals(List.of(3), response.parts().stream().map(p -> p.partNumber()).toList());
		assertEquals(false, response.isTruncated());

		response = client.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadId).maxParts(0));
		assertEquals(0, response.parts().size());
		assertEquals(false, response.isTruncated());

		// 1000 보다 큰 값은 1000 으로 낮춘다
		assertEquals(1000,
				client.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadId).maxParts(1001)).maxParts());
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT,
				() -> client.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadId).maxParts(-1)));
	}

	@Test
	@Tag("ERROR")
	public void testCompleteMultipartUploadInvalidPartOrder() {
		var key = "testCompleteMultipartUploadInvalidPartOrder";
		var client = getClient();
		var bucketName = createBucket(client, 56);
		var upload = uploadSmallParts(client, bucketName, key, 2);
		var eTags = upload.eTags();
		// 파트 번호는 오름차순이어야 하고 중복될 수 없다
		for (var parts : List.of(List.of(part(2, eTags.get(1)), part(1, eTags.get(0))),
				List.of(part(1, eTags.get(0)), part(1, eTags.get(0))))) {
			assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_PART_ORDER,
					() -> client.completeMultipartUpload(c -> c.bucket(bucketName).key(key)
							.uploadId(upload.uploadId()).multipartUpload(m -> m.parts(parts))));
		}
		assertS3Error(HttpStatus.SC_NOT_FOUND, null, () -> client.headObject(h -> h.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("ERROR")
	public void testCompleteMultipartUploadNoParts() {
		var key = "testCompleteMultipartUploadNoParts";
		var client = getClient();
		var bucketName = createBucket(client, 57);
		var uploadId = uploadSmallParts(client, bucketName, key, 1).uploadId();
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.MALFORMED_XML,
				() -> client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadId)
						.multipartUpload(m -> m.parts(new ArrayList<CompletedPart>()))));
	}

	@Test
	@Tag("Check")
	public void testCompleteMultipartUploadSkipPart() {
		var key = "testCompleteMultipartUploadSkipPart";
		var client = getClient();
		var bucketName = createBucket(client, 58);
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)).uploadId();
		var bodies = List.of(filledBytes('a', 5 * MainData.MB), filledBytes('b', 5 * MainData.MB),
				filledBytes('c', 10));
		var eTags = new ArrayList<String>();
		for (var index = 0; index < bodies.size(); index++) {
			var partNumber = index + 1;
			eTags.add(client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(partNumber),
					RequestBody.fromBytes(bodies.get(index))).eTag());
		}

		// 올린 파트 중 일부만 골라 완료할 수 있고, ETag 는 따옴표가 없어도 된다
		var response = client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadId)
				.multipartUpload(m -> m.parts(part(1, eTags.get(0).replace("\"", "")),
						part(3, eTags.get(2).replace("\"", "")))));
		assertTrue(response.eTag().endsWith("-2\""));
		assertEquals(bucketName, response.bucket());
		assertEquals(key, response.key());

		var getResponse = client.getObjectAsBytes(g -> g.bucket(bucketName).key(key));
		assertEquals(bodies.get(0).length + bodies.get(2).length, getResponse.response().contentLength());
		var expected = new byte[bodies.get(0).length + bodies.get(2).length];
		System.arraycopy(bodies.get(0), 0, expected, 0, bodies.get(0).length);
		System.arraycopy(bodies.get(2), 0, expected, bodies.get(0).length, bodies.get(2).length);
		assertTrue(java.util.Arrays.equals(expected, getResponse.asByteArray()));
	}

	@Test
	@Tag("Check")
	public void testCompleteMultipartUploadTwice() {
		var key = "testCompleteMultipartUploadTwice";
		var client = getClient();
		var bucketName = createBucket(client, 59);
		var upload = uploadSmallParts(client, bucketName, key, 1);
		var uploadId = upload.uploadId();
		var parts = List.of(part(1, upload.eTags().get(0)));
		var first = client.completeMultipartUpload(
				c -> c.bucket(bucketName).key(key).uploadId(uploadId).multipartUpload(m -> m.parts(parts)));
		assertTrue(first.eTag().endsWith("-1\""));

		// 완료한 업로드를 같은 내용으로 다시 완료하면 같은 결과로 성공한다
		var second = client.completeMultipartUpload(
				c -> c.bucket(bucketName).key(key).uploadId(uploadId).multipartUpload(m -> m.parts(parts)));
		assertEquals(first.eTag(), second.eTag());

		// 완료한 업로드에는 파트를 더 올리거나 목록을 볼 수 없고, 중단 요청은 성공한다
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_UPLOAD,
				() -> client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(2),
						RequestBody.fromString("content")));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_UPLOAD,
				() -> client.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadId)));
		var response = client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadId));
		assertEquals(HttpStatus.SC_NO_CONTENT, response.sdkHttpResponse().statusCode());
		assertEquals(DIGITS, getBody(client.getObject(g -> g.bucket(bucketName).key(key))));
	}

	@Test
	@Tag("Check")
	public void testAbortMultipartUploadTwice() {
		var key = "testAbortMultipartUploadTwice";
		var client = getClient();
		var bucketName = createBucket(client, 60);
		var upload = uploadSmallParts(client, bucketName, key, 1);
		var uploadId = upload.uploadId();
		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadId));

		// 이미 중단한 업로드를 다시 중단해도 성공한다
		var response = client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadId));
		assertEquals(HttpStatus.SC_NO_CONTENT, response.sdkHttpResponse().statusCode());

		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_UPLOAD,
				() -> client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(1),
						RequestBody.fromString("content")));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_UPLOAD,
				() -> client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadId)
						.multipartUpload(m -> m.parts(part(1, upload.eTags().get(0))))));
	}

	/** a/1 에 2개, a/2, b/1, c 에 1개씩 업로드를 만든다. */
	private void createUploads(S3Client client, String bucketName) {
		for (var key : List.of("a/1", "a/1", "a/2", "b/1", "c"))
			client.createMultipartUpload(c -> c.bucket(bucketName).key(key));
	}

	private static List<String> uploadKeys(ListMultipartUploadsResponse response) {
		return response.uploads().stream().map(upload -> upload.key()).toList();
	}

	@Test
	@Tag("List")
	public void testListMultipartUploadsPrefixDelimiter() {
		var client = getClient();
		var bucketName = createBucket(client, 61);
		createUploads(client, bucketName);

		var response = client.listMultipartUploads(l -> l.bucket(bucketName));
		assertEquals(List.of("a/1", "a/1", "a/2", "b/1", "c"), uploadKeys(response));
		assertEquals(false, response.isTruncated());
		assertEquals(1000, response.maxUploads());

		response = client.listMultipartUploads(l -> l.bucket(bucketName).prefix("a/"));
		assertEquals(List.of("a/1", "a/1", "a/2"), uploadKeys(response));

		response = client.listMultipartUploads(l -> l.bucket(bucketName).delimiter("/"));
		assertEquals(List.of("c"), uploadKeys(response));
		assertEquals(List.of("a/", "b/"), response.commonPrefixes().stream().map(p -> p.prefix()).toList());
	}

	@Test
	@Tag("List")
	public void testListMultipartUploadsPagination() {
		var client = getClient();
		var bucketName = createBucket(client, 62);
		createUploads(client, bucketName);

		var first = client.listMultipartUploads(l -> l.bucket(bucketName).maxUploads(2));
		assertEquals(List.of("a/1", "a/1"), uploadKeys(first));
		assertEquals(true, first.isTruncated());
		assertEquals("a/1", first.nextKeyMarker());
		assertEquals(first.uploads().get(1).uploadId(), first.nextUploadIdMarker());

		var response = client.listMultipartUploads(l -> l.bucket(bucketName).maxUploads(2)
				.keyMarker(first.nextKeyMarker()).uploadIdMarker(first.nextUploadIdMarker()));
		assertEquals(List.of("a/2", "b/1"), uploadKeys(response));
		assertEquals(true, response.isTruncated());

		// 키 마커만 주면 그 키의 업로드는 모두 건너뛴다
		response = client.listMultipartUploads(l -> l.bucket(bucketName).keyMarker("a/1"));
		assertEquals(List.of("a/2", "b/1", "c"), uploadKeys(response));
		assertEquals(false, response.isTruncated());
	}

	@Test
	@Tag("List")
	public void testListMultipartUploadsMaxUploads() {
		var client = getClient();
		var bucketName = createBucket(client, 63);
		createUploads(client, bucketName);

		var response = client.listMultipartUploads(l -> l.bucket(bucketName).maxUploads(0));
		assertEquals(0, response.uploads().size());
		assertEquals(false, response.isTruncated());

		// 1000 보다 큰 값은 1000 으로 낮춘다
		assertEquals(1000, client.listMultipartUploads(l -> l.bucket(bucketName).maxUploads(1001)).maxUploads());
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT,
				() -> client.listMultipartUploads(l -> l.bucket(bucketName).maxUploads(-1)));
	}

	@Test
	@Tag("ERROR")
	public void testUploadPartCopySourceNotExist() {
		var key = "testUploadPartCopySourceNotExist";
		var client = getClient();
		var bucketName = createBucket(client, 64);
		client.putObject(p -> p.bucket(bucketName).key("source"), RequestBody.fromString(DIGITS));
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)).uploadId();
		var notExistBucketName = getNewBucketNameOnly(64);

		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> client.uploadPartCopy(c -> c.sourceBucket(bucketName).sourceKey("not_exist")
						.destinationBucket(bucketName).destinationKey(key).uploadId(uploadId).partNumber(1)));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
				() -> client.uploadPartCopy(c -> c.sourceBucket(notExistBucketName).sourceKey("source")
						.destinationBucket(bucketName).destinationKey(key).uploadId(uploadId).partNumber(1)));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_UPLOAD,
				() -> client.uploadPartCopy(c -> c.sourceBucket(bucketName).sourceKey("source")
						.destinationBucket(bucketName).destinationKey(key).uploadId("invalid").partNumber(1)));
		assertEquals(0, client.listParts(l -> l.bucket(bucketName).key(key).uploadId(uploadId)).parts().size());
	}

	@Test
	@Tag("ERROR")
	public void testUploadPartCopyInvalidRangeFormat() {
		var key = "testUploadPartCopyInvalidRangeFormat";
		var client = getClient();
		var bucketName = createBucket(client, 65);
		client.putObject(p -> p.bucket(bucketName).key("source"), RequestBody.fromString(DIGITS));
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)).uploadId();
		// bytes=시작-끝 형식만 허용한다(뒤에서부터의 길이 지정 불가)
		for (var value : List.of("bytes=abc", "bytes=-5")) {
			assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT,
					() -> client.uploadPartCopy(c -> c.sourceBucket(bucketName).sourceKey("source")
							.destinationBucket(bucketName).destinationKey(key).uploadId(uploadId).partNumber(1)
							.copySourceRange(value)));
		}
	}

	@Test
	@Tag("PartNumber")
	public void testMultipartGetPartNumber() {
		var key = "testMultipartGetPartNumber";
		var client = getClient();
		var bucketName = createBucket(client, 66);
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)).uploadId();
		var bodies = List.of(filledBytes('a', 5 * MainData.MB), filledBytes('b', 10));
		var parts = new ArrayList<CompletedPart>();
		for (var index = 0; index < bodies.size(); index++) {
			var partNumber = index + 1;
			parts.add(part(partNumber,
					client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(partNumber),
							RequestBody.fromBytes(bodies.get(index))).eTag()));
		}
		client.completeMultipartUpload(
				c -> c.bucket(bucketName).key(key).uploadId(uploadId).multipartUpload(m -> m.parts(parts)));
		var firstSize = bodies.get(0).length;
		var total = firstSize + bodies.get(1).length;

		// partNumber 를 주면 그 파트만 206 으로 돌려주고 전체 파트 수를 알려준다
		var headResponse = client.headObject(h -> h.bucket(bucketName).key(key).partNumber(1));
		assertEquals(HttpStatus.SC_PARTIAL_CONTENT, headResponse.sdkHttpResponse().statusCode());
		assertEquals(firstSize, headResponse.contentLength());
		assertEquals(2, headResponse.partsCount());
		assertEquals("bytes 0-" + (firstSize - 1) + "/" + total, headResponse.contentRange());

		var getResponse = client.getObjectAsBytes(g -> g.bucket(bucketName).key(key).partNumber(2));
		assertEquals(HttpStatus.SC_PARTIAL_CONTENT, getResponse.response().sdkHttpResponse().statusCode());
		assertEquals(2, getResponse.response().partsCount());
		assertEquals("bytes " + firstSize + "-" + (total - 1) + "/" + total, getResponse.response().contentRange());
		assertTrue(java.util.Arrays.equals(bodies.get(1), getResponse.asByteArray()));

		assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, MainData.INVALID_PART_NUMBER,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).partNumber(3)));
	}

	private static final List<String> SAME_KEY_BODIES = List.of("a".repeat(MainData.KB), "b".repeat(MainData.KB),
			"c".repeat(MainData.KB));

	/** 같은 키로 업로드 3개(a, b, c)를 모두 열고 파트를 올린 뒤 a, b, c 순으로 완료한다. */
	private List<CompleteMultipartUploadResponse> completeSameKeyUploads(S3Client client, String bucketName,
			String key) {
		var uploadIds = new ArrayList<String>();
		for (var i = 0; i < SAME_KEY_BODIES.size(); i++)
			uploadIds.add(client.createMultipartUpload(c -> c.bucket(bucketName).key(key)).uploadId());

		var eTags = new ArrayList<String>();
		for (var i = 0; i < SAME_KEY_BODIES.size(); i++) {
			var uploadId = uploadIds.get(i);
			eTags.add(client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(1),
					RequestBody.fromString(SAME_KEY_BODIES.get(i))).eTag());
		}
		assertEquals(3, client.listMultipartUploads(l -> l.bucket(bucketName)).uploads().size());

		var responses = new ArrayList<CompleteMultipartUploadResponse>();
		for (var i = 0; i < SAME_KEY_BODIES.size(); i++) {
			var uploadId = uploadIds.get(i);
			var completedPart = part(1, eTags.get(i));
			responses.add(client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadId)
					.multipartUpload(m -> m.parts(completedPart))));
		}
		assertEquals(0, client.listMultipartUploads(l -> l.bucket(bucketName)).uploads().size());
		return responses;
	}

	@Test
	@Tag("OverWrite")
	public void testMultipartUploadSameKeyCompleteOrder() {
		var key = "testMultipartUploadSameKeyCompleteOrder";
		var client = getClient();
		var bucketName = createBucket(client, 67);

		var responses = completeSameKeyUploads(client, bucketName, key);

		// 마지막에 완료한 c 가 남는다
		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(responses.get(2).eTag(), response.response().eTag());
		assertEquals(SAME_KEY_BODIES.get(2), getBody(response));
		var keys = client.listObjectsV2(l -> l.bucket(bucketName)).contents().stream().map(S3Object::key).toList();
		assertEquals(List.of(key), keys);
	}

	@Test
	@Tag("Versioning")
	public void testMultipartUploadSameKeyCompleteOrderVersioning() {
		var key = "testMultipartUploadSameKeyCompleteOrderVersioning";
		var client = getClient();
		var bucketName = createBucket(client, 68);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		var responses = completeSameKeyUploads(client, bucketName, key);
		var versionIds = responses.stream().map(CompleteMultipartUploadResponse::versionId).toList();
		for (var versionId : versionIds)
			assertNotNull(versionId);

		// 완료한 순서대로 a, b, c 버전이 쌓이고 c 가 최신이다
		var versions = client.listObjectVersions(l -> l.bucket(bucketName)).versions();
		assertEquals(List.of(versionIds.get(2), versionIds.get(1), versionIds.get(0)),
				versions.stream().map(ObjectVersion::versionId).toList());
		assertEquals(List.of(true, false, false), versions.stream().map(ObjectVersion::isLatest).toList());

		for (var i = 0; i < versionIds.size(); i++) {
			var versionId = versionIds.get(i);
			var response = client.getObject(g -> g.bucket(bucketName).key(key).versionId(versionId));
			assertEquals(responses.get(i).eTag(), response.response().eTag());
			assertEquals(SAME_KEY_BODIES.get(i), getBody(response));
		}
		assertEquals(SAME_KEY_BODIES.get(2), getBody(client.getObject(g -> g.bucket(bucketName).key(key))));
	}
}
