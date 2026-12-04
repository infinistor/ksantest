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

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.text.SimpleDateFormat;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Calendar;
import java.util.Date;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

import org.apache.hc.core5.http.HttpStatus;
import org.example.Data.MainData;
import org.example.Data.MultipartUploadData;
import org.example.Utility.Utils;
import org.example.Utility.SimpleHttp;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.amazonaws.AmazonServiceException;
import com.amazonaws.services.s3.Headers;
import com.amazonaws.services.s3.model.BucketVersioningConfiguration;
import com.amazonaws.services.s3.model.CompleteMultipartUploadRequest;
import com.amazonaws.services.s3.model.AbortMultipartUploadRequest;
import com.amazonaws.services.s3.model.DeleteObjectTaggingRequest;
import com.amazonaws.services.s3.model.GeneratePresignedUrlRequest;
import com.amazonaws.services.s3.model.InitiateMultipartUploadRequest;
import com.amazonaws.services.s3.model.ObjectTagging;
import com.amazonaws.services.s3.model.PartETag;
import com.amazonaws.services.s3.model.SetObjectTaggingRequest;
import com.amazonaws.services.s3.model.UploadPartRequest;
import com.amazonaws.util.IOUtils;
import com.amazonaws.services.s3.model.CreateBucketRequest;
import com.amazonaws.services.s3.model.DeleteVersionRequest;
import com.amazonaws.services.s3.model.GetObjectRequest;
import com.amazonaws.services.s3.model.ObjectLockLegalHold;
import com.amazonaws.services.s3.model.ObjectLockLegalHoldStatus;
import com.amazonaws.services.s3.model.ObjectLockMode;
import com.amazonaws.services.s3.model.ObjectLockRetention;
import com.amazonaws.services.s3.model.ObjectLockRetentionMode;
import com.amazonaws.services.s3.model.ObjectMetadata;
import com.amazonaws.services.s3.model.PutObjectRequest;
import com.amazonaws.services.s3.model.ResponseHeaderOverrides;
import com.amazonaws.services.s3.model.SetBucketVersioningConfigurationRequest;
import com.amazonaws.services.s3.model.SetObjectLegalHoldRequest;
import com.amazonaws.services.s3.model.SetObjectRetentionRequest;
import java.util.List;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.model.GetObjectMetadataRequest;

public class GetObject extends TestBase {
	@Test
	@Tag("ERROR")
	public void testObjectReadNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 1);

		var e = assertThrows(AmazonServiceException.class,
				() -> client.getObject(bucketName, "testObjectReadNotExist"));
		assertEquals(HttpStatus.SC_NOT_FOUND, e.getStatusCode());
		assertEquals(MainData.NO_SUCH_KEY, e.getErrorCode());
	}

	@Test
	@Tag("IfMatch")
	public void testGetObjectIfMatchGood() {
		var key = "testGetObjectIfMatchGood";
		var client = getClient();
		var bucketName = createBucket(client, 2);

		var putResponse = client.putObject(bucketName, key, "bar");
		var eTag = putResponse.getETag();

		var getResponse = client.getObject(new GetObjectRequest(bucketName, key).withMatchingETagConstraint(eTag));
		var body = getBody(getResponse.getObjectContent());
		assertEquals("bar", body);
	}

	@Test
	@Tag("IfMatch")
	public void testGetObjectIfMatchFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 3);
		var key = "testGetObjectIfMatchFailed";

		client.putObject(bucketName, key, "bar");
		var response = client.getObject(
				new GetObjectRequest(bucketName, key).withMatchingETagConstraint("ABCDEFGHIJKLMNOPQRSTUVWXYZ"));
		assertNull(response);
	}

	@Test
	@Tag("IfNoneMatch")
	public void testGetObjectIfNoneMatchGood() {
		var client = getClient();
		var bucketName = createBucket(client, 4);
		var key = "testGetObjectIfNoneMatchGood";

		var putResponse = client.putObject(bucketName, key, "bar");
		var eTag = putResponse.getETag();

		var response = client.getObject(new GetObjectRequest(bucketName, key).withNonmatchingETagConstraint(eTag));
		assertNull(response);
	}

	@Test
	@Tag("IfNoneMatch")
	public void testGetObjectIfNoneMatchFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 5);
		var key = "testGetObjectIfNoneMatchFailed";

		client.putObject(bucketName, key, "bar");

		var getResponse = client
				.getObject(new GetObjectRequest(bucketName, key)
						.withNonmatchingETagConstraint("ABCDEFGHIJKLMNOPQRSTUVWXYZ"));
		var body = getBody(getResponse.getObjectContent());
		assertEquals("bar", body);
	}

	@Test
	@Tag("IfModifiedSince")
	public void testGetObjectIfModifiedSinceGood() {
		var client = getClient();
		var bucketName = createBucket(client, 6);
		var key = "testGetObjectIfModifiedSinceGood";

		client.putObject(bucketName, key, "bar");

		var days = Calendar.getInstance();
		days.set(1994, 8, 29, 19, 43, 31);
		var response = client
				.getObject(new GetObjectRequest(bucketName, key).withModifiedSinceConstraint(days.getTime()));
		var body = getBody(response.getObjectContent());
		assertEquals("bar", body);
	}

	@Test
	@Tag("IfModifiedSince")
	public void testGetObjectIfModifiedSinceFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 7);
		var key = "testGetObjectIfModifiedSinceFailed";

		client.putObject(bucketName, key, "bar");

		var response = client.getObject(bucketName, key);

		var after = Calendar.getInstance();
		after.setTime(response.getObjectMetadata().getLastModified());
		after.add(Calendar.SECOND, 1);

		delay(1000);

		response = client
				.getObject(new GetObjectRequest(bucketName, key).withModifiedSinceConstraint(after.getTime()));
		assertNull(response);
	}

	@Test
	@Tag("IfUnmodifiedSince")
	public void testGetObjectIfUnmodifiedSinceGood() {
		var client = getClient();
		var bucketName = createBucket(client, 8);
		var key = "testGetObjectIfUnmodifiedSinceGood";

		client.putObject(bucketName, key, "bar");

		var days = Calendar.getInstance();
		days.set(1994, 8, 29, 19, 43, 31);

		var response = client
				.getObject(new GetObjectRequest(bucketName, key).withUnmodifiedSinceConstraint(days.getTime()));
		assertNull(response);
	}

	@Test
	@Tag("IfUnmodifiedSince")
	public void testGetObjectIfUnmodifiedSinceFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 9);
		var key = "testGetObjectIfUnmodifiedSinceFailed";

		client.putObject(bucketName, key, "bar");

		var days = Calendar.getInstance();
		days.set(2100, 8, 29, 19, 43, 31);
		var response = client
				.getObject(new GetObjectRequest(bucketName, key).withUnmodifiedSinceConstraint(days.getTime()));
		var body = getBody(response.getObjectContent());
		assertEquals("bar", body);
	}

	@Test
	@Tag("Range")
	public void testRangedRequestResponseCode() {
		var key = "testRangedRequestResponseCode";
		var content = "contentData";

		var client = getClient();
		var bucketName = createBucket(client, 10);

		client.putObject(bucketName, key, content);
		var response = client.getObject(new GetObjectRequest(bucketName, key).withRange(4, 7));

		var fetchedContent = getBody(response.getObjectContent());
		assertEquals(content.substring(4, 8), fetchedContent);
		assertEquals("bytes 4-7/11", response.getObjectMetadata().getRawMetadataValue(Headers.CONTENT_RANGE));
	}

	@Test
	@Tag("Range")
	public void testRangedBigRequestResponseCode() {
		var key = "testRangedBigRequestResponseCode";
		var content = Utils.randomTextToLong(8 * MainData.MB);

		var client = getClient();
		var bucketName = createBucket(client, 11);

		client.putObject(bucketName, key, content);
		var response = client.getObject(new GetObjectRequest(bucketName, key).withRange(3145728, 5242880));

		var fetchedContent = getBody(response.getObjectContent());
		assertTrue(content.substring(3145728, 5242881).equals(fetchedContent), MainData.NOT_MATCHED);
		assertEquals("bytes 3145728-5242880/8388608",
				response.getObjectMetadata().getRawMetadataValue(Headers.CONTENT_RANGE));
	}

	@Test
	@Tag("Range")
	public void testRangedRequestSkipLeadingBytesResponseCode() {
		var key = "testRangedRequestSkipLeadingBytesResponseCode";
		var content = "contentData";

		var client = getClient();
		var bucketName = createBucket(client, 12);

		client.putObject(bucketName, key, content);
		var response = client.getObject(new GetObjectRequest(bucketName, key).withRange(4));

		var fetchedContent = getBody(response.getObjectContent());
		assertEquals(content.substring(4), fetchedContent);
		assertEquals("bytes 4-10/11", response.getObjectMetadata().getRawMetadataValue(Headers.CONTENT_RANGE));
	}

	@Test
	@Tag("Range")
	public void testRangedRequestInvalidRange() {
		var key = "testRangedRequestInvalidRange";
		var content = "contentData";

		var client = getClient();
		var bucketName = createBucket(client, 13);

		client.putObject(bucketName, key, content);
		var e = assertThrows(AmazonServiceException.class,
				() -> client.getObject(new GetObjectRequest(bucketName, key).withRange(40, 50)));
		assertEquals(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, e.getStatusCode());
		assertEquals(MainData.INVALID_RANGE, e.getErrorCode());
	}

	@Test
	@Tag("Range")
	public void testRangedRequestEmptyObject() {
		var key = "testRangedRequestEmptyObject";
		var content = "";

		var client = getClient();
		var bucketName = createBucket(client, 14);

		client.putObject(bucketName, key, content);
		var e = assertThrows(AmazonServiceException.class,
				() -> client.getObject(new GetObjectRequest(bucketName, key).withRange(40, 50)));
		assertEquals(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, e.getStatusCode());
		assertEquals(MainData.INVALID_RANGE, e.getErrorCode());
	}

	@Test
	@Tag("Get")
	public void testGetObjectMany() {
		var client = getClient();
		var bucketName = createBucket(client, 15);
		var key = "testGetObjectMany";
		var data = Utils.randomTextToLong(15 * MainData.MB);

		client.putObject(bucketName, key, data);
		checkContent(bucketName, key, data, 50);
	}

	@Test
	@Tag("Get")
	public void testRangeObjectMany() {
		var client = getClient();
		var bucketName = createBucket(client, 16);
		var key = "testRangeObjectMany";
		var fileSize = 1024 * 1024 * 15;
		var data = Utils.randomTextToLong(fileSize);

		client.putObject(bucketName, key, data);
		checkContentUsingRandomRange(bucketName, key, data, 50);
	}

	@Test
	@Tag("Header")
	public void testObjectResponseHeaders() {
		var key = "testObjectResponseHeaders";
		var client = getClient();
		var bucketName = createObjects(client, 17, key);

		var date = new Date();
		SimpleDateFormat rfc822format = new SimpleDateFormat("EEE, d MMM yyyy HH:mm:ss 'GMT'", Locale.ENGLISH);
		String strDate = rfc822format.format(date);

		var response = client.getObject(new GetObjectRequest(bucketName, key).withResponseHeaders(
				new ResponseHeaderOverrides()
						.withCacheControl("no-cache")
						.withContentDisposition("bla")
						.withContentEncoding("aaa")
						.withContentLanguage("esperanto")
						.withContentType("foo/bar")
						.withExpires(strDate)));

		assertEquals("no-cache", response.getObjectMetadata().getCacheControl());
		assertEquals("bla", response.getObjectMetadata().getContentDisposition());
		assertEquals("aaa", response.getObjectMetadata().getContentEncoding());
		assertEquals("esperanto", response.getObjectMetadata().getContentLanguage());
		assertEquals("foo/bar", response.getObjectMetadata().getContentType());
	}

	@Test
	@Tag("Get")
	public void testGetObjectIgnore() {
		var key = "testGetObjectIgnore";
		var client = getClient();
		var bucketName = createObjects(client, 18, key);

		var response = client.getObject(new GetObjectRequest(bucketName, key));
		assertEquals(key.length(), response.getObjectMetadata().getContentLength());
	}

	@Test
	@Tag("ERROR")
	public void testGetObjectAfterDelete() {
		var client = getClient();
		var bucketName = createBucket(client, 19);
		var key = "testGetObjectAfterDelete";
		var body = "testContent";

		// 오브젝트 업로드
		client.putObject(bucketName, key, body);

		// GetObject로 업로드 확인
		var getResponse = client.getObject(bucketName, key);
		var fetchedBody = getBody(getResponse.getObjectContent());
		assertEquals(body, fetchedBody);
		assertEquals(body.length(), getResponse.getObjectMetadata().getContentLength());

		// 오브젝트 삭제
		client.deleteObject(bucketName, key);

		// 삭제 후 GetObject 실패 확인
		var e = assertThrows(AmazonServiceException.class, () -> client.getObject(bucketName, key));
		assertEquals(HttpStatus.SC_NOT_FOUND, e.getStatusCode());
		assertEquals(MainData.NO_SUCH_KEY, e.getErrorCode());
	}

	@Test
	@Tag("ERROR")
	public void testGetObjectAfterDeleteVersioning() {
		var client = getClient();
		var bucketName = createBucket(client, 20);
		var key = "testGetObjectAfterDeleteVersioning";
		var body = "testContent";

		// 버저닝 활성화
		client.setBucketVersioningConfiguration(
				new SetBucketVersioningConfigurationRequest(bucketName,
						new BucketVersioningConfiguration(BucketVersioningConfiguration.ENABLED)));

		// 오브젝트 업로드
		client.putObject(bucketName, key, body);

		// GetObject로 업로드 확인
		var getResponse = client.getObject(bucketName, key);
		var fetchedBody = getBody(getResponse.getObjectContent());
		assertEquals(body, fetchedBody);
		assertEquals(body.length(), getResponse.getObjectMetadata().getContentLength());

		// 오브젝트 삭제 (DeleteMarker 생성)
		client.deleteObject(bucketName, key);

		// 삭제 후 GetObject 실패 확인
		var e = assertThrows(AmazonServiceException.class, () -> client.getObject(bucketName, key));
		assertEquals(HttpStatus.SC_NOT_FOUND, e.getStatusCode());
		assertEquals(MainData.NO_SUCH_KEY, e.getErrorCode());
	}

	@Test
	@Tag("Versioning")
	public void testGetObjectDeleteMarker() {
		var client = getClient();
		var bucketName = createBucket(client, 21);
		var key = "testGetObjectDeleteMarker";
		var body = "testContent";

		// 버저닝 활성화
		client.setBucketVersioningConfiguration(new SetBucketVersioningConfigurationRequest(bucketName,
				new BucketVersioningConfiguration(BucketVersioningConfiguration.ENABLED)));

		// 오브젝트 업로드
		client.putObject(bucketName, key, body);

		// GetObject로 업로드 확인
		var getResponse = client.getObject(bucketName, key);
		var fetchedBody = getBody(getResponse.getObjectContent());
		assertEquals(body, fetchedBody);

		// 오브젝트 삭제 (DeleteMarker 생성)
		client.deleteObject(bucketName, key);

		// ListObjectVersions로 버전 목록 조회
		var listResponse = client.listVersions(bucketName, "");
		var versions = listResponse.getVersionSummaries();

		// 2개의 버전이 있어야 함 (DeleteMarker + 실제 오브젝트)
		assertEquals(2, versions.size());

		// 각 버전에 대해 순차적으로 GetObject 시도
		for (var version : versions) {
			if (version.isDeleteMarker()) {
				// DeleteMarker는 GetObject 실패
				var e = assertThrows(AmazonServiceException.class, () -> client
						.getObject(new GetObjectRequest(bucketName, key).withVersionId(version.getVersionId())));
				assertEquals(HttpStatus.SC_METHOD_NOT_ALLOWED, e.getStatusCode());
				assertEquals(MainData.METHOD_NOT_ALLOWED, e.getErrorCode());
			} else {
				// 실제 오브젝트 버전은 GetObject 성공
				var response = client
						.getObject(new GetObjectRequest(bucketName, key).withVersionId(version.getVersionId()));
				var content = getBody(response.getObjectContent());
				assertEquals(body, content);
			}
		}
	}

	private static final String DIGITS = "0123456789";

	/** 10바이트(0123456789) 오브젝트를 하나 넣은 버킷을 만든다. */
	private String putDigits(AmazonS3 client, int testId, String key) {
		var bucketName = createBucket(client, testId);
		client.putObject(bucketName, key, DIGITS);
		return bucketName;
	}

	@Test
	@Tag("ERROR")
	public void testGetObjectBucketNotExist() {
		var client = getClient();
		var bucketName = getNewBucketNameOnly(37);
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET, () -> client.getObject(bucketName, "key"));
		// HEAD 는 본문이 없어 상태 코드만 온다
		assertS3Error(HttpStatus.SC_NOT_FOUND, null, () -> client.getObjectMetadata(bucketName, "key"));
	}

	@Test
	@Tag("ERROR")
	public void testHeadObjectNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 38);
		assertS3Error(HttpStatus.SC_NOT_FOUND, null, () -> client.getObjectMetadata(bucketName, "key"));
	}

	@Test
	@Tag("Access")
	public void testGetObjectAccessDenied() {
		var key = "testGetObjectAccessDenied";
		var client = getClient();
		var bucketName = putDigits(client, 39, key);
		for (var otherClient : List.of(getAltClient(), getPublicClient())) {
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
					() -> otherClient.getObject(bucketName, key));
			// 목록 권한이 없으면 없는 키도 404 가 아니라 403 이다
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
					() -> otherClient.getObject(bucketName, "not_exist"));
			assertS3Error(HttpStatus.SC_FORBIDDEN, null, () -> otherClient.getObjectMetadata(bucketName, key));
		}
	}

	@Test
	@Tag("Range")
	public void testRangedRequestBeyondEnd() {
		var key = "testRangedRequestBeyondEnd";
		var client = getClient();
		var bucketName = putDigits(client, 41, key);
		// 끝이 크기를 넘으면 마지막 바이트까지로 잘린다
		var response = client.getObject(new GetObjectRequest(bucketName, key).withRange(5, 100));
		assertEquals(List.of(5L, 9L), List.of(response.getObjectMetadata().getContentRange()));
		assertEquals(10, response.getObjectMetadata().getInstanceLength());
		assertEquals("56789", getBody(response.getObjectContent()));

		// 시작이 크기와 같으면 416
		// (SDK 가 뒤에서부터의 길이 지정(bytes=-N)을 표현하지 못해 bytes=-100, bytes=-0 은 확인하지 않는다)
		assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, MainData.INVALID_RANGE,
				() -> client.getObject(new GetObjectRequest(bucketName, key).withRange(10, 20)));
	}

	@Test
	@Tag("PartNumber")
	public void testGetObjectPartNumber() {
		var key = "testGetObjectPartNumber";
		var client = getClient();
		var bucketName = putDigits(client, 43, key);
		// 멀티파트가 아닌 오브젝트는 1번 파트가 전체다
		var response = client.getObject(new GetObjectRequest(bucketName, key).withPartNumber(1));
		assertEquals(List.of(0L, 9L), List.of(response.getObjectMetadata().getContentRange()));
		assertEquals(10, response.getObjectMetadata().getInstanceLength());
		assertNull(response.getObjectMetadata().getPartCount());
		assertEquals(DIGITS, getBody(response.getObjectContent()));

		var headResponse = client.getObjectMetadata(new GetObjectMetadataRequest(bucketName, key).withPartNumber(1));
		assertEquals(10, headResponse.getContentLength());

		assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, MainData.INVALID_PART_NUMBER,
				() -> client.getObject(new GetObjectRequest(bucketName, key).withPartNumber(2)));
	}

	@Test
	@Tag("PartNumber")
	public void testGetObjectPartNumberInvalid() {
		var key = "testGetObjectPartNumberInvalid";
		var client = getClient();
		var bucketName = putDigits(client, 44, key);
		// 파트 번호는 1~10000
		for (var partNumber : List.of(0, 10001)) {
			assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT,
					() -> client.getObject(new GetObjectRequest(bucketName, key).withPartNumber(partNumber)));
		}
		// Range 와 partNumber 는 함께 쓸 수 없다
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_REQUEST,
				() -> client.getObject(new GetObjectRequest(bucketName, key).withPartNumber(1).withRange(0, 1)));
	}

	@Test
	@Tag("Version")
	public void testGetObjectVersionIdUnversioned() {
		var key = "testGetObjectVersionIdUnversioned";
		var client = getClient();
		var bucketName = putDigits(client, 45, key);
		// 버저닝을 쓰지 않는 버킷의 오브젝트는 null 버전이다
		assertEquals(DIGITS,
				getBody(client.getObject(new GetObjectRequest(bucketName, key, "null")).getObjectContent()));
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT,
				() -> client.getObject(new GetObjectRequest(bucketName, key, "invalid")));
		assertS3Error(HttpStatus.SC_BAD_REQUEST, null,
				() -> client.getObjectMetadata(new GetObjectMetadataRequest(bucketName, key, "invalid")));
	}

	@Test
	@Tag("Version")
	public void testGetObjectNullVersionNotExist() {
		var key = "testGetObjectNullVersionNotExist";
		var client = getClient();
		var bucketName = createBucket(client, 46);
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		client.putObject(bucketName, key, "content");
		// 버저닝을 켠 뒤에 만든 오브젝트에는 null 버전이 없다
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_VERSION,
				() -> client.getObject(new GetObjectRequest(bucketName, key, "null")));
		assertS3Error(HttpStatus.SC_NOT_FOUND, null,
				() -> client.getObjectMetadata(new GetObjectMetadataRequest(bucketName, key, "null")));
	}

	@Test
	@Tag("Header")
	public void testGetObjectResponseHeadersAnonymous() {
		var key = "testGetObjectResponseHeadersAnonymous";
		var client = getClient();
		var bucketName = putDigits(client, 47, key);
		// 익명 요청에는 response-* 재정의를 쓸 수 없다
		var publicClient = getPublicClient();
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_REQUEST,
				() -> publicClient.getObject(new GetObjectRequest(bucketName, key)
						.withResponseHeaders(new ResponseHeaderOverrides().withContentType("text/html"))));
	}

	@Test
	@Tag("Header")
	public void testGetObjectDefaultHeaders() {
		var key = "testGetObjectDefaultHeaders";
		var client = getClient();
		var bucketName = putDigits(client, 49, key);
		// (SDK 가 Content-Type 을 항상 붙여 올리므로 기본값 binary/octet-stream 은 확인하지 않는다)
		var getResponse = client.getObject(bucketName, key);
		for (var response : List.of(getResponse.getObjectMetadata(), client.getObjectMetadata(bucketName, key))) {
			assertEquals("bytes", response.getRawMetadataValue("Accept-Ranges"));
			assertEquals(10, response.getContentLength());
			assertEquals("781e5e245d69b566979b86e28d23f2c7", response.getETag());
			assertTrue(response.getLastModified() != null);
		}
		getBody(getResponse.getObjectContent());
	}

	@Test
	@Tag("IfMatch")
	public void testGetObjectIfMatchWildcard() {
		var key = "testGetObjectIfMatchWildcard";
		var client = getClient();
		var bucketName = putDigits(client, 50, key);
		// If-Match: * 는 오브젝트가 있으면 통과, If-None-Match: * 는 304(SDK 는 null 을 돌려준다)
		assertEquals(DIGITS, getBody(client
				.getObject(new GetObjectRequest(bucketName, key).withMatchingETagConstraint("*")).getObjectContent()));
		assertNull(client.getObject(new GetObjectRequest(bucketName, key).withNonmatchingETagConstraint("*")));
	}

	/** partNumber 테스트용 멀티파트 파트 크기: 5MB, 5MB, 1MB 로 고르지 않게 나눈다 */
	private static final List<Integer> PART_SIZES = List.of(5 * MainData.MB, 5 * MainData.MB, MainData.MB);
	private static final int PART_TOTAL = 11 * MainData.MB;

	/** partNumber 번 파트의 시작 위치 */
	private static long partStart(int partNumber) {
		var start = 0L;
		for (var i = 0; i < partNumber - 1; i++)
			start += PART_SIZES.get(i);
		return start;
	}

	/** partNumber 번 파트의 [시작, 끝] (SDK V1 의 Content-Range 표현) */
	private static List<Long> partContentRange(int partNumber) {
		var start = partStart(partNumber);
		return List.of(start, start + PART_SIZES.get(partNumber - 1) - 1);
	}

	/** partNumber 번 파트의 본문 */
	private static String partBody(String body, int partNumber) {
		var start = (int) partStart(partNumber);
		return body.substring(start, start + PART_SIZES.get(partNumber - 1));
	}

	/** 5MB·5MB·1MB 로 멀티파트 업로드를 마친다 */
	private MultipartUploadData uploadParts(AmazonS3 client, String bucketName, String key) {
		var uploadData = setupMultipartUpload(client, bucketName, key, PART_TOTAL);
		client.completeMultipartUpload(
				new CompleteMultipartUploadRequest(bucketName, key, uploadData.uploadId, uploadData.parts));
		return uploadData;
	}

	@Test
	@Tag("PartNumber")
	public void testGetObjectPartNumberMultipart() {
		var key = "testGetObjectPartNumberMultipart";
		var client = getClient();
		var bucketName = createBucket(client, 51);
		var uploadData = uploadParts(client, bucketName, key);
		var eTag = client.getObjectMetadata(bucketName, key).getETag();

		// 파트마다 그 파트만 오고, ETag 는 오브젝트 전체 ETag, 파트 수는 3 이다
		for (var partNumber = 1; partNumber <= PART_SIZES.size(); partNumber++) {
			var response = client.getObject(new GetObjectRequest(bucketName, key).withPartNumber(partNumber));
			var metadata = response.getObjectMetadata();
			assertEquals(partContentRange(partNumber), List.of(metadata.getContentRange()), "part " + partNumber);
			assertEquals(PART_TOTAL, metadata.getInstanceLength());
			assertEquals(PART_SIZES.get(partNumber - 1).longValue(), metadata.getContentLength());
			assertEquals(PART_SIZES.size(), metadata.getPartCount());
			assertEquals(eTag, metadata.getETag());
			assertEquals(partBody(uploadData.getBody(), partNumber), getBody(response.getObjectContent()),
					"part " + partNumber);

			var head = client
					.getObjectMetadata(new GetObjectMetadataRequest(bucketName, key).withPartNumber(partNumber));
			assertEquals(PART_SIZES.get(partNumber - 1).longValue(), head.getContentLength());
			assertEquals(PART_SIZES.size(), head.getPartCount());
			assertEquals(eTag, head.getETag());
		}

		// 파트 수를 넘는 번호는 416 InvalidPartNumber
		assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, MainData.INVALID_PART_NUMBER,
				() -> client.getObject(new GetObjectRequest(bucketName, key).withPartNumber(4)));
		assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, null,
				() -> client.getObjectMetadata(new GetObjectMetadataRequest(bucketName, key).withPartNumber(4)));
	}

	@Test
	@Tag("PartNumber")
	public void testGetObjectPartNumberVersionId() {
		var key = "testGetObjectPartNumberVersionId";
		var client = getClient();
		var bucketName = createBucket(client, 52);
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);

		// 이전 버전은 멀티파트, 최신 버전은 단일 PUT
		var uploadData = uploadParts(client, bucketName, key);
		var oldVersionId = client.getObjectMetadata(bucketName, key).getVersionId();
		var newVersionId = client.putObject(bucketName, key, DIGITS).getVersionId();

		// versionId 를 주면 그 버전의 파트를 받는다
		var response = client.getObject(new GetObjectRequest(bucketName, key, oldVersionId).withPartNumber(2));
		assertEquals(oldVersionId, response.getObjectMetadata().getVersionId());
		assertEquals(partContentRange(2), List.of(response.getObjectMetadata().getContentRange()));
		assertEquals(PART_SIZES.size(), response.getObjectMetadata().getPartCount());
		assertEquals(partBody(uploadData.getBody(), 2), getBody(response.getObjectContent()));

		var head = client.getObjectMetadata(
				new GetObjectMetadataRequest(bucketName, key, oldVersionId).withPartNumber(3));
		assertEquals(oldVersionId, head.getVersionId());
		assertEquals(PART_SIZES.get(2).longValue(), head.getContentLength());
		assertEquals(PART_SIZES.size(), head.getPartCount());

		// versionId 가 없으면 최신 버전(단일 PUT)이라 1번 파트가 전체이고 2번은 없다
		var latest = client.getObject(new GetObjectRequest(bucketName, key).withPartNumber(1));
		assertEquals(newVersionId, latest.getObjectMetadata().getVersionId());
		assertEquals(List.of(0L, 9L), List.of(latest.getObjectMetadata().getContentRange()));
		assertNull(latest.getObjectMetadata().getPartCount());
		assertEquals(DIGITS, getBody(latest.getObjectContent()));
		assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, MainData.INVALID_PART_NUMBER,
				() -> client.getObject(new GetObjectRequest(bucketName, key).withPartNumber(2)));
		assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, MainData.INVALID_PART_NUMBER,
				() -> client.getObject(new GetObjectRequest(bucketName, key, newVersionId).withPartNumber(2)));
	}

	@Test
	@Tag("PartNumber")
	public void testGetObjectPartNumberConditional() {
		var key = "testGetObjectPartNumberConditional";
		var client = getClient();
		var bucketName = createBucket(client, 54);
		var uploadData = uploadParts(client, bucketName, key);
		var eTag = client.getObjectMetadata(bucketName, key).getETag();
		var partETag = uploadData.parts.get(1).getETag();
		var part2 = partBody(uploadData.getBody(), 2);

		// 조건은 파트 ETag 가 아니라 오브젝트 전체 ETag 와 비교한다
		// (SDK V1 은 412·304 를 예외 대신 null 로 돌려준다)
		var response = client.getObject(
				new GetObjectRequest(bucketName, key).withPartNumber(2).withMatchingETagConstraint(eTag));
		assertEquals(part2, getBody(response.getObjectContent()));
		assertNull(client.getObject(
				new GetObjectRequest(bucketName, key).withPartNumber(2).withMatchingETagConstraint(partETag)));

		assertNull(client.getObject(
				new GetObjectRequest(bucketName, key).withPartNumber(2).withNonmatchingETagConstraint(eTag)));
		assertEquals(part2, getBody(client.getObject(
				new GetObjectRequest(bucketName, key).withPartNumber(2).withNonmatchingETagConstraint(partETag))
				.getObjectContent()));
	}

	@Test
	@Tag("Range")
	public void testGetObjectRangeConditional() {
		var key = "testGetObjectRangeConditional";
		var client = getClient();
		var bucketName = putDigits(client, 58, key);
		var head = client.getObjectMetadata(bucketName, key);
		var eTag = head.getETag();
		var lastModified = head.getLastModified();
		var before = Date.from(lastModified.toInstant().minus(1, ChronoUnit.DAYS));

		// 조건을 통과하면 Range 대로 206 이다
		var matched = List.of(
				new GetObjectRequest(bucketName, key).withRange(0, 4).withMatchingETagConstraint(eTag),
				new GetObjectRequest(bucketName, key).withRange(0, 4).withNonmatchingETagConstraint("\"wrong\""),
				new GetObjectRequest(bucketName, key).withRange(0, 4).withModifiedSinceConstraint(before),
				new GetObjectRequest(bucketName, key).withRange(0, 4).withUnmodifiedSinceConstraint(lastModified));
		for (var request : matched) {
			var response = client.getObject(request);
			assertEquals(List.of(0L, 4L), List.of(response.getObjectMetadata().getContentRange()));
			assertEquals("01234", getBody(response.getObjectContent()));
		}

		// 조건에 걸리면 Range 와 상관없이 412·304 다 (SDK V1 은 예외 대신 null 을 돌려준다)
		assertNull(client.getObject(
				new GetObjectRequest(bucketName, key).withRange(0, 4).withMatchingETagConstraint("\"wrong\"")));
		assertNull(client.getObject(
				new GetObjectRequest(bucketName, key).withRange(0, 4).withUnmodifiedSinceConstraint(before)));
		assertNull(client.getObject(
				new GetObjectRequest(bucketName, key).withRange(0, 4).withNonmatchingETagConstraint(eTag)));
		assertNull(client.getObject(
				new GetObjectRequest(bucketName, key).withRange(0, 4).withModifiedSinceConstraint(lastModified)));
	}

	@Test
	@Tag("IfModifiedSince")
	public void testGetObjectIfModifiedSinceIgnored() {
		var key = "testGetObjectIfModifiedSinceIgnored";
		var client = getClient();
		var bucketName = putDigits(client, 59, key);
		var future = Date.from(Instant.now().plus(1, ChronoUnit.DAYS));

		// 미래 날짜의 If-Modified-Since 는 무시하고 200 으로 준다
		var response = client.getObject(new GetObjectRequest(bucketName, key).withModifiedSinceConstraint(future));
		assertEquals(DIGITS, getBody(response.getObjectContent()));

		// 날짜 형식이 아닌 If-Modified-Since·If-Unmodified-Since 도 무시한다
		for (var header : List.of("If-Modified-Since", "If-Unmodified-Since")) {
			var request = new GetObjectRequest(bucketName, key);
			request.putCustomRequestHeader(header, "invalid-date");
			assertEquals(DIGITS, getBody(client.getObject(request).getObjectContent()), header);
		}
	}

	@Test
	@Tag("Lock")
	public void testGetObjectObjectLockHeaders() {
		var key = "testGetObjectObjectLockHeaders";
		var client = getClient();
		var bucketName = getNewBucketName(60);
		client.createBucket(new CreateBucketRequest(bucketName).withObjectLockEnabledForBucket(true));
		var versionId = client.putObject(bucketName, key, DIGITS).getVersionId();

		// 잠금을 걸지 않은 오브젝트는 잠금 헤더가 없다
		var plain = client.getObject(bucketName, key);
		assertNull(plain.getObjectMetadata().getObjectLockMode());
		assertNull(plain.getObjectMetadata().getObjectLockRetainUntilDate());
		assertNull(plain.getObjectMetadata().getObjectLockLegalHoldStatus());
		assertEquals(DIGITS, getBody(plain.getObjectContent()));

		var retainUntil = Date.from(Instant.parse("2030-02-01T00:00:00Z"));
		try {
			client.setObjectRetention(new SetObjectRetentionRequest().withBucketName(bucketName).withKey(key)
					.withRetention(new ObjectLockRetention().withMode(ObjectLockRetentionMode.GOVERNANCE)
							.withRetainUntilDate(retainUntil)));
			client.setObjectLegalHold(new SetObjectLegalHoldRequest().withBucketName(bucketName).withKey(key)
					.withLegalHold(new ObjectLockLegalHold().withStatus(ObjectLockLegalHoldStatus.ON)));

			// GET 응답에 보존 모드·보존 기한·법적 보존 상태가 온다
			var response = client.getObject(bucketName, key);
			assertEquals(ObjectLockMode.GOVERNANCE.toString(), response.getObjectMetadata().getObjectLockMode());
			assertEquals(retainUntil, response.getObjectMetadata().getObjectLockRetainUntilDate());
			assertEquals(ObjectLockLegalHoldStatus.ON.toString(),
					response.getObjectMetadata().getObjectLockLegalHoldStatus());
			assertEquals(DIGITS, getBody(response.getObjectContent()));
		} finally {
			client.setObjectLegalHold(new SetObjectLegalHoldRequest().withBucketName(bucketName).withKey(key)
					.withLegalHold(new ObjectLockLegalHold().withStatus(ObjectLockLegalHoldStatus.OFF)));
			client.deleteVersion(
					new DeleteVersionRequest(bucketName, key, versionId).withBypassGovernanceRetention(true));
		}
	}

	/** 삭제 마커 응답에 x-amz-delete-marker: true 와 마커의 버전 ID 가 붙었는지 확인한다. */
	private static void assertDeleteMarkerHeaders(AmazonServiceException e, String markerId) {
		var headers = new TreeMap<String, String>(String.CASE_INSENSITIVE_ORDER);
		headers.putAll(e.getHttpHeaders());
		assertEquals("true", headers.get("x-amz-delete-marker"));
		assertEquals(markerId, headers.get("x-amz-version-id"));
	}

	@Test
	@Tag("Versioning")
	public void testGetObjectDeleteMarkerHeaders() {
		var key = "testGetObjectDeleteMarkerHeaders";
		var client = getClient();
		var bucketName = createBucket(client, 61);
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		var versionId = client.putObject(bucketName, key, DIGITS).getVersionId();
		client.deleteObject(bucketName, key);
		var markerId = client.listVersions(bucketName, "").getVersionSummaries().stream()
				.filter(v -> v.isDeleteMarker()).findFirst().orElseThrow().getVersionId();

		// 최신 버전이 삭제 마커면 404 에 x-amz-delete-marker: true 와 마커의 버전 ID 가 붙는다
		assertDeleteMarkerHeaders(assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> client.getObject(bucketName, key)), markerId);
		assertDeleteMarkerHeaders(assertS3Error(HttpStatus.SC_NOT_FOUND, null,
				() -> client.getObjectMetadata(bucketName, key)), markerId);

		// 삭제 마커의 버전 ID 를 지정하면 405 에 같은 헤더가 붙는다
		assertDeleteMarkerHeaders(assertS3Error(HttpStatus.SC_METHOD_NOT_ALLOWED, MainData.METHOD_NOT_ALLOWED,
				() -> client.getObject(new GetObjectRequest(bucketName, key, markerId))), markerId);
		assertDeleteMarkerHeaders(assertS3Error(HttpStatus.SC_METHOD_NOT_ALLOWED, null,
				() -> client.getObjectMetadata(new GetObjectMetadataRequest(bucketName, key, markerId))), markerId);

		// 이전 버전은 버전 ID 로 그대로 받는다
		var response = client.getObject(new GetObjectRequest(bucketName, key, versionId));
		assertEquals(versionId, response.getObjectMetadata().getVersionId());
		assertEquals(DIGITS, getBody(response.getObjectContent()));
	}

	@Test
	@Tag("Header")
	public void testGetObjectStoredHeaders() {
		var key = "testGetObjectStoredHeaders";
		var client = getClient();
		var bucketName = createBucket(client, 62);
		var expires = Date.from(Instant.parse("2037-01-01T00:00:00Z"));
		var metadata = new ObjectMetadata();
		metadata.setContentType("text/plain");
		metadata.setContentDisposition("attachment; filename=\"digits.txt\"");
		metadata.setCacheControl("no-cache");
		metadata.setContentLanguage("ko");
		metadata.setHttpExpiresDate(expires);
		metadata.setContentLength(DIGITS.length());
		client.putObject(new PutObjectRequest(bucketName, key, createBody(DIGITS), metadata)
				.withRedirectLocation("/redirect"));

		// 올릴 때 지정한 헤더가 GET·HEAD 에 그대로 온다
		var getResponse = client.getObject(bucketName, key);
		for (var response : List.of(getResponse.getObjectMetadata(), client.getObjectMetadata(bucketName, key))) {
			assertEquals("text/plain", response.getContentType());
			assertEquals("attachment; filename=\"digits.txt\"", response.getContentDisposition());
			assertEquals("no-cache", response.getCacheControl());
			assertEquals("ko", response.getContentLanguage());
			assertEquals(expires, response.getHttpExpiresDate());
			assertEquals("/redirect", response.getRawMetadataValue(Headers.REDIRECT_LOCATION));
		}
		assertEquals(DIGITS, getBody(getResponse.getObjectContent()));

		// response-* 는 저장된 값을 덮어쓰고, 나머지 저장된 헤더는 그대로 온다
		var overridden = client.getObject(new GetObjectRequest(bucketName, key)
				.withResponseHeaders(new ResponseHeaderOverrides().withContentType("application/json")
						.withContentDisposition("inline").withCacheControl("max-age=60").withContentLanguage("en")
						.withExpires("Fri, 01 Jan 2038 00:00:00 GMT")));
		var metadata2 = overridden.getObjectMetadata();
		assertEquals("application/json", metadata2.getContentType());
		assertEquals("inline", metadata2.getContentDisposition());
		assertEquals("max-age=60", metadata2.getCacheControl());
		assertEquals("en", metadata2.getContentLanguage());
		assertEquals(Date.from(Instant.parse("2038-01-01T00:00:00Z")), metadata2.getHttpExpiresDate());
		assertEquals("/redirect", metadata2.getRawMetadataValue(Headers.REDIRECT_LOCATION));
		assertEquals(DIGITS, getBody(overridden.getObjectContent()));
	}

	@Test
	@Tag("Presigned")
	public void testGetObjectPresignedResponseHeaders() {
		var key = "testGetObjectPresignedResponseHeaders";
		var client = getClient();
		var bucketName = createBucket(client, 63);
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		var oldVersionId = client.putObject(bucketName, key, "old").getVersionId();
		client.putObject(bucketName, key, DIGITS);
		var expiration = Date.from(Instant.now().plus(10, ChronoUnit.MINUTES));

		// 서명한 URL 에는 response-* 를 쓸 수 있다(익명 요청은 400)
		var url = client.generatePresignedUrl(new GeneratePresignedUrlRequest(bucketName, key).withExpiration(expiration)
				.withResponseHeaders(new ResponseHeaderOverrides().withContentType("text/html")
						.withContentDisposition("inline")));
		var result = SimpleHttp.get(url.toString());
		assertEquals(HttpStatus.SC_OK, result.status(), result.body());
		assertEquals("text/html", result.header("Content-Type"));
		assertEquals("inline", result.header("Content-Disposition"));
		assertEquals(DIGITS, result.body());

		// versionId 를 넣어 서명하면 그 버전을 받는다
		var versionUrl = client.generatePresignedUrl(new GeneratePresignedUrlRequest(bucketName, key)
				.withExpiration(expiration).withVersionId(oldVersionId)
				.withResponseHeaders(new ResponseHeaderOverrides().withContentType("text/html")));
		result = SimpleHttp.get(versionUrl.toString());
		assertEquals(HttpStatus.SC_OK, result.status(), result.body());
		assertEquals(oldVersionId, result.header("x-amz-version-id"));
		assertEquals("text/html", result.header("Content-Type"));
		assertEquals("old", result.body());
	}

	@Test
	@Tag("Presigned")
	public void testGetObjectPresignedInvalid() {
		var key = "testGetObjectPresignedInvalid";
		var client = getClient();
		var bucketName = putDigits(client, 64, key);
		client.putObject(bucketName, "other", DIGITS);
		var url = client.generatePresignedUrl(bucketName, key, Date.from(Instant.now().plus(10, ChronoUnit.MINUTES)))
				.toString();
		assertEquals(DIGITS, SimpleHttp.get(url).body());

		// 서명을 바꾸면 403 SignatureDoesNotMatch
		var start = url.lastIndexOf("Signature=") + "Signature=".length();
		var end = url.indexOf('&', start) < 0 ? url.length() : url.indexOf('&', start);
		var signature = url.substring(start, end);
		var tampered = signature.substring(0, signature.length() - 1) + (signature.endsWith("0") ? "1" : "0");
		var result = SimpleHttp.get(url.substring(0, start) + tampered + url.substring(end));
		assertEquals(HttpStatus.SC_FORBIDDEN, result.status(), result.body());
		assertEquals(MainData.SIGNATURE_DOES_NOT_MATCH, result.errorCode());

		// 같은 서명으로 다른 키를 받으면 403 SignatureDoesNotMatch
		result = SimpleHttp.get(url.replace("/" + key + "?", "/other?"));
		assertEquals(HttpStatus.SC_FORBIDDEN, result.status(), result.body());
		assertEquals(MainData.SIGNATURE_DOES_NOT_MATCH, result.errorCode());

		// 만료된 URL 은 403 AccessDenied
		var expired = client.generatePresignedUrl(bucketName, key, Date.from(Instant.now().plusSeconds(1)));
		delay(3000);
		result = SimpleHttp.get(expired.toString());
		assertEquals(HttpStatus.SC_FORBIDDEN, result.status(), result.body());
		assertEquals(MainData.ACCESS_DENIED, result.errorCode());
	}

	@Test
	@Tag("Versioning")
	public void testGetObjectConditionalVersionId() {
		var key = "testGetObjectConditionalVersionId";
		var client = getClient();
		var bucketName = createBucket(client, 65);
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		var old = client.putObject(bucketName, key, "old");
		var latestETag = client.putObject(bucketName, key, DIGITS).getETag();
		var oldVersionId = old.getVersionId();

		// versionId 를 주면 그 버전의 ETag 와 비교한다 (SDK V1 은 412·304 를 null 로 돌려준다)
		assertEquals("old", getBody(client.getObject(new GetObjectRequest(bucketName, key, oldVersionId)
				.withMatchingETagConstraint(old.getETag())).getObjectContent()));
		assertNull(client.getObject(
				new GetObjectRequest(bucketName, key, oldVersionId).withMatchingETagConstraint(latestETag)));
		assertNull(client.getObject(
				new GetObjectRequest(bucketName, key, oldVersionId).withNonmatchingETagConstraint(old.getETag())));
		assertEquals("old", getBody(client.getObject(new GetObjectRequest(bucketName, key, oldVersionId)
				.withNonmatchingETagConstraint(latestETag)).getObjectContent()));

		// versionId 가 없으면 최신 버전의 ETag 와 비교한다
		assertNull(client.getObject(new GetObjectRequest(bucketName, key).withMatchingETagConstraint(old.getETag())));
		assertEquals(DIGITS, getBody(client
				.getObject(new GetObjectRequest(bucketName, key).withMatchingETagConstraint(latestETag))
				.getObjectContent()));
	}

	@Test
	@Tag("Multipart")
	public void testGetObjectMultipartInProgress() {
		var key = "testGetObjectMultipartInProgress";
		var client = getClient();
		var bucketName = putDigits(client, 66, key);
		var eTag = client.getObjectMetadata(bucketName, key).getETag();
		var part = Utils.randomTextToLong(5 * MainData.MB);

		// 같은 키의 멀티파트 업로드가 끝나지 않았으면 기존 오브젝트를 그대로 받는다
		var uploadId = client.initiateMultipartUpload(new InitiateMultipartUploadRequest(bucketName, key)).getUploadId();
		client.uploadPart(new UploadPartRequest().withBucketName(bucketName).withKey(key).withUploadId(uploadId)
				.withPartNumber(1).withInputStream(createBody(part)).withPartSize(part.length()));
		var response = client.getObject(bucketName, key);
		assertEquals(eTag, response.getObjectMetadata().getETag());
		assertEquals(DIGITS, getBody(response.getObjectContent()));

		// 업로드만 있고 오브젝트가 없는 키는 404 다
		var pending = "pending";
		var pendingId = client.initiateMultipartUpload(new InitiateMultipartUploadRequest(bucketName, pending))
				.getUploadId();
		var pendingPart = client.uploadPart(new UploadPartRequest().withBucketName(bucketName).withKey(pending)
				.withUploadId(pendingId).withPartNumber(1).withInputStream(createBody(part)).withPartSize(part.length()));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY, () -> client.getObject(bucketName, pending));
		assertS3Error(HttpStatus.SC_NOT_FOUND, null, () -> client.getObjectMetadata(bucketName, pending));

		// 중단하면 기존 오브젝트가 그대로이고, 완료하면 그때부터 새 내용을 받는다
		client.abortMultipartUpload(new AbortMultipartUploadRequest(bucketName, key, uploadId));
		assertEquals(DIGITS, getBody(client.getObject(bucketName, key).getObjectContent()));
		client.completeMultipartUpload(new CompleteMultipartUploadRequest(bucketName, pending, pendingId,
				List.of(pendingPart.getPartETag())));
		assertEquals(part, getBody(client.getObject(bucketName, pending).getObjectContent()));
	}

	@Test
	@Tag("Header")
	public void testGetObjectStoredContentEncoding() throws IOException {
		var key = "testGetObjectStoredContentEncoding";
		var client = getClient();
		var bucketName = createBucket(client, 67);
		var body = Utils.gzip(DIGITS);
		var metadata = new ObjectMetadata();
		metadata.setContentEncoding("gzip");
		metadata.setContentType("text/plain");
		metadata.setContentLength(body.length);
		client.putObject(new PutObjectRequest(bucketName, key, new ByteArrayInputStream(body), metadata));

		// 저장한 Content-Encoding 이 GET·HEAD 에 그대로 오고, 본문은 압축된 바이트 그대로다
		var response = client.getObject(bucketName, key);
		assertEquals("gzip", response.getObjectMetadata().getContentEncoding());
		assertArrayEquals(body, IOUtils.toByteArray(response.getObjectContent()));
		assertEquals("gzip", client.getObjectMetadata(bucketName, key).getContentEncoding());

		// response-content-encoding 은 헤더만 덮어쓰고 본문은 바꾸지 않는다
		var overridden = client.getObject(new GetObjectRequest(bucketName, key)
				.withResponseHeaders(new ResponseHeaderOverrides().withContentEncoding("identity")));
		assertEquals("identity", overridden.getObjectMetadata().getContentEncoding());
		assertArrayEquals(body, IOUtils.toByteArray(overridden.getObjectContent()));
	}

	@Test
	@Tag("metadata")
	public void testGetObjectUserMetadata() {
		var key = "testGetObjectUserMetadata";
		var client = getClient();
		var bucketName = createBucket(client, 68);
		var metadata = new ObjectMetadata();
		metadata.addUserMetadata("meta1", "my");
		metadata.addUserMetadata("Mixed-Case", "Value Two");
		metadata.setContentLength(DIGITS.length());
		client.putObject(new PutObjectRequest(bucketName, key, createBody(DIGITS), metadata));
		client.putObject(bucketName, "plain", DIGITS);

		// 사용자 메타데이터가 GET·HEAD 에 오고, 키는 소문자로 바뀐다
		var expected = Map.of("meta1", "my", "mixed-case", "Value Two");
		var response = client.getObject(bucketName, key);
		assertEquals(expected, response.getObjectMetadata().getUserMetadata());
		assertEquals(DIGITS, getBody(response.getObjectContent()));
		assertEquals(expected, client.getObjectMetadata(bucketName, key).getUserMetadata());

		// 메타데이터 없이 올린 오브젝트는 비어 있다
		var plain = client.getObject(bucketName, "plain");
		assertTrue(plain.getObjectMetadata().getUserMetadata().isEmpty());
		getBody(plain.getObjectContent());
	}

	@Test
	@Tag("Tagging")
	public void testGetObjectTagCount() {
		var key = "testGetObjectTagCount";
		var client = getClient();
		var bucketName = createBucket(client, 69);
		var metadata = new ObjectMetadata();
		metadata.setContentLength(DIGITS.length());
		client.putObject(new PutObjectRequest(bucketName, key, createBody(DIGITS), metadata).withTagging(
				new ObjectTagging(List.of(new com.amazonaws.services.s3.model.Tag("a", "1"),
						new com.amazonaws.services.s3.model.Tag("b", "2")))));
		client.putObject(bucketName, "plain", DIGITS);

		// 태그 수가 GET·HEAD 에 x-amz-tagging-count 로 온다
		var response = client.getObject(bucketName, key);
		assertEquals(2, response.getTaggingCount());
		getBody(response.getObjectContent());
		assertEquals("2", client.getObjectMetadata(bucketName, key).getRawMetadataValue(Headers.S3_TAGGING_COUNT));

		// 태그를 바꾸면 수가 따라 바뀌고, 지우면 헤더가 없다
		client.setObjectTagging(new SetObjectTaggingRequest(bucketName, key,
				new ObjectTagging(List.of(new com.amazonaws.services.s3.model.Tag("a", "1"),
						new com.amazonaws.services.s3.model.Tag("b", "2"),
						new com.amazonaws.services.s3.model.Tag("c", "3")))));
		response = client.getObject(bucketName, key);
		assertEquals(3, response.getTaggingCount());
		getBody(response.getObjectContent());
		client.deleteObjectTagging(new DeleteObjectTaggingRequest(bucketName, key));
		response = client.getObject(bucketName, key);
		assertNull(response.getTaggingCount());
		getBody(response.getObjectContent());

		// 태그 없이 올린 오브젝트도 헤더가 없다
		var plain = client.getObject(bucketName, "plain");
		assertNull(plain.getTaggingCount());
		getBody(plain.getObjectContent());
	}

	@Test
	@Tag("Multipart")
	public void testGetObjectMultipartPartsCount() {
		var key = "testGetObjectMultipartPartsCount";
		var client = getClient();
		var bucketName = createBucket(client, 70);
		var uploadData = uploadParts(client, bucketName, key);
		var eTag = Utils
				.multipartETag(uploadData.parts.stream().map(PartETag::getETag).toList()).replace("\"", "");

		// partNumber 없이 받으면 전체가 오고, ETag 는 "MD5-3" 이며 파트 수 헤더는 없다
		var response = client.getObject(bucketName, key);
		assertEquals(eTag, response.getObjectMetadata().getETag());
		assertEquals(PART_TOTAL, response.getObjectMetadata().getContentLength());
		assertNull(response.getObjectMetadata().getPartCount());
		assertEquals(uploadData.getBody(), getBody(response.getObjectContent()));

		var head = client.getObjectMetadata(bucketName, key);
		assertEquals(eTag, head.getETag());
		assertEquals(PART_TOTAL, head.getContentLength());
		assertNull(head.getPartCount());
	}

	@Test
	@Tag("IfMatch")
	public void testGetObjectIfMatchETagList() {
		var key = "testGetObjectIfMatchETagList";
		var client = getClient();
		var bucketName = putDigits(client, 71, key);
		var eTag = client.getObjectMetadata(bucketName, key).getETag();
		var hit = "\"wrong\", \"" + eTag + "\"";
		var miss = "\"wrong1\", \"wrong2\"";

		// If-Match 는 쉼표로 이은 ETag 중 하나라도 같으면(* 포함) 200, 모두 다르면 412 다
		// (SDK V1 은 412·304 에 예외 대신 null 을 돌려준다)
		assertEquals(DIGITS, getBody(client
				.getObject(new GetObjectRequest(bucketName, key).withMatchingETagConstraint(hit)).getObjectContent()));
		assertEquals(DIGITS, getBody(client.getObject(
				new GetObjectRequest(bucketName, key).withMatchingETagConstraint("\"wrong\", *")).getObjectContent()));
		assertNull(client.getObject(new GetObjectRequest(bucketName, key).withMatchingETagConstraint(miss)));

		// If-None-Match 는 하나라도 같으면 304, 모두 다르면 200 이다
		assertNull(client.getObject(new GetObjectRequest(bucketName, key).withNonmatchingETagConstraint(hit)));
		assertEquals(DIGITS, getBody(client
				.getObject(new GetObjectRequest(bucketName, key).withNonmatchingETagConstraint(miss)).getObjectContent()));
	}

	@Test
	@Tag("IfMatch")
	public void testGetObjectIfMatchETagFormat() {
		var key = "testGetObjectIfMatchETagFormat";
		var client = getClient();
		var bucketName = putDigits(client, 72, key);
		var eTag = client.getObjectMetadata(bucketName, key).getETag();

		// 따옴표 없는 ETag 와 W/ 를 붙인 weak ETag 도 같은 ETag 로 본다
		// (SDK V1 이 돌려주는 ETag 는 따옴표가 없다)
		for (var value : List.of(eTag, "W/\"" + eTag + "\"")) {
			var response = client.getObject(new GetObjectRequest(bucketName, key).withMatchingETagConstraint(value));
			assertNotNull(response, value);
			assertEquals(DIGITS, getBody(response.getObjectContent()), value);
			assertNull(client.getObject(new GetObjectRequest(bucketName, key).withNonmatchingETagConstraint(value)),
					value);
		}
	}

	@Test
	@Tag("Range")
	public void testGetObjectIfRange() {
		var key = "testGetObjectIfRange";
		var client = getClient();
		var bucketName = putDigits(client, 73, key);
		var head = client.getObjectMetadata(bucketName, key);
		var eTag = "\"" + head.getETag() + "\"";
		var lastModified = head.getLastModified().toInstant();

		// If-Range 가 ETag(W/ 포함)·Last-Modified 와 같으면 Range 대로 206 이다
		for (var value : List.of(eTag, "W/" + eTag, Utils.httpDate(lastModified))) {
			var request = new GetObjectRequest(bucketName, key).withRange(0, 4);
			request.putCustomRequestHeader("If-Range", value);
			var response = client.getObject(request);
			assertEquals(List.of(0L, 4L), List.of(response.getObjectMetadata().getContentRange()), value);
			assertEquals("01234", getBody(response.getObjectContent()), value);
		}

		// 다르면 Range 를 무시하고 전체를 200 으로 준다(Last-Modified 보다 늦은 날짜여도 같지 않으면 전체다)
		for (var value : List.of("\"wrong\"", Utils.httpDate(lastModified.minus(1, ChronoUnit.DAYS)),
				Utils.httpDate(lastModified.plus(1, ChronoUnit.DAYS)))) {
			var request = new GetObjectRequest(bucketName, key).withRange(0, 4);
			request.putCustomRequestHeader("If-Range", value);
			var response = client.getObject(request);
			assertNull(response.getObjectMetadata().getContentRange(), value);
			assertEquals(DIGITS, getBody(response.getObjectContent()), value);
		}

		// Range 가 없으면 If-Range 와 상관없이 전체다
		var request = new GetObjectRequest(bucketName, key);
		request.putCustomRequestHeader("If-Range", eTag);
		assertEquals(DIGITS, getBody(client.getObject(request).getObjectContent()));
	}
}
