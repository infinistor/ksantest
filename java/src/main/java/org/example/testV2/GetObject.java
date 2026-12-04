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

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;

import org.apache.hc.core5.http.HttpStatus;
import org.example.Data.MainData;
import org.example.Utility.CheckSum;
import org.example.Utility.SimpleHttp;
import org.example.Utility.Utils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.ChecksumMode;
import software.amazon.awssdk.services.s3.model.ChecksumType;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.ObjectLockLegalHoldStatus;
import software.amazon.awssdk.services.s3.model.ObjectLockMode;
import software.amazon.awssdk.services.s3.model.ObjectLockRetentionMode;
import java.util.ArrayList;
import java.util.Map;
import java.util.List;
import software.amazon.awssdk.services.s3.S3Client;

public class GetObject extends TestBase {
	@Test
	@Tag("ERROR")
	public void testObjectReadNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 1);

		var e = assertThrows(AwsServiceException.class,
				() -> client.getObject(g -> g.bucket(bucketName).key("testObjectReadNotExist")));
		assertEquals(HttpStatus.SC_NOT_FOUND, e.statusCode());
		assertEquals(MainData.NO_SUCH_KEY, e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("IfMatch")
	public void testGetObjectIfMatchGood() {
		var client = getClient();
		var bucketName = createBucket(client, 2);
		var key = "testGetObjectIfMatchGood";

		var putResponse = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));
		var eTag = putResponse.eTag();

		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key).ifMatch(eTag));
		var body = getBody(getResponse);
		assertEquals("bar", body);
	}

	@Test
	@Tag("IfMatch")
	public void testGetObjectIfMatchFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 3);
		var key = "testGetObjectIfMatchFailed";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));
		var e = assertThrows(AwsServiceException.class, () -> client
				.getObject(g -> g.bucket(bucketName).key(key).ifMatch("ABCDEFGHIJKLMNOPQRSTUVWXYZ")));

		assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e.statusCode());
		assertEquals(MainData.PRECONDITION_FAILED, e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("IfNoneMatch")
	public void testGetObjectIfNoneMatchGood() {
		var client = getClient();
		var bucketName = createBucket(client, 4);
		var key = "testGetObjectIfNoneMatchGood";

		var putResponse = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));
		var eTag = putResponse.eTag();

		var e = assertThrows(AwsServiceException.class,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).ifNoneMatch(eTag)));

		assertEquals(HttpStatus.SC_NOT_MODIFIED, e.statusCode());
		assertNull(e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("IfNoneMatch")
	public void testGetObjectIfNoneMatchFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 5);
		var key = "testGetObjectIfNoneMatchFailed";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		var getResponse = client
				.getObject(g -> g.bucket(bucketName).key(key).ifNoneMatch("ABCDEFGHIJKLMNOPQRSTUVWXYZ"));
		var body = getBody(getResponse);
		assertEquals("bar", body);
	}

	@Test
	@Tag("IfModifiedSince")
	public void testGetObjectIfModifiedSinceGood() {
		var client = getClient();
		var bucketName = createBucket(client, 6);
		var key = "testGetObjectIfModifiedSinceGood";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		var days = LocalDateTime.of(1994, 9, 29, 19, 43, 31).toInstant(ZoneOffset.UTC);
		var response = client
				.getObject(g -> g.bucket(bucketName).key(key).ifModifiedSince(days));
		var body = getBody(response);
		assertEquals("bar", body);
	}

	@Test
	@Tag("IfModifiedSince")
	public void testGetObjectIfModifiedSinceFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 7);
		var key = "testGetObjectIfModifiedSinceFailed";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		var response = client.getObject(g -> g.bucket(bucketName).key(key));

		var after = response.response().lastModified().plus(1, ChronoUnit.SECONDS);

		delay(1000);

		var e = assertThrows(AwsServiceException.class, () -> client
				.getObject(g -> g.bucket(bucketName).key(key).ifModifiedSince(after)));

		assertEquals(HttpStatus.SC_NOT_MODIFIED, e.statusCode());
		assertNull(e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("ifUnmodifiedSince")
	public void testGetObjectIfUnmodifiedSinceGood() {
		var client = getClient();
		var bucketName = createBucket(client, 8);
		var key = "testGetObjectIfUnmodifiedSinceGood";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		var days = LocalDateTime.of(1994, 9, 29, 19, 43, 31).toInstant(ZoneOffset.UTC);

		var e = assertThrows(AwsServiceException.class, () -> client
				.getObject(g -> g.bucket(bucketName).key(key).ifUnmodifiedSince(days)));

		assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e.statusCode());
		assertEquals(MainData.PRECONDITION_FAILED, e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("ifUnmodifiedSince")
	public void testGetObjectIfUnmodifiedSinceFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 9);
		var key = "testGetObjectIfUnmodifiedSinceFailed";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		var days = LocalDateTime.of(2100, 9, 29, 19, 43, 31).toInstant(ZoneOffset.UTC);
		var response = client
				.getObject(g -> g.bucket(bucketName).key(key).ifUnmodifiedSince(days));
		var body = getBody(response);
		assertEquals("bar", body);
	}

	@Test
	@Tag("IfMatch")
	// If-Match(일치)와 If-Unmodified-Since(불일치)를 함께 사용할 경우 ETag 조건이 우선되어 성공하는지 확인
	public void testGetObjectIfMatchWithIfUnmodifiedSince() {
		var client = getClient();
		var bucketName = createBucket(client, 10);
		var key = "testGetObjectIfMatchWithIfUnmodifiedSince";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar")).eTag();

		var days = LocalDateTime.of(1994, 9, 29, 19, 43, 31).toInstant(ZoneOffset.UTC);

		// If-Match: true, If-Unmodified-Since: false -> 200 OK
		var response = client.getObject(
				g -> g.bucket(bucketName).key(key).ifMatch(eTag).ifUnmodifiedSince(days));
		assertEquals("bar", getBody(response));
	}

	@Test
	@Tag("IfNoneMatch")
	// If-None-Match(불일치)와 If-Modified-Since(일치)를 함께 사용할 경우 ETag 조건이 우선되어 304가 반환되는지 확인
	public void testGetObjectIfNoneMatchWithIfModifiedSince() {
		var client = getClient();
		var bucketName = createBucket(client, 11);
		var key = "testGetObjectIfNoneMatchWithIfModifiedSince";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar")).eTag();

		var days = LocalDateTime.of(1994, 9, 29, 19, 43, 31).toInstant(ZoneOffset.UTC);

		// If-None-Match: false, If-Modified-Since: true -> 304 Not Modified
		var e = assertThrows(AwsServiceException.class, () -> client.getObject(
				g -> g.bucket(bucketName).key(key).ifNoneMatch(eTag).ifModifiedSince(days)));
		assertEquals(HttpStatus.SC_NOT_MODIFIED, e.statusCode());
	}

	@Test
	@Tag("IfMatch")
	@Tag("IfNoneMatch")
	// If-Match와 If-None-Match에 동일한 ETag를 지정하면 304가 반환되는지 확인
	public void testGetObjectIfMatchAndIfNoneMatch() {
		var client = getClient();
		var bucketName = createBucket(client, 12);
		var key = "testGetObjectIfMatchAndIfNoneMatch";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar")).eTag();

		var e = assertThrows(AwsServiceException.class,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).ifMatch(eTag).ifNoneMatch(eTag)));
		assertEquals(HttpStatus.SC_NOT_MODIFIED, e.statusCode());
		assertNull(e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("IfMatch")
	@Tag("IfNoneMatch")
	// If-Match와 If-None-Match: * 를 함께 지정하면 304가 반환되는지 확인
	public void testGetObjectIfMatchAndIfNoneMatchAny() {
		var client = getClient();
		var bucketName = createBucket(client, 13);
		var key = "testGetObjectIfMatchAndIfNoneMatchAny";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar")).eTag();

		var e = assertThrows(AwsServiceException.class,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).ifMatch(eTag).ifNoneMatch("*")));
		assertEquals(HttpStatus.SC_NOT_MODIFIED, e.statusCode());
		assertNull(e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("IfMatch")
	// HeadObject에서 일치하는 If-Match 조건으로 성공 확인
	public void testHeadObjectIfMatchGood() {
		var client = getClient();
		var bucketName = createBucket(client, 14);
		var key = "testHeadObjectIfMatchGood";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar")).eTag();

		var response = client.headObject(h -> h.bucket(bucketName).key(key).ifMatch(eTag));
		assertEquals(eTag, response.eTag());
	}

	@Test
	@Tag("IfMatch")
	// HeadObject에서 일치하지 않는 If-Match 조건으로 412 실패 확인
	public void testHeadObjectIfMatchFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 15);
		var key = "testHeadObjectIfMatchFailed";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		// HEAD 응답에는 에러 본문이 없어 상태 코드만 확인
		var e = assertThrows(AwsServiceException.class, () -> client
				.headObject(h -> h.bucket(bucketName).key(key).ifMatch("ABCDEFGHIJKLMNOPQRSTUVWXYZ")));
		assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e.statusCode());
	}

	@Test
	@Tag("IfNoneMatch")
	// HeadObject에서 일치하는 If-None-Match 조건으로 304 반환 확인
	public void testHeadObjectIfNoneMatchGood() {
		var client = getClient();
		var bucketName = createBucket(client, 16);
		var key = "testHeadObjectIfNoneMatchGood";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar")).eTag();

		var e = assertThrows(AwsServiceException.class,
				() -> client.headObject(h -> h.bucket(bucketName).key(key).ifNoneMatch(eTag)));
		assertEquals(HttpStatus.SC_NOT_MODIFIED, e.statusCode());
	}

	@Test
	@Tag("IfNoneMatch")
	// HeadObject에서 일치하지 않는 If-None-Match 조건으로 성공 확인
	public void testHeadObjectIfNoneMatchFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 17);
		var key = "testHeadObjectIfNoneMatchFailed";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		var response = client
				.headObject(h -> h.bucket(bucketName).key(key).ifNoneMatch("ABCDEFGHIJKLMNOPQRSTUVWXYZ"));
		assertEquals(3, response.contentLength());
	}

	@Test
	@Tag("IfModifiedSince")
	// HeadObject에서 오브젝트 업로드 이전 시간의 If-Modified-Since 조건으로 성공 확인
	public void testHeadObjectIfModifiedSinceGood() {
		var client = getClient();
		var bucketName = createBucket(client, 18);
		var key = "testHeadObjectIfModifiedSinceGood";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		var days = LocalDateTime.of(1994, 9, 29, 19, 43, 31).toInstant(ZoneOffset.UTC);
		var response = client.headObject(h -> h.bucket(bucketName).key(key).ifModifiedSince(days));
		assertEquals(3, response.contentLength());
	}

	@Test
	@Tag("IfModifiedSince")
	// HeadObject에서 오브젝트 업로드 이후 시간의 If-Modified-Since 조건으로 304 반환 확인
	public void testHeadObjectIfModifiedSinceFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 19);
		var key = "testHeadObjectIfModifiedSinceFailed";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		var response = client.headObject(h -> h.bucket(bucketName).key(key));
		var after = response.lastModified().plus(1, ChronoUnit.SECONDS);

		delay(1000);

		var e = assertThrows(AwsServiceException.class,
				() -> client.headObject(h -> h.bucket(bucketName).key(key).ifModifiedSince(after)));
		assertEquals(HttpStatus.SC_NOT_MODIFIED, e.statusCode());
	}

	@Test
	@Tag("ifUnmodifiedSince")
	// HeadObject에서 오브젝트 업로드 이전 시간의 If-Unmodified-Since 조건으로 412 실패 확인
	public void testHeadObjectIfUnmodifiedSinceGood() {
		var client = getClient();
		var bucketName = createBucket(client, 20);
		var key = "testHeadObjectIfUnmodifiedSinceGood";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		var days = LocalDateTime.of(1994, 9, 29, 19, 43, 31).toInstant(ZoneOffset.UTC);

		var e = assertThrows(AwsServiceException.class,
				() -> client.headObject(h -> h.bucket(bucketName).key(key).ifUnmodifiedSince(days)));
		assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e.statusCode());
	}

	@Test
	@Tag("ifUnmodifiedSince")
	// HeadObject에서 오브젝트 업로드 이후 시간의 If-Unmodified-Since 조건으로 성공 확인
	public void testHeadObjectIfUnmodifiedSinceFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 21);
		var key = "testHeadObjectIfUnmodifiedSinceFailed";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		var days = LocalDateTime.of(2100, 9, 29, 19, 43, 31).toInstant(ZoneOffset.UTC);
		var response = client
				.headObject(h -> h.bucket(bucketName).key(key).ifUnmodifiedSince(days));
		assertEquals(3, response.contentLength());
	}

	@Test
	@Tag("Range")
	public void testRangedRequestResponseCode() {
		var key = "testRangedRequestResponseCode";
		var content = "contentData";

		var client = getClient();
		var bucketName = createBucket(client, 22);

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
		var response = client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=4-7"));

		var fetchedContent = getBody(response);
		assertEquals(content.substring(4, 8), fetchedContent);
		assertEquals("bytes 4-7/11", response.response().contentRange());
	}

	@Test
	@Tag("Range")
	public void testRangedBigRequestResponseCode() {
		var key = "testRangedBigRequestResponseCode";
		var content = Utils.randomTextToLong(8 * MainData.MB);

		var client = getClient();
		var bucketName = createBucket(client, 23);

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
		var response = client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=3145728-5242880"));

		var fetchedContent = getBody(response);
		assertTrue(content.substring(3145728, 5242881).equals(fetchedContent), MainData.NOT_MATCHED);
		assertEquals("bytes 3145728-5242880/8388608",
				response.response().contentRange());
	}

	@Test
	@Tag("Range")
	public void testRangedRequestSkipLeadingBytesResponseCode() {
		var key = "testRangedRequestSkipLeadingBytesResponseCode";
		var content = "contentData";

		var client = getClient();
		var bucketName = createBucket(client, 24);

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
		var response = client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=4-"));

		var fetchedContent = getBody(response);
		assertEquals(content.substring(4), fetchedContent);
		assertEquals("bytes 4-10/11", response.response().contentRange());
	}

	@Test
	@Tag("Range")
	public void testRangedRequestReturnTrailingBytesResponseCode() {
		var key = "testRangedRequestReturnTrailingBytesResponseCode";
		var content = "contentData";

		var client = getClient();
		var bucketName = createBucket(client, 25);

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
		var response = client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=-7"));

		var fetchedContent = getBody(response);
		assertEquals(content.substring(content.length() - 7), fetchedContent);
		assertEquals("bytes 4-10/11", response.response().contentRange());
	}

	@Test
	@Tag("Range")
	public void testRangedRequestInvalidRange() {
		var key = "testRangedRequestInvalidRange";
		var content = "contentData";

		var client = getClient();
		var bucketName = createBucket(client, 26);

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
		var e = assertThrows(AwsServiceException.class,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=40-50")));
		assertEquals(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, e.statusCode());
		assertEquals(MainData.INVALID_RANGE, e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("Range")
	public void testRangedRequestEmptyObject() {
		var key = "testRangedRequestEmptyObject";
		var content = "";

		var client = getClient();
		var bucketName = createBucket(client, 27);

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content));
		var e = assertThrows(AwsServiceException.class,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=40-50")));
		assertEquals(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, e.statusCode());
		assertEquals(MainData.INVALID_RANGE, e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("Get")
	public void testGetObjectMany() {
		var client = getClient();
		var bucketName = createBucket(client, 28);
		var key = "testGetObjectMany";
		var data = Utils.randomTextToLong(15 * MainData.MB);

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(data));
		checkContent(bucketName, key, data, 50);
	}

	@Test
	@Tag("Get")
	public void testRangeObjectMany() {
		var client = getClient();
		var bucketName = createBucket(client, 29);
		var key = "testRangeObjectMany";
		var fileSize = 1024 * 1024 * 15;
		var data = Utils.randomTextToLong(fileSize);

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(data));
		checkContentUsingRandomRange(bucketName, key, data, 50);
	}

	@Test
	@Tag("Range")
	@Tag("checksum")
	public void testRangeGetChecksum() {
		var client = getClient();
		var bucketName = createBucket(client, 36);
		var data = Utils.randomTextToLong(5 * MainData.MB);

		for (var checksum : CheckSum.ALL_ALGORITHMS) {
			var key = "testRangeGetChecksum/" + checksum.name();
			var response = client.putObject(
					p -> CheckSum.applyChecksum(p.bucket(bucketName).key(key), checksum, data),
					RequestBody.fromString(data));

			checksumCompare(checksum, data, response);
			checkContentUsingRandomRange(bucketName, key, data, 50);
		}
	}

	@Test
	@Tag("Header")
	public void testObjectResponseHeaders() {
		var key = "testObjectResponseHeaders";
		var client = getClient();
		var bucketName = createObjects(client, 30, key);

		var response = client.getObject(
				g -> g
						.bucket(bucketName)
						.key(key)
						.responseCacheControl("no-cache")
						.responseContentDisposition("bla")
						.responseContentEncoding("aaa")
						.responseContentLanguage("esperanto")
						.responseContentType("foo/bar")
						.responseExpires(Instant.now()));

		assertEquals("no-cache", response.response().cacheControl());
		assertEquals("bla", response.response().contentDisposition());
		assertEquals("aaa", response.response().contentEncoding());
		assertEquals("esperanto", response.response().contentLanguage());
		assertEquals("foo/bar", response.response().contentType());
	}

	// 멀티파트로 업로드 된 오브젝트를 다운로드 할때 파트 번호를 지정하여 다운로드 가능한지 확인
	@Test
	@Tag("Range")
	public void testMultipartObjectRange() {
		var client = getClient();
		var bucketName = createBucket(client, 31);
		var key = "testMultipartObjectRange";

		var multipartUploadData = multipartUpload(client, bucketName, key, 5 * MainData.MB, 5 * MainData.MB);

		var response = client.getObject(g -> g.bucket(bucketName).key(key).partNumber(1));
		var body = getBody(response);
		assertEquals(multipartUploadData.getBody().substring(0, 5 * MainData.MB), body);
	}

	@Test
	@Tag("Get")
	public void testGetObjectIgnore() {
		var key = "testGetObjectIgnore";
		var client = getClient();
		var bucketName = createObjects(client, 32, key);

		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(key.length(), response.response().contentLength());
	}

	@Test
	@Tag("ERROR")
	public void testGetObjectAfterDelete() {
		var client = getClient();
		var bucketName = createBucket(client, 33);
		var key = "testGetObjectAfterDelete";
		var body = "testContent";

		// 오브젝트 업로드
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(body));

		// GetObject로 업로드 확인
		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		var fetchedBody = getBody(getResponse);
		assertEquals(body, fetchedBody);
		assertEquals(body.length(), getResponse.response().contentLength());

		// 오브젝트 삭제
		client.deleteObject(d -> d.bucket(bucketName).key(key));

		// 삭제 후 GetObject 실패 확인
		var e = assertThrows(AwsServiceException.class,
				() -> client.getObject(g -> g.bucket(bucketName).key(key)));
		assertEquals(HttpStatus.SC_NOT_FOUND, e.statusCode());
		assertEquals(MainData.NO_SUCH_KEY, e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("ERROR")
	public void testGetObjectAfterDeleteVersioning() {
		var client = getClient();
		var bucketName = createBucket(client, 34);
		var key = "testGetObjectAfterDeleteVersioning";
		var body = "testContent";

		// 버저닝 활성화
		client.putBucketVersioning(p -> p.bucket(bucketName)
				.versioningConfiguration(
						v -> v.status(BucketVersioningStatus.ENABLED)));

		// 오브젝트 업로드
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(body));

		// GetObject로 업로드 확인
		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		var fetchedBody = getBody(getResponse);
		assertEquals(body, fetchedBody);
		assertEquals(body.length(), getResponse.response().contentLength());

		// 오브젝트 삭제 (DeleteMarker 생성)
		client.deleteObject(d -> d.bucket(bucketName).key(key));

		// 삭제 후 GetObject 실패 확인
		var e = assertThrows(AwsServiceException.class,
				() -> client.getObject(g -> g.bucket(bucketName).key(key)));
		assertEquals(HttpStatus.SC_NOT_FOUND, e.statusCode());
		assertEquals(MainData.NO_SUCH_KEY, e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("Versioning")
	public void testGetObjectDeleteMarker() {
		var client = getClient();
		var bucketName = createBucket(client, 35);
		var key = "testGetObjectDeleteMarker";
		var body = "testContent";

		// 버저닝 활성화
		client.putBucketVersioning(p -> p.bucket(bucketName)
				.versioningConfiguration(v -> v.status(BucketVersioningStatus.ENABLED)));

		// 오브젝트 업로드
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(body));

		// GetObject로 업로드 확인
		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		var fetchedBody = getBody(getResponse);
		assertEquals(body, fetchedBody);

		// 오브젝트 삭제 (DeleteMarker 생성)
		client.deleteObject(d -> d.bucket(bucketName).key(key));

		// ListObjectVersions로 버전 목록 조회
		var listResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		var versions = listResponse.versions();
		var deleteMarkers = listResponse.deleteMarkers();

		// DeleteMarker 1개, 실제 오브젝트 1개가 있어야 함
		assertEquals(1, deleteMarkers.size());
		assertEquals(1, versions.size());

		// DeleteMarker로 GetObject 시도 - 실패
		var deleteMarker = deleteMarkers.get(0);
		var e = assertThrows(AwsServiceException.class,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).versionId(deleteMarker.versionId())));
		assertEquals(HttpStatus.SC_METHOD_NOT_ALLOWED, e.statusCode());
		assertEquals(MainData.METHOD_NOT_ALLOWED, e.awsErrorDetails().errorCode());

		// 실제 오브젝트 버전으로 GetObject - 성공
		var version = versions.get(0);
		var response = client.getObject(g -> g.bucket(bucketName).key(key).versionId(version.versionId()));
		var content = getBody(response);
		assertEquals(body, content);
	}

	private static final String DIGITS = "0123456789";

	/** 10바이트(0123456789) 오브젝트를 하나 넣은 버킷을 만든다. */
	private String putDigits(S3Client client, int testId, String key) {
		var bucketName = createBucket(client, testId);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(DIGITS));
		return bucketName;
	}

	@Test
	@Tag("ERROR")
	public void testGetObjectBucketNotExist() {
		var client = getClient();
		var bucketName = getNewBucketNameOnly(37);
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
				() -> client.getObject(g -> g.bucket(bucketName).key("key")));
		// HEAD 는 본문이 없어 상태 코드만 온다
		assertS3Error(HttpStatus.SC_NOT_FOUND, null, () -> client.headObject(h -> h.bucket(bucketName).key("key")));
	}

	@Test
	@Tag("ERROR")
	public void testHeadObjectNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 38);
		assertS3Error(HttpStatus.SC_NOT_FOUND, null, () -> client.headObject(h -> h.bucket(bucketName).key("key")));
	}

	@Test
	@Tag("Access")
	public void testGetObjectAccessDenied() {
		var key = "testGetObjectAccessDenied";
		var client = getClient();
		var bucketName = putDigits(client, 39, key);
		for (var otherClient : List.of(getAltClient(), getPublicClient())) {
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
					() -> otherClient.getObject(g -> g.bucket(bucketName).key(key)));
			// 목록 권한이 없으면 없는 키도 404 가 아니라 403 이다
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
					() -> otherClient.getObject(g -> g.bucket(bucketName).key("not_exist")));
			assertS3Error(HttpStatus.SC_FORBIDDEN, null,
					() -> otherClient.headObject(h -> h.bucket(bucketName).key(key)));
		}
	}

	@Test
	@Tag("Range")
	public void testRangedRequestIgnored() {
		var key = "testRangedRequestIgnored";
		var client = getClient();
		var bucketName = putDigits(client, 40, key);
		// 여러 구간, 잘못된 형식, 다른 단위, 뒤집힌 구간은 무시하고 전체를 200 으로 돌려준다
		for (var value : List.of("bytes=0-1,3-4", "bytes=abc", "items=0-1", "bytes=5-2")) {
			var response = client.getObject(g -> g.bucket(bucketName).key(key).range(value));
			assertEquals(HttpStatus.SC_OK, response.response().sdkHttpResponse().statusCode());
			assertNull(response.response().contentRange());
			assertEquals(DIGITS, getBody(response));
		}
	}

	@Test
	@Tag("Range")
	public void testRangedRequestBeyondEnd() {
		var key = "testRangedRequestBeyondEnd";
		var client = getClient();
		var bucketName = putDigits(client, 41, key);
		// 끝이 크기를 넘으면 마지막 바이트까지로 잘린다
		var response = client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=5-100"));
		assertEquals(HttpStatus.SC_PARTIAL_CONTENT, response.response().sdkHttpResponse().statusCode());
		assertEquals("bytes 5-9/10", response.response().contentRange());
		assertEquals("56789", getBody(response));

		// 뒤에서부터의 길이가 크기를 넘으면 전체를 206 으로 돌려준다
		response = client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=-100"));
		assertEquals(HttpStatus.SC_PARTIAL_CONTENT, response.response().sdkHttpResponse().statusCode());
		assertEquals("bytes 0-9/10", response.response().contentRange());
		assertEquals(DIGITS, getBody(response));

		// 시작이 크기와 같거나, 뒤에서 0바이트를 요청하면 416
		for (var value : List.of("bytes=10-20", "bytes=-0")) {
			assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, MainData.INVALID_RANGE,
					() -> client.getObject(g -> g.bucket(bucketName).key(key).range(value)));
		}
	}

	@Test
	@Tag("Range")
	public void testHeadObjectRange() {
		var key = "testHeadObjectRange";
		var client = getClient();
		var bucketName = putDigits(client, 42, key);
		var response = client.headObject(h -> h.bucket(bucketName).key(key).range("bytes=0-4"));
		assertEquals(HttpStatus.SC_PARTIAL_CONTENT, response.sdkHttpResponse().statusCode());
		assertEquals(5, response.contentLength());
		assertEquals("bytes 0-4/10", response.contentRange());
	}

	@Test
	@Tag("PartNumber")
	public void testGetObjectPartNumber() {
		var key = "testGetObjectPartNumber";
		var client = getClient();
		var bucketName = putDigits(client, 43, key);
		// 멀티파트가 아닌 오브젝트는 1번 파트가 전체다
		var response = client.getObject(g -> g.bucket(bucketName).key(key).partNumber(1));
		assertEquals(HttpStatus.SC_PARTIAL_CONTENT, response.response().sdkHttpResponse().statusCode());
		assertEquals("bytes 0-9/10", response.response().contentRange());
		assertNull(response.response().partsCount());
		assertEquals(DIGITS, getBody(response));

		var headResponse = client.headObject(h -> h.bucket(bucketName).key(key).partNumber(1));
		assertEquals(HttpStatus.SC_PARTIAL_CONTENT, headResponse.sdkHttpResponse().statusCode());
		assertEquals(10, headResponse.contentLength());

		assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, MainData.INVALID_PART_NUMBER,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).partNumber(2)));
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
					() -> client.getObject(g -> g.bucket(bucketName).key(key).partNumber(partNumber)));
		}
		// Range 와 partNumber 는 함께 쓸 수 없다
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_REQUEST,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).partNumber(1).range("bytes=0-1")));
	}

	@Test
	@Tag("Version")
	public void testGetObjectVersionIdUnversioned() {
		var key = "testGetObjectVersionIdUnversioned";
		var client = getClient();
		var bucketName = putDigits(client, 45, key);
		// 버저닝을 쓰지 않는 버킷의 오브젝트는 null 버전이다
		assertEquals(DIGITS, getBody(client.getObject(g -> g.bucket(bucketName).key(key).versionId("null"))));
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).versionId("invalid")));
		assertS3Error(HttpStatus.SC_BAD_REQUEST, null,
				() -> client.headObject(h -> h.bucket(bucketName).key(key).versionId("invalid")));
	}

	@Test
	@Tag("Version")
	public void testGetObjectNullVersionNotExist() {
		var key = "testGetObjectNullVersionNotExist";
		var client = getClient();
		var bucketName = createBucket(client, 46);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		// 버저닝을 켠 뒤에 만든 오브젝트에는 null 버전이 없다
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_VERSION,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).versionId("null")));
		assertS3Error(HttpStatus.SC_NOT_FOUND, null,
				() -> client.headObject(h -> h.bucket(bucketName).key(key).versionId("null")));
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
				() -> publicClient.getObject(g -> g.bucket(bucketName).key(key).responseContentType("text/html")));
	}

	@Test
	@Tag("Header")
	public void testHeadObjectResponseHeaders() {
		var key = "testHeadObjectResponseHeaders";
		var client = getClient();
		var bucketName = putDigits(client, 48, key);
		var response = client.headObject(h -> h.bucket(bucketName).key(key)
				.responseContentType("text/html")
				.responseContentDisposition("inline")
				.responseCacheControl("max-age=1")
				.responseContentEncoding("identity")
				.responseContentLanguage("en"));
		assertEquals("text/html", response.contentType());
		assertEquals("inline", response.contentDisposition());
		assertEquals("max-age=1", response.cacheControl());
		assertEquals("identity", response.contentEncoding());
		assertEquals("en", response.contentLanguage());
	}

	@Test
	@Tag("Header")
	public void testGetObjectDefaultHeaders() {
		var key = "testGetObjectDefaultHeaders";
		var client = getClient();
		var bucketName = putDigits(client, 49, key);
		var eTag = "\"781e5e245d69b566979b86e28d23f2c7\"";
		// (SDK 가 Content-Type 을 항상 붙여 올리므로 기본값 binary/octet-stream 은 확인하지 않는다)
		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals("bytes", getResponse.response().acceptRanges());
		assertEquals(10, getResponse.response().contentLength());
		assertEquals(eTag, getResponse.response().eTag());
		assertTrue(getResponse.response().lastModified() != null);
		getBody(getResponse);

		var headResponse = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals("bytes", headResponse.acceptRanges());
		assertEquals(10, headResponse.contentLength());
		assertEquals(eTag, headResponse.eTag());
		assertTrue(headResponse.lastModified() != null);
	}

	@Test
	@Tag("IfMatch")
	public void testGetObjectIfMatchWildcard() {
		var key = "testGetObjectIfMatchWildcard";
		var client = getClient();
		var bucketName = putDigits(client, 50, key);
		// If-Match: * 는 오브젝트가 있으면 통과, If-None-Match: * 는 304
		assertEquals(DIGITS, getBody(client.getObject(g -> g.bucket(bucketName).key(key).ifMatch("*"))));
		assertS3Error(HttpStatus.SC_NOT_MODIFIED, null,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).ifNoneMatch("*")));
	}

	/** partNumber 테스트용 멀티파트 파트 크기: 5MB, 5MB, 1MB 로 고르지 않게 나눈다 */
	private static final List<Integer> PART_SIZES = List.of(5 * MainData.MB, 5 * MainData.MB, MainData.MB);
	private static final int PART_TOTAL = 11 * MainData.MB;

	/** partNumber 번 파트의 시작 위치 */
	private static int partStart(int partNumber) {
		var start = 0;
		for (var i = 0; i < partNumber - 1; i++)
			start += PART_SIZES.get(i);
		return start;
	}

	/** partNumber 번 파트의 "bytes 시작-끝/전체" */
	private static String partContentRange(int partNumber) {
		var start = partStart(partNumber);
		return String.format("bytes %d-%d/%d", start, start + PART_SIZES.get(partNumber - 1) - 1, PART_TOTAL);
	}

	/** partNumber 번 파트의 본문 */
	private static String partBody(String body, int partNumber) {
		var start = partStart(partNumber);
		return body.substring(start, start + PART_SIZES.get(partNumber - 1));
	}

	@Test
	@Tag("PartNumber")
	public void testGetObjectPartNumberMultipart() {
		var key = "testGetObjectPartNumberMultipart";
		var client = getClient();
		var bucketName = createBucket(client, 51);
		var uploadData = multipartUpload(client, bucketName, key, PART_TOTAL, 5 * MainData.MB);
		var eTag = client.headObject(h -> h.bucket(bucketName).key(key)).eTag();

		// 파트마다 그 파트만 206 으로 오고, ETag 는 오브젝트 전체 ETag, 파트 수는 3 이다
		for (var partNumber = 1; partNumber <= PART_SIZES.size(); partNumber++) {
			var number = partNumber;
			var response = client.getObject(g -> g.bucket(bucketName).key(key).partNumber(number));
			assertEquals(HttpStatus.SC_PARTIAL_CONTENT, response.response().sdkHttpResponse().statusCode());
			assertEquals(partContentRange(number), response.response().contentRange(), "part " + number);
			assertEquals(PART_SIZES.get(number - 1).longValue(), response.response().contentLength());
			assertEquals(PART_SIZES.size(), response.response().partsCount());
			assertEquals(eTag, response.response().eTag());
			assertEquals(partBody(uploadData.getBody(), number), getBody(response), "part " + number);

			var head = client.headObject(h -> h.bucket(bucketName).key(key).partNumber(number));
			assertEquals(HttpStatus.SC_PARTIAL_CONTENT, head.sdkHttpResponse().statusCode());
			assertEquals(partContentRange(number), head.contentRange(), "head part " + number);
			assertEquals(PART_SIZES.get(number - 1).longValue(), head.contentLength());
			assertEquals(PART_SIZES.size(), head.partsCount());
			assertEquals(eTag, head.eTag());
		}

		// 파트 수를 넘는 번호는 416 InvalidPartNumber
		assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, MainData.INVALID_PART_NUMBER,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).partNumber(4)));
		assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, null,
				() -> client.headObject(h -> h.bucket(bucketName).key(key).partNumber(4)));
	}

	@Test
	@Tag("PartNumber")
	public void testGetObjectPartNumberVersionId() {
		var key = "testGetObjectPartNumberVersionId";
		var client = getClient();
		var bucketName = createBucket(client, 52);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 이전 버전은 멀티파트, 최신 버전은 단일 PUT
		var uploadData = multipartUpload(client, bucketName, key, PART_TOTAL, 5 * MainData.MB);
		var oldVersionId = client.headObject(h -> h.bucket(bucketName).key(key)).versionId();
		var newVersionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(DIGITS))
				.versionId();

		// versionId 를 주면 그 버전의 파트를 받는다
		var response = client.getObject(g -> g.bucket(bucketName).key(key).versionId(oldVersionId).partNumber(2));
		assertEquals(HttpStatus.SC_PARTIAL_CONTENT, response.response().sdkHttpResponse().statusCode());
		assertEquals(oldVersionId, response.response().versionId());
		assertEquals(partContentRange(2), response.response().contentRange());
		assertEquals(PART_SIZES.size(), response.response().partsCount());
		assertEquals(partBody(uploadData.getBody(), 2), getBody(response));

		var head = client.headObject(h -> h.bucket(bucketName).key(key).versionId(oldVersionId).partNumber(3));
		assertEquals(oldVersionId, head.versionId());
		assertEquals(PART_SIZES.get(2).longValue(), head.contentLength());
		assertEquals(PART_SIZES.size(), head.partsCount());

		// versionId 가 없으면 최신 버전(단일 PUT)이라 1번 파트가 전체이고 2번은 없다
		var latest = client.getObject(g -> g.bucket(bucketName).key(key).partNumber(1));
		assertEquals(newVersionId, latest.response().versionId());
		assertEquals("bytes 0-9/10", latest.response().contentRange());
		assertNull(latest.response().partsCount());
		assertEquals(DIGITS, getBody(latest));
		assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, MainData.INVALID_PART_NUMBER,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).partNumber(2)));
		assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, MainData.INVALID_PART_NUMBER,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).versionId(newVersionId).partNumber(2)));
	}

	@Test
	@Tag("PartNumber")
	public void testGetObjectPartNumberSseC() {
		var key = "testGetObjectPartNumberSseC";
		var client = getClientHttps(false);
		var bucketName = createBucket(client, 53);
		unblockSseC(bucketName);
		var uploadData = setupSseCMultipartUpload(client, bucketName, key, PART_TOTAL, null);
		client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
				.multipartUpload(p -> p.parts(uploadData.parts)));

		// 키를 주면 그 파트를 복호화해 받는다
		var response = client.getObject(g -> g.bucket(bucketName).key(key).partNumber(2)
				.sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM).sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5));
		assertEquals(HttpStatus.SC_PARTIAL_CONTENT, response.response().sdkHttpResponse().statusCode());
		assertEquals(partContentRange(2), response.response().contentRange());
		assertEquals(PART_SIZES.size(), response.response().partsCount());
		assertEquals(SSE_KEY_MD5, response.response().sseCustomerKeyMD5());
		assertEquals(partBody(uploadData.getBody(), 2), getBody(response));

		var head = client.headObject(h -> h.bucket(bucketName).key(key).partNumber(3)
				.sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM).sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5));
		assertEquals(PART_SIZES.get(2).longValue(), head.contentLength());
		assertEquals(PART_SIZES.size(), head.partsCount());

		// 키가 없으면 partNumber 로도 받을 수 없다
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_REQUEST,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).partNumber(2)));
		assertS3Error(HttpStatus.SC_BAD_REQUEST, null,
				() -> client.headObject(h -> h.bucket(bucketName).key(key).partNumber(2)));
	}

	@Test
	@Tag("PartNumber")
	public void testGetObjectPartNumberConditional() {
		var key = "testGetObjectPartNumberConditional";
		var client = getClient();
		var bucketName = createBucket(client, 54);
		var uploadData = multipartUpload(client, bucketName, key, PART_TOTAL, 5 * MainData.MB);
		var eTag = client.headObject(h -> h.bucket(bucketName).key(key)).eTag();
		var partETag = uploadData.parts.get(1).eTag();
		var part2 = partBody(uploadData.getBody(), 2);

		// 조건은 파트 ETag 가 아니라 오브젝트 전체 ETag 와 비교한다
		var response = client.getObject(g -> g.bucket(bucketName).key(key).partNumber(2).ifMatch(eTag));
		assertEquals(HttpStatus.SC_PARTIAL_CONTENT, response.response().sdkHttpResponse().statusCode());
		assertEquals(part2, getBody(response));
		assertS3Error(HttpStatus.SC_PRECONDITION_FAILED, MainData.PRECONDITION_FAILED,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).partNumber(2).ifMatch(partETag)));

		assertS3Error(HttpStatus.SC_NOT_MODIFIED, null,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).partNumber(2).ifNoneMatch(eTag)));
		assertEquals(part2,
				getBody(client.getObject(g -> g.bucket(bucketName).key(key).partNumber(2).ifNoneMatch(partETag))));
	}

	@Test
	@Tag("checksum")
	public void testGetObjectChecksumMode() {
		var client = getClient();
		var bucketName = createBucket(client, 55);
		var data = Utils.randomTextToLong(MainData.KB);

		for (var checksum : CheckSum.ALL_ALGORITHMS) {
			var key = "testGetObjectChecksumMode/" + checksum.name();
			client.putObject(p -> CheckSum.applyChecksum(p.bucket(bucketName).key(key), checksum, data),
					RequestBody.fromString(data));

			// 체크섬 모드를 켜면 저장한 체크섬과 FULL_OBJECT 타입이 온다
			var response = client.getObject(g -> g.bucket(bucketName).key(key).checksumMode(ChecksumMode.ENABLED));
			assertEquals(CheckSum.calculateChecksum(checksum, data), CheckSum.getChecksum(response.response(), checksum),
					checksum.name());
			assertEquals(ChecksumType.FULL_OBJECT, response.response().checksumType(), checksum.name());
			assertEquals(data, getBody(response));

			// 체크섬 모드가 없으면 체크섬 헤더가 오지 않는다
			var plain = client.getObject(g -> g.bucket(bucketName).key(key));
			assertNull(CheckSum.getChecksum(plain.response(), checksum), checksum.name());
			assertNull(plain.response().checksumType(), checksum.name());
			assertEquals(data, getBody(plain));
		}
	}

	@Test
	@Tag("checksum")
	public void testGetObjectChecksumModeRange() {
		var client = getClient();
		var bucketName = createBucket(client, 56);
		var data = Utils.randomTextToLong(MainData.KB);

		for (var checksum : List.of(ChecksumAlgorithm.CRC32, ChecksumAlgorithm.CRC64_NVME, ChecksumAlgorithm.SHA256)) {
			var key = "testGetObjectChecksumModeRange/" + checksum.name();
			client.putObject(p -> CheckSum.applyChecksum(p.bucket(bucketName).key(key), checksum, data),
					RequestBody.fromString(data));

			// Range 로 일부만 받으면 체크섬 모드를 켜도 오브젝트 체크섬을 주지 않는다
			var response = client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=0-99")
					.checksumMode(ChecksumMode.ENABLED));
			assertEquals(HttpStatus.SC_PARTIAL_CONTENT, response.response().sdkHttpResponse().statusCode());
			assertNull(CheckSum.getChecksum(response.response(), checksum), checksum.name());
			assertNull(response.response().checksumType(), checksum.name());
			assertEquals(data.substring(0, 100), getBody(response));
		}
	}

	/** 체크섬을 지정한 PART_SIZES 3파트 멀티파트 업로드 결과 */
	private record ChecksumUpload(String body, String checksum, List<String> partChecksums) {
	}

	/** PART_SIZES 3파트를 CRC32 COMPOSITE 또는 CRC64NVME FULL_OBJECT 로 올리고 완료한다. */
	private static ChecksumUpload uploadChecksumParts(S3Client client, String bucketName, String key,
			ChecksumType checksumType) {
		var composite = checksumType == ChecksumType.COMPOSITE;
		var algorithm = composite ? ChecksumAlgorithm.CRC32 : ChecksumAlgorithm.CRC64_NVME;
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)
				.checksumAlgorithm(algorithm).checksumType(checksumType)).uploadId();
		var body = new StringBuilder();
		var parts = new ArrayList<CompletedPart>();
		var partChecksums = new ArrayList<String>();
		for (var index = 0; index < PART_SIZES.size(); index++) {
			var partNumber = index + 1;
			var data = Utils.randomTextToLong(PART_SIZES.get(index));
			body.append(data);
			var response = client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId)
					.partNumber(partNumber).checksumAlgorithm(algorithm), RequestBody.fromString(data));
			var partChecksum = composite ? response.checksumCRC32() : response.checksumCRC64NVME();
			partChecksums.add(partChecksum);
			var part = CompletedPart.builder().partNumber(partNumber).eTag(response.eTag());
			parts.add(composite ? part.checksumCRC32(partChecksum).build() : part.build());
		}
		var complete = client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadId)
				.checksumType(checksumType).multipartUpload(m -> m.parts(parts)));
		return new ChecksumUpload(body.toString(),
				composite ? complete.checksumCRC32() : complete.checksumCRC64NVME(), partChecksums);
	}

	@Test
	@Tag("checksum")
	public void testGetObjectChecksumModeMultipart() {
		var client = getClient();
		var bucketName = createBucket(client, 57);

		// COMPOSITE 는 전체 GET 에 "체크섬-파트수", partNumber GET 에 그 파트의 체크섬이 온다
		var composite = uploadChecksumParts(client, bucketName, "composite", ChecksumType.COMPOSITE);
		var response = client.getObject(g -> g.bucket(bucketName).key("composite").checksumMode(ChecksumMode.ENABLED));
		assertEquals(composite.checksum(), response.response().checksumCRC32());
		assertTrue(response.response().checksumCRC32().endsWith("-" + PART_SIZES.size()),
				response.response().checksumCRC32());
		assertEquals(ChecksumType.COMPOSITE, response.response().checksumType());
		assertEquals(composite.body(), getBody(response));
		for (var partNumber = 1; partNumber <= PART_SIZES.size(); partNumber++) {
			var number = partNumber;
			var part = client.getObject(g -> g.bucket(bucketName).key("composite").partNumber(number)
					.checksumMode(ChecksumMode.ENABLED));
			assertEquals(composite.partChecksums().get(number - 1), part.response().checksumCRC32(), "part " + number);
			assertEquals(ChecksumType.COMPOSITE, part.response().checksumType(), "part " + number);
			assertEquals(partBody(composite.body(), number), getBody(part), "part " + number);
		}

		// FULL_OBJECT 는 전체 GET 에 결합한 체크섬이 오고, partNumber GET 에는 체크섬이 없다
		var fullObject = uploadChecksumParts(client, bucketName, "full-object", ChecksumType.FULL_OBJECT);
		response = client.getObject(g -> g.bucket(bucketName).key("full-object").checksumMode(ChecksumMode.ENABLED));
		assertEquals(fullObject.checksum(), response.response().checksumCRC64NVME());
		assertEquals(ChecksumType.FULL_OBJECT, response.response().checksumType());
		assertEquals(fullObject.body(), getBody(response));
		var part = client.getObject(g -> g.bucket(bucketName).key("full-object").partNumber(2)
				.checksumMode(ChecksumMode.ENABLED));
		assertNull(part.response().checksumCRC64NVME());
		assertEquals(partBody(fullObject.body(), 2), getBody(part));
	}

	@Test
	@Tag("Range")
	public void testGetObjectRangeConditional() {
		var key = "testGetObjectRangeConditional";
		var client = getClient();
		var bucketName = putDigits(client, 58, key);
		var head = client.headObject(h -> h.bucket(bucketName).key(key));
		var eTag = head.eTag();
		var lastModified = head.lastModified();
		var before = lastModified.minus(1, ChronoUnit.DAYS);

		// 조건을 통과하면 Range 대로 206 이다
		var matched = List.of(
				client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=0-4").ifMatch(eTag)),
				client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=0-4").ifNoneMatch("\"wrong\"")),
				client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=0-4").ifModifiedSince(before)),
				client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=0-4").ifUnmodifiedSince(lastModified)));
		for (var response : matched) {
			assertEquals(HttpStatus.SC_PARTIAL_CONTENT, response.response().sdkHttpResponse().statusCode());
			assertEquals("bytes 0-4/10", response.response().contentRange());
			assertEquals("01234", getBody(response));
		}

		// 조건에 걸리면 Range 와 상관없이 412·304 다
		assertS3Error(HttpStatus.SC_PRECONDITION_FAILED, MainData.PRECONDITION_FAILED,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=0-4").ifMatch("\"wrong\"")));
		assertS3Error(HttpStatus.SC_PRECONDITION_FAILED, MainData.PRECONDITION_FAILED,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=0-4").ifUnmodifiedSince(before)));
		assertS3Error(HttpStatus.SC_NOT_MODIFIED, null,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=0-4").ifNoneMatch(eTag)));
		assertS3Error(HttpStatus.SC_NOT_MODIFIED, null,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=0-4").ifModifiedSince(lastModified)));
	}

	@Test
	@Tag("IfModifiedSince")
	public void testGetObjectIfModifiedSinceIgnored() {
		var key = "testGetObjectIfModifiedSinceIgnored";
		var client = getClient();
		var bucketName = putDigits(client, 59, key);
		var future = Instant.now().plus(1, ChronoUnit.DAYS);

		// 미래 날짜의 If-Modified-Since 는 무시하고 200 으로 준다
		var response = client.getObject(g -> g.bucket(bucketName).key(key).ifModifiedSince(future));
		assertEquals(HttpStatus.SC_OK, response.response().sdkHttpResponse().statusCode());
		assertEquals(DIGITS, getBody(response));
		var head = client.headObject(h -> h.bucket(bucketName).key(key).ifModifiedSince(future));
		assertEquals(HttpStatus.SC_OK, head.sdkHttpResponse().statusCode());

		// 날짜 형식이 아닌 If-Modified-Since·If-Unmodified-Since 도 무시한다
		for (var header : List.of("If-Modified-Since", "If-Unmodified-Since")) {
			response = client.getObject(g -> g.bucket(bucketName).key(key)
					.overrideConfiguration(o -> o.putHeader(header, "invalid-date")));
			assertEquals(HttpStatus.SC_OK, response.response().sdkHttpResponse().statusCode(), header);
			assertEquals(DIGITS, getBody(response), header);
		}
	}

	@Test
	@Tag("Lock")
	public void testGetObjectObjectLockHeaders() {
		var key = "testGetObjectObjectLockHeaders";
		var client = getClient();
		var bucketName = getNewBucketName(60);
		client.createBucket(c -> c.bucket(bucketName).objectLockEnabledForBucket(true));
		var versionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(DIGITS))
				.versionId();

		// 잠금을 걸지 않은 오브젝트는 잠금 헤더가 없다
		var plain = client.getObject(g -> g.bucket(bucketName).key(key));
		assertNull(plain.response().objectLockMode());
		assertNull(plain.response().objectLockRetainUntilDate());
		assertNull(plain.response().objectLockLegalHoldStatus());
		assertEquals(DIGITS, getBody(plain));

		var retainUntil = LocalDate.of(2030, 2, 1).atStartOfDay(ZoneOffset.UTC).toInstant();
		try {
			client.putObjectRetention(p -> p.bucket(bucketName).key(key)
					.retention(r -> r.mode(ObjectLockRetentionMode.GOVERNANCE).retainUntilDate(retainUntil)));
			client.putObjectLegalHold(p -> p.bucket(bucketName).key(key)
					.legalHold(l -> l.status(ObjectLockLegalHoldStatus.ON)));

			// GET 응답에 보존 모드·보존 기한·법적 보존 상태가 온다
			var response = client.getObject(g -> g.bucket(bucketName).key(key));
			assertEquals(ObjectLockMode.GOVERNANCE, response.response().objectLockMode());
			assertEquals(retainUntil, response.response().objectLockRetainUntilDate());
			assertEquals(ObjectLockLegalHoldStatus.ON, response.response().objectLockLegalHoldStatus());
			assertEquals(DIGITS, getBody(response));
		} finally {
			client.putObjectLegalHold(p -> p.bucket(bucketName).key(key)
					.legalHold(l -> l.status(ObjectLockLegalHoldStatus.OFF)));
			client.deleteObject(d -> d.bucket(bucketName).key(key).versionId(versionId)
					.bypassGovernanceRetention(true));
		}
	}

	/** 삭제 마커 응답에 x-amz-delete-marker: true 와 마커의 버전 ID 가 붙었는지 확인한다. */
	private static void assertDeleteMarkerHeaders(AwsServiceException e, String markerId) {
		var headers = e.awsErrorDetails().sdkHttpResponse();
		assertEquals("true", headers.firstMatchingHeader("x-amz-delete-marker").orElse(null));
		assertEquals(markerId, headers.firstMatchingHeader("x-amz-version-id").orElse(null));
	}

	@Test
	@Tag("Versioning")
	public void testGetObjectDeleteMarkerHeaders() {
		var key = "testGetObjectDeleteMarkerHeaders";
		var client = getClient();
		var bucketName = createBucket(client, 61);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var versionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(DIGITS))
				.versionId();
		var markerId = client.deleteObject(d -> d.bucket(bucketName).key(key)).versionId();

		// 최신 버전이 삭제 마커면 404 에 x-amz-delete-marker: true 와 마커의 버전 ID 가 붙는다
		assertDeleteMarkerHeaders(assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> client.getObject(g -> g.bucket(bucketName).key(key))), markerId);
		assertDeleteMarkerHeaders(assertS3Error(HttpStatus.SC_NOT_FOUND, null,
				() -> client.headObject(h -> h.bucket(bucketName).key(key))), markerId);

		// 삭제 마커의 버전 ID 를 지정하면 405 에 같은 헤더가 붙는다
		assertDeleteMarkerHeaders(assertS3Error(HttpStatus.SC_METHOD_NOT_ALLOWED, MainData.METHOD_NOT_ALLOWED,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).versionId(markerId))), markerId);
		assertDeleteMarkerHeaders(assertS3Error(HttpStatus.SC_METHOD_NOT_ALLOWED, null,
				() -> client.headObject(h -> h.bucket(bucketName).key(key).versionId(markerId))), markerId);

		// 이전 버전은 버전 ID 로 그대로 받고 삭제 마커 헤더가 없다
		var response = client.getObject(g -> g.bucket(bucketName).key(key).versionId(versionId));
		assertEquals(versionId, response.response().versionId());
		assertNull(response.response().deleteMarker());
		assertEquals(DIGITS, getBody(response));
	}

	@Test
	@Tag("Header")
	public void testGetObjectStoredHeaders() {
		var key = "testGetObjectStoredHeaders";
		var client = getClient();
		var bucketName = createBucket(client, 62);
		var expires = Instant.parse("2037-01-01T00:00:00Z");
		client.putObject(p -> p.bucket(bucketName).key(key).contentType("text/plain")
				.contentDisposition("attachment; filename=\"digits.txt\"").cacheControl("no-cache")
				.contentLanguage("ko").expires(expires).websiteRedirectLocation("/redirect"),
				RequestBody.fromString(DIGITS));

		// 올릴 때 지정한 헤더가 GET·HEAD 에 그대로 온다
		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals("text/plain", response.response().contentType());
		assertEquals("attachment; filename=\"digits.txt\"", response.response().contentDisposition());
		assertEquals("no-cache", response.response().cacheControl());
		assertEquals("ko", response.response().contentLanguage());
		assertEquals("Thu, 01 Jan 2037 00:00:00 GMT", response.response().expiresString());
		assertEquals("/redirect", response.response().websiteRedirectLocation());
		assertEquals(DIGITS, getBody(response));

		var head = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals("text/plain", head.contentType());
		assertEquals("attachment; filename=\"digits.txt\"", head.contentDisposition());
		assertEquals("no-cache", head.cacheControl());
		assertEquals("ko", head.contentLanguage());
		assertEquals("Thu, 01 Jan 2037 00:00:00 GMT", head.expiresString());
		assertEquals("/redirect", head.websiteRedirectLocation());

		// response-* 는 저장된 값을 덮어쓰고, 나머지 저장된 헤더는 그대로 온다
		var overridden = client.getObject(g -> g.bucket(bucketName).key(key).responseContentType("application/json")
				.responseContentDisposition("inline").responseCacheControl("max-age=60")
				.responseContentLanguage("en").responseExpires(Instant.parse("2038-01-01T00:00:00Z")));
		assertEquals("application/json", overridden.response().contentType());
		assertEquals("inline", overridden.response().contentDisposition());
		assertEquals("max-age=60", overridden.response().cacheControl());
		assertEquals("en", overridden.response().contentLanguage());
		assertEquals("Fri, 01 Jan 2038 00:00:00 GMT", overridden.response().expiresString());
		assertEquals("/redirect", overridden.response().websiteRedirectLocation());
		assertEquals(DIGITS, getBody(overridden));
	}

	@Test
	@Tag("Presigned")
	public void testGetObjectPresignedResponseHeaders() {
		var key = "testGetObjectPresignedResponseHeaders";
		var client = getClient();
		var bucketName = createBucket(client, 63);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var oldVersionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("old"))
				.versionId();
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(DIGITS));
		var presigner = getS3Presigner();

		// 서명한 URL 에는 response-* 를 쓸 수 있다(익명 요청은 400)
		var url = presigner.presignGetObject(s -> s.signatureDuration(Duration.ofMinutes(10))
				.getObjectRequest(g -> g.bucket(bucketName).key(key).responseContentType("text/html")
						.responseContentDisposition("inline")))
				.url().toString();
		var result = SimpleHttp.get(url);
		assertEquals(HttpStatus.SC_OK, result.status(), result.body());
		assertEquals("text/html", result.header("Content-Type"));
		assertEquals("inline", result.header("Content-Disposition"));
		assertEquals(DIGITS, result.body());

		// versionId 를 넣어 서명하면 그 버전을 받는다
		var versionUrl = presigner.presignGetObject(s -> s.signatureDuration(Duration.ofMinutes(10))
				.getObjectRequest(g -> g.bucket(bucketName).key(key).versionId(oldVersionId)
						.responseContentType("text/html")))
				.url().toString();
		result = SimpleHttp.get(versionUrl);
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
		client.putObject(p -> p.bucket(bucketName).key("other"), RequestBody.fromString(DIGITS));
		var presigner = getS3Presigner();
		var url = presigner.presignGetObject(s -> s.signatureDuration(Duration.ofMinutes(10))
				.getObjectRequest(g -> g.bucket(bucketName).key(key))).url().toString();
		assertEquals(DIGITS, SimpleHttp.get(url).body());

		// 서명을 바꾸면 403 SignatureDoesNotMatch
		var signature = url.substring(url.indexOf("X-Amz-Signature=") + "X-Amz-Signature=".length());
		var tampered = signature.substring(0, signature.length() - 1) + (signature.endsWith("0") ? "1" : "0");
		var result = SimpleHttp.get(url.replace(signature, tampered));
		assertEquals(HttpStatus.SC_FORBIDDEN, result.status(), result.body());
		assertEquals(MainData.SIGNATURE_DOES_NOT_MATCH, result.errorCode());

		// 같은 서명으로 다른 키를 받으면 403 SignatureDoesNotMatch
		result = SimpleHttp.get(url.replace("/" + key + "?", "/other?"));
		assertEquals(HttpStatus.SC_FORBIDDEN, result.status(), result.body());
		assertEquals(MainData.SIGNATURE_DOES_NOT_MATCH, result.errorCode());

		// 만료된 URL 은 403 AccessDenied
		var expired = presigner.presignGetObject(s -> s.signatureDuration(Duration.ofSeconds(1))
				.getObjectRequest(g -> g.bucket(bucketName).key(key))).url().toString();
		delay(3000);
		result = SimpleHttp.get(expired);
		assertEquals(HttpStatus.SC_FORBIDDEN, result.status(), result.body());
		assertEquals(MainData.ACCESS_DENIED, result.errorCode());
	}

	@Test
	@Tag("Versioning")
	public void testGetObjectConditionalVersionId() {
		var key = "testGetObjectConditionalVersionId";
		var client = getClient();
		var bucketName = createBucket(client, 65);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var old = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("old"));
		var latestETag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(DIGITS)).eTag();

		// versionId 를 주면 그 버전의 ETag 와 비교한다
		assertEquals("old", getBody(client.getObject(
				g -> g.bucket(bucketName).key(key).versionId(old.versionId()).ifMatch(old.eTag()))));
		assertS3Error(HttpStatus.SC_PRECONDITION_FAILED, MainData.PRECONDITION_FAILED, () -> client.getObject(
				g -> g.bucket(bucketName).key(key).versionId(old.versionId()).ifMatch(latestETag)));
		assertS3Error(HttpStatus.SC_NOT_MODIFIED, null, () -> client.getObject(
				g -> g.bucket(bucketName).key(key).versionId(old.versionId()).ifNoneMatch(old.eTag())));
		assertEquals("old", getBody(client.getObject(
				g -> g.bucket(bucketName).key(key).versionId(old.versionId()).ifNoneMatch(latestETag))));

		// versionId 가 없으면 최신 버전의 ETag 와 비교한다
		assertS3Error(HttpStatus.SC_PRECONDITION_FAILED, MainData.PRECONDITION_FAILED,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).ifMatch(old.eTag())));
		assertEquals(DIGITS, getBody(client.getObject(g -> g.bucket(bucketName).key(key).ifMatch(latestETag))));
	}

	@Test
	@Tag("Multipart")
	public void testGetObjectMultipartInProgress() {
		var key = "testGetObjectMultipartInProgress";
		var client = getClient();
		var bucketName = putDigits(client, 66, key);
		var eTag = client.headObject(h -> h.bucket(bucketName).key(key)).eTag();
		var part = Utils.randomTextToLong(5 * MainData.MB);

		// 같은 키의 멀티파트 업로드가 끝나지 않았으면 기존 오브젝트를 그대로 받는다
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)).uploadId();
		client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId).partNumber(1),
				RequestBody.fromString(part));
		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(eTag, response.response().eTag());
		assertEquals(DIGITS, getBody(response));

		// 업로드만 있고 오브젝트가 없는 키는 404 다
		var pending = "pending";
		var pendingId = client.createMultipartUpload(c -> c.bucket(bucketName).key(pending)).uploadId();
		var pendingPart = client.uploadPart(u -> u.bucket(bucketName).key(pending).uploadId(pendingId).partNumber(1),
				RequestBody.fromString(part));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> client.getObject(g -> g.bucket(bucketName).key(pending)));
		assertS3Error(HttpStatus.SC_NOT_FOUND, null, () -> client.headObject(h -> h.bucket(bucketName).key(pending)));

		// 중단하면 기존 오브젝트가 그대로이고, 완료하면 그때부터 새 내용을 받는다
		client.abortMultipartUpload(a -> a.bucket(bucketName).key(key).uploadId(uploadId));
		assertEquals(DIGITS, getBody(client.getObject(g -> g.bucket(bucketName).key(key))));
		client.completeMultipartUpload(c -> c.bucket(bucketName).key(pending).uploadId(pendingId)
				.multipartUpload(m -> m.parts(CompletedPart.builder().partNumber(1).eTag(pendingPart.eTag()).build())));
		assertEquals(part, getBody(client.getObject(g -> g.bucket(bucketName).key(pending))));
	}

	@Test
	@Tag("Header")
	public void testGetObjectStoredContentEncoding() {
		var key = "testGetObjectStoredContentEncoding";
		var client = getClient();
		var bucketName = createBucket(client, 67);
		var body = Utils.gzip(DIGITS);
		client.putObject(p -> p.bucket(bucketName).key(key).contentEncoding("gzip").contentType("text/plain"),
				RequestBody.fromBytes(body));

		// 저장한 Content-Encoding 이 GET·HEAD 에 그대로 오고, 본문은 압축된 바이트 그대로다
		var response = client.getObjectAsBytes(g -> g.bucket(bucketName).key(key));
		assertEquals("gzip", response.response().contentEncoding());
		assertEquals(body.length, response.response().contentLength());
		assertArrayEquals(body, response.asByteArray());
		assertEquals("gzip", client.headObject(h -> h.bucket(bucketName).key(key)).contentEncoding());

		// response-content-encoding 은 헤더만 덮어쓰고 본문은 바꾸지 않는다
		var overridden = client.getObjectAsBytes(
				g -> g.bucket(bucketName).key(key).responseContentEncoding("identity"));
		assertEquals("identity", overridden.response().contentEncoding());
		assertArrayEquals(body, overridden.asByteArray());
	}

	@Test
	@Tag("metadata")
	public void testGetObjectUserMetadata() {
		var key = "testGetObjectUserMetadata";
		var client = getClient();
		var bucketName = createBucket(client, 68);
		client.putObject(p -> p.bucket(bucketName).key(key).metadata(Map.of("meta1", "my", "Mixed-Case", "Value Two")),
				RequestBody.fromString(DIGITS));
		client.putObject(p -> p.bucket(bucketName).key("plain"), RequestBody.fromString(DIGITS));

		// 사용자 메타데이터가 GET·HEAD 에 오고, 키는 소문자로 바뀐다
		var expected = Map.of("meta1", "my", "mixed-case", "Value Two");
		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(expected, response.response().metadata());
		assertEquals(DIGITS, getBody(response));
		assertEquals(expected, client.headObject(h -> h.bucket(bucketName).key(key)).metadata());

		// 메타데이터 없이 올린 오브젝트는 비어 있다
		var plain = client.getObject(g -> g.bucket(bucketName).key("plain"));
		assertTrue(plain.response().metadata().isEmpty(), plain.response().metadata().toString());
		getBody(plain);
	}

	@Test
	@Tag("Tagging")
	public void testGetObjectTagCount() {
		var key = "testGetObjectTagCount";
		var client = getClient();
		var bucketName = createBucket(client, 69);
		client.putObject(p -> p.bucket(bucketName).key(key).tagging("a=1&b=2"), RequestBody.fromString(DIGITS));
		client.putObject(p -> p.bucket(bucketName).key("plain"), RequestBody.fromString(DIGITS));

		// 태그 수가 GET·HEAD 에 x-amz-tagging-count 로 온다
		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(2, response.response().tagCount());
		getBody(response);
		assertEquals(2, client.headObject(h -> h.bucket(bucketName).key(key)).tagCount());

		// 태그를 바꾸면 수가 따라 바뀌고, 지우면 헤더가 없다
		client.putObjectTagging(p -> p.bucket(bucketName).key(key).tagging(t -> t.tagSet(
				software.amazon.awssdk.services.s3.model.Tag.builder().key("a").value("1").build(),
				software.amazon.awssdk.services.s3.model.Tag.builder().key("b").value("2").build(),
				software.amazon.awssdk.services.s3.model.Tag.builder().key("c").value("3").build())));
		response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(3, response.response().tagCount());
		getBody(response);
		client.deleteObjectTagging(d -> d.bucket(bucketName).key(key));
		response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertNull(response.response().tagCount());
		getBody(response);

		// 태그 없이 올린 오브젝트도 헤더가 없다
		var plain = client.getObject(g -> g.bucket(bucketName).key("plain"));
		assertNull(plain.response().tagCount());
		getBody(plain);
	}

	@Test
	@Tag("Multipart")
	public void testGetObjectMultipartPartsCount() {
		var key = "testGetObjectMultipartPartsCount";
		var client = getClient();
		var bucketName = createBucket(client, 70);
		var uploadData = multipartUpload(client, bucketName, key, PART_TOTAL, 5 * MainData.MB);
		var eTag = Utils.multipartETag(uploadData.parts.stream().map(CompletedPart::eTag).toList());

		// partNumber 없이 받으면 전체가 200 으로 오고, ETag 는 "MD5-3" 이며 파트 수 헤더는 없다
		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(HttpStatus.SC_OK, response.response().sdkHttpResponse().statusCode());
		assertEquals(eTag, response.response().eTag());
		assertEquals((long) PART_TOTAL, response.response().contentLength());
		assertNull(response.response().partsCount());
		assertEquals(uploadData.getBody(), getBody(response));

		var head = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(eTag, head.eTag());
		assertEquals((long) PART_TOTAL, head.contentLength());
		assertNull(head.partsCount());
	}

	@Test
	@Tag("IfMatch")
	public void testGetObjectIfMatchETagList() {
		var key = "testGetObjectIfMatchETagList";
		var client = getClient();
		var bucketName = putDigits(client, 71, key);
		var eTag = client.headObject(h -> h.bucket(bucketName).key(key)).eTag();
		var hit = "\"wrong\", " + eTag;
		var miss = "\"wrong1\", \"wrong2\"";

		// If-Match 는 쉼표로 이은 ETag 중 하나라도 같으면(* 포함) 200, 모두 다르면 412 다
		assertEquals(DIGITS, getBody(client.getObject(g -> g.bucket(bucketName).key(key).ifMatch(hit))));
		assertEquals(DIGITS, getBody(client.getObject(g -> g.bucket(bucketName).key(key).ifMatch("\"wrong\", *"))));
		assertS3Error(HttpStatus.SC_PRECONDITION_FAILED, MainData.PRECONDITION_FAILED,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).ifMatch(miss)));

		// If-None-Match 는 하나라도 같으면 304, 모두 다르면 200 이다
		assertS3Error(HttpStatus.SC_NOT_MODIFIED, null,
				() -> client.getObject(g -> g.bucket(bucketName).key(key).ifNoneMatch(hit)));
		assertEquals(DIGITS, getBody(client.getObject(g -> g.bucket(bucketName).key(key).ifNoneMatch(miss))));
	}

	@Test
	@Tag("IfMatch")
	public void testGetObjectIfMatchETagFormat() {
		var key = "testGetObjectIfMatchETagFormat";
		var client = getClient();
		var bucketName = putDigits(client, 72, key);
		var eTag = client.headObject(h -> h.bucket(bucketName).key(key)).eTag();

		// 따옴표 없는 ETag 와 W/ 를 붙인 weak ETag 도 같은 ETag 로 본다
		for (var value : List.of(eTag.replace("\"", ""), "W/" + eTag)) {
			assertEquals(DIGITS, getBody(client.getObject(g -> g.bucket(bucketName).key(key).ifMatch(value))), value);
			assertS3Error(HttpStatus.SC_NOT_MODIFIED, null,
					() -> client.getObject(g -> g.bucket(bucketName).key(key).ifNoneMatch(value)));
		}
	}

	@Test
	@Tag("Range")
	public void testGetObjectIfRange() {
		var key = "testGetObjectIfRange";
		var client = getClient();
		var bucketName = putDigits(client, 73, key);
		var head = client.headObject(h -> h.bucket(bucketName).key(key));
		var lastModified = head.lastModified();

		// If-Range 가 ETag(W/ 포함)·Last-Modified 와 같으면 Range 대로 206 이다
		for (var value : List.of(head.eTag(), "W/" + head.eTag(), Utils.httpDate(lastModified))) {
			var response = client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=0-4")
					.overrideConfiguration(o -> o.putHeader("If-Range", value)));
			assertEquals(HttpStatus.SC_PARTIAL_CONTENT, response.response().sdkHttpResponse().statusCode(), value);
			assertEquals("bytes 0-4/10", response.response().contentRange(), value);
			assertEquals("01234", getBody(response), value);
		}

		// 다르면 Range 를 무시하고 전체를 200 으로 준다(Last-Modified 보다 늦은 날짜여도 같지 않으면 전체다)
		for (var value : List.of("\"wrong\"", Utils.httpDate(lastModified.minus(1, ChronoUnit.DAYS)),
				Utils.httpDate(lastModified.plus(1, ChronoUnit.DAYS)))) {
			var response = client.getObject(g -> g.bucket(bucketName).key(key).range("bytes=0-4")
					.overrideConfiguration(o -> o.putHeader("If-Range", value)));
			assertEquals(HttpStatus.SC_OK, response.response().sdkHttpResponse().statusCode(), value);
			assertNull(response.response().contentRange(), value);
			assertEquals(DIGITS, getBody(response), value);
		}

		// Range 가 없으면 If-Range 와 상관없이 전체다
		var full = client.getObject(g -> g.bucket(bucketName).key(key)
				.overrideConfiguration(o -> o.putHeader("If-Range", head.eTag())));
		assertEquals(HttpStatus.SC_OK, full.response().sdkHttpResponse().statusCode());
		assertEquals(DIGITS, getBody(full));
	}
}
