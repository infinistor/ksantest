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

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.regex.Pattern;

import org.apache.hc.core5.http.HttpStatus;
import org.example.Data.MainData;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.SdkHttpResponse;

/**
 * RFC 7231 (RFC 9110 5.6.7) HTTP-date 형식 테스트.
 * 조건부 요청 헤더(If-Modified-Since 등)는 SDK 의 날짜 타입 필드가 항상 IMF-fixdate 로만 보내므로
 * overrideConfiguration 의 putHeader 로 원시 문자열을 그대로 보낸다.
 */
public class HttpDate extends TestBase {
	private static final String LAST_MODIFIED_REGEX = "^(Mon|Tue|Wed|Thu|Fri|Sat|Sun), [0-9]{2} "
			+ "(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) [0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} GMT$";

	// 1994-11-06 08:49:37 GMT (일(day)이 한 자리라 asctime 의 공백 패딩이 드러난다)
	private static final Instant PAST = LocalDateTime.of(1994, 11, 6, 8, 49, 37).toInstant(ZoneOffset.UTC);

	private static final DateTimeFormatter IMF_FIXDATE = DateTimeFormatter
			.ofPattern("EEE, dd MMM yyyy HH:mm:ss 'GMT'", Locale.ENGLISH).withZone(ZoneOffset.UTC);
	private static final DateTimeFormatter RFC850 = DateTimeFormatter
			.ofPattern("EEEE, dd-MMM-yy HH:mm:ss 'GMT'", Locale.ENGLISH).withZone(ZoneOffset.UTC);
	private static final DateTimeFormatter ASCTIME = DateTimeFormatter
			.ofPattern("EEE MMM ppd HH:mm:ss yyyy", Locale.ENGLISH).withZone(ZoneOffset.UTC);

	private static final DateTimeFormatter[] FORMATS = { IMF_FIXDATE, RFC850, ASCTIME };
	private static final String[] FORMAT_NAMES = { "IMF-fixdate", "RFC850", "asctime" };

	private static String format(DateTimeFormatter formatter, Instant instant) {
		return formatter.format(instant);
	}

	private static String header(SdkHttpResponse response, String name) {
		return response.firstMatchingHeader(name).orElse(null);
	}

	@Test
	@Tag("RFC7231")
	// GetObject, HeadObject 응답의 Last-Modified, Date 헤더가 IMF-fixdate(일 2자리) 형식인지 확인
	public void testLastModifiedImfFixdate() throws IOException {
		var client = getClient();
		var bucketName = createBucket(client, 1);
		var key = "testLastModifiedImfFixdate";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		var pattern = Pattern.compile(LAST_MODIFIED_REGEX);

		try (var getResponse = client.getObject(g -> g.bucket(bucketName).key(key))) {
			var http = getResponse.response().sdkHttpResponse();
			var lastModified = header(http, "Last-Modified");
			var date = header(http, "Date");
			assertNotNull(lastModified);
			assertNotNull(date);
			assertTrue(pattern.matcher(lastModified).matches(), "GetObject Last-Modified: " + lastModified);
			assertTrue(pattern.matcher(date).matches(), "GetObject Date: " + date);
		}

		var headResponse = client.headObject(h -> h.bucket(bucketName).key(key));
		var http = headResponse.sdkHttpResponse();
		var lastModified = header(http, "Last-Modified");
		var date = header(http, "Date");
		assertNotNull(lastModified);
		assertNotNull(date);
		assertTrue(pattern.matcher(lastModified).matches(), "HeadObject Last-Modified: " + lastModified);
		assertTrue(pattern.matcher(date).matches(), "HeadObject Date: " + date);
	}

	@Test
	@Tag("RFC7231")
	// If-Modified-Since 를 3가지 날짜 형식으로 보내 GetObject 가 모두 해석하는지 확인
	// (과거 시각 -> 200, 오브젝트의 Last-Modified -> 304; 헤더를 무시하면 200 이 되므로 해석 여부가 드러난다)
	public void testGetObjectIfModifiedSinceFormats() {
		var client = getClient();
		var bucketName = createBucket(client, 2);
		var key = "testGetObjectIfModifiedSinceFormats";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));
		var lastModified = client.headObject(h -> h.bucket(bucketName).key(key)).lastModified();

		for (int i = 0; i < FORMATS.length; i++) {
			var name = FORMAT_NAMES[i];
			var past = format(FORMATS[i], PAST);
			var current = format(FORMATS[i], lastModified);

			var response = client.getObject(g -> g.bucket(bucketName).key(key)
					.overrideConfiguration(o -> o.putHeader("If-Modified-Since", past)));
			assertEquals("bar", getBody(response), name + " past: " + past);

			var e = assertThrows(AwsServiceException.class,
					() -> client.getObject(g -> g.bucket(bucketName).key(key)
							.overrideConfiguration(o -> o.putHeader("If-Modified-Since", current))),
					name + " current: " + current);
			assertEquals(HttpStatus.SC_NOT_MODIFIED, e.statusCode(), name + " current: " + current);
		}
	}

	@Test
	@Tag("RFC7231")
	// If-Unmodified-Since 를 3가지 날짜 형식으로 보내 GetObject 가 모두 해석하는지 확인
	// (과거 시각 -> 412, 오브젝트의 Last-Modified -> 200)
	public void testGetObjectIfUnmodifiedSinceFormats() {
		var client = getClient();
		var bucketName = createBucket(client, 3);
		var key = "testGetObjectIfUnmodifiedSinceFormats";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));
		var lastModified = client.headObject(h -> h.bucket(bucketName).key(key)).lastModified();

		for (int i = 0; i < FORMATS.length; i++) {
			var name = FORMAT_NAMES[i];
			var past = format(FORMATS[i], PAST);
			var current = format(FORMATS[i], lastModified);

			var e = assertThrows(AwsServiceException.class,
					() -> client.getObject(g -> g.bucket(bucketName).key(key)
							.overrideConfiguration(o -> o.putHeader("If-Unmodified-Since", past))),
					name + " past: " + past);
			assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e.statusCode(), name + " past: " + past);
			assertEquals(MainData.PRECONDITION_FAILED, e.awsErrorDetails().errorCode());

			var response = client.getObject(g -> g.bucket(bucketName).key(key)
					.overrideConfiguration(o -> o.putHeader("If-Unmodified-Since", current)));
			assertEquals("bar", getBody(response), name + " current: " + current);
		}
	}

	@Test
	@Tag("RFC7231")
	// HeadObject 의 If-Modified-Since(과거 -> 200, Last-Modified -> 304),
	// If-Unmodified-Since(과거 -> 412) 를 3가지 날짜 형식으로 확인
	public void testHeadObjectIfModifiedSinceFormats() {
		var client = getClient();
		var bucketName = createBucket(client, 4);
		var key = "testHeadObjectIfModifiedSinceFormats";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));
		var lastModified = client.headObject(h -> h.bucket(bucketName).key(key)).lastModified();

		for (int i = 0; i < FORMATS.length; i++) {
			var name = FORMAT_NAMES[i];
			var past = format(FORMATS[i], PAST);
			var current = format(FORMATS[i], lastModified);

			var response = client.headObject(h -> h.bucket(bucketName).key(key)
					.overrideConfiguration(o -> o.putHeader("If-Modified-Since", past)));
			assertEquals(HttpStatus.SC_OK, response.sdkHttpResponse().statusCode(), name + " past: " + past);

			var e = assertThrows(AwsServiceException.class,
					() -> client.headObject(h -> h.bucket(bucketName).key(key)
							.overrideConfiguration(o -> o.putHeader("If-Modified-Since", current))),
					name + " current: " + current);
			assertEquals(HttpStatus.SC_NOT_MODIFIED, e.statusCode(), name + " current: " + current);

			var e2 = assertThrows(AwsServiceException.class,
					() -> client.headObject(h -> h.bucket(bucketName).key(key)
							.overrideConfiguration(o -> o.putHeader("If-Unmodified-Since", past))),
					name + " unmodified past: " + past);
			assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e2.statusCode(), name + " unmodified past: " + past);
		}
	}

	@Test
	@Tag("RFC7231")
	// x-amz-copy-source-if-(un)modified-since 를 3가지 날짜 형식으로 보내 CopyObject 가 모두 해석하는지 확인
	// (if-unmodified-since 과거 -> 412, if-modified-since 소스의 Last-Modified -> 412, if-modified-since 과거 -> 200)
	public void testCopyObjectIfSourceDateFormats() {
		var client = getClient();
		var bucketName = createBucket(client, 5);
		var source = "testCopyObjectIfSourceDateFormatsSource";

		client.putObject(p -> p.bucket(bucketName).key(source), RequestBody.fromString(source));
		var lastModified = client.headObject(h -> h.bucket(bucketName).key(source)).lastModified();

		for (int i = 0; i < FORMATS.length; i++) {
			var name = FORMAT_NAMES[i];
			var past = format(FORMATS[i], PAST);
			var current = format(FORMATS[i], lastModified);
			var target = "testCopyObjectIfSourceDateFormatsTarget" + i;

			var e1 = assertThrows(AwsServiceException.class,
					() -> client.copyObject(c -> c.sourceBucket(bucketName).sourceKey(source)
							.destinationBucket(bucketName).destinationKey(target)
							.overrideConfiguration(o -> o.putHeader("x-amz-copy-source-if-unmodified-since", past))),
					name + " unmodified past: " + past);
			assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e1.statusCode(), name + " unmodified past: " + past);
			assertEquals(MainData.PRECONDITION_FAILED, e1.awsErrorDetails().errorCode());

			var e2 = assertThrows(AwsServiceException.class,
					() -> client.copyObject(c -> c.sourceBucket(bucketName).sourceKey(source)
							.destinationBucket(bucketName).destinationKey(target)
							.overrideConfiguration(o -> o.putHeader("x-amz-copy-source-if-modified-since", current))),
					name + " modified current: " + current);
			assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e2.statusCode(), name + " modified current: " + current);
			assertEquals(MainData.PRECONDITION_FAILED, e2.awsErrorDetails().errorCode());

			client.copyObject(c -> c.sourceBucket(bucketName).sourceKey(source)
					.destinationBucket(bucketName).destinationKey(target)
					.overrideConfiguration(o -> o.putHeader("x-amz-copy-source-if-modified-since", past)));
			var response = client.getObject(g -> g.bucket(bucketName).key(target));
			assertEquals(source, getBody(response), name + " modified past: " + past);
		}
	}

	@Test
	@Tag("RFC7231")
	// 해석할 수 없는 날짜 값은 무시되어 조건 없는 요청처럼 200 이 오는지 확인 (RFC 9110 13.1.3, 13.1.4)
	public void testConditionalInvalidDateIgnored() {
		var client = getClient();
		var bucketName = createBucket(client, 6);
		var key = "testConditionalInvalidDateIgnored";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));

		var modified = client.getObject(g -> g.bucket(bucketName).key(key)
				.overrideConfiguration(o -> o.putHeader("If-Modified-Since", "not-a-date")));
		assertEquals("bar", getBody(modified));

		var unmodified = client.getObject(g -> g.bucket(bucketName).key(key)
				.overrideConfiguration(o -> o.putHeader("If-Unmodified-Since", "not-a-date")));
		assertEquals("bar", getBody(unmodified));
	}
}
