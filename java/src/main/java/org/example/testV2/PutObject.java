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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;

import org.apache.hc.core5.http.HttpStatus;
import org.example.Data.MainData;
import org.example.Utility.CheckSum;
import org.example.Utility.NetUtils;
import org.example.Utility.Utils;
import org.example.auth.AWS4SignerBase;
import org.example.auth.AWS4SignerForAuthorizationHeader;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.ObjectLockLegalHold;
import software.amazon.awssdk.services.s3.model.ObjectLockLegalHoldStatus;
import software.amazon.awssdk.services.s3.model.ObjectLockMode;
import java.util.Map;

public class PutObject extends TestBase {
	@Test
	@Tag("PUT")
	public void testBucketListDistinct() {
		var client = getClient();
		var bucketName1 = createBucket(client, 1);
		var bucketName2 = createBucket(client, 1);

		var key = "testBucketListDistinct";
		client.putObject(p -> p.bucket(bucketName1).key(key), RequestBody.fromString(key));

		var response = client.listObjects(l -> l.bucket(bucketName2));
		assertEquals(0, response.contents().size());
	}

	@Test
	@Tag("ERROR")
	public void testObjectWriteToNonExistBucket() {
		var key = "testObjectWriteToNonExistBucket";
		var client = getClient();
		var bucketName = getNewBucketNameOnly(2);

		var e = assertThrows(AwsServiceException.class, () -> client.putObject(p -> p.bucket(bucketName).key(key),
				RequestBody.fromString(key)));
		assertEquals(HttpStatus.SC_NOT_FOUND, e.statusCode());
		assertEquals(MainData.NO_SUCH_BUCKET, e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("metadata")
	public void testObjectHeadZeroBytes() {
		var client = getClient();
		var bucketName = createBucket(client, 3);

		var key = "testObjectHeadZeroBytes";
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.empty());

		var response = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(0, response.contentLength());
	}

	@Test
	@Tag("metadata")
	public void testObjectWriteCheckEtag() {
		var client = getClient();
		var bucketName = createBucket(client, 4);

		var key = "testObjectWriteCheckEtag";
		var response = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("bar"));
		assertEquals("37b51d194a7513e45b56f6524f2d51f2", response.eTag().replace("\"", ""));
	}

	@Test
	@Tag("cacheControl")
	public void testObjectWriteCacheControl() {
		var client = getClient();
		var bucketName = createBucket(client, 5);

		var key = "testObjectWriteCacheControl";
		var cacheControl = "public, max-age=14HttpStatus.SC_BAD_REQUEST";
		var contentType = "text/plain";

		client.putObject(p -> p.bucket(bucketName).key(key).cacheControl(cacheControl).contentType(contentType)
				.contentLength((long) key.length()), RequestBody.fromString(key));

		var headResponse = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(cacheControl, headResponse.cacheControl());

		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(key, getBody(getResponse));
	}

	@Test
	@Disabled("JAVA에서는 헤더만료일시 설정이 내부전용으로 되어있어 설정되지 않음")
	@Tag("Expires")
	public void testObjectWriteExpires() {
		var client = getClient();
		var bucketName = createBucket(client, 6);

		var key = "testObjectWriteExpires";
		var expires = getTimeToAddSeconds(6000);

		client.putObject(p -> p.bucket(bucketName).key(key).expires(expires).contentType("text/plain")
				.contentLength((long) key.length()), RequestBody.fromString(key));

		var response = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(expires, response.expiresString());
	}

	@Test
	@Tag("Update")
	public void testObjectWriteReadUpdateReadDelete() {
		var client = getClient();
		var bucketName = createBucket(client, 7);

		var key = "testObjectWriteReadUpdateReadDelete";
		var body = "bar";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(body));

		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		var responseBody = getBody(getResponse);
		assertEquals(body, responseBody);

		var body2 = "soup";
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(body2));

		getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		responseBody = getBody(getResponse);
		assertEquals(body2, responseBody);

		client.deleteObject(d -> d.bucket(bucketName).key(key));
	}

	@Test
	@Tag("metadata")
	public void testObjectSetGetMetadataNoneToGood() {
		var client = getClient();
		var bucketName = createBucket(client, 8);
		var key = "testObjectSetGetMetadataNoneToGood";
		var metadata = new HashMap<String, String>();
		metadata.put("meta1", "my");

		client.putObject(p -> p.bucket(bucketName).key(key).metadata(metadata), RequestBody.fromString(key));

		var response = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(metadata, response.metadata());
	}

	@Test
	@Tag("metadata")
	public void testObjectSetGetMetadataNoneToEmpty() {
		var client = getClient();
		var bucketName = createBucket(client, 9);
		var key = "testObjectSetGetMetadataNoneToEmpty";
		var metadata = new HashMap<String, String>();
		metadata.put("meta1", "");

		client.putObject(p -> p.bucket(bucketName).key(key).metadata(metadata), RequestBody.fromString(key));

		var response = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(metadata, response.metadata());
	}

	@Test
	@Tag("metadata")
	public void testObjectSetGetMetadataOverwriteToEmpty() {
		var client = getClient();
		var bucketName = createBucket(client, 10);
		var key = "testObjectSetGetMetadataOverwriteToEmpty";
		var metadata = new HashMap<String, String>();
		metadata.put("meta1", "my");

		client.putObject(p -> p.bucket(bucketName).key(key).metadata(metadata), RequestBody.fromString(key));

		var response = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(metadata, response.metadata());

		var metadata2 = new HashMap<String, String>();
		metadata2.put("meta1", "");

		client.putObject(p -> p.bucket(bucketName).key(key).metadata(metadata2), RequestBody.fromString(key));

		response = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(metadata2, response.metadata());
	}

	@Test
	@Disabled("JAVA에서는 메타데이터에 특수문자 사용시 예외처리되어 에러가 발생하지 않음")
	@Tag("metadata")
	public void testObjectSetGetNonUtf8Metadata() {
		var client = getClient();
		var bucketName = createBucket(client, 11);
		var key = "testObjectSetGetNonUtf8Metadata";
		var metadata = new HashMap<String, String>();
		metadata.put("meta1", "\nmy_meta");

		var e = assertThrows(AwsServiceException.class,
				() -> client.putObject(p -> p.bucket(bucketName).key(key).metadata(metadata),
						RequestBody.fromString("bar")));

		assertTrue(errorCheck(e.statusCode()));
	}

	@Test
	@Disabled("JAVA에서는 메타데이터에 특수문자 사용시 예외처리되어 에러가 발생하지 않음")
	@Tag("metadata")
	public void testObjectSetGetMetadataEmptyToUnreadablePrefix() {
		var client = getClient();
		var bucketName = createBucket(client, 12);
		var key = "testObjectSetGetMetadataEmptyToUnreadablePrefix";
		var metadataKey = "meta1";
		var metadata = new HashMap<String, String>();
		metadata.put(metadataKey, "\nasdf");

		var e = assertThrows(AwsServiceException.class,
				() -> client.putObject(p -> p.bucket(bucketName).key(key).metadata(metadata),
						RequestBody.fromString("bar")));

		assertTrue(errorCheck(e.statusCode()));
	}

	@Test
	@Disabled("JAVA에서는 메타데이터에 특수문자 사용시 예외처리되어 에러가 발생하지 않음")
	@Tag("metadata")
	public void testObjectSetGetMetadataEmptyToUnreadableSuffix() {
		var client = getClient();
		var bucketName = createBucket(client, 13);
		var key = "testObjectSetGetMetadataEmptyToUnreadableSuffix";
		var metadata = new HashMap<String, String>();
		metadata.put("meta1", "asdf\n");

		var e = assertThrows(AwsServiceException.class,
				() -> client.putObject(p -> p.bucket(bucketName).key(key).metadata(metadata),
						RequestBody.fromString("bar")));

		assertTrue(errorCheck(e.statusCode()));
	}

	@Test
	@Tag("metadata")
	public void testObjectMetadataReplacedOnPut() {
		var client = getClient();
		var bucketName = createBucket(client, 14);
		var key = "testObjectMetadataReplacedOnPut";

		var metadata = new HashMap<String, String>();
		metadata.put("meta1", "bar");

		client.putObject(p -> p.bucket(bucketName).key(key).contentType("text/plain").metadata(metadata),
				RequestBody.fromString(key));
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(0, response.response().metadata().size());
	}

	@Test
	@Tag("Encoding")
	public void testObjectWriteFile() {
		var client = getClient();
		var bucketName = createBucket(client, 15);
		var key = "foo";
		var dataStr = "bar";
		var data = new String(dataStr.getBytes(), StandardCharsets.US_ASCII);

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(data));

		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		var body = getBody(response);
		assertEquals(dataStr, body);
	}

	@Test
	@Tag("SpecialKeyName")
	public void testBucketCreateSpecialKeyNames() {
		var keys = List.of("!", "-", "_", ".", "'", "(" + ")", "&", "$", "@", "=", ";", "/", ":", "+", "  ", ",", "?",
				"{" + "}", "^", "%", "`", "[" + "]", "<" + ">", "~", "#", "|");
		var client = getClient();
		var bucketName = createObjects(client, 16, keys);

		var objects = getObjectList(client, bucketName, null);

		for (var key : keys) {
			assertTrue(objects.contains(key));
			var response = client.getObject(g -> g.bucket(bucketName).key(key));
			var body = getBody(response);

			if (key.endsWith("/"))
				assertEquals("", body);
			else
				assertEquals(key, body);
		}
	}

	@Test
	@Tag("SpecialKeyName")
	public void testBucketListSpecialPrefix() {
		var keys = List.of("Bla/1", "Bla/2", "Bla/3", "Bla/4", "abcd");
		var client = getClient();
		var bucketName = createObjects(client, 17, keys);

		var objects = getObjectList(client, bucketName, null);
		assertEquals(5, objects.size());

		objects = getObjectList(client, bucketName, "Bla/");
		assertEquals(4, objects.size());
	}

	@Test
	@Tag("Lock")
	public void testObjectLockUploadingObj() {
		var bucketName = getNewBucketName(18);
		var client = getClient();
		client.createBucket(c -> c.bucket(bucketName).objectLockEnabledForBucket(true));

		var key = "testObjectLockUploadingObj";
		var md5 = Utils.getMD5(key);
		var days = LocalDateTime.of(2030, 2, 1, 0, 0, 0).toInstant(ZoneOffset.UTC);

		var putResponse = client.putObject(p -> p
				.bucket(bucketName)
				.key(key)
				.contentMD5(md5)
				.contentType("text/plain")
				.contentLength((long) key.length())
				.objectLockMode(ObjectLockMode.GOVERNANCE)
				.objectLockRetainUntilDate(days)
				.objectLockLegalHoldStatus(ObjectLockLegalHoldStatus.ON),
				RequestBody.fromString(key));

		var response = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(ObjectLockMode.GOVERNANCE.toString(), response.objectLockMode().toString());
		assertEquals(days, response.objectLockRetainUntilDate());
		assertEquals(ObjectLockLegalHoldStatus.ON.toString(), response.objectLockLegalHoldStatus().toString());

		var legalHold = ObjectLockLegalHold.builder().status(ObjectLockLegalHoldStatus.OFF).build();
		client.putObjectLegalHold(p -> p.bucket(bucketName).key(key).legalHold(legalHold));
		client.deleteObject(
				d -> d.bucket(bucketName).key(key).versionId(putResponse.versionId()).bypassGovernanceRetention(true));
	}

	@Test
	@Tag("Space")
	public void testObjectInfixSpace() {
		var keys = List.of("a a/", "b b/f1", "c/f 2", "d d/f 3");
		var client = getClient();
		var bucketName = createObjects(client, 19, keys);

		var response = client.listObjects(l -> l.bucket(bucketName));
		var getKeys = getKeys(response.contents());

		assertEquals(keys, getKeys);
	}

	@Test
	@Tag("Space")
	public void testObjectSuffixSpace() {
		var keys = List.of("a /", "b /f1", "c/f2 ", "d /f3 ");
		var client = getClient();
		var bucketName = createObjects(client, 20, keys);

		var response = client.listObjects(l -> l.bucket(bucketName));
		var getKeys = getKeys(response.contents());

		assertEquals(keys, getKeys);
	}

	@Test
	@Tag("SpecialCharacters")
	public void testPutObjectSpecialCharacters() {
		var keys = List.of("!", "!/", "!/!", "$", "$/", "$/$", "'", "'/", "'/'", "(", "(/", "(/(",
				")", ")/", ")/)", "*", "*/", "*/*", ":", ":/", ":/:", "[", "[/", "[/[", "]", "]/", "]/]");
		var client = getClient(true);
		var bucketName = createObjects(client, 21, keys);

		var response = client.listObjects(l -> l.bucket(bucketName));
		var getKeys = getKeys(response.contents());

		assertEquals(keys, getKeys);
	}

	@Test
	@Tag("Encoding")
	public void testPutObjectSpecialCharactersUseChunkEncoding() {
		var keys = List.of("!", "!/", "!/!", "$", "$/", "$/$", "'", "'/", "'/'", "(", "(/", "(/(",
				")", ")/", ")/)", "*", "*/", "*/*", ":", ":/", ":/:", "[", "[/", "[/[", "]", "]/", "]/]");
		var client = getClient(true);
		var bucketName = createObjects(client, 22, keys);

		var response = client.listObjects(l -> l.bucket(bucketName));
		var getKeys = getKeys(response.contents());

		assertEquals(keys, getKeys);
	}

	@Test
	@Tag("Encoding")
	public void testPutObjectUseSpecialCharactersChunkEncodingAndDisablePayloadSigning() {
		var keys = List.of("!", "!/", "!/!", "$", "$/", "$/$", "'", "'/", "'/'", "(", "(/", "(/(",
				")", ")/", ")/)", "*", "*/", "*/*", ":", ":/", ":/:", "[", "[/", "[/[", "]", "]/", "]/]");
		var client = getClient(true);
		var bucketName = createObjects(client, 23, keys);

		var response = client.listObjects(l -> l.bucket(bucketName));
		var getKeys = getKeys(response.contents());

		assertEquals(keys, getKeys);
	}

	@Test
	@Tag("Encoding")
	public void testPutObjectSpecialCharactersNotChunkEncoding() {
		var keys = List.of("!", "!/", "!/!", "$", "$/", "$/$", "'", "'/", "'/'", "(", "(/", "(/(",
				")", ")/", ")/)", "*", "*/", "*/*", ":", ":/", ":/:", "[", "[/", "[/[", "]", "]/", "]/]");
		var client = getClient(false);
		var bucketName = createObjects(client, 24, keys);

		var response = client.listObjects(l -> l.bucket(bucketName));
		var getKeys = getKeys(response.contents());

		assertEquals(keys, getKeys);
	}

	@Test
	@Tag("Encoding")
	public void testPutObjectSpecialCharactersNotChunkEncodingAndDisablePayloadSigning() {
		var keys = List.of("!", "!/", "!/!", "$", "$/", "$/$", "'", "'/", "'/'", "(", "(/", "(/(",
				")", ")/", ")/)", "*", "*/", "*/*", ":", ":/", ":/:", "[", "[/", "[/[", "]", "]/", "]/]");
		var client = getClient(false);
		var bucketName = createObjects(client, 25, keys);

		var response = client.listObjects(l -> l.bucket(bucketName));
		var getKeys = getKeys(response.contents());

		assertEquals(keys, getKeys);
	}

	@Test
	@Tag("Directory")
	public void testPutObjectDirAndFile() {
		var key = "aaa";
		var directoryName = "aaa/";
		var client = getClient();
		var bucketName = createBucket(client, 26);

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
		client.putObject(p -> p.bucket(bucketName).key(directoryName), RequestBody.empty());

		var response = client.listObjects(l -> l.bucket(bucketName));
		var keys = getKeys(response.contents());
		assertEquals(2, keys.size());

		var bucketName2 = createBucket(client, 26);

		client.putObject(p -> p.bucket(bucketName2).key(directoryName), RequestBody.empty());
		client.putObject(p -> p.bucket(bucketName2).key(key), RequestBody.fromString(key));

		response = client.listObjects(l -> l.bucket(bucketName2));
		keys = getKeys(response.contents());
		assertEquals(2, keys.size());

		var bucketName3 = createBucket(client, 26);
		var newKey = "aaa/bbb/ccc";

		client.putObject(p -> p.bucket(bucketName3).key(key), RequestBody.fromString(key));
		client.putObject(p -> p.bucket(bucketName3).key(newKey), RequestBody.fromString(newKey));

		response = client.listObjects(l -> l.bucket(bucketName3));
		keys = getKeys(response.contents());
		assertEquals(2, keys.size());
	}

	@Test
	@Tag("Overwrite")
	public void testObjectOverwrite() {
		var client = getClient();
		var bucketName = createBucket(client, 27);
		var key = "temp";
		var content1 = Utils.randomTextToLong(10 * MainData.KB);
		var content2 = Utils.randomTextToLong(1 * MainData.MB);

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content1));
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content2));

		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		var body = getBody(response);

		assertEquals(content2.length(), body.length());
		assertTrue(content2.equals(body), MainData.NOT_MATCHED);
	}

	@Test
	@Tag("PUT")
	public void testObjectEmoji() {
		var client = getClient();
		var bucketName = createBucket(client, 28);
		var key = "test❤🍕🍔🚗";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		var response = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(1, response.contents().size());
	}

	@Test
	@Tag("metadata")
	public void testObjectSetGetMetadataUtf8() {
		var client = getClient();
		var bucketName = createBucket(client, 29);
		var key = "testObjectSetGetMetadataUtf8";
		var metadataKey1 = "meta1";
		var metadataKey2 = "meta2";
		var metadata1 = "utf-8";
		var metadata2 = "UTF-8";
		var contentType = "text/plain; charset=UTF-8";
		var metadata = new HashMap<String, String>();
		metadata.put(metadataKey1, metadata1);
		metadata.put(metadataKey2, metadata2);

		client.putObject(p -> p.bucket(bucketName).key(key).contentType(contentType).metadata(metadata),
				RequestBody.fromString(key));

		var response = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(metadata1, response.metadata().get(metadataKey1));
		assertEquals(metadata2, response.metadata().get(metadataKey2));
	}

	@Test
	@Tag("metadata")
	public void testObjectSetGetMetadataMixedCaseKey() {
		var client = getClient();
		var bucketName = createBucket(client, 49);
		var key = "testObjectSetGetMetadataMixedCaseKey";
		var metadata = new HashMap<String, String>();
		metadata.put("Meta1", "value1");
		metadata.put("META2", "value2");
		metadata.put("mEtA3", "value3");

		client.putObject(p -> p.bucket(bucketName).key(key).metadata(metadata), RequestBody.fromString(key));

		var expected = new HashMap<String, String>();
		expected.put("meta1", "value1");
		expected.put("meta2", "value2");
		expected.put("meta3", "value3");

		var response = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(expected, response.metadata());
	}

	@Test
	@Tag("checksum")
	public void testPutObjectChecksumUseChunkEncoding() {
		record TestConfig(
				RequestChecksumCalculation requestOption,
				ResponseChecksumValidation responseOption) {
		}

		var bucketName = createBucket(30);
		var configs = List.of(
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_REQUIRED),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_SUPPORTED),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_REQUIRED),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_SUPPORTED));

		// PutObject는 모든 체크섬 알고리즘 사용 가능
		var checksums = CheckSum.ALL_ALGORITHMS;

		for (var config : configs) {
			var client = getClient(true, config.requestOption, config.responseOption);
			var asyncClient = getAsyncClient(true, config.requestOption, config.responseOption);

			for (var checksum : checksums) {
				var prefix = String.format("req_%s/resp_%s",
						config.requestOption().name(),
						config.responseOption().name());

				var key = prefix + "/sync/" + checksum.name();
				var asyncKey = prefix + "/async/" + checksum.name();

				var response = client.putObject(
						p -> CheckSum.applyChecksum(p.bucket(bucketName).key(key), checksum, key),
						RequestBody.fromString(key));
				checksumCompare(checksum, key, response);

				var asyncResponse = asyncClient.putObject(
						p -> CheckSum.applyChecksum(p.bucket(bucketName).key(asyncKey), checksum, asyncKey),
						AsyncRequestBody.fromString(asyncKey));
				checksumCompare(checksum, asyncKey, asyncResponse.join());
			}
		}
	}

	@Test
	@Tag("checksum")
	public void testPutObjectChecksum() {
		record TestConfig(
				RequestChecksumCalculation requestOption,
				ResponseChecksumValidation responseOption) {
		}

		var bucketName = createBucket(31);
		var configs = List.of(
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_REQUIRED),
				new TestConfig(RequestChecksumCalculation.WHEN_REQUIRED,
						ResponseChecksumValidation.WHEN_SUPPORTED),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_REQUIRED),
				new TestConfig(RequestChecksumCalculation.WHEN_SUPPORTED,
						ResponseChecksumValidation.WHEN_SUPPORTED));

		// PutObject는 모든 체크섬 알고리즘 사용 가능
		var checksums = CheckSum.ALL_ALGORITHMS;

		for (var config : configs) {
			var client = getClient(false, config.requestOption, config.responseOption);
			var asyncClient = getAsyncClient(false, config.requestOption, config.responseOption);

			for (var checksum : checksums) {
				var prefix = String.format("req_%s/resp_%s",
						config.requestOption().name(),
						config.responseOption().name());

				var key = prefix + "/sync/" + checksum.name();
				var asyncKey = prefix + "/async/" + checksum.name();

				// 동기 클라이언트 체크섬 확인
				var response = client.putObject(
						p -> CheckSum.applyChecksum(p.bucket(bucketName).key(key), checksum, key),
						RequestBody.fromString(key));
				checksumCompare(checksum, key, response);

				// 비동기 클라이언트 체크섬 확인
				var asyncResponse = asyncClient.putObject(
						p -> CheckSum.applyChecksum(p.bucket(bucketName).key(asyncKey), checksum, asyncKey),
						AsyncRequestBody.fromString(asyncKey));
				checksumCompare(checksum, asyncKey, asyncResponse.join());
			}
		}
	}

	@Test
	@Tag("checksum")
	public void testPutObjectChecksumWithValue() {
		var client = getClient();
		var bucketName = createBucket(client, 32);

		// 사전 계산한 체크섬 값을 직접 지정하여 업로드 성공 확인
		for (var checksum : CheckSum.ALL_ALGORITHMS) {
			var key = "precomputed/" + checksum.name();
			var value = CheckSum.calculateChecksum(checksum, key);

			var response = client.putObject(p -> {
				p.bucket(bucketName).key(key);
				CheckSum.setChecksum(p, checksum, value);
			}, RequestBody.fromString(key));
			checksumCompare(checksum, key, response);
		}
	}

	@Test
	@Tag("checksum-failure")
	public void testPutObjectChecksumFailure() {
		var client = getClient();
		var bucketName = createBucket(client, 33);

		// 잘못된 체크섬 값을 지정할 경우 BadDigest 에러 확인
		for (var checksum : CheckSum.ALL_ALGORITHMS) {
			var key = "wrong-checksum/" + checksum.name();
			var wrongValue = CheckSum.calculateChecksum(checksum, key + "-wrong");

			var e = assertThrows(AwsServiceException.class,
					() -> client.putObject(p -> {
						p.bucket(bucketName).key(key);
						CheckSum.setChecksum(p, checksum, wrongValue);
					}, RequestBody.fromString(key)));
			assertEquals(HttpStatus.SC_BAD_REQUEST, e.statusCode());
			assertEquals(MainData.BAD_DIGEST, e.awsErrorDetails().errorCode());
		}
	}

	@Test
	@Tag("IfMatch")
	// 일치하는 If-Match 조건으로 오브젝트 덮어쓰기 성공 확인
	public void testPutObjectIfMatchGood() {
		var client = getClient();
		var bucketName = createBucket(client, 34);
		var key = "testPutObjectIfMatchGood";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("old")).eTag();

		client.putObject(p -> p.bucket(bucketName).key(key).ifMatch(eTag), RequestBody.fromString("new"));

		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals("new", getBody(response));
	}

	@Test
	@Tag("IfMatch")
	// 일치하지 않는 If-Match 조건으로 오브젝트 덮어쓰기 시 412 실패 확인
	public void testPutObjectIfMatchFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 35);
		var key = "testPutObjectIfMatchFailed";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("old"));

		var e = assertThrows(AwsServiceException.class,
				() -> client.putObject(p -> p.bucket(bucketName).key(key).ifMatch("ABCDEFGHIJKLMNOPQRSTUVWXYZ"),
						RequestBody.fromString("new")));
		assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e.statusCode());
		assertEquals(MainData.PRECONDITION_FAILED, e.awsErrorDetails().errorCode());

		// 덮어쓰기 되지 않았는지 확인
		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals("old", getBody(response));
	}

	@Test
	@Tag("IfNoneMatch")
	// 존재하지 않는 키에 If-None-Match: * 조건으로 업로드 성공 확인
	public void testPutObjectIfNoneMatchGood() {
		var client = getClient();
		var bucketName = createBucket(client, 36);
		var key = "testPutObjectIfNoneMatchGood";

		client.putObject(p -> p.bucket(bucketName).key(key).ifNoneMatch("*"), RequestBody.fromString(key));

		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(key, getBody(response));
	}

	@Test
	@Tag("IfNoneMatch")
	// 이미 존재하는 키에 If-None-Match: * 조건으로 업로드 시 412 실패 확인
	public void testPutObjectIfNoneMatchFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 37);
		var key = "testPutObjectIfNoneMatchFailed";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("old"));

		var e = assertThrows(AwsServiceException.class,
				() -> client.putObject(p -> p.bucket(bucketName).key(key).ifNoneMatch("*"),
						RequestBody.fromString("new")));
		assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e.statusCode());
		assertEquals(MainData.PRECONDITION_FAILED, e.awsErrorDetails().errorCode());

		// 덮어쓰기 되지 않았는지 확인
		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals("old", getBody(response));
	}

	@Test
	@Tag("IfMatch")
	@Tag("IfNoneMatch")
	// If-Match와 If-None-Match를 함께 지정하면 501로 거부되는지 확인
	public void testPutObjectIfMatchAndIfNoneMatch() {
		var client = getClient();
		var bucketName = createBucket(client, 38);
		var key = "testPutObjectIfMatchAndIfNoneMatch";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("old")).eTag();

		var e = assertThrows(AwsServiceException.class,
				() -> client.putObject(p -> p.bucket(bucketName).key(key).ifMatch(eTag).ifNoneMatch("*"),
						RequestBody.fromString("new")));
		assertEquals(HttpStatus.SC_NOT_IMPLEMENTED, e.statusCode());
		assertEquals(MainData.NOT_IMPLEMENTED, e.awsErrorDetails().errorCode());

		// 덮어쓰기 되지 않았는지 확인
		var response = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals("old", getBody(response));
	}

	@Test
	@Tag("KeyLength")
	public void testPutObjectKeyMaxLength() {
		var client = getClient();
		var bucketName = createBucket(client, 39);
		var key = Utils.randomObjectName(MainData.MAX_KEY_LENGTH);

		var response = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
		assertNotNull(response.eTag());

		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(key, getBody(getResponse));
	}

	@Test
	@Tag("KeyLength")
	public void testPutObjectKeyMinLength() {
		var client = getClient();
		var bucketName = createBucket(client, 40);
		var key = "a";

		var response = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
		assertNotNull(response.eTag());

		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(key, getBody(getResponse));
	}

	@Test
	@Tag("KeyLength")
	public void testPutObjectKeyTooLong() {
		var client = getClient();
		var bucketName = createBucket(client, 41);
		var key = Utils.randomObjectName(MainData.MAX_KEY_LENGTH + 1);

		var e = assertThrows(AwsServiceException.class, () -> client.putObject(p -> p.bucket(bucketName).key(key),
				RequestBody.fromString(key)));
		assertEquals(HttpStatus.SC_BAD_REQUEST, e.statusCode());
		assertEquals(MainData.KEY_TOO_LONG, e.awsErrorDetails().errorCode());
	}

	@Test
	@Tag("KeyLength")
	public void testPutObjectKeySpecialCharactersAtStart() {
		var client = getClient();
		var bucketName = createBucket(client, 42);
		var specialChars = List.of("!", "@", "#", "$", "%", "^", "&", "*", "(", ")", "-", "_", "+", "=", "[", "]", "{",
				"}", "|", "\\", ":", ";", "\"", "'", "<", ">", ",", ".", "?", "/", "~", "`");

		for (var specialChar : specialChars) {
			// 최대 길이에서 특수문자 1자를 뺀 길이로 생성
			var remainingLength = MainData.MAX_KEY_LENGTH - specialChar.length();
			var key = specialChar + Utils.randomObjectName(remainingLength);

			assertEquals(MainData.MAX_KEY_LENGTH, key.length());
			var response = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
			assertNotNull(response.eTag());

			var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
			assertEquals(key, getBody(getResponse));
		}
	}

	@Test
	@Tag("KeyLength")
	public void testPutObjectKeySpecialCharactersAtEnd() {
		var client = getClient();
		var bucketName = createBucket(client, 43);
		var specialChars = List.of("!", "@", "#", "$", "%", "^", "&", "*", "(", ")", "-", "_", "+", "=", "[", "]", "{",
				"}", "|", "\\", ":", ";", "\"", "'", "<", ">", ",", ".", "?", "/", "~", "`");

		for (var specialChar : specialChars) {
			// 최대 길이에서 특수문자 1자를 뺀 길이로 생성
			var remainingLength = MainData.MAX_KEY_LENGTH - specialChar.length();
			var key = Utils.randomObjectName(remainingLength) + specialChar;

			assertEquals(MainData.MAX_KEY_LENGTH, key.length());
			var response = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
			assertNotNull(response.eTag());

			var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
			assertEquals(key, getBody(getResponse));
		}
	}

	@Test
	@Tag("KeyLength")
	public void testPutObjectKeyUnicodeCharacters() {
		var client = getClient();
		var bucketName = createBucket(client, 44);
		var unicodeChars = List.of("한", "中", "日", "а", "α", "ع", "т", "ф");

		for (var unicodeChar : unicodeChars) {
			// 실제 바이트 길이 확인
			var singleCharBytes = unicodeChar.getBytes(StandardCharsets.UTF_8).length;
			var maxLength = 200 / singleCharBytes; // 200자 제한에 맞는 최대 문자 수

			// 안전하게 조금 작은 길이로 시도
			var safeLength = Math.max(1, maxLength - 1);
			var key = unicodeChar.repeat(safeLength);

			var response = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
			assertNotNull(response.eTag());

			var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
			assertEquals(key, getBody(getResponse));
		}
	}

	@Test
	@Tag("KeyLength")
	public void testPutObjectKeyUnicodeCharactersTooLong() {
		var client = getClient();
		var bucketName = createBucket(client, 45);
		var unicodeChars = List.of("한", "中", "日", "а", "α", "ع", "т", "ф");

		for (var unicodeChar : unicodeChars) {
			// 실제 바이트 길이 확인
			var singleCharBytes = unicodeChar.getBytes(StandardCharsets.UTF_8).length;
			var maxLength = 1024 / singleCharBytes; // 1024바이트 제한에 맞는 최대 문자 수

			// 1024바이트를 초과하는 길이로 시도
			var tooLongLength = maxLength + 1;
			var key = unicodeChar.repeat(tooLongLength);

			var e = assertThrows(AwsServiceException.class, () -> client.putObject(p -> p.bucket(bucketName).key(key),
					RequestBody.fromString(key)));
			assertEquals(HttpStatus.SC_BAD_REQUEST, e.statusCode());
			assertEquals(MainData.KEY_TOO_LONG, e.awsErrorDetails().errorCode());
		}
	}

	@Test
	@Tag("KeyLength")
	public void testPutObjectKeyWithLeadingAndTrailingSpaces() {
		var client = getClient();
		var bucketName = createBucket(client, 46);
		var testCases = List.of(
				1, // " " + 1022자 + " " = 1024자
				2, // " " + 1020자 + " " = 1024자
				3, // " " + 1018자 + " " = 1024자
				5 // " " + 1014자 + " " = 1024자
		);

		for (var spaceCount : testCases) {
			var spaces = " ".repeat(spaceCount);
			var middleLength = MainData.MAX_KEY_LENGTH - (spaceCount * 2);
			var middle = Utils.randomObjectName(middleLength);
			var key = spaces + middle + spaces;

			assertEquals(MainData.MAX_KEY_LENGTH, key.length());
			var response = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
			assertNotNull(response.eTag());

			var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
			assertEquals(key, getBody(getResponse));
		}
	}

	@Test
	@Tag("KeyLength")
	public void testPutObjectKeyWithConsecutiveSlashes() {
		var client = getClient();
		var bucketName = createBucket(client, 47);
		var keys = List.of(
				"folder//double-slash",
				"folder///triple-slash",
				"//leading-double-slash",
				"trailing-double-slash//",
				"folder////multiple-slashes");

		for (var key : keys) {
			var response = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
			assertNotNull(response.eTag());

			var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
			assertEquals(key, getBody(getResponse));
		}
	}

	@Test
	@Tag("KeyLength")
	public void testPutObjectKeyBoundaryLengths() {
		var client = getClient();
		var bucketName = createBucket(client, 48);
		var testCases = List.of(
				MainData.MAX_KEY_LENGTH - 1, // 1023
				MainData.MAX_KEY_LENGTH, // 1024
				500, // 중간 길이
				100, // 짧은 길이
				50 // 매우 짧은 길이
		);

		for (var length : testCases) {
			var key = Utils.randomObjectName(length);

			var response = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
			assertNotNull(response.eTag());

			var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
			assertEquals(key, getBody(getResponse));
		}
	}

	@Test
	@Tag("ContentEncoding")
	public void testPutObjectAwsChunkedNotStored() throws MalformedURLException {
		var client = getClient();
		var bucketName = createBucket(client, 50);
		var key = "testPutObjectAwsChunkedNotStored";
		var content = Utils.randomTextToLong(100);

		putObjectAwsChunked(bucketName, key, content, "aws-chunked");

		// aws-chunked는 전송용 인코딩이므로 저장되지 않아야 한다
		var headResponse = client.headObject(h -> h.bucket(bucketName).key(key));
		assertNull(headResponse.contentEncoding());

		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		assertNull(getResponse.response().contentEncoding());
		assertEquals(content, getBody(getResponse));
	}

	@Test
	@Tag("ContentEncoding")
	public void testPutObjectAwsChunkedWithGzip() throws MalformedURLException {
		var client = getClient();
		var bucketName = createBucket(client, 51);
		var key = "testPutObjectAwsChunkedWithGzip";
		var content = Utils.randomTextToLong(100);

		putObjectAwsChunked(bucketName, key, content, "aws-chunked,gzip");

		// aws-chunked만 빠지고 gzip은 남아야 한다
		var headResponse = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals("gzip", headResponse.contentEncoding());

		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals("gzip", getResponse.response().contentEncoding());
		assertEquals(content, getBody(getResponse));
	}

	@Test
	@Tag("ContentEncoding")
	public void testPutObjectAwsChunkedUnsignedPayload() {
		var client = getClient();
		var bucketName = createBucket(client, 52);
		var content = Utils.randomTextToLong(100);

		// 본문 해시를 서명하지 않은 요청(UNSIGNED-PAYLOAD)에 aws-chunked를 실으면 거부된다
		var unsignedClient = getClientPayloadSigning(false);
		for (var encoding : List.of("aws-chunked", "aws-chunked,gzip")) {
			var key = "testPutObjectAwsChunkedUnsignedPayload-" + encoding;
			var e = assertThrows(AwsServiceException.class,
					() -> unsignedClient.putObject(p -> p.bucket(bucketName).key(key).contentEncoding(encoding),
							RequestBody.fromString(content)));
			assertEquals(HttpStatus.SC_BAD_REQUEST, e.statusCode());
			assertEquals(MainData.INVALID_ARGUMENT, e.awsErrorDetails().errorCode());
		}
	}

	@Test
	@Tag("ContentEncoding")
	public void testPutObjectAwsChunkedSignedPayload() {
		var client = getClient();
		var bucketName = createBucket(client, 53);
		var content = Utils.randomTextToLong(100);

		// 본문 해시를 서명한 요청이면 aws-chunked도 일반 값으로 취급되어 그대로 저장된다
		var signedClient = getClientPayloadSigning(true);
		for (var encoding : List.of("aws-chunked", "aws-chunked,gzip")) {
			var key = "testPutObjectAwsChunkedSignedPayload-" + encoding;
			signedClient.putObject(p -> p.bucket(bucketName).key(key).contentEncoding(encoding),
					RequestBody.fromString(content));

			var headResponse = client.headObject(h -> h.bucket(bucketName).key(key));
			assertEquals(encoding, headResponse.contentEncoding());

			var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
			assertEquals(content, getBody(getResponse));
		}
	}

	@Test
	@Tag("ContentMD5")
	public void testPutObjectContentMd5() {
		var key = "testPutObjectContentMd5";
		var client = getClient();
		var bucketName = createBucket(client, 54);
		client.putObject(p -> p.bucket(bucketName).key(key).contentMD5(Utils.getMD5(key)),
				RequestBody.fromString(key));
		assertEquals(key, getBody(client.getObject(g -> g.bucket(bucketName).key(key))));
	}

	@Test
	@Tag("ContentMD5")
	public void testPutObjectContentMd5Mismatch() {
		var key = "testPutObjectContentMd5Mismatch";
		var client = getClient();
		var bucketName = createBucket(client, 55);
		// 본문과 다른 MD5 를 주면 저장되지 않는다
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.BAD_DIGEST,
				() -> client.putObject(p -> p.bucket(bucketName).key(key).contentMD5(Utils.getMD5("other")),
						RequestBody.fromString("content")));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> client.getObject(g -> g.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("ContentMD5")
	public void testPutObjectContentMd5Invalid() {
		var key = "testPutObjectContentMd5Invalid";
		var client = getClient();
		var bucketName = createBucket(client, 56);
		// base64 가 아니거나 길이가 MD5(16바이트)가 아닌 값
		for (var contentMd5 : List.of("not-base64!!", "YWJj")) {
			assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_DIGEST,
					() -> client.putObject(p -> p.bucket(bucketName).key(key).contentMD5(contentMd5),
							RequestBody.fromString("content")));
		}
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> client.getObject(g -> g.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("StorageClass")
	public void testPutObjectInvalidStorageClass() {
		var key = "testPutObjectInvalidStorageClass";
		var client = getClient();
		var bucketName = createBucket(client, 58);
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_STORAGE_CLASS,
				() -> client.putObject(p -> p.bucket(bucketName).key(key).storageClass("INVALID"),
						RequestBody.fromString("content")));
	}

	@Test
	@Tag("Header")
	public void testPutObjectContentHeaders() {
		var key = "testPutObjectContentHeaders";
		var defaultKey = key + "_default";
		var client = getClient();
		var bucketName = createBucket(client, 59);
		var contentType = "text/plain";
		var contentDisposition = "attachment; filename=\"a.txt\"";
		var contentEncoding = "gzip";
		var contentLanguage = "ko-KR";
		client.putObject(p -> p.bucket(bucketName).key(key).contentType(contentType)
				.contentDisposition(contentDisposition).contentEncoding(contentEncoding)
				.contentLanguage(contentLanguage), RequestBody.fromString("content"));

		var headResponse = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(contentType, headResponse.contentType());
		assertEquals(contentDisposition, headResponse.contentDisposition());
		assertEquals(contentEncoding, headResponse.contentEncoding());
		assertEquals(contentLanguage, headResponse.contentLanguage());

		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(contentType, getResponse.response().contentType());
		assertEquals(contentDisposition, getResponse.response().contentDisposition());
		assertEquals(contentEncoding, getResponse.response().contentEncoding());
		assertEquals(contentLanguage, getResponse.response().contentLanguage());
		getBody(getResponse);

		// 주지 않은 헤더는 돌려주지 않는다
		// (SDK 가 Content-Type 을 항상 붙여 보내므로 기본값 binary/octet-stream 은 확인하지 않는다)
		client.putObject(p -> p.bucket(bucketName).key(defaultKey), RequestBody.fromString("content"));
		var defaultResponse = client.headObject(h -> h.bucket(bucketName).key(defaultKey));
		assertNull(defaultResponse.contentDisposition());
		assertNull(defaultResponse.contentEncoding());
		assertNull(defaultResponse.contentLanguage());
	}

	@Test
	@Tag("Header")
	public void testPutObjectWebsiteRedirectLocation() {
		var key = "testPutObjectWebsiteRedirectLocation";
		var client = getClient();
		var bucketName = createBucket(client, 60);
		var locations = List.of("/other", "http://example.com/", "https://example.com/path");
		for (var index = 0; index < locations.size(); index++) {
			var location = locations.get(index);
			var targetKey = key + index;
			client.putObject(p -> p.bucket(bucketName).key(targetKey).websiteRedirectLocation(location),
					RequestBody.fromString("content"));
			assertEquals(location,
					client.headObject(h -> h.bucket(bucketName).key(targetKey)).websiteRedirectLocation());
		}

		// / 나 http://, https:// 로 시작하지 않으면 거부된다
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_REDIRECT_LOCATION,
				() -> client.putObject(p -> p.bucket(bucketName).key(key).websiteRedirectLocation("other"),
						RequestBody.fromString("content")));
	}

	@Test
	@Tag("Metadata")
	public void testPutObjectMetadataTooLarge() {
		var key = "testPutObjectMetadataTooLarge";
		var client = getClient();
		var bucketName = createBucket(client, 61);
		// 사용자 메타데이터는 합쳐서 2KB 까지
		var metadata = Map.of("key", "v".repeat(2000));
		client.putObject(p -> p.bucket(bucketName).key(key).metadata(metadata), RequestBody.fromString("content"));
		assertEquals(metadata, client.headObject(h -> h.bucket(bucketName).key(key)).metadata());

		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.METADATA_TOO_LARGE,
				() -> client.putObject(
						p -> p.bucket(bucketName).key(key + "_big").metadata(Map.of("key", "v".repeat(2100))),
						RequestBody.fromString("content")));
	}

	@Test
	@Tag("ACL")
	public void testPutObjectInvalidAcl() {
		var key = "testPutObjectInvalidAcl";
		var client = getClient();
		var bucketName = createBucket(client, 62);
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT,
				() -> client.putObject(p -> p.bucket(bucketName).key(key).acl("invalid"),
						RequestBody.fromString("content")));
	}

	@Test
	@Tag("Access")
	public void testPutObjectAccessDenied() {
		var key = "testPutObjectAccessDenied";
		var client = getClient();
		var bucketName = createBucket(client, 63);
		for (var otherClient : List.of(getAltClient(), getPublicClient())) {
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
					() -> otherClient.putObject(p -> p.bucket(bucketName).key(key),
							RequestBody.fromString("content")));
		}
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> client.getObject(g -> g.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("SpecialCharacters")
	public void testPutObjectUnescapedBrackets() throws IOException {
		// AWS SDK for .NET 3.x 는 키의 '[' 와 ']' 를 그대로 보내고, 서명은 %5B, %5D 로 계산한다.
		// Java SDK 는 인코딩해서 보내므로 직접 서명해 그대로 보낸다.
		var key = "Transient/[NSCM]testPutObjectUnescapedBrackets.xlsx";
		var content = "content";
		var client = getClient();
		var bucketName = createBucket(client, 64);
		// createURL(bucket, key) 는 URI 를 거치므로 대괄호를 받지 않는다
		var endpoint = new URL(createURL(bucketName) + "/" + key);

		var put = NetUtils.putUpload(endpoint, "PUT", signUnescaped(endpoint, "PUT"), content);
		assertEquals(HttpStatus.SC_OK, put.statusCode, put.message);
		assertEquals(List.of(key), getKeys(client.listObjects(l -> l.bucket(bucketName)).contents()));

		var get = NetUtils.createHttpConnection(endpoint, "GET", signUnescaped(endpoint, "GET"));
		assertEquals(HttpStatus.SC_OK, get.getResponseCode());
		try (var body = get.getInputStream()) {
			assertEquals(content, new String(body.readAllBytes(), StandardCharsets.UTF_8));
		}

		var delete = NetUtils.createHttpConnection(endpoint, "DELETE", signUnescaped(endpoint, "DELETE"));
		assertEquals(HttpStatus.SC_NO_CONTENT, delete.getResponseCode());
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> client.getObject(g -> g.bucket(bucketName).key(key)));
	}

	/** .NET SDK 3.x 처럼 보낼 헤더를 만든다. 서명은 인코딩한 경로로 계산한다. */
	private Map<String, String> signUnescaped(URL endpoint, String method) {
		var headers = new HashMap<String, String>();
		headers.put("x-amz-content-sha256", AWS4SignerBase.UNSIGNED_PAYLOAD);
		var signer = new AWS4SignerForAuthorizationHeader(endpoint, method, "s3", config.regionName);
		headers.put("Authorization", signer.computeSignature(headers, null, AWS4SignerBase.UNSIGNED_PAYLOAD,
				config.mainUser.accessKey, config.mainUser.secretKey));
		headers.put("User-Agent", "aws-sdk-dotnet-coreclr/3.7.7.14 aws-sdk-dotnet-core/3.7.100.14 .NET_Core/8.0.10");
		return headers;
	}
}
