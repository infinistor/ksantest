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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;

import org.apache.commons.lang3.StringUtils;
import org.apache.hc.core5.http.HttpStatus;
import org.example.Data.MainData;
import org.example.Data.UserData;
import org.example.Utility.CheckSum;
import org.example.Utility.Utils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.ChecksumMode;
import software.amazon.awssdk.services.s3.model.ChecksumType;
import software.amazon.awssdk.services.s3.model.ExpirationStatus;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.MetadataDirective;
import software.amazon.awssdk.services.s3.model.ObjectCannedACL;
import software.amazon.awssdk.services.s3.model.ObjectLockLegalHoldStatus;
import software.amazon.awssdk.services.s3.model.ObjectLockMode;
import software.amazon.awssdk.services.s3.model.ObjectOwnership;
import software.amazon.awssdk.services.s3.model.Permission;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.TaggingDirective;
import software.amazon.awssdk.services.s3.model.Type;

/**
 * AWS SDK for Java v2 의 CRT 기반 S3 클라이언트(S3AsyncClient.crtBuilder())로만 생기는 요청 형태를 검증한다.
 * - PutObject 자동 멀티파트 분할과 그 경계
 * - 자동 멀티파트 업로드에 요청 헤더(메타데이터·태그·ACL·암호화·Object Lock)가 전달되는지
 * - 트레일러 체크섬 업로드
 * - GetObject 병렬 Range 다운로드
 * - 조건부 쓰기, 응답 체크섬 검증, 멀티파트 복사, 파일 경로 업·다운로드, 서명 호환
 * 준비와 검증은 기존 동기 클라이언트로 하고, 검증 대상 호출만 CRT 클라이언트로 한다.
 */
public class Crt extends TestBase {
	/** 자동 멀티파트 기준값과 파트 크기. KSAN·AWS 의 최소 파트 크기인 5 MiB 로 맞춘다 */
	static final int PART_SIZE = 5 * MainData.MB;

	/** CRT native 가 계산할 수 있는 체크섬 알고리즘 */
	static final List<ChecksumAlgorithm> CRT_ALGORITHMS = List.of(ChecksumAlgorithm.CRC32,
			ChecksumAlgorithm.CRC32_C, ChecksumAlgorithm.CRC64_NVME, ChecksumAlgorithm.SHA1,
			ChecksumAlgorithm.SHA256);

	// region helpers

	/**
	 * CRT 빌더에는 ExecutionInterceptor 를 넣을 수 없어 X-Auth-Token 헤더를 붙이지 못한다.
	 * 토큰을 쓰는 서버에서는 인증이 실패하므로 CRT 테스트를 건너뛴다.
	 */
	@Override
	public S3AsyncClient createCrtClient(boolean isSecure, UserData user, long thresholdInBytes, long partSize,
			RequestChecksumCalculation request, ResponseChecksumValidation response) {
		assumeTrue(StringUtils.isBlank(config.mainUser.xAuthToken),
				"X-Auth-Token 을 쓰는 서버는 CRT 클라이언트로 인증할 수 없다");
		return super.createCrtClient(isSecure, user, thresholdInBytes, partSize, request, response);
	}

	static byte[] randomBytes(int size) {
		return Utils.randomTextToLong(size).getBytes(StandardCharsets.US_ASCII);
	}

	static PutObjectResponse crtPut(S3AsyncClient crt, String bucketName, String key, byte[] data) {
		return crtPut(crt, p -> p.bucket(bucketName).key(key), data);
	}

	static PutObjectResponse crtPut(S3AsyncClient crt, Consumer<PutObjectRequest.Builder> request, byte[] data) {
		return crtJoin(crt.putObject(request, AsyncRequestBody.fromBytes(data)));
	}

	static byte[] crtGet(S3AsyncClient crt, String bucketName, String key) {
		return crtGet(crt, g -> g.bucket(bucketName).key(key)).asByteArray();
	}

	static ResponseBytes<GetObjectResponse> crtGet(S3AsyncClient crt,
			Consumer<GetObjectRequest.Builder> request) {
		return crtJoin(crt.getObject(request, AsyncResponseTransformer.toBytes()));
	}

	/** ETag 의 "-N" 접미사로 파트 수를 얻는다. 단일 PUT 이면 0 */
	static int etagParts(String eTag) {
		var value = eTag.replace("\"", "");
		var index = value.lastIndexOf('-');
		return index < 0 ? 0 : Integer.parseInt(value.substring(index + 1));
	}

	/** HeadObject partNumber 로 각 파트 크기를 얻는다 */
	static List<Long> partSizes(S3Client client, String bucketName, String key, int partCount) {
		var sizes = new ArrayList<Long>();
		for (var i = 1; i <= partCount; i++) {
			var partNumber = i;
			sizes.add(client.headObject(h -> h.bucket(bucketName).key(key).partNumber(partNumber)).contentLength());
		}
		return sizes;
	}

	/** 전체 내용의 체크섬 (Base64) */
	static String checksumOf(ChecksumAlgorithm algorithm, byte[] data) {
		return Base64.getEncoder().encodeToString(CheckSum.calculateChecksumBytes(algorithm, List.of(data)));
	}

	/** 파트별 체크섬을 이어 붙여 다시 체크섬을 낸 COMPOSITE 값 ("값-N") */
	static String compositeChecksum(ChecksumAlgorithm algorithm, byte[] data, int partSize) {
		var parts = new ArrayList<String>();
		for (var offset = 0; offset < data.length; offset += partSize) {
			var part = Arrays.copyOfRange(data, offset, Math.min(data.length, offset + partSize));
			parts.add(checksumOf(algorithm, part));
		}
		// calculateChecksumByBase64 가 "-파트 수" 를 붙여 준다
		return CheckSum.calculateChecksumByBase64(algorithm, parts);
	}

	/** 업로드한 내용과 CRT 로 받은 내용이 같은지, 기존 동기 클라이언트로도 같은지 확인한다 */
	void checkContent(S3Client client, S3AsyncClient crt, String bucketName, String key, byte[] data) {
		assertArrayEquals(data, crtGet(crt, bucketName, key), "CRT GetObject: " + key);
		assertArrayEquals(data, client.getObjectAsBytes(g -> g.bucket(bucketName).key(key)).asByteArray(),
				"GetObject: " + key);
	}

	// endregion

	// region 자동 멀티파트 경계

	@Test
	@Tag("AutoMultipart")
	public void testCrtPutObjectBelowThreshold() {
		var client = getClient();
		var bucketName = createBucket(client, 1);
		var key = "below";
		var data = randomBytes(PART_SIZE - 1);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			var response = crtPut(crt, bucketName, key, data);

			// 기준값보다 작으면 단일 PutObject 로 올라간다
			assertEquals(0, etagParts(response.eTag()));
			var head = client.headObject(h -> h.bucket(bucketName).key(key));
			assertEquals(data.length, head.contentLength());
			assertEquals(response.eTag(), head.eTag());
			checkContent(client, crt, bucketName, key, data);
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testCrtPutObjectAtThreshold() {
		var client = getClient();
		var bucketName = createBucket(client, 2);
		var key = "at";
		var data = randomBytes(PART_SIZE);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			var response = crtPut(crt, bucketName, key, data);

			// 기준값과 같아도 단일 PutObject 로 올라간다 (기준값을 넘어야 나뉜다)
			assertEquals(0, etagParts(response.eTag()));
			assertEquals((long) PART_SIZE, client.headObject(h -> h.bucket(bucketName).key(key)).contentLength());
			checkContent(client, crt, bucketName, key, data);
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testCrtPutObjectAboveThreshold() {
		var client = getClient();
		var bucketName = createBucket(client, 3);
		var key = "above";
		var data = randomBytes(PART_SIZE + 1);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			var response = crtPut(crt, bucketName, key, data);

			// 마지막 파트는 1 바이트
			assertEquals(2, etagParts(response.eTag()));
			assertEquals(List.of((long) PART_SIZE, 1L), partSizes(client, bucketName, key, 2));
			var head = client.headObject(h -> h.bucket(bucketName).key(key).partNumber(1));
			assertEquals(2, head.partsCount());
			checkContent(client, crt, bucketName, key, data);
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testCrtPutObjectPartSizes() {
		var client = getClient();
		var bucketName = createBucket(client, 4);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 파트 크기의 배수면 마지막 파트도 파트 크기와 같다
			var exact = randomBytes(2 * PART_SIZE);
			var response = crtPut(crt, bucketName, "exact", exact);
			assertEquals(2, etagParts(response.eTag()));
			assertEquals(List.of((long) PART_SIZE, (long) PART_SIZE), partSizes(client, bucketName, "exact", 2));
			checkContent(client, crt, bucketName, "exact", exact);

			// 배수가 아니면 마지막 파트만 작다
			var size = 3 * PART_SIZE + PART_SIZE / 2;
			var data = randomBytes(size);
			response = crtPut(crt, bucketName, "partial", data);
			assertEquals(4, etagParts(response.eTag()));
			assertEquals(List.of((long) PART_SIZE, (long) PART_SIZE, (long) PART_SIZE, (long) PART_SIZE / 2),
					partSizes(client, bucketName, "partial", 4));
			checkContent(client, crt, bucketName, "partial", data);
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testCrtPutObjectLargerPartSize() {
		var client = getClient();
		var bucketName = createBucket(client, 5);
		var key = "larger";
		var partSize = 8 * MainData.MB;
		var data = randomBytes(2 * partSize + 100);

		// 기준값과 파트 크기를 따로 줄 수 있다 (기준값 5 MiB, 파트 8 MiB)
		try (var crt = getCrtClient(PART_SIZE, partSize)) {
			var response = crtPut(crt, bucketName, key, data);
			assertEquals(3, etagParts(response.eTag()));
			assertEquals(List.of((long) partSize, (long) partSize, 100L), partSizes(client, bucketName, key, 3));
			checkContent(client, crt, bucketName, key, data);
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testCrtPutObjectEmpty() {
		var client = getClient();
		var bucketName = createBucket(client, 6);
		var key = "empty";

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			var response = crtPut(crt, bucketName, key, new byte[0]);
			assertEquals(0, etagParts(response.eTag()));
			assertEquals(0L, client.headObject(h -> h.bucket(bucketName).key(key)).contentLength());
			checkContent(client, crt, bucketName, key, new byte[0]);
		}
	}

	@Test
	@Tag("ERROR")
	public void testCrtPutObjectNoSuchBucket() {
		var bucketName = getNewBucketNameOnly(7);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 단일 PutObject 와 자동 멀티파트(CreateMultipartUpload) 모두 404 NoSuchBucket
			assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
					() -> crtPut(crt, bucketName, "single", randomBytes(100)));
			assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
					() -> crtPut(crt, bucketName, "multipart", randomBytes(PART_SIZE + 1)));
		}
	}

	// endregion

	// region 자동 멀티파트 헤더 전달

	@Test
	@Tag("AutoMultipart")
	public void testCrtMultipartMetadata() {
		var client = getClient();
		var bucketName = createBucket(client, 8);
		var key = "metadata";
		var data = randomBytes(PART_SIZE + 1);
		var metadata = Map.of("x-test-a", "value-a", "x-test-b", "value-b");

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			var response = crtPut(crt, p -> p.bucket(bucketName).key(key).metadata(metadata)
					.contentType("text/x-crt").cacheControl("max-age=60").contentDisposition("attachment")
					.contentLanguage("ko-KR"), data);
			assertEquals(2, etagParts(response.eTag()));

			// CreateMultipartUpload 로 넘어간 헤더가 최종 오브젝트에 남는다
			var head = client.headObject(h -> h.bucket(bucketName).key(key));
			assertEquals(metadata, head.metadata());
			assertEquals("text/x-crt", head.contentType());
			assertEquals("max-age=60", head.cacheControl());
			assertEquals("attachment", head.contentDisposition());
			assertEquals("ko-KR", head.contentLanguage());

			// CRT 병렬 GET 응답에도 같은 헤더가 온다
			var get = crtGet(crt, g -> g.bucket(bucketName).key(key));
			assertEquals(metadata, get.response().metadata());
			assertEquals("text/x-crt", get.response().contentType());
			assertEquals((long) data.length, get.response().contentLength());
			assertArrayEquals(data, get.asByteArray());
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testCrtMultipartTagging() {
		var client = getClient();
		var bucketName = createBucket(client, 9);
		var key = "tagging";

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			crtPut(crt, p -> p.bucket(bucketName).key(key).tagging("a=1&b=2"), randomBytes(PART_SIZE + 1));

			var tags = client.getObjectTagging(g -> g.bucket(bucketName).key(key)).tagSet();
			assertEquals(2, tags.size());
			assertEquals(Map.of("a", "1", "b", "2"),
					Map.of(tags.get(0).key(), tags.get(0).value(), tags.get(1).key(), tags.get(1).value()));
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testCrtMultipartAcl() {
		var client = getClient();
		var bucketName = createBucket(client, 10, ObjectOwnership.OBJECT_WRITER, null);
		var key = "acl";

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			crtPut(crt, p -> p.bucket(bucketName).key(key).acl(ObjectCannedACL.PUBLIC_READ),
					randomBytes(PART_SIZE + 1));

			// public-read 가 CreateMultipartUpload 로 넘어가 AllUsers READ 가 붙는다
			var grants = client.getObjectAcl(g -> g.bucket(bucketName).key(key)).grants();
			assertTrue(grants.stream().anyMatch(g -> g.grantee().type() == Type.GROUP
					&& MainData.ALL_USERS.equals(g.grantee().uri())
					&& g.permission() == Permission.READ), grants.toString());
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testCrtMultipartSseS3() {
		var client = getClient();
		var bucketName = createBucket(client, 11);
		var key = "sse-s3";
		var data = randomBytes(PART_SIZE + 1);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			var response = crtPut(crt,
					p -> p.bucket(bucketName).key(key).serverSideEncryption(ServerSideEncryption.AES256), data);
			assertEquals(ServerSideEncryption.AES256, response.serverSideEncryption());

			var head = client.headObject(h -> h.bucket(bucketName).key(key));
			assertEquals(ServerSideEncryption.AES256, head.serverSideEncryption());
			checkContent(client, crt, bucketName, key, data);
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testCrtMultipartSseC() {
		var client = getClientHttps(false);
		var bucketName = createBucket(client, 12);
		unblockSseC(bucketName);
		var key = "sse-c";
		var data = randomBytes(2 * PART_SIZE + 1);

		try (var crt = getCrtClientHttps(PART_SIZE, PART_SIZE)) {
			// SSE-C 헤더는 CreateMultipartUpload 뿐 아니라 UploadPart 마다 붙어야 한다
			var response = crtPut(crt, p -> p.bucket(bucketName).key(key).sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM)
					.sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5), data);
			assertEquals(3, etagParts(response.eTag()));

			// CRT 병렬 GET 도 Range 요청마다 SSE-C 헤더를 붙여야 받을 수 있다
			var get = crtGet(crt, g -> g.bucket(bucketName).key(key).sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM)
					.sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5));
			assertEquals(SSE_CUSTOMER_ALGORITHM, get.response().sseCustomerAlgorithm());
			assertArrayEquals(data, get.asByteArray());

			// 키 없이 받으면 400
			assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_REQUEST,
					() -> crtGet(crt, g -> g.bucket(bucketName).key(key)));
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testCrtMultipartObjectLock() {
		var client = getClient();
		var bucketName = getNewBucketName(13);
		client.createBucket(c -> c.bucket(bucketName).objectLockEnabledForBucket(true));
		var key = "lock";
		var retainUntil = getExpiredDate(1);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// Object Lock 헤더를 붙인 업로드는 체크섬이 있어야 한다
			crtPut(crt, p -> p.bucket(bucketName).key(key).checksumAlgorithm(ChecksumAlgorithm.CRC32)
					.objectLockMode(ObjectLockMode.GOVERNANCE).objectLockRetainUntilDate(retainUntil)
					.objectLockLegalHoldStatus(ObjectLockLegalHoldStatus.ON), randomBytes(PART_SIZE + 1));

			var retention = client.getObjectRetention(g -> g.bucket(bucketName).key(key)).retention();
			assertEquals(ObjectLockMode.GOVERNANCE.toString(), retention.modeAsString());
			assertEquals(retainUntil.getEpochSecond(), retention.retainUntilDate().getEpochSecond());
			assertEquals(ObjectLockLegalHoldStatus.ON,
					client.getObjectLegalHold(g -> g.bucket(bucketName).key(key)).legalHold().status());
		} finally {
			Policy.unlockAll(client, bucketName);
		}
	}

	// endregion

	// region 트레일러 체크섬

	void checkPutChecksum(S3Client client, S3AsyncClient crt, String bucketName) {
		var data = randomBytes(1000);
		for (var algorithm : CRT_ALGORITHMS) {
			var key = "single/" + algorithm;
			var response = crtPut(crt, p -> p.bucket(bucketName).key(key).checksumAlgorithm(algorithm), data);

			var expected = checksumOf(algorithm, data);
			assertEquals(expected, CheckSum.getChecksum(response, algorithm), key);
			var head = client.headObject(h -> h.bucket(bucketName).key(key).checksumMode(ChecksumMode.ENABLED));
			assertEquals(expected, CheckSum.getChecksum(head, algorithm), key);
			assertEquals(ChecksumType.FULL_OBJECT, head.checksumType(), key);
		}
	}

	@Test
	@Tag("Checksum")
	public void testCrtPutObjectChecksum() {
		var client = getClient();
		var bucketName = createBucket(client, 14);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			checkPutChecksum(client, crt, bucketName);
		}
	}

	@Test
	@Tag("Checksum")
	public void testCrtPutObjectChecksumHttps() {
		var client = getClientHttps(false);
		var bucketName = createBucket(client, 15);

		try (var crt = getCrtClientHttps(PART_SIZE, PART_SIZE)) {
			checkPutChecksum(client, crt, bucketName);
		}
	}

	@Test
	@Tag("Checksum")
	public void testCrtPutObjectChecksumDefault() {
		var client = getClient();
		var bucketName = createBucket(client, 16);
		var data = randomBytes(1000);

		// WHEN_SUPPORTED 면 알고리즘을 안 줘도 CRC32 로 올라간다
		try (var crt = getCrtClient(PART_SIZE, PART_SIZE, RequestChecksumCalculation.WHEN_SUPPORTED,
				ResponseChecksumValidation.WHEN_SUPPORTED)) {
			crtPut(crt, bucketName, "supported", data);
		}
		var head = client.headObject(h -> h.bucket(bucketName).key("supported").checksumMode(ChecksumMode.ENABLED));
		assertEquals(checksumOf(ChecksumAlgorithm.CRC32, data), head.checksumCRC32());

		// WHEN_REQUIRED 면 클라이언트는 체크섬을 보내지 않는다.
		// AWS 는 체크섬 없는 업로드에 CRC64NVME 를 스스로 계산해 두므로 그 값은 보지 않는다
		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			crtPut(crt, bucketName, "required", data);
		}
		head = client.headObject(h -> h.bucket(bucketName).key("required").checksumMode(ChecksumMode.ENABLED));
		assertNull(head.checksumCRC32());
		assertNull(head.checksumCRC32C());
	}

	@Test
	@Tag("Checksum")
	public void testCrtMultipartChecksum() {
		var client = getClient();
		var bucketName = createBucket(client, 17);
		var data = randomBytes(2 * PART_SIZE + 1);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			for (var algorithm : CRT_ALGORITHMS) {
				var key = "multipart/" + algorithm;
				var response = crtPut(crt, p -> p.bucket(bucketName).key(key).checksumAlgorithm(algorithm), data);
				assertEquals(3, etagParts(response.eTag()), key);

				// CRT 는 파트마다 체크섬을 트레일러로 보내고 COMPOSITE 로 완료한다.
				// COMPOSITE 를 지원하지 않는 CRC64NVME 만 FULL_OBJECT 로 완료한다
				var head = client.headObject(h -> h.bucket(bucketName).key(key).checksumMode(ChecksumMode.ENABLED));
				if (algorithm == ChecksumAlgorithm.CRC64_NVME) {
					assertEquals(ChecksumType.FULL_OBJECT, head.checksumType(), key);
					assertEquals(checksumOf(algorithm, data), CheckSum.getChecksum(head, algorithm), key);
				} else {
					assertEquals(ChecksumType.COMPOSITE, head.checksumType(), key);
					assertEquals(compositeChecksum(algorithm, data, PART_SIZE), CheckSum.getChecksum(head, algorithm),
							key);
				}
				assertArrayEquals(data, crtGet(crt, bucketName, key), key);
			}
		}
	}

	// endregion

	// region 병렬 Range GET

	@Test
	@Tag("ParallelGet")
	public void testCrtGetObjectSizes() {
		var client = getClient();
		var bucketName = createBucket(client, 18);
		var sizes = List.of(0, 1, PART_SIZE - 1, PART_SIZE, PART_SIZE + 1, 2 * PART_SIZE, 2 * PART_SIZE + 1);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 단일 PutObject 로 올린 오브젝트를 파트 크기 단위 Range 요청으로 나눠 받는다
			for (var size : sizes) {
				var key = "size-" + size;
				var data = randomBytes(size);
				client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromBytes(data));

				var get = crtGet(crt, g -> g.bucket(bucketName).key(key));
				assertEquals((long) size, get.response().contentLength(), key);
				assertArrayEquals(data, get.asByteArray(), key);
			}
		}
	}

	@Test
	@Tag("ParallelGet")
	public void testCrtGetObjectMultipartObject() {
		var client = getClient();
		var bucketName = createBucket(client, 19);
		var key = "multipart";
		var size = 3 * PART_SIZE + 1234;
		var upload = setupMultipartUpload(client, bucketName, key, size);
		client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(upload.uploadId)
				.multipartUpload(p -> p.parts(upload.parts)));
		var data = upload.getBody().getBytes(StandardCharsets.US_ASCII);

		// 업로드 파트 크기(5 MiB)와 다운로드 파트 크기(8 MiB)가 달라도 내용이 같다
		try (var crt = getCrtClient(PART_SIZE, 8 * MainData.MB)) {
			var get = crtGet(crt, g -> g.bucket(bucketName).key(key));
			assertEquals((long) size, get.response().contentLength());
			assertArrayEquals(data, get.asByteArray());
		}
	}

	@Test
	@Tag("ParallelGet")
	public void testCrtGetObjectRange() {
		var client = getClient();
		var bucketName = createBucket(client, 20);
		var key = "range";
		var size = 3 * PART_SIZE + 1000;
		var data = randomBytes(size);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromBytes(data));

		record RangeCase(String range, int start, int end) {
		}
		var cases = List.of(
				// 파트 경계를 걸치는 작은 범위
				new RangeCase(String.format("bytes=%d-%d", PART_SIZE - 10, PART_SIZE + 9), PART_SIZE - 10,
						PART_SIZE + 9),
				// 여러 파트에 걸친 큰 범위
				new RangeCase(String.format("bytes=%d-%d", 1000, 2 * PART_SIZE + 500), 1000, 2 * PART_SIZE + 500),
				// 끝을 생략한 범위
				new RangeCase(String.format("bytes=%d-", size - 100), size - 100, size - 1),
				// 뒤에서부터 N 바이트
				new RangeCase("bytes=-100", size - 100, size - 1),
				// 오브젝트 크기를 넘는 끝
				new RangeCase(String.format("bytes=%d-%d", size - 10, size + 1000), size - 10, size - 1));

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			for (var c : cases) {
				var get = crtGet(crt, g -> g.bucket(bucketName).key(key).range(c.range()));
				assertEquals(String.format("bytes %d-%d/%d", c.start(), c.end(), size), get.response().contentRange(),
						c.range());
				assertEquals((long) (c.end() - c.start() + 1), get.response().contentLength(), c.range());
				assertArrayEquals(Arrays.copyOfRange(data, c.start(), c.end() + 1), get.asByteArray(), c.range());
			}
		}
	}

	@Test
	@Tag("ERROR")
	public void testCrtGetObjectRangeInvalid() {
		var client = getClient();
		var bucketName = createBucket(client, 21);
		var key = "range-invalid";
		var size = PART_SIZE + 1;
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromBytes(randomBytes(size)));

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 시작이 오브젝트 크기 이상이면 416 InvalidRange
			assertS3Error(HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE, MainData.INVALID_RANGE,
					() -> crtGet(crt, g -> g.bucket(bucketName).key(key).range("bytes=" + size + "-")));
		}
	}

	@Test
	@Tag("ParallelGet")
	public void testCrtGetObjectPartNumber() {
		var client = getClient();
		var bucketName = createBucket(client, 22);
		var key = "part-number";
		var size = 2 * PART_SIZE + 100;
		var data = randomBytes(size);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			crtPut(crt, bucketName, key, data);

			// partNumber 를 주면 그 파트만 받는다
			for (var partNumber : List.of(1, 2, 3)) {
				var get = crtGet(crt, g -> g.bucket(bucketName).key(key).partNumber(partNumber));
				var start = (partNumber - 1) * PART_SIZE;
				var end = Math.min(size, partNumber * PART_SIZE);
				assertEquals(3, get.response().partsCount(), "part " + partNumber);
				assertArrayEquals(Arrays.copyOfRange(data, start, end), get.asByteArray(), "part " + partNumber);
			}
		}
	}

	@Test
	@Tag("ParallelGet")
	public void testCrtGetObjectConditional() {
		var client = getClient();
		var bucketName = createBucket(client, 23);
		var key = "conditional";
		var data = randomBytes(2 * PART_SIZE + 1);
		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromBytes(data)).eTag();

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 맞는 If-Match 는 모든 Range 요청에서 통과한다
			assertArrayEquals(data, crtGet(crt, g -> g.bucket(bucketName).key(key).ifMatch(eTag)).asByteArray());

			// 틀린 If-Match 는 412, 맞는 If-None-Match 는 304
			assertS3Error(HttpStatus.SC_PRECONDITION_FAILED, MainData.PRECONDITION_FAILED,
					() -> crtGet(crt, g -> g.bucket(bucketName).key(key).ifMatch("\"bad\"")));
			assertS3Error(HttpStatus.SC_NOT_MODIFIED, null,
					() -> crtGet(crt, g -> g.bucket(bucketName).key(key).ifNoneMatch(eTag)));
		}
	}

	@Test
	@Tag("ERROR")
	public void testCrtGetObjectNotFound() {
		var client = getClient();
		var bucketName = createBucket(client, 24);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
					() -> crtGet(crt, g -> g.bucket(bucketName).key("missing")));
			var missingBucket = getNewBucketNameOnly(24);
			assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
					() -> crtGet(crt, g -> g.bucket(missingBucket).key("missing")));
		}
	}

	// endregion

	// region 자동 멀티파트 조건부 쓰기

	@Test
	@Tag("Conditional")
	public void testCrtPutObjectIfNoneMatch() {
		var client = getClient();
		var bucketName = createBucket(client, 25);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			for (var size : List.of(100, PART_SIZE + 1)) {
				var key = "if-none-match-" + size;
				var data = randomBytes(size);

				// 키가 없으면 If-None-Match:* 업로드가 된다
				crtPut(crt, p -> p.bucket(bucketName).key(key).ifNoneMatch("*"), data);

				// 이미 있으면 412 PreconditionFailed. 자동 멀티파트는 CompleteMultipartUpload 에서 실패하므로
				// AWS 는 200 + 본문 에러로 줄 수 있다
				var e = assertThrows(AwsServiceException.class,
						() -> crtPut(crt, p -> p.bucket(bucketName).key(key).ifNoneMatch("*"), randomBytes(size)));
				assertTrue(e.statusCode() == HttpStatus.SC_PRECONDITION_FAILED || e.statusCode() == HttpStatus.SC_OK,
						key + " " + e.statusCode());
				assertEquals(MainData.PRECONDITION_FAILED, e.awsErrorDetails().errorCode(), key);
				checkContent(client, crt, bucketName, key, data);
			}
		}
	}

	@Test
	@Tag("Conditional")
	public void testCrtPutObjectIfMatch() {
		var client = getClient();
		var bucketName = createBucket(client, 26);
		var eTag = client.putObject(p -> p.bucket(bucketName).key("single"), RequestBody.fromString("old")).eTag();
		client.putObject(p -> p.bucket(bucketName).key("multipart"), RequestBody.fromString("old"));

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 단일 PUT: 틀린 ETag 면 412 이고 내용은 그대로, 맞는 ETag 면 덮어쓴다
			var data = randomBytes(100);
			assertS3Error(HttpStatus.SC_PRECONDITION_FAILED, MainData.PRECONDITION_FAILED,
					() -> crtPut(crt, p -> p.bucket(bucketName).key("single").ifMatch("\"bad\""), data));
			assertArrayEquals("old".getBytes(StandardCharsets.US_ASCII), crtGet(crt, bucketName, "single"));
			crtPut(crt, p -> p.bucket(bucketName).key("single").ifMatch(eTag), data);
			checkContent(client, crt, bucketName, "single", data);

			// 자동 멀티파트: CRT 가 If-Match 를 CreateMultipartUpload 에 붙여서 AWS 는 501 NotImplemented
			assertS3Error(HttpStatus.SC_NOT_IMPLEMENTED, MainData.NOT_IMPLEMENTED,
					() -> crtPut(crt, p -> p.bucket(bucketName).key("multipart").ifMatch("\"bad\""),
							randomBytes(PART_SIZE + 1)));
			assertArrayEquals("old".getBytes(StandardCharsets.US_ASCII), crtGet(crt, bucketName, "multipart"));
		}
	}

	// endregion

	// region 응답 체크섬 검증

	@Test
	@Tag("Checksum")
	public void testCrtGetObjectChecksumSingle() {
		var client = getClient(false, RequestChecksumCalculation.WHEN_SUPPORTED,
				ResponseChecksumValidation.WHEN_SUPPORTED);
		var bucketName = createBucket(client, 27);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE, RequestChecksumCalculation.WHEN_SUPPORTED,
				ResponseChecksumValidation.WHEN_SUPPORTED)) {
			for (var size : List.of(1000, 2 * PART_SIZE + 1)) {
				// 단일 PutObject 로 저장한 FULL_OBJECT 체크섬
				var key = "single-" + size;
				var data = randomBytes(size);
				client.putObject(p -> p.bucket(bucketName).key(key).checksumAlgorithm(ChecksumAlgorithm.CRC32),
						RequestBody.fromBytes(data));

				// ChecksumMode 를 켜고 받아도 내용이 같다 (나눠 받는 크기면 CRT 가 검증을 건너뛸 수 있다)
				var get = crtGet(crt, g -> g.bucket(bucketName).key(key).checksumMode(ChecksumMode.ENABLED));
				assertArrayEquals(data, get.asByteArray(), key);
				if (size < PART_SIZE)
					assertEquals(checksumOf(ChecksumAlgorithm.CRC32, data), get.response().checksumCRC32(), key);
			}
		}
	}

	@Test
	@Tag("Checksum")
	public void testCrtGetObjectChecksumMultipart() {
		var client = getClient();
		var bucketName = createBucket(client, 28);
		var data = randomBytes(2 * PART_SIZE + 1);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE, RequestChecksumCalculation.WHEN_SUPPORTED,
				ResponseChecksumValidation.WHEN_SUPPORTED)) {
			for (var algorithm : List.of(ChecksumAlgorithm.CRC32, ChecksumAlgorithm.CRC64_NVME)) {
				// CRC32 는 COMPOSITE, CRC64NVME 는 FULL_OBJECT 로 저장된다
				var key = "multipart/" + algorithm;
				crtPut(crt, p -> p.bucket(bucketName).key(key).checksumAlgorithm(algorithm), data);

				var get = crtGet(crt, g -> g.bucket(bucketName).key(key).checksumMode(ChecksumMode.ENABLED));
				assertArrayEquals(data, get.asByteArray(), key);

				// 파트 하나만 받으면 파트 체크섬으로 검증된다
				var part = crtGet(crt,
						g -> g.bucket(bucketName).key(key).partNumber(1).checksumMode(ChecksumMode.ENABLED));
				assertArrayEquals(Arrays.copyOfRange(data, 0, PART_SIZE), part.asByteArray(), key);
			}
		}
	}

	// endregion

	// region 멀티파트 복사

	@Test
	@Tag("Copy")
	public void testCrtCopyObjectSmall() {
		var client = getClient();
		var bucketName = createBucket(client, 29);
		var data = randomBytes(PART_SIZE);
		client.putObject(p -> p.bucket(bucketName).key("source").contentType("text/x-source"),
				RequestBody.fromBytes(data));

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 기준값 이하면 CopyObject 한 번으로 복사한다
			var response = crtJoin(crt.copyObject(c -> c.sourceBucket(bucketName).sourceKey("source")
					.destinationBucket(bucketName).destinationKey("target")));
			assertEquals(0, etagParts(response.copyObjectResult().eTag()));
			assertEquals("text/x-source", client.headObject(h -> h.bucket(bucketName).key("target")).contentType());
			checkContent(client, crt, bucketName, "target", data);
		}
	}

	@Test
	@Tag("Copy")
	public void testCrtCopyObjectMultipart() {
		var client = getClient();
		var bucketName = createBucket(client, 30);
		var data = randomBytes(2 * PART_SIZE + 100);
		var metadata = Map.of("x-test", "source");
		client.putObject(p -> p.bucket(bucketName).key("source").metadata(metadata).contentType("text/x-source")
				.cacheControl("max-age=60"), RequestBody.fromBytes(data));

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 기준값을 넘으면 HeadObject 뒤 UploadPartCopy 로 나눠 복사하고, 원본 속성을 그대로 옮긴다
			var response = crtJoin(crt.copyObject(c -> c.sourceBucket(bucketName).sourceKey("source")
					.destinationBucket(bucketName).destinationKey("target")));
			assertEquals(3, etagParts(response.copyObjectResult().eTag()));

			var head = client.headObject(h -> h.bucket(bucketName).key("target"));
			assertEquals(metadata, head.metadata());
			assertEquals("text/x-source", head.contentType());
			assertEquals("max-age=60", head.cacheControl());
			assertEquals(List.of((long) PART_SIZE, (long) PART_SIZE, 100L),
					partSizes(client, bucketName, "target", 3));
			checkContent(client, crt, bucketName, "target", data);
		}
	}

	@Test
	@Tag("Copy")
	public void testCrtCopyObjectReplaceMetadata() {
		var client = getClient();
		var bucketName = createBucket(client, 31);
		var data = randomBytes(PART_SIZE + 1);
		client.putObject(p -> p.bucket(bucketName).key("source").metadata(Map.of("x-test", "source"))
				.contentType("text/x-source"), RequestBody.fromBytes(data));

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// REPLACE 면 요청에 준 속성으로 바뀐다
			crtJoin(crt.copyObject(c -> c.sourceBucket(bucketName).sourceKey("source").destinationBucket(bucketName)
					.destinationKey("target").metadataDirective(MetadataDirective.REPLACE)
					.metadata(Map.of("x-test", "target")).contentType("text/x-target")));

			var head = client.headObject(h -> h.bucket(bucketName).key("target"));
			assertEquals(2, etagParts(head.eTag()));
			assertEquals(Map.of("x-test", "target"), head.metadata());
			assertEquals("text/x-target", head.contentType());
			checkContent(client, crt, bucketName, "target", data);
		}
	}

	@Test
	@Tag("Copy")
	public void testCrtCopyObjectTagging() {
		var client = getClient();
		var bucketName = createBucket(client, 32);
		client.putObject(p -> p.bucket(bucketName).key("source").tagging("a=1"),
				RequestBody.fromBytes(randomBytes(PART_SIZE + 1)));

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 단일 CopyObject 와 달리 멀티파트 복사는 원본 태그를 옮기지 않는다 (AWS 실측)
			crtJoin(crt.copyObject(c -> c.sourceBucket(bucketName).sourceKey("source").destinationBucket(bucketName)
					.destinationKey("copy")));
			var tags = client.getObjectTagging(g -> g.bucket(bucketName).key("copy")).tagSet();
			assertEquals(0, tags.size());

			// REPLACE 면 요청에 준 태그로 바뀐다
			crtJoin(crt.copyObject(c -> c.sourceBucket(bucketName).sourceKey("source").destinationBucket(bucketName)
					.destinationKey("replace").taggingDirective(TaggingDirective.REPLACE).tagging("b=2")));
			tags = client.getObjectTagging(g -> g.bucket(bucketName).key("replace")).tagSet();
			assertEquals(1, tags.size());
			assertEquals("b", tags.get(0).key());
			assertEquals("2", tags.get(0).value());
		}
	}

	@Test
	@Tag("Copy")
	public void testCrtCopyObjectSseC() {
		var client = getClientHttps(false);
		var bucketName = createBucket(client, 33);
		unblockSseC(bucketName);
		var data = randomBytes(2 * PART_SIZE + 1);
		client.putObject(p -> p.bucket(bucketName).key("source").sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM)
				.sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5), RequestBody.fromBytes(data));

		try (var crt = getCrtClientHttps(PART_SIZE, PART_SIZE)) {
			// 원본 키는 HeadObject·UploadPartCopy 마다, 대상 키는 CreateMultipartUpload·UploadPartCopy 마다 붙어야 한다
			crtJoin(crt.copyObject(c -> c.sourceBucket(bucketName).sourceKey("source").destinationBucket(bucketName)
					.destinationKey("target").copySourceSSECustomerAlgorithm(SSE_CUSTOMER_ALGORITHM)
					.copySourceSSECustomerKey(SSE_KEY).copySourceSSECustomerKeyMD5(SSE_KEY_MD5)
					.sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM).sseCustomerKey(SSE_KEY)
					.sseCustomerKeyMD5(SSE_KEY_MD5)));

			var get = crtGet(crt, g -> g.bucket(bucketName).key("target").sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM)
					.sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5));
			assertEquals(3, etagParts(get.response().eTag()));
			assertArrayEquals(data, get.asByteArray());
		}
	}

	@Test
	@Tag("Copy")
	public void testCrtCopyObjectVersion() {
		var client = getClient();
		var bucketName = createBucket(client, 34);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var oldData = randomBytes(PART_SIZE + 1);
		var oldVersion = client.putObject(p -> p.bucket(bucketName).key("source"), RequestBody.fromBytes(oldData))
				.versionId();
		client.putObject(p -> p.bucket(bucketName).key("source"), RequestBody.fromBytes(randomBytes(PART_SIZE + 1)));

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 버전을 지정하면 그 버전을 나눠 복사한다
			crtJoin(crt.copyObject(c -> c.sourceBucket(bucketName).sourceKey("source").sourceVersionId(oldVersion)
					.destinationBucket(bucketName).destinationKey("target")));
			checkContent(client, crt, bucketName, "target", oldData);
		}
	}

	@Test
	@Tag("ERROR")
	public void testCrtCopyObjectNoSuchKey() {
		var client = getClient();
		var bucketName = createBucket(client, 35);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// CRT 는 원본을 HeadObject 로 먼저 보므로 본문 없는 404 가 온다
			assertS3Error(HttpStatus.SC_NOT_FOUND, null, () -> crtJoin(crt.copyObject(c -> c.sourceBucket(bucketName)
					.sourceKey("missing").destinationBucket(bucketName).destinationKey("target"))));
		}
	}

	// endregion

	// region 파일 경로 업·다운로드

	@Test
	@Tag("File")
	public void testCrtPutObjectFromFile() throws IOException {
		var client = getClient();
		var bucketName = createBucket(client, 36);
		var file = Files.createTempFile("crt-put-", ".bin");

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			for (var size : List.of(1000, 2 * PART_SIZE + 1)) {
				var key = "file-" + size;
				var data = randomBytes(size);
				Files.write(file, data);

				// 파일 경로를 주면 CRT 가 파일을 직접 읽어 올린다
				var response = crtJoin(crt.putObject(p -> p.bucket(bucketName).key(key), file));
				assertEquals(size < PART_SIZE ? 0 : 3, etagParts(response.eTag()), key);
				checkContent(client, crt, bucketName, key, data);
			}
		} finally {
			Files.deleteIfExists(file);
		}
	}

	@Test
	@Tag("File")
	public void testCrtGetObjectToFile() throws IOException {
		var client = getClient();
		var bucketName = createBucket(client, 37);
		var dir = Files.createTempDirectory("crt-get-");

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			for (var size : List.of(0, 1000, 2 * PART_SIZE + 1)) {
				var key = "file-" + size;
				var data = randomBytes(size);
				client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromBytes(data));

				// 파일 경로를 주면 CRT 가 받은 파트를 파일에 직접 쓴다
				var file = dir.resolve(key);
				var response = crtJoin(crt.getObject(g -> g.bucket(bucketName).key(key), file));
				assertEquals((long) size, response.contentLength(), key);
				assertArrayEquals(data, Files.readAllBytes(file), key);
			}
		} finally {
			try (var files = Files.list(dir)) {
				for (var file : files.toList())
					Files.deleteIfExists(file);
			}
			Files.deleteIfExists(dir);
		}
	}

	// endregion

	// region 서명 호환

	@Test
	@Tag("Auth")
	public void testCrtAnonymous() {
		var client = getClient();
		var bucketName = createBucket(client, 38, ObjectOwnership.OBJECT_WRITER, null);
		var data = randomBytes(2 * PART_SIZE + 1);
		client.putObject(p -> p.bucket(bucketName).key("public").acl(ObjectCannedACL.PUBLIC_READ),
				RequestBody.fromBytes(data));
		client.putObject(p -> p.bucket(bucketName).key("private"), RequestBody.fromString("private"));

		try (var crt = createCrtClient(config.isSecure, null, PART_SIZE, PART_SIZE,
				RequestChecksumCalculation.WHEN_REQUIRED, ResponseChecksumValidation.WHEN_REQUIRED)) {
			// 서명 없는 요청으로 public-read 오브젝트를 나눠 받는다
			assertArrayEquals(data, crtGet(crt, bucketName, "public"));

			// 비공개 오브젝트 조회와 업로드는 403
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED, () -> crtGet(crt, bucketName, "private"));
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
					() -> crtPut(crt, bucketName, "upload", randomBytes(100)));
		}
	}

	@Test
	@Tag("Auth")
	public void testCrtBadAuth() {
		var client = getClient();
		var bucketName = createObjects(client, 39, "object");

		var badSecret = new UserData();
		badSecret.accessKey = config.mainUser.accessKey;
		badSecret.secretKey = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
		try (var crt = createCrtClient(config.isSecure, badSecret, PART_SIZE, PART_SIZE,
				RequestChecksumCalculation.WHEN_REQUIRED, ResponseChecksumValidation.WHEN_REQUIRED)) {
			// 비밀 키가 틀리면 403 SignatureDoesNotMatch
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.SIGNATURE_DOES_NOT_MATCH,
					() -> crtGet(crt, bucketName, "object"));
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.SIGNATURE_DOES_NOT_MATCH,
					() -> crtPut(crt, bucketName, "upload", randomBytes(100)));
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.SIGNATURE_DOES_NOT_MATCH,
					() -> crtJoin(crt.listObjectsV2(l -> l.bucket(bucketName))));
		}

		var badAccess = new UserData();
		badAccess.accessKey = "AKIAAAAAAAAAAAAAAAAA";
		badAccess.secretKey = config.mainUser.secretKey;
		try (var crt = createCrtClient(config.isSecure, badAccess, PART_SIZE, PART_SIZE,
				RequestChecksumCalculation.WHEN_REQUIRED, ResponseChecksumValidation.WHEN_REQUIRED)) {
			// 접근 키가 없으면 403 InvalidAccessKeyId
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.INVALID_ACCESS_KEY_ID,
					() -> crtGet(crt, bucketName, "object"));
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.INVALID_ACCESS_KEY_ID,
					() -> crtPut(crt, bucketName, "upload", randomBytes(PART_SIZE + 1)));
		}
	}

	@Test
	@Tag("Auth")
	public void testCrtAltUser() {
		var client = getClient();
		var bucketName = createBucket(client, 40, ObjectOwnership.OBJECT_WRITER, null);
		var data = randomBytes(PART_SIZE + 1);
		client.putObject(p -> p.bucket(bucketName).key("private"), RequestBody.fromBytes(data));
		client.putObject(p -> p.bucket(bucketName).key("shared").acl(ObjectCannedACL.AUTHENTICATED_READ),
				RequestBody.fromBytes(data));

		try (var crt = createCrtClient(config.isSecure, config.altUser, PART_SIZE, PART_SIZE,
				RequestChecksumCalculation.WHEN_REQUIRED, ResponseChecksumValidation.WHEN_REQUIRED)) {
			// 다른 사용자는 비공개 오브젝트를 못 받고, authenticated-read 오브젝트는 나눠 받는다
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED, () -> crtGet(crt, bucketName, "private"));
			assertArrayEquals(data, crtGet(crt, bucketName, "shared"));
			// 쓰기 권한이 없는 버킷에 자동 멀티파트 업로드는 CreateMultipartUpload 에서 403
			assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
					() -> crtPut(crt, bucketName, "upload", randomBytes(PART_SIZE + 1)));
		}
	}

	@Test
	@Tag("Auth")
	public void testCrtChecksumRequiredApis() {
		var client = getClient();
		var bucketName = createObjects(client, 41, "a", "b", "c");

		// 체크섬(Content-MD5)이 꼭 있어야 하는 API 도 CRT 가 서명·전송해서 된다
		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			crtJoin(crt.putObjectTagging(p -> p.bucket(bucketName).key("a")
					.tagging(t -> t.tagSet(s -> s.key("k").value("v")))));
			crtJoin(crt.putBucketLifecycleConfiguration(p -> p.bucket(bucketName)
					.lifecycleConfiguration(l -> l.rules(r -> r.id("rule").status(ExpirationStatus.ENABLED)
							.filter(f -> f.prefix("tmp/")).expiration(x -> x.days(1))))));
			var deleted = crtJoin(crt.deleteObjects(d -> d.bucket(bucketName)
					.delete(o -> o.objects(i -> i.key("b"), i -> i.key("c")))));
			assertEquals(2, deleted.deleted().size());

			assertEquals("v", client.getObjectTagging(g -> g.bucket(bucketName).key("a")).tagSet().get(0).value());
			assertEquals(1, client.getBucketLifecycleConfiguration(g -> g.bucket(bucketName)).rules().size());
			assertEquals(List.of("a"), getKeys(client.listObjectsV2(l -> l.bucket(bucketName)).contents()));
		}
	}

	// endregion

	// region 추가 확인

	@Test
	@Tag("Checksum")
	public void testCrtMultipartFullObjectChecksum() {
		var client = getClient();
		var bucketName = createBucket(client, 42);
		var data = randomBytes(2 * PART_SIZE + 1);
		var full = checksumOf(ChecksumAlgorithm.CRC32, data);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 미리 계산한 전체 체크섬을 주면 FULL_OBJECT 로 완료하고 그 값을 저장한다
			crtPut(crt, p -> p.bucket(bucketName).key("full").checksumCRC32(full), data);
			var head = client.headObject(h -> h.bucket(bucketName).key("full").checksumMode(ChecksumMode.ENABLED));
			assertEquals(ChecksumType.FULL_OBJECT, head.checksumType());
			assertEquals(full, head.checksumCRC32());

			// 값이 틀리면 업로드가 실패하고 오브젝트가 생기지 않는다
			var wrong = checksumOf(ChecksumAlgorithm.CRC32, randomBytes(10));
			var e = assertThrows(AwsServiceException.class,
					() -> crtPut(crt, p -> p.bucket(bucketName).key("wrong").checksumCRC32(wrong), data));
			assertEquals(HttpStatus.SC_BAD_REQUEST, e.statusCode());
			assertS3Error(HttpStatus.SC_NOT_FOUND, null, () -> client.headObject(h -> h.bucket(bucketName).key("wrong")));
		}
	}

	@Test
	@Tag("Versioning")
	public void testCrtMultipartVersioning() {
		var client = getClient();
		var bucketName = createBucket(client, 43);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var key = "versioned";
		var first = randomBytes(PART_SIZE + 1);
		var second = randomBytes(100);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 자동 멀티파트와 단일 PUT 모두 응답에 버전 ID 가 온다
			var firstVersion = crtPut(crt, bucketName, key, first).versionId();
			var secondVersion = crtPut(crt, bucketName, key, second).versionId();
			assertTrue(firstVersion != null && secondVersion != null && !firstVersion.equals(secondVersion),
					firstVersion + " / " + secondVersion);

			var versions = client.listObjectVersions(l -> l.bucket(bucketName)).versions();
			assertEquals(List.of(secondVersion, firstVersion), versions.stream().map(v -> v.versionId()).toList());
			assertArrayEquals(first, crtGet(crt, g -> g.bucket(bucketName).key(key).versionId(firstVersion))
					.asByteArray());
			assertArrayEquals(second, crtGet(crt, bucketName, key));
		}
	}

	@Test
	@Tag("ParallelGet")
	public void testCrtGetObjectSseCRange() {
		var client = getClientHttps(false);
		var bucketName = createBucket(client, 44);
		unblockSseC(bucketName);
		var key = "sse-c-range";
		var size = 3 * PART_SIZE + 1000;
		var data = randomBytes(size);
		client.putObject(p -> p.bucket(bucketName).key(key).sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM)
				.sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5), RequestBody.fromBytes(data));

		try (var crt = getCrtClientHttps(PART_SIZE, PART_SIZE)) {
			// 여러 파트에 걸친 사용자 Range 를 나눠 받을 때도 Range 요청마다 SSE-C 헤더가 붙어야 한다
			var start = PART_SIZE - 10;
			var end = 2 * PART_SIZE + 10;
			var get = crtGet(crt, g -> g.bucket(bucketName).key(key).range("bytes=" + start + "-" + end)
					.sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM).sseCustomerKey(SSE_KEY)
					.sseCustomerKeyMD5(SSE_KEY_MD5));
			assertEquals(String.format("bytes %d-%d/%d", start, end, size), get.response().contentRange());
			assertArrayEquals(Arrays.copyOfRange(data, start, end + 1), get.asByteArray());
		}
	}

	@Test
	@Tag("Checksum")
	public void testCrtPutObjectTrailerOnly() {
		var client = getClient();
		var bucketName = createBucket(client, 45);
		var data = randomBytes(1000);
		var expected = checksumOf(ChecksumAlgorithm.CRC32, data);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE, RequestChecksumCalculation.WHEN_SUPPORTED,
				ResponseChecksumValidation.WHEN_SUPPORTED)) {
			// 알고리즘을 주면 x-amz-sdk-checksum-algorithm 과 x-amz-trailer 가 함께 간다
			crtPut(crt, p -> p.bucket(bucketName).key("with-header").checksumAlgorithm(ChecksumAlgorithm.CRC32), data);
			// 기본값이면 x-amz-trailer 만 간다. 서버는 트레일러만 보고도 체크섬을 저장해야 한다
			crtPut(crt, bucketName, "trailer-only", data);
		}
		for (var key : List.of("with-header", "trailer-only")) {
			var head = client.headObject(h -> h.bucket(bucketName).key(key).checksumMode(ChecksumMode.ENABLED));
			assertEquals(expected, head.checksumCRC32(), key);
			assertEquals(ChecksumType.FULL_OBJECT, head.checksumType(), key);
		}
	}

	// endregion

	// region 보강

	/** limit 바이트까지 내보낸 뒤 에러를 내는 본문. 길이는 total 로 알린다 */
	static AsyncRequestBody failingBody(long total, long limit) {
		return new AsyncRequestBody() {
			@Override
			public Optional<Long> contentLength() {
				return Optional.of(total);
			}

			@Override
			public void subscribe(Subscriber<? super ByteBuffer> subscriber) {
				subscriber.onSubscribe(new Subscription() {
					long sent = 0;
					boolean done = false;

					@Override
					public synchronized void request(long n) {
						for (var i = 0L; i < n && !done; i++) {
							if (sent >= limit) {
								done = true;
								subscriber.onError(new IOException("body failed at " + sent));
								return;
							}
							var size = (int) Math.min(64 * MainData.KB, limit - sent);
							sent += size;
							subscriber.onNext(ByteBuffer.wrap(randomBytes(size)));
						}
					}

					@Override
					public synchronized void cancel() {
						done = true;
					}
				});
			}
		};
	}

	@Test
	@Tag("AutoMultipart")
	public void testCrtMultipartAbortOnFailure() {
		var client = getClient();
		var bucketName = createBucket(client, 46);
		var key = "abort";

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 12 MiB 라고 알리고 7 MiB 지점에서 본문이 실패하면 업로드가 실패한다
			// 서버 거부가 아니라 본문 실패로 끝나야 한다. CRT 는 본문 실패를 원인 없이
			// "A callback has reported failure" 클라이언트 예외로 알린다 (AWS 실측)
			var e = assertThrows(SdkClientException.class, () -> crtJoin(crt.putObject(p -> p.bucket(bucketName).key(key),
					failingBody(2L * PART_SIZE + 2 * MainData.MB, PART_SIZE + 2L * MainData.MB))));
			assertTrue(e.getMessage().contains("A callback has reported failure"), e.toString());
		}

		// CRT 가 AbortMultipartUpload 로 정리해 남은 업로드와 오브젝트가 없다
		var uploads = client.listMultipartUploads(l -> l.bucket(bucketName)).uploads();
		for (var i = 0; i < 5 && !uploads.isEmpty(); i++) {
			delay(1000);
			uploads = client.listMultipartUploads(l -> l.bucket(bucketName)).uploads();
		}
		assertEquals(List.of(), uploads.stream().map(u -> u.key()).toList());
		assertS3Error(HttpStatus.SC_NOT_FOUND, null, () -> client.headObject(h -> h.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("AutoMultipart")
	public void testCrtPutObjectContentMd5() {
		var client = getClient();
		var bucketName = createBucket(client, 48);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 단일 PUT: 맞는 Content-MD5 는 저장, 틀리면 400 BadDigest
			var small = randomBytes(100);
			crtPut(crt, p -> p.bucket(bucketName).key("single").contentMD5(md5Base64(small)), small);
			checkContent(client, crt, bucketName, "single", small);
			assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.BAD_DIGEST, () -> crtPut(crt,
					p -> p.bucket(bucketName).key("single-bad").contentMD5(md5Base64(randomBytes(10))), small));

			// 자동 멀티파트: 오브젝트 전체의 Content-MD5 를 줘도 업로드된다
			var large = randomBytes(PART_SIZE + 1);
			crtPut(crt, p -> p.bucket(bucketName).key("multipart").contentMD5(md5Base64(large)), large);
			checkContent(client, crt, bucketName, "multipart", large);
		}
	}

	static String md5Base64(byte[] data) {
		try {
			return Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(data));
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException(e);
		}
	}

	@Test
	@Tag("ParallelGet")
	public void testCrtGetObjectResponseOverride() {
		var client = getClient();
		var bucketName = createBucket(client, 49);

		try (var crt = getCrtClient(PART_SIZE, PART_SIZE)) {
			// 나눠 받는 크기여도 response-* 덮어쓰기가 최종 응답에 반영된다
			for (var size : List.of(100, 2 * PART_SIZE + 1)) {
				var key = "override-" + size;
				var data = randomBytes(size);
				client.putObject(p -> p.bucket(bucketName).key(key).contentType("text/plain"),
						RequestBody.fromBytes(data));

				var get = crtGet(crt, g -> g.bucket(bucketName).key(key).responseContentType("text/x-override")
						.responseContentDisposition("attachment; filename=override.bin")
						.responseCacheControl("no-cache").responseContentLanguage("ko-KR"));
				assertEquals("text/x-override", get.response().contentType(), key);
				assertEquals("attachment; filename=override.bin", get.response().contentDisposition(), key);
				assertEquals("no-cache", get.response().cacheControl(), key);
				assertEquals("ko-KR", get.response().contentLanguage(), key);
				assertArrayEquals(data, get.asByteArray(), key);
			}
		}
	}

	// endregion
}
