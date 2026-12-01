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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

import org.apache.hc.core5.http.HttpStatus;
import org.example.Data.MainData;
import org.example.Utility.CheckSum;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.ChecksumMode;
import software.amazon.awssdk.services.s3.model.ChecksumType;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.ObjectCannedACL;
import software.amazon.awssdk.services.s3.model.ObjectLockLegalHoldStatus;
import software.amazon.awssdk.services.s3.model.ObjectLockMode;
import software.amazon.awssdk.services.s3.model.ObjectOwnership;
import software.amazon.awssdk.services.s3.model.Permission;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.Type;
import software.amazon.awssdk.transfer.s3.S3TransferManager;

/**
 * 고수준 전송 도구(S3TransferManager)의 자동 멀티파트 업로드·병렬 다운로드를 검증한다.
 * 기준 구성은 CRT 가 아닌 Java 멀티파트 클라이언트(S3AsyncClient.builder().multipartEnabled(true))다.
 * .NET TransferUtility, Python s3transfer, Go transfermanager 와 1:1 로 맞춘다.
 * - 멀티파트 시작 기준값과 파트 분할
 * - 자동 멀티파트에 요청 헤더(메타데이터·태그·ACL·암호화·Object Lock)가 전달되는지
 * - 체크섬 기본값과 알고리즘 지정
 * - 파일 다운로드와 SSE-C, 실패 시 멀티파트 업로드 정리
 * 기준값·파트 크기·동시 수는 언어별 기본값이 달라서 모든 테스트에서 직접 지정한다.
 * 준비와 검증은 기존 동기 클라이언트로 하고, 검증 대상 호출만 전송 도구로 한다.
 */
public class Transfer extends TestBase {
	/** 멀티파트 시작 기준값 */
	static final int THRESHOLD = 8 * MainData.MB;
	/** 파트 크기. KSAN·AWS 의 최소 파트 크기 */
	static final int PART_SIZE = 5 * MainData.MB;
	/** 동시에 보내는 파트 요청 수 */
	static final int CONCURRENCY = 4;
	/** 5 + 5 + 2 MiB 로 나뉘어 마지막 파트가 짧은 크기 */
	static final int MULTIPART_SIZE = 12 * MainData.MB;

	// region helpers

	/** 전송 도구와 그 아래 멀티파트 클라이언트를 함께 닫는다 */
	record Tm(S3AsyncClient client, S3TransferManager manager) implements AutoCloseable {
		@Override
		public void close() {
			manager.close();
			client.close();
		}
	}

	Tm createTransfer(boolean isSecure) {
		var client = createMultipartClient(isSecure, config.mainUser, THRESHOLD, PART_SIZE, CONCURRENCY,
				RequestChecksumCalculation.WHEN_SUPPORTED, ResponseChecksumValidation.WHEN_SUPPORTED);
		return new Tm(client, S3TransferManager.builder().s3Client(client).build());
	}

	Tm getTransfer() {
		return createTransfer(config.isSecure);
	}

	Tm getTransferHttps() {
		return createTransfer(true);
	}

	static PutObjectResponse upload(Tm tm, Consumer<PutObjectRequest.Builder> request, AsyncRequestBody body) {
		return crtJoin(tm.manager().upload(u -> u.putObjectRequest(request).requestBody(body)).completionFuture())
				.response();
	}

	static PutObjectResponse upload(Tm tm, Consumer<PutObjectRequest.Builder> request, byte[] data) {
		return upload(tm, request, AsyncRequestBody.fromBytes(data));
	}

	static PutObjectResponse upload(Tm tm, String bucketName, String key, byte[] data) {
		return upload(tm, p -> p.bucket(bucketName).key(key), data);
	}

	/** 전송 도구로 임시 파일에 받아 내용을 돌려준다 */
	static byte[] download(Tm tm, Consumer<GetObjectRequest.Builder> request) {
		try {
			var path = Files.createTempFile("transfer", ".bin");
			try {
				crtJoin(tm.manager().downloadFile(d -> d.getObjectRequest(request).destination(path))
						.completionFuture());
				return Files.readAllBytes(path);
			} finally {
				Files.deleteIfExists(path);
			}
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	static byte[] download(Tm tm, String bucketName, String key) {
		return download(tm, g -> g.bucket(bucketName).key(key));
	}

	static void checkContent(S3Client client, String bucketName, String key, byte[] data) {
		assertArrayEquals(data, client.getObjectAsBytes(g -> g.bucket(bucketName).key(key)).asByteArray(), key);
	}

	/** 업로드가 기대한 파트 수·파트 크기로 나뉘었는지 확인한다. 파트 크기가 비어 있으면 단일 PUT 이다 */
	static void checkParts(S3Client client, String bucketName, String key, PutObjectResponse response,
			List<Long> partSizes) {
		var partCount = partSizes.size();
		assertEquals(partCount, Crt.etagParts(response.eTag()), key);
		var head = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(response.eTag(), head.eTag(), key);
		if (partCount > 0)
			assertEquals(partSizes, Crt.partSizes(client, bucketName, key, partCount), key);
	}

	/** 동기 클라이언트로 파트 크기대로 멀티파트 업로드한다 (다운로드 테스트 준비용) */
	static void putMultipart(S3Client client, String bucketName, String key, byte[] data, boolean sseC) {
		var upload = client.createMultipartUpload(c -> {
			c.bucket(bucketName).key(key);
			if (sseC)
				c.sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM).sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5);
		});
		var parts = new ArrayList<CompletedPart>();
		for (var offset = 0; offset < data.length; offset += PART_SIZE) {
			var partNumber = parts.size() + 1;
			var part = Arrays.copyOfRange(data, offset, Math.min(data.length, offset + PART_SIZE));
			var response = client.uploadPart(u -> {
				u.bucket(bucketName).key(key).uploadId(upload.uploadId()).partNumber(partNumber);
				if (sseC)
					u.sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM).sseCustomerKey(SSE_KEY)
							.sseCustomerKeyMD5(SSE_KEY_MD5);
			}, RequestBody.fromBytes(part));
			parts.add(CompletedPart.builder().partNumber(partNumber).eTag(response.eTag()).build());
		}
		client.completeMultipartUpload(c -> {
			c.bucket(bucketName).key(key).uploadId(upload.uploadId()).multipartUpload(m -> m.parts(parts));
			if (sseC)
				c.sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM).sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5);
		});
	}

	/** 정해진 위치까지 읽으면 IOException 을 던지는 입력 스트림 */
	static class FailingInputStream extends InputStream {
		final byte[] data;
		final int failAt;
		int pos;

		FailingInputStream(byte[] data, int failAt) {
			this.data = data;
			this.failAt = failAt;
		}

		@Override
		public int read(byte[] b, int off, int len) throws IOException {
			if (pos >= failAt)
				throw new IOException("upload source failed at " + pos);
			var count = Math.min(len, failAt - pos);
			System.arraycopy(data, pos, b, off, count);
			pos += count;
			return count;
		}

		@Override
		public int read() throws IOException {
			if (pos >= failAt)
				throw new IOException("upload source failed at " + pos);
			return data[pos++] & 0xff;
		}
	}

	// endregion

	// region 멀티파트 시작 기준·파트 분할

	@Test
	@Tag("AutoMultipart")
	public void testTransferUploadBelowThreshold() {
		var client = getClient();
		var bucketName = createBucket(client, 1);
		var key = "below";
		var data = Crt.randomBytes(THRESHOLD - 1);

		try (var tm = getTransfer()) {
			// 기준값보다 작으면 단일 PutObject 로 올라간다
			var response = upload(tm, bucketName, key, data);
			checkParts(client, bucketName, key, response, List.of());
			checkContent(client, bucketName, key, data);
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testTransferUploadAtThreshold() {
		var client = getClient();
		var bucketName = createBucket(client, 2);
		var key = "at";
		var data = Crt.randomBytes(THRESHOLD);

		try (var tm = getTransfer()) {
			// Java 멀티파트 클라이언트는 기준값과 같으면 단일 PutObject 로 올린다 (AWS 실측. 넘어야 나뉜다).
			// Python·Go 는 기준값과 같으면 멀티파트(5 + 3 MiB)로 올린다
			var response = upload(tm, bucketName, key, data);
			checkParts(client, bucketName, key, response, List.of());
			checkContent(client, bucketName, key, data);
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testTransferUploadAboveThreshold() {
		var client = getClient();
		var bucketName = createBucket(client, 3);
		var key = "above";
		var data = Crt.randomBytes(THRESHOLD + 1);

		try (var tm = getTransfer()) {
			var response = upload(tm, bucketName, key, data);
			checkParts(client, bucketName, key, response,
					List.of((long) PART_SIZE, (long) (THRESHOLD + 1 - PART_SIZE)));
			checkContent(client, bucketName, key, data);
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testTransferUploadLastPartShort() {
		var client = getClient();
		var bucketName = createBucket(client, 4);
		var key = "short";
		var data = Crt.randomBytes(MULTIPART_SIZE);

		try (var tm = getTransfer()) {
			// 파트 크기의 배수가 아니면 마지막 파트만 짧다
			var response = upload(tm, bucketName, key, data);
			checkParts(client, bucketName, key, response,
					List.of((long) PART_SIZE, (long) PART_SIZE, (long) (MULTIPART_SIZE - 2 * PART_SIZE)));
			checkContent(client, bucketName, key, data);
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testTransferUploadPartSizeMultiple() {
		var client = getClient();
		var bucketName = createBucket(client, 5);
		var key = "multiple";
		var data = Crt.randomBytes(3 * PART_SIZE);

		try (var tm = getTransfer()) {
			// 파트 크기의 배수면 모든 파트 크기가 같다
			var response = upload(tm, bucketName, key, data);
			checkParts(client, bucketName, key, response,
					List.of((long) PART_SIZE, (long) PART_SIZE, (long) PART_SIZE));
			checkContent(client, bucketName, key, data);
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testTransferUploadEmpty() {
		var client = getClient();
		var bucketName = createBucket(client, 6);
		var key = "empty";

		try (var tm = getTransfer()) {
			var response = upload(tm, bucketName, key, new byte[0]);
			checkParts(client, bucketName, key, response, List.of());
			assertEquals(0L, client.headObject(h -> h.bucket(bucketName).key(key)).contentLength());
		}
	}

	@Test
	@Tag("ERROR")
	public void testTransferUploadNoSuchBucket() {
		var bucketName = getNewBucketNameOnly(7);

		try (var tm = getTransfer()) {
			// 단일 PutObject 와 멀티파트(CreateMultipartUpload) 모두 404 NoSuchBucket
			assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
					() -> upload(tm, bucketName, "single", Crt.randomBytes(100)));
			assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
					() -> upload(tm, bucketName, "multipart", Crt.randomBytes(THRESHOLD + 1)));
		}
	}

	@Test
	@Tag("AutoMultipart")
	public void testTransferUploadStream() {
		var client = getClient();
		var bucketName = createBucket(client, 8);
		var key = "stream";
		var data = Crt.randomBytes(MULTIPART_SIZE);

		try (var tm = getTransfer()) {
			// 길이를 모르는 본문도 파트 크기로 나눠 올린다
			var body = AsyncRequestBody.fromPublisher(AsyncRequestBody.fromBytes(data));
			assertTrue(body.contentLength().isEmpty());
			var response = upload(tm, p -> p.bucket(bucketName).key(key), body);
			checkParts(client, bucketName, key, response,
					List.of((long) PART_SIZE, (long) PART_SIZE, (long) (MULTIPART_SIZE - 2 * PART_SIZE)));
			checkContent(client, bucketName, key, data);
		}
	}

	// endregion

	// region 헤더 전달

	@Test
	@Tag("Header")
	public void testTransferUploadMetadata() {
		var client = getClient();
		var bucketName = createBucket(client, 9);
		var key = "metadata";
		var data = Crt.randomBytes(MULTIPART_SIZE);
		var metadata = Map.of("x-test-a", "value-a", "x-test-b", "value-b");

		try (var tm = getTransfer()) {
			var response = upload(tm, p -> p.bucket(bucketName).key(key).metadata(metadata)
					.contentType("text/x-transfer").cacheControl("max-age=60").contentDisposition("attachment"),
					data);
			assertEquals(3, Crt.etagParts(response.eTag()));

			// CreateMultipartUpload 로 넘어간 헤더가 최종 오브젝트에 남는다
			var head = client.headObject(h -> h.bucket(bucketName).key(key));
			assertEquals(metadata, head.metadata());
			assertEquals("text/x-transfer", head.contentType());
			assertEquals("max-age=60", head.cacheControl());
			assertEquals("attachment", head.contentDisposition());
		}
	}

	@Test
	@Tag("Header")
	public void testTransferUploadTagging() {
		var client = getClient();
		var bucketName = createBucket(client, 10);
		var key = "tagging";

		try (var tm = getTransfer()) {
			var response = upload(tm, p -> p.bucket(bucketName).key(key).tagging("a=1&b=2"),
					Crt.randomBytes(MULTIPART_SIZE));
			assertEquals(3, Crt.etagParts(response.eTag()));

			var tags = client.getObjectTagging(g -> g.bucket(bucketName).key(key)).tagSet();
			assertEquals(2, tags.size());
			assertEquals(Map.of("a", "1", "b", "2"),
					Map.of(tags.get(0).key(), tags.get(0).value(), tags.get(1).key(), tags.get(1).value()));
		}
	}

	@Test
	@Tag("Header")
	public void testTransferUploadAcl() {
		var client = getClient();
		var bucketName = createBucket(client, 11, ObjectOwnership.OBJECT_WRITER, null);
		var key = "acl";
		var data = Crt.randomBytes(MULTIPART_SIZE);

		try (var tm = getTransfer()) {
			var response = upload(tm, p -> p.bucket(bucketName).key(key).acl(ObjectCannedACL.PUBLIC_READ), data);
			assertEquals(3, Crt.etagParts(response.eTag()));

			// public-read 가 CreateMultipartUpload 로 넘어가 AllUsers READ 가 붙는다
			var grants = client.getObjectAcl(g -> g.bucket(bucketName).key(key)).grants();
			assertTrue(grants.stream().anyMatch(g -> g.grantee().type() == Type.GROUP
					&& MainData.ALL_USERS.equals(g.grantee().uri())
					&& g.permission() == Permission.READ), grants.toString());
			checkContent(getPublicClient(), bucketName, key, data);
		}
	}

	@Test
	@Tag("Header")
	public void testTransferUploadSseS3() {
		var client = getClient();
		var bucketName = createBucket(client, 12);
		var key = "sse-s3";
		var data = Crt.randomBytes(MULTIPART_SIZE);

		try (var tm = getTransfer()) {
			var response = upload(tm,
					p -> p.bucket(bucketName).key(key).serverSideEncryption(ServerSideEncryption.AES256), data);
			assertEquals(3, Crt.etagParts(response.eTag()));

			var head = client.headObject(h -> h.bucket(bucketName).key(key));
			assertEquals(ServerSideEncryption.AES256, head.serverSideEncryption());
			checkContent(client, bucketName, key, data);
		}
	}

	@Test
	@Tag("Header")
	public void testTransferUploadSseC() {
		var client = getClientHttps(false);
		var bucketName = createBucket(client, 13);
		unblockSseC(bucketName);
		var key = "sse-c";
		var data = Crt.randomBytes(MULTIPART_SIZE);

		try (var tm = getTransferHttps()) {
			// SSE-C 헤더는 CreateMultipartUpload 뿐 아니라 UploadPart·CompleteMultipartUpload 에도 붙어야 한다
			var response = upload(tm, p -> p.bucket(bucketName).key(key).sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM)
					.sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5), data);
			assertEquals(3, Crt.etagParts(response.eTag()));

			var get = client.getObjectAsBytes(g -> g.bucket(bucketName).key(key)
					.sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM).sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5));
			assertEquals(SSE_CUSTOMER_ALGORITHM, get.response().sseCustomerAlgorithm());
			assertArrayEquals(data, get.asByteArray());

			// 키 없이 받으면 400
			assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_REQUEST,
					() -> client.getObjectAsBytes(g -> g.bucket(bucketName).key(key)));
		}
	}

	@Test
	@Tag("Header")
	public void testTransferUploadObjectLock() {
		var client = getClient();
		var bucketName = getNewBucketName(14);
		client.createBucket(c -> c.bucket(bucketName).objectLockEnabledForBucket(true));
		var key = "lock";
		var retainUntil = getExpiredDate(1);

		try (var tm = getTransfer()) {
			var response = upload(tm, p -> p.bucket(bucketName).key(key).objectLockMode(ObjectLockMode.GOVERNANCE)
					.objectLockRetainUntilDate(retainUntil).objectLockLegalHoldStatus(ObjectLockLegalHoldStatus.ON),
					Crt.randomBytes(MULTIPART_SIZE));
			assertEquals(3, Crt.etagParts(response.eTag()));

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

	// region 체크섬

	@Test
	@Tag("Checksum")
	public void testTransferUploadChecksumDefault() {
		var client = getClient();
		var bucketName = createBucket(client, 16);
		var single = Crt.randomBytes(THRESHOLD - 1);
		var multipart = Crt.randomBytes(MULTIPART_SIZE);

		try (var tm = getTransfer()) {
			// 알고리즘을 주지 않아도 CRC32 로 올라간다
			upload(tm, bucketName, "single", single);
			var head = client.headObject(h -> h.bucket(bucketName).key("single").checksumMode(ChecksumMode.ENABLED));
			assertEquals(Crt.checksumOf(ChecksumAlgorithm.CRC32, single), head.checksumCRC32());
			assertEquals(ChecksumType.FULL_OBJECT, head.checksumType());

			// 멀티파트는 파트별 CRC32 를 모아 COMPOSITE 로 완료한다
			upload(tm, bucketName, "multipart", multipart);
			head = client.headObject(h -> h.bucket(bucketName).key("multipart").checksumMode(ChecksumMode.ENABLED));
			assertEquals(ChecksumType.COMPOSITE, head.checksumType());
			assertEquals(Crt.compositeChecksum(ChecksumAlgorithm.CRC32, multipart, PART_SIZE), head.checksumCRC32());
		}
	}

	@Test
	@Tag("Checksum")
	public void testTransferUploadChecksumAlgorithm() {
		var client = getClient();
		var bucketName = createBucket(client, 17);
		var data = Crt.randomBytes(MULTIPART_SIZE);

		try (var tm = getTransfer()) {
			for (var algorithm : Crt.CRT_ALGORITHMS) {
				var key = "multipart/" + algorithm;
				var response = upload(tm, p -> p.bucket(bucketName).key(key).checksumAlgorithm(algorithm), data);
				assertEquals(3, Crt.etagParts(response.eTag()), key);

				// COMPOSITE 를 지원하지 않는 CRC64NVME 만 FULL_OBJECT 로 완료한다
				var head = client.headObject(h -> h.bucket(bucketName).key(key).checksumMode(ChecksumMode.ENABLED));
				if (algorithm == ChecksumAlgorithm.CRC64_NVME) {
					assertEquals(ChecksumType.FULL_OBJECT, head.checksumType(), key);
					assertEquals(Crt.checksumOf(algorithm, data), CheckSum.getChecksum(head, algorithm), key);
				} else {
					assertEquals(ChecksumType.COMPOSITE, head.checksumType(), key);
					assertEquals(Crt.compositeChecksum(algorithm, data, PART_SIZE),
							CheckSum.getChecksum(head, algorithm), key);
				}
			}
		}
	}

	// endregion

	// region 다운로드

	@Test
	@Tag("Download")
	public void testTransferDownloadSizes() {
		var client = getClient();
		var bucketName = createBucket(client, 18);
		var sizes = List.of(0, 1, PART_SIZE - 1, PART_SIZE, PART_SIZE + 1, MULTIPART_SIZE);

		try (var tm = getTransfer()) {
			// 단일 PutObject 로 올린 오브젝트를 크기별로 받는다
			for (var size : sizes) {
				var key = "size-" + size;
				var data = Crt.randomBytes(size);
				client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromBytes(data));
				assertArrayEquals(data, download(tm, bucketName, key), key);
			}
		}
	}

	@Test
	@Tag("Download")
	public void testTransferDownloadMultipartObject() {
		var client = getClient();
		var bucketName = createBucket(client, 19);
		var key = "multipart";
		var data = Crt.randomBytes(MULTIPART_SIZE);
		putMultipart(client, bucketName, key, data, false);
		assertEquals(3, client.headObject(h -> h.bucket(bucketName).key(key).partNumber(1)).partsCount());

		try (var tm = getTransfer()) {
			// 멀티파트 오브젝트는 파트 단위로 나눠 받는다
			assertArrayEquals(data, download(tm, bucketName, key));
		}
	}

	@Test
	@Tag("Download")
	@Disabled("Java 멀티파트 클라이언트는 멀티파트 오브젝트만 partNumber 로 나눠 받고 Range 로 나누지 않는다")
	public void testTransferDownloadRangeParallel() {
		// 단일 PutObject 로 올린 12 MiB 오브젝트를 파트 크기 단위 Range 요청으로 나눠 받는 테스트.
		// .NET(RANGE)·Python·Go(GetObjectRanges) 에서만 실행한다.
	}

	@Test
	@Tag("ERROR")
	public void testTransferDownloadNotFound() {
		var client = getClient();
		var bucketName = createBucket(client, 21);

		try (var tm = getTransfer()) {
			assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY, () -> download(tm, bucketName, "missing"));
		}
	}

	@Test
	@Tag("Download")
	public void testTransferDownloadSseC() {
		var client = getClientHttps(false);
		var bucketName = createBucket(client, 22);
		unblockSseC(bucketName);
		var key = "sse-c";
		var data = Crt.randomBytes(MULTIPART_SIZE);
		putMultipart(client, bucketName, key, data, true);

		try (var tm = getTransferHttps()) {
			// 파트 요청마다 SSE-C 헤더를 붙여야 받을 수 있다
			assertArrayEquals(data, download(tm, g -> g.bucket(bucketName).key(key)
					.sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM).sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5)));
		}
	}

	// endregion

	// region 실패 정리

	@Test
	@Tag("Abort")
	public void testTransferUploadAbortOnFailure() {
		var client = getClient();
		var bucketName = createBucket(client, 23);
		var key = "abort";
		var data = Crt.randomBytes(MULTIPART_SIZE);
		var executor = Executors.newSingleThreadExecutor();

		try (var tm = getTransfer()) {
			// 7 MiB 지점에서 읽기가 실패하는 본문. 두 번째 파트를 만드는 중에 실패한다
			var body = AsyncRequestBody.fromInputStream(new FailingInputStream(data, 7 * MainData.MB),
					(long) data.length, executor);
			assertThrows(Exception.class, () -> upload(tm, p -> p.bucket(bucketName).key(key), body));
		} finally {
			executor.shutdownNow();
		}

		// Java 멀티파트 클라이언트는 본문 읽기가 실패하면 AbortMultipartUpload 를 보내지 않는다 (AWS 실측).
		// .NET·Python·Go 는 중단해서 업로드가 남지 않는다. 남은 업로드는 정리 단계에서 지운다
		var uploads = client.listMultipartUploads(l -> l.bucket(bucketName)).uploads();
		assertEquals(1, uploads.size());
		assertEquals(key, uploads.get(0).key());
		assertS3Error(HttpStatus.SC_NOT_FOUND, null, () -> client.headObject(h -> h.bucket(bucketName).key(key)));
	}

	// endregion
}
