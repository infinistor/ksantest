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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletionException;

import org.apache.hc.core5.http.HttpStatus;
import org.example.Data.MainData;
import org.example.Utility.CheckSum;
import org.example.Utility.Utils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.ChecksumMode;
import software.amazon.awssdk.services.s3.model.ChecksumType;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.ObjectAttributes;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.StorageClass;
import java.util.List;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

public class GetObjectAttributes extends TestBase {
	/**
	 * 기본 GetObjectAttributes 테스트
	 * 모든 속성을 요청하고 응답이 올바른지 확인
	 */
	@Test
	@Tag("Basic")
	public void testGetObjectAttributesBasic() {
		var client = getClient();
		var bucketName = createBucket(client, 1);
		var key = "testGetObjectAttributesBasic";

		// 객체 생성
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		// GetObjectAttributes 요청
		var response = client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE,
						ObjectAttributes.STORAGE_CLASS,
						ObjectAttributes.E_TAG));

		// 응답 검증
		assertNotNull(response);
		assertEquals(key.length(), response.objectSize());
		assertEquals(StorageClass.STANDARD, response.storageClass());
		assertNotNull(response.eTag());
	}

	/**
	 * 특정 속성만 요청하는 테스트
	 */
	@Test
	@Tag("SpecificAttributes")
	public void testGetObjectAttributesSpecificAttributes() {
		var client = getClient();
		var bucketName = createBucket(client, 2);
		var key = "testGetObjectAttributesSpecificAttributes";

		// 객체 생성
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		// ObjectSize만 요청
		var sizeResponse = client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE));

		assertNotNull(sizeResponse);
		assertEquals(key.length(), sizeResponse.objectSize());
		// 요청하지 않은 속성은 null이어야 함
		assertEquals(null, sizeResponse.checksum());

		// ETag만 요청
		var etagResponse = client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.objectAttributes(ObjectAttributes.E_TAG));

		assertNotNull(etagResponse);
		assertNotNull(etagResponse.eTag());
		// 요청하지 않은 속성은 null이어야 함
		assertEquals(null, etagResponse.objectSize());
	}

	/**
	 * 멀티파트 업로드된 객체에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("Multipart")
	public void testGetObjectAttributesMultipart() {
		var client = getClient();
		var bucketName = createBucket(client, 3);
		var key = "testGetObjectAttributesMultipart";
		var size = 10 * MainData.MB;

		// 멀티파트 업로드 설정
		var uploadData = setupMultipartUpload(client, bucketName, key, size);
		client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadData.uploadId)
				.multipartUpload(p -> p.parts(uploadData.parts)));

		// GetObjectAttributes 요청 (ObjectParts 포함)
		var response = client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE,
						ObjectAttributes.STORAGE_CLASS,
						ObjectAttributes.E_TAG,
						ObjectAttributes.OBJECT_PARTS));

		// 응답 검증
		assertNotNull(response);
		assertEquals(size, response.objectSize());
		assertEquals(StorageClass.STANDARD, response.storageClass());
		assertNotNull(response.eTag());

		// 멀티파트 정보 검증
		assertNotNull(response.objectParts());
		assertTrue(response.objectParts().totalPartsCount() > 0);
		assertEquals(uploadData.parts.size(), response.objectParts().totalPartsCount());
	}

	/**
	 * 체크섬 알고리즘을 사용한 객체에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("Checksum")
	public void testGetObjectAttributesWithChecksum() {
		var client = getClient();
		var bucketName = createBucket(client, 4);
		var key = "testGetObjectAttributesWithChecksum";
		var checksumAlgorithm = ChecksumAlgorithm.SHA256;

		// 체크섬 알고리즘을 사용하여 객체 생성
		client.putObject(p -> p
				.bucket(bucketName)
				.key(key)
				.checksumAlgorithm(checksumAlgorithm),
				RequestBody.fromString(key));

		// GetObjectAttributes 요청 (Checksum 포함)
		var response = client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.objectAttributes(ObjectAttributes.CHECKSUM));

		// 응답 검증
		assertNotNull(response);
		assertNotNull(response.checksum());
		// 체크섬 알고리즘 검증 - 체크섬 객체가 존재하는지만 확인
		assertNotNull(response.checksum());
	}

	/**
	 * 존재하지 않는 객체에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("ERROR")
	public void testGetObjectAttributesNonExistentObject() {
		var client = getClient();
		var bucketName = createBucket(client, 5);
		var key = "testGetObjectAttributesNonExistentObject";

		// 존재하지 않는 객체에 대한 요청
		var e = assertThrows(AwsServiceException.class, () -> client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE)));

		// 에러 검증
		assertEquals(HttpStatus.SC_NOT_FOUND, e.statusCode());
		assertEquals(MainData.NO_SUCH_KEY, e.awsErrorDetails().errorCode());
	}

	/**
	 * 존재하지 않는 버킷에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("ERROR")
	public void testGetObjectAttributesNonExistentBucket() {
		var client = getClient();
		var bucketName = "non-existent-bucket-" + Utils.randomText(10).toLowerCase();
		var key = "testGetObjectAttributesNonExistentBucket";

		// 존재하지 않는 버킷에 대한 요청
		var e = assertThrows(AwsServiceException.class, () -> client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE)));

		// 에러 검증
		assertEquals(HttpStatus.SC_NOT_FOUND, e.statusCode());
		assertEquals(MainData.NO_SUCH_BUCKET, e.awsErrorDetails().errorCode());
	}

	/**
	 * 속성을 지정하지 않은 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("ERROR")
	public void testGetObjectAttributesNoAttributes() {
		var client = getClient();
		var bucketName = createBucket(client, 7);
		var key = "testGetObjectAttributesNoAttributes";

		// 객체 생성
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		// 속성을 지정하지 않은 요청
		var e = assertThrows(AwsServiceException.class, () -> client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)));

		// 에러 검증
		assertEquals(HttpStatus.SC_BAD_REQUEST, e.statusCode());
		assertEquals(MainData.INVALID_REQUEST, e.awsErrorDetails().errorCode());
	}

	/**
	 * 버전 ID를 사용한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("Versioning")
	public void testGetObjectAttributesWithVersionId() {
		var client = getClient();
		var bucketName = createBucket(client, 8);
		var key = "testGetObjectAttributesWithVersionId";

		// 버킷에 버전 관리 활성화
		checkConfigureVersioningRetry(bucketName,
				software.amazon.awssdk.services.s3.model.BucketVersioningStatus.ENABLED);

		// 첫 번째 버전 생성
		var content1 = key + "-v1"; // 버전 구분을 위한 content
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content1));

		// 두 번째 버전 생성
		var content2 = key + "-v2"; // 버전 구분을 위한 content
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(content2));

		// 버전 ID 목록 가져오기
		var listResponse = client.listObjectVersions(l -> l.bucket(bucketName).prefix(key));
		var versions = listResponse.versions();
		assertEquals(2, versions.size());

		// 첫 번째 버전에 대한 GetObjectAttributes 요청
		var firstVersionId = versions.get(1).versionId(); // 첫 번째 버전은 리스트의 두 번째 항목
		var firstVersionResponse = client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.versionId(firstVersionId)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE));

		// 두 번째 버전에 대한 GetObjectAttributes 요청
		var secondVersionId = versions.get(0).versionId(); // 두 번째 버전은 리스트의 첫 번째 항목
		var secondVersionResponse = client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.versionId(secondVersionId)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE));

		// 응답 검증
		assertEquals(content1.length(), firstVersionResponse.objectSize());
		assertEquals(content2.length(), secondVersionResponse.objectSize());
	}

	/**
	 * 잘못된 버전 ID를 사용한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("ERROR")
	public void testGetObjectAttributesInvalidVersionId() {
		var client = getClient();
		var bucketName = createBucket(client, 9);
		var key = "testGetObjectAttributesInvalidVersionId";

		// 객체 생성
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		// 잘못된 버전 ID로 요청
		var e = assertThrows(AwsServiceException.class, () -> client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.versionId("f0lPRNkF3bFOqnocdRx5wLUxaJoESQ59")
				.objectAttributes(ObjectAttributes.OBJECT_SIZE)));

		// 에러 검증
		assertEquals(HttpStatus.SC_NOT_FOUND, e.statusCode());
		assertEquals(MainData.NO_SUCH_VERSION, e.awsErrorDetails().errorCode());
	}

	/**
	 * 대용량 멀티파트 업로드 객체에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("LargeMultipart")
	public void testGetObjectAttributesLargeMultipart() {
		var client = getClient();
		var bucketName = createBucket(client, 10);
		var key = "testGetObjectAttributesLargeMultipart";
		var size = 100 * MainData.MB; // 100MB
		var partSize = 5 * MainData.MB; // 5MB 파트 크기

		// 멀티파트 업로드 초기화
		var initResponse = client.createMultipartUpload(c -> c.bucket(bucketName).key(key));
		var uploadId = initResponse.uploadId();
		var parts = new ArrayList<CompletedPart>();

		// 파트 업로드
		int partCount = size / partSize;
		for (int i = 0; i < partCount; i++) {
			var partNumber = i + 1;
			var partContent = Utils.randomTextToLong(partSize);
			var partResponse = client.uploadPart(u -> u
					.bucket(bucketName)
					.key(key)
					.uploadId(uploadId)
					.partNumber(partNumber),
					RequestBody.fromString(partContent));
			parts.add(CompletedPart.builder().partNumber(partNumber).eTag(partResponse.eTag()).build());
		}

		// 멀티파트 업로드 완료
		client.completeMultipartUpload(c -> c
				.bucket(bucketName)
				.key(key)
				.uploadId(uploadId)
				.multipartUpload(p -> p.parts(parts)));

		// GetObjectAttributes 요청
		var response = client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE,
						ObjectAttributes.OBJECT_PARTS));

		// 응답 검증
		assertNotNull(response);
		assertEquals(size, response.objectSize());
		assertNotNull(response.objectParts());
		assertEquals(partCount, response.objectParts().totalPartsCount());
		// 파트 크기 검증 - 객체 파트 정보가 존재하는지만 확인
		assertNotNull(response.objectParts());
	}

	/**
	 * 메타데이터가 있는 객체에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("Metadata")
	public void testGetObjectAttributesWithMetadata() {
		var client = getClient();
		var bucketName = createBucket(client, 11);
		var key = "testGetObjectAttributesWithMetadata";

		// 메타데이터 설정
		Map<String, String> metadata = new HashMap<>();
		metadata.put("custom-key1", "custom-value1");
		metadata.put("custom-key2", "custom-value2");

		// 메타데이터와 함께 객체 생성
		client.putObject(p -> p
				.bucket(bucketName)
				.key(key)
				.metadata(metadata),
				RequestBody.fromString(key));

		// GetObjectAttributes 요청
		var response = client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE,
						ObjectAttributes.E_TAG));

		// 응답 검증
		assertNotNull(response);
		assertEquals(key.length(), response.objectSize());

		// 메타데이터는 GetObjectAttributes에서 반환되지 않음
		// HeadObject를 사용하여 메타데이터 확인
		var headResponse = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(metadata, headResponse.metadata());
	}

	/**
	 * SSE-S3 암호화된 객체에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("Encryption")
	public void testGetObjectAttributesWithSSES3() {
		var client = getClient();
		var bucketName = createBucket(client, 12);
		var key = "testGetObjectAttributesWithSSES3";

		// SSE-S3 암호화와 함께 객체 생성
		client.putObject(p -> p
				.bucket(bucketName)
				.key(key)
				.serverSideEncryption(software.amazon.awssdk.services.s3.model.ServerSideEncryption.AES256),
				RequestBody.fromString(key));

		// GetObjectAttributes 요청
		var response = client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE,
						ObjectAttributes.E_TAG));

		// 응답 검증
		assertNotNull(response);
		assertEquals(key.length(), response.objectSize());

		// 암호화 정보는 GetObjectAttributes에서 반환되지 않음
		// HeadObject를 사용하여 암호화 정보 확인
		var headResponse = client.headObject(h -> h.bucket(bucketName).key(key));
		assertEquals(software.amazon.awssdk.services.s3.model.ServerSideEncryption.AES256,
				headResponse.serverSideEncryption());
	}

	/**
	 * 비동기 클라이언트를 사용한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("Async")
	public void testGetObjectAttributesAsync() {
		var client = getClient();
		var asyncClient = getAsyncClient(true, RequestChecksumCalculation.WHEN_REQUIRED,
				ResponseChecksumValidation.WHEN_REQUIRED);
		var bucketName = createBucket(client, 13);
		var key = "testGetObjectAttributesAsync";

		// 동기 클라이언트로 객체 생성
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		// 비동기 클라이언트로 GetObjectAttributes 요청
		var response = asyncClient.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE,
						ObjectAttributes.E_TAG))
				.join();

		// 응답 검증
		assertNotNull(response);
		assertEquals(key.length(), response.objectSize());
		assertNotNull(response.eTag());
	}

	/**
	 * 비동기 클라이언트를 사용한 GetObjectAttributes 에러 테스트
	 */
	@Test
	@Tag("ERROR")
	public void testGetObjectAttributesAsyncError() {
		var asyncClient = getAsyncClient(true, RequestChecksumCalculation.WHEN_REQUIRED,
				ResponseChecksumValidation.WHEN_REQUIRED);
		var bucketName = getNewBucketNameOnly(14);
		var key = "testGetObjectAttributesAsyncError";

		// 존재하지 않는 버킷에 대한 비동기 요청
		var e = assertThrows(CompletionException.class, () -> asyncClient.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE))
				.join());

		// 에러 검증
		assertTrue(e.getCause() instanceof S3Exception);
		var s3Exception = (S3Exception) e.getCause();
		assertEquals(HttpStatus.SC_NOT_FOUND, s3Exception.statusCode());
		assertEquals(MainData.NO_SUCH_BUCKET, s3Exception.awsErrorDetails().errorCode());
	}

	/**
	 * 모든 가능한 속성을 요청하는 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("AllAttributes")
	public void testGetObjectAttributesAllAttributes() {
		var client = getClient();
		var bucketName = createBucket(client, 15);
		var key = "testGetObjectAttributesAllAttributes";
		var size = 10 * MainData.MB;
		var checksumType = ChecksumType.FULL_OBJECT;
		var checksumAlgorithm = ChecksumAlgorithm.CRC64_NVME;

		// 멀티파트 업로드 초기화
		var initResponse = client.createMultipartUpload(c -> c
				.bucket(bucketName)
				.key(key)
				.checksumType(checksumType)
				.checksumAlgorithm(checksumAlgorithm));
		var uploadId = initResponse.uploadId();
		var parts = new ArrayList<CompletedPart>();

		// 파트 업로드
		var partContent = Utils.randomTextToLong(size);
		var partResponse = client.uploadPart(u -> u
				.bucket(bucketName)
				.key(key)
				.uploadId(uploadId)
				.partNumber(1)
				.checksumAlgorithm(checksumAlgorithm),
				RequestBody.fromString(partContent));
		parts.add(CompletedPart.builder().partNumber(1).eTag(partResponse.eTag()).build());

		// 멀티파트 업로드 완료
		client.completeMultipartUpload(c -> c
				.bucket(bucketName)
				.key(key)
				.uploadId(uploadId)
				.checksumType(checksumType)
				.multipartUpload(p -> p.parts(parts)));

		// 모든 속성을 요청
		var response = client.getObjectAttributes(g -> g
				.bucket(bucketName)
				.key(key)
				.objectAttributes(
						ObjectAttributes.OBJECT_SIZE,
						ObjectAttributes.STORAGE_CLASS,
						ObjectAttributes.E_TAG,
						ObjectAttributes.OBJECT_PARTS,
						ObjectAttributes.CHECKSUM));

		// 응답 검증
		assertNotNull(response);
		assertEquals(size, response.objectSize());
		assertEquals(StorageClass.STANDARD, response.storageClass());
		assertNotNull(response.eTag());
		assertNotNull(response.objectParts());
		assertEquals(1, response.objectParts().totalPartsCount());
		assertNotNull(response.checksum());
	}

	@Test
	@Tag("ERROR")
	public void testGetObjectAttributesInvalidAttribute() {
		var key = "testGetObjectAttributesInvalidAttribute";
		var client = getClient();
		var bucketName = createBucket(client, 16);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		// 알 수 없는 속성 이름이 하나라도 있으면 거부된다
		for (var attributes : List.of(List.of("Invalid"), List.of("ETag", "Invalid"))) {
			assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT,
					() -> client.getObjectAttributes(
							g -> g.bucket(bucketName).key(key).objectAttributesWithStrings(attributes)));
		}
	}

	@Test
	@Tag("Access")
	public void testGetObjectAttributesAccessDenied() {
		var key = "testGetObjectAttributesAccessDenied";
		var client = getClient();
		var altClient = getAltClient();
		var bucketName = createBucket(client, 17);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
				() -> altClient.getObjectAttributes(g -> g.bucket(bucketName).key(key)
						.objectAttributes(ObjectAttributes.E_TAG, ObjectAttributes.OBJECT_SIZE)));
	}

	@Test
	@Tag("Version")
	public void testGetObjectAttributesDeleteMarker() {
		var key = "testGetObjectAttributesDeleteMarker";
		var client = getClient();
		var bucketName = createBucket(client, 18);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var versionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"))
				.versionId();
		client.deleteObject(d -> d.bucket(bucketName).key(key));

		// 최신 버전이 삭제 마커이면 없는 키로 취급한다
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> client.getObjectAttributes(
						g -> g.bucket(bucketName).key(key).objectAttributes(ObjectAttributes.E_TAG)));
		// 버전을 지정하면 삭제 마커 아래의 버전을 조회할 수 있다
		var response = client.getObjectAttributes(g -> g.bucket(bucketName).key(key).versionId(versionId)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE));
		assertEquals(versionId, response.versionId());
		assertEquals(7, response.objectSize());
	}

	/** 파트 크기: 5 MiB, 5 MiB, 1 KiB (마지막 파트만 짧다) */
	private static final List<Integer> PART_SIZES = List.of(5 * MainData.MB, 5 * MainData.MB, MainData.KB);

	/** 체크섬을 지정한 3파트 멀티파트 업로드 결과 */
	private record ChecksumUpload(String checksum, List<String> partChecksums) {
	}

	/**
	 * PART_SIZES 3파트를 CRC32 COMPOSITE 또는 CRC64NVME FULL_OBJECT 로 올리고 완료한다.
	 * 완료 응답의 객체 체크섬과 UploadPart 응답의 파트 체크섬을 돌려준다.
	 */
	private ChecksumUpload uploadChecksumParts(String bucketName, String key, ChecksumType checksumType) {
		var client = getClient();
		var composite = checksumType == ChecksumType.COMPOSITE;
		var algorithm = composite ? ChecksumAlgorithm.CRC32 : ChecksumAlgorithm.CRC64_NVME;
		var uploadId = client.createMultipartUpload(c -> c.bucket(bucketName).key(key)
				.checksumAlgorithm(algorithm).checksumType(checksumType)).uploadId();
		var parts = new ArrayList<CompletedPart>();
		var partChecksums = new ArrayList<String>();
		for (var index = 0; index < PART_SIZES.size(); index++) {
			var partNumber = index + 1;
			var response = client.uploadPart(u -> u.bucket(bucketName).key(key).uploadId(uploadId)
					.partNumber(partNumber).checksumAlgorithm(algorithm),
					RequestBody.fromString(Utils.randomTextToLong(PART_SIZES.get(partNumber - 1))));
			var partChecksum = composite ? response.checksumCRC32() : response.checksumCRC64NVME();
			partChecksums.add(partChecksum);
			var part = CompletedPart.builder().partNumber(partNumber).eTag(response.eTag());
			parts.add(composite ? part.checksumCRC32(partChecksum).build() : part.build());
		}
		var complete = client.completeMultipartUpload(c -> c.bucket(bucketName).key(key).uploadId(uploadId)
				.checksumType(checksumType).multipartUpload(m -> m.parts(parts)));
		return new ChecksumUpload(composite ? complete.checksumCRC32() : complete.checksumCRC64NVME(), partChecksums);
	}

	@Test
	@Tag("ObjectParts")
	public void testGetObjectAttributesPartsComposite() {
		var key = "testGetObjectAttributesPartsComposite";
		var client = getClient();
		var bucketName = createBucket(client, 19);
		var upload = uploadChecksumParts(bucketName, key, ChecksumType.COMPOSITE);

		var response = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
				.objectAttributes(ObjectAttributes.CHECKSUM, ObjectAttributes.OBJECT_PARTS));

		// 객체 체크섬은 완료 응답의 값에서 파트 수 접미사(-3)를 뺀 값이다
		assertTrue(upload.checksum().endsWith("-" + PART_SIZES.size()), upload.checksum());
		assertEquals(upload.checksum().substring(0, upload.checksum().lastIndexOf('-')),
				response.checksum().checksumCRC32());
		assertEquals(ChecksumType.COMPOSITE, response.checksum().checksumType());

		// COMPOSITE 객체는 파트마다 번호·크기·체크섬을 돌려준다
		var objectParts = response.objectParts();
		assertEquals(PART_SIZES.size(), objectParts.totalPartsCount());
		assertEquals(false, objectParts.isTruncated());
		assertEquals(List.of(1, 2, 3), objectParts.parts().stream().map(p -> p.partNumber()).toList());
		assertEquals(PART_SIZES.stream().map(Integer::longValue).toList(),
				objectParts.parts().stream().map(p -> p.size()).toList());
		assertEquals(upload.partChecksums(), objectParts.parts().stream().map(p -> p.checksumCRC32()).toList());
	}

	@Test
	@Tag("ObjectParts")
	public void testGetObjectAttributesPartsPagination() {
		var key = "testGetObjectAttributesPartsPagination";
		var client = getClient();
		var bucketName = createBucket(client, 20);
		uploadChecksumParts(bucketName, key, ChecksumType.COMPOSITE);

		// MaxParts 로 잘라도 TotalPartsCount 는 전체 파트 수이고, 다음 마커는 마지막으로 돌려준 파트 번호다
		var first = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
				.objectAttributes(ObjectAttributes.OBJECT_PARTS).maxParts(2)).objectParts();
		assertEquals(PART_SIZES.size(), first.totalPartsCount());
		assertEquals(2, first.maxParts());
		assertEquals(true, first.isTruncated());
		assertEquals(2, first.nextPartNumberMarker());
		assertEquals(List.of(1, 2), first.parts().stream().map(p -> p.partNumber()).toList());

		// PartNumberMarker 는 그 번호 다음 파트부터 돌려준다
		var second = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
				.objectAttributes(ObjectAttributes.OBJECT_PARTS).partNumberMarker(first.nextPartNumberMarker()))
				.objectParts();
		assertEquals(PART_SIZES.size(), second.totalPartsCount());
		assertEquals(2, second.partNumberMarker());
		assertEquals(false, second.isTruncated());
		assertEquals(List.of(3), second.parts().stream().map(p -> p.partNumber()).toList());
	}

	@Test
	@Tag("ObjectParts")
	public void testGetObjectAttributesPartsFullObject() {
		var key = "testGetObjectAttributesPartsFullObject";
		var client = getClient();
		var bucketName = createBucket(client, 21);
		var upload = uploadChecksumParts(bucketName, key, ChecksumType.FULL_OBJECT);

		var response = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
				.objectAttributes(ObjectAttributes.CHECKSUM, ObjectAttributes.OBJECT_PARTS));

		// 객체 체크섬은 완료 응답의 값 그대로다
		assertEquals(upload.checksum(), response.checksum().checksumCRC64NVME());
		assertEquals(ChecksumType.FULL_OBJECT, response.checksum().checksumType());
		// FULL_OBJECT 객체는 파트 수만 돌려주고 파트 목록은 없다
		assertEquals(PART_SIZES.size(), response.objectParts().totalPartsCount());
		assertTrue(response.objectParts().parts().isEmpty(), response.objectParts().parts().toString());
	}

	@Test
	@Tag("ObjectParts")
	public void testGetObjectAttributesPartNumberChecksum() {
		var client = getClient();
		var bucketName = createBucket(client, 22);
		var composite = "composite";
		var fullObject = "full-object";
		var upload = uploadChecksumParts(bucketName, composite, ChecksumType.COMPOSITE);
		uploadChecksumParts(bucketName, fullObject, ChecksumType.FULL_OBJECT);

		// COMPOSITE 객체를 partNumber 로 받으면 그 파트의 체크섬이 온다
		for (var partNumber : List.of(1, 3)) {
			var head = client.headObject(h -> h.bucket(bucketName).key(composite).partNumber(partNumber)
					.checksumMode(ChecksumMode.ENABLED));
			assertEquals(upload.partChecksums().get(partNumber - 1), head.checksumCRC32());
			assertEquals(ChecksumType.COMPOSITE, head.checksumType());
		}
		// FULL_OBJECT 객체를 partNumber 로 받으면 체크섬이 오지 않는다
		var head = client.headObject(h -> h.bucket(bucketName).key(fullObject).partNumber(1)
				.checksumMode(ChecksumMode.ENABLED));
		assertNull(head.checksumCRC64NVME());
		assertEquals(PART_SIZES.get(0).longValue(), head.contentLength());
	}

	/** 32바이트 0 으로 만든 다른 SSE-C 키와 그 MD5 */
	static final String OTHER_SSE_KEY = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
	static final String OTHER_SSE_KEY_MD5 = "cLyPS3KoaSFGi/joRB3OUQ==";

	/** 조건부 헤더용 HTTP 날짜 */
	static String httpDate(Instant time) {
		return DateTimeFormatter.RFC_1123_DATE_TIME.format(time.atOffset(ZoneOffset.UTC));
	}

	static String unquote(String eTag) {
		return eTag.replace("\"", "");
	}

	@Test
	@Tag("ETag")
	public void testGetObjectAttributesETag() {
		var client = getClient();
		var bucketName = createBucket(client, 23);

		// ETag 는 PutObject·CompleteMultipartUpload 응답의 값에서 따옴표를 뺀 값이다
		var put = client.putObject(p -> p.bucket(bucketName).key("single"), RequestBody.fromString("content"));
		var single = client.getObjectAttributes(g -> g.bucket(bucketName).key("single")
				.objectAttributes(ObjectAttributes.E_TAG));
		assertEquals(unquote(put.eTag()), single.eTag());

		var upload = setupMultipartUpload(client, bucketName, "multipart", 6 * MainData.MB);
		var complete = client.completeMultipartUpload(c -> c.bucket(bucketName).key("multipart")
				.uploadId(upload.uploadId).multipartUpload(m -> m.parts(upload.parts)));
		var multipart = client.getObjectAttributes(g -> g.bucket(bucketName).key("multipart")
				.objectAttributes(ObjectAttributes.E_TAG));
		assertEquals(unquote(complete.eTag()), multipart.eTag());
		assertTrue(multipart.eTag().endsWith("-" + upload.parts.size()), multipart.eTag());
	}

	@Test
	@Tag("LastModified")
	public void testGetObjectAttributesLastModified() {
		var key = "testGetObjectAttributesLastModified";
		var client = getClient();
		var bucketName = createBucket(client, 24);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));

		// 어떤 속성을 요청해도 Last-Modified 헤더가 오고 HeadObject 와 같다
		var head = client.headObject(h -> h.bucket(bucketName).key(key));
		var response = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE));
		assertEquals(head.lastModified(), response.lastModified());
	}

	@Test
	@Tag("Versioning")
	public void testGetObjectAttributesUnversioned() {
		var key = "testGetObjectAttributesUnversioned";
		var client = getClient();
		var bucketName = createBucket(client, 25);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));

		// 버전 관리를 켠 적 없는 버킷은 x-amz-version-id 를 주지 않는다
		var unversioned = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE));
		assertNull(unversioned.versionId());

		// 버전 관리를 켜면 그 전에 올린 오브젝트는 null 버전이라 versionId=null 로 조회된다.
		// AWS 는 버전 관리를 켜기 전에 쓰던 연결에서는 계속 버전 ID 를 주지 않아 새 클라이언트로 본다
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var nullVersion = getClient().getObjectAttributes(g -> g.bucket(bucketName).key(key).versionId("null")
				.objectAttributes(ObjectAttributes.OBJECT_SIZE));
		assertEquals("null", nullVersion.versionId());
		assertEquals(7, nullVersion.objectSize());
	}

	@Test
	@Tag("ObjectParts")
	public void testGetObjectAttributesSinglePartObject() {
		var key = "testGetObjectAttributesSinglePartObject";
		var client = getClient();
		var bucketName = createBucket(client, 26);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));

		// 멀티파트로 올리지 않은 오브젝트는 ObjectParts 를 요청해도 주지 않는다
		var response = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
				.objectAttributes(ObjectAttributes.OBJECT_PARTS, ObjectAttributes.OBJECT_SIZE));
		assertNull(response.objectParts());
		assertEquals(7, response.objectSize());
	}

	@Test
	@Tag("Checksum")
	public void testGetObjectAttributesChecksumAlgorithms() {
		var client = getClient();
		var bucketName = createBucket(client, 27);
		var unexpected = new ArrayList<String>();

		// 단일 PUT 의 체크섬은 알고리즘마다 PutObject 응답 값 그대로 FULL_OBJECT 로 돌려준다
		for (var algorithm : List.of(ChecksumAlgorithm.CRC32, ChecksumAlgorithm.CRC32_C, ChecksumAlgorithm.SHA1,
				ChecksumAlgorithm.SHA256, ChecksumAlgorithm.CRC64_NVME)) {
			var key = "checksum-" + algorithm;
			var put = client.putObject(p -> p.bucket(bucketName).key(key).checksumAlgorithm(algorithm),
					RequestBody.fromString(key));
			var checksum = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
					.objectAttributes(ObjectAttributes.CHECKSUM)).checksum();
			var expected = CheckSum.getChecksum(put, algorithm);
			var actual = checksum == null ? null : CheckSum.getChecksum(checksum, algorithm);
			var type = checksum == null ? null : checksum.checksumType();
			if (expected == null || !expected.equals(actual) || type != ChecksumType.FULL_OBJECT)
				unexpected.add(algorithm + " put=" + expected + " got=" + actual + " type=" + type);
		}
		assertEquals(List.of(), unexpected);
	}

	@Test
	@Tag("Checksum")
	public void testGetObjectAttributesDefaultChecksum() {
		var key = "testGetObjectAttributesDefaultChecksum";
		var client = getClient();
		var bucketName = createBucket(client, 28);
		// 체크섬 없이 올려도 S3 가 CRC64NVME 전체 체크섬을 계산해 둔다
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		var response = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
				.objectAttributes(ObjectAttributes.CHECKSUM));
		assertNotNull(response.checksum());
		assertEquals(CheckSum.calculateChecksum(ChecksumAlgorithm.CRC64_NVME, key),
				response.checksum().checksumCRC64NVME());
		assertEquals(ChecksumType.FULL_OBJECT, response.checksum().checksumType());
	}

	@Test
	@Tag("Basic")
	public void testGetObjectAttributesEmptyObject() {
		var key = "testGetObjectAttributesEmptyObject";
		var client = getClient();
		var bucketName = createBucket(client, 29);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.empty());

		var response = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
				.objectAttributes(ObjectAttributes.E_TAG, ObjectAttributes.OBJECT_SIZE, ObjectAttributes.STORAGE_CLASS));
		assertEquals(0, response.objectSize());
		assertEquals("d41d8cd98f00b204e9800998ecf8427e", response.eTag());
		assertEquals(StorageClass.STANDARD, response.storageClass());
	}

	@Test
	@Tag("Version")
	public void testGetObjectAttributesDeleteMarkerVersionId() {
		var key = "testGetObjectAttributesDeleteMarkerVersionId";
		var client = getClient();
		var bucketName = createBucket(client, 30);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		var markerId = client.deleteObject(d -> d.bucket(bucketName).key(key)).versionId();

		// 최신 버전이 삭제 마커면 404 에 x-amz-delete-marker: true 와 마커의 버전 ID 를 붙인다
		var latest = assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY, () -> client.getObjectAttributes(
				g -> g.bucket(bucketName).key(key).objectAttributes(ObjectAttributes.E_TAG)));
		var latestHeaders = latest.awsErrorDetails().sdkHttpResponse();
		assertEquals("true", latestHeaders.firstMatchingHeader("x-amz-delete-marker").orElse(null));
		assertEquals(markerId, latestHeaders.firstMatchingHeader("x-amz-version-id").orElse(null));

		// 삭제 마커의 버전 ID 를 지정하면 405 MethodNotAllowed 다
		var marker = assertS3Error(HttpStatus.SC_METHOD_NOT_ALLOWED, MainData.METHOD_NOT_ALLOWED,
				() -> client.getObjectAttributes(g -> g.bucket(bucketName).key(key).versionId(markerId)
						.objectAttributes(ObjectAttributes.E_TAG)));
		var markerHeaders = marker.awsErrorDetails().sdkHttpResponse();
		assertEquals("true", markerHeaders.firstMatchingHeader("x-amz-delete-marker").orElse(null));
		assertEquals(markerId, markerHeaders.firstMatchingHeader("x-amz-version-id").orElse(null));
	}

	@Test
	@Tag("SSE-C")
	public void testGetObjectAttributesSseC() {
		var key = "testGetObjectAttributesSseC";
		var client = getClientHttps(false);
		var bucketName = createBucket(client, 31);
		unblockSseC(bucketName);
		var put = client.putObject(p -> p.bucket(bucketName).key(key).sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM)
				.sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5), RequestBody.fromString("content"));

		// SSE-C 오브젝트는 키 없이 조회할 수 없다
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_REQUEST, () -> client.getObjectAttributes(
				g -> g.bucket(bucketName).key(key).objectAttributes(ObjectAttributes.E_TAG)));
		// 올린 키로는 조회된다
		var response = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
				.sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM).sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5)
				.objectAttributes(ObjectAttributes.E_TAG, ObjectAttributes.OBJECT_SIZE));
		assertEquals(unquote(put.eTag()), response.eTag());
		assertEquals(7, response.objectSize());
		// 다른 키는 403, 키와 맞지 않는 MD5 는 400 이다
		assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED, () -> client.getObjectAttributes(
				g -> g.bucket(bucketName).key(key).sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM)
						.sseCustomerKey(OTHER_SSE_KEY).sseCustomerKeyMD5(OTHER_SSE_KEY_MD5)
						.objectAttributes(ObjectAttributes.E_TAG)));
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT, () -> client.getObjectAttributes(
				g -> g.bucket(bucketName).key(key).sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM)
						.sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(OTHER_SSE_KEY_MD5)
						.objectAttributes(ObjectAttributes.E_TAG)));
	}

	@Test
	@Tag("SSE-C")
	public void testGetObjectAttributesSseCNotEncrypted() {
		var key = "testGetObjectAttributesSseCNotEncrypted";
		var client = getClientHttps(false);
		var bucketName = createBucket(client, 32);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));

		// SSE-C 로 올리지 않은 오브젝트에 SSE-C 키를 보내면 400 이다
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_REQUEST, () -> client.getObjectAttributes(
				g -> g.bucket(bucketName).key(key).sseCustomerAlgorithm(SSE_CUSTOMER_ALGORITHM)
						.sseCustomerKey(SSE_KEY).sseCustomerKeyMD5(SSE_KEY_MD5)
						.objectAttributes(ObjectAttributes.E_TAG)));
	}

	@Test
	@Tag("Encryption")
	public void testGetObjectAttributesSseS3Header() {
		var key = "testGetObjectAttributesSseS3Header";
		var client = getClient();
		var bucketName = createBucket(client, 33);
		client.putObject(p -> p.bucket(bucketName).key(key).serverSideEncryption(ServerSideEncryption.AES256),
				RequestBody.fromString("content"));

		// 조회 요청에 x-amz-server-side-encryption 헤더를 보내면 400 이다
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT, () -> client.getObjectAttributes(
				g -> g.bucket(bucketName).key(key).objectAttributes(ObjectAttributes.E_TAG)
						.overrideConfiguration(o -> o.putHeader("x-amz-server-side-encryption", "AES256"))));
	}

	/*
	 * 조건부 헤더: API 문서의 요청 문법에는 없지만 설명에 있고 AWS 가 반영한다.
	 * 304 가 되어야 하는 If-None-Match 일치·If-Modified-Since 이후 날짜는 AWS 가 500 InternalError 를 돌려주어
	 * 테스트하지 않는다(2026-12-03 실측).
	 */
	@Test
	@Tag("Conditional")
	public void testGetObjectAttributesIfMatch() {
		var key = "testGetObjectAttributesIfMatch";
		var client = getClient();
		var bucketName = createBucket(client, 34);
		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content")).eTag();

		var response = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
				.objectAttributes(ObjectAttributes.E_TAG).overrideConfiguration(o -> o.putHeader("If-Match", eTag)));
		assertEquals(unquote(eTag), response.eTag());
		assertS3Error(HttpStatus.SC_PRECONDITION_FAILED, MainData.PRECONDITION_FAILED,
				() -> client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
						.objectAttributes(ObjectAttributes.E_TAG)
						.overrideConfiguration(o -> o.putHeader("If-Match", "\"00000000000000000000000000000000\""))));
	}

	@Test
	@Tag("Conditional")
	public void testGetObjectAttributesIfUnmodifiedSince() {
		var key = "testGetObjectAttributesIfUnmodifiedSince";
		var client = getClient();
		var bucketName = createBucket(client, 35);
		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"));
		var lastModified = client.headObject(h -> h.bucket(bucketName).key(key)).lastModified();

		// 마지막 수정 시각 이후로 바뀌지 않았으면 200, 그 전 날짜면 412 다
		var response = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
				.objectAttributes(ObjectAttributes.OBJECT_SIZE)
				.overrideConfiguration(o -> o.putHeader("If-Unmodified-Since", httpDate(lastModified))));
		assertEquals(7, response.objectSize());
		assertS3Error(HttpStatus.SC_PRECONDITION_FAILED, MainData.PRECONDITION_FAILED,
				() -> client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
						.objectAttributes(ObjectAttributes.OBJECT_SIZE).overrideConfiguration(o -> o.putHeader(
								"If-Unmodified-Since", httpDate(lastModified.minus(Duration.ofDays(1)))))));
	}

	@Test
	@Tag("Conditional")
	public void testGetObjectAttributesIfMatchAndUnmodifiedSince() {
		var key = "testGetObjectAttributesIfMatchAndUnmodifiedSince";
		var client = getClient();
		var bucketName = createBucket(client, 36);
		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content")).eTag();
		var lastModified = client.headObject(h -> h.bucket(bucketName).key(key)).lastModified();

		// If-Match 가 맞으면 If-Unmodified-Since 가 틀려도 200 이다
		var response = client.getObjectAttributes(g -> g.bucket(bucketName).key(key)
				.objectAttributes(ObjectAttributes.E_TAG).overrideConfiguration(o -> o.putHeader("If-Match", eTag)
						.putHeader("If-Unmodified-Since", httpDate(lastModified.minus(Duration.ofDays(1))))));
		assertEquals(unquote(eTag), response.eTag());
	}
}
