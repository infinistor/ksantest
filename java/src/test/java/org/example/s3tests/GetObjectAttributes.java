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
package org.example.s3tests;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

class GetObjectAttributes {
	@org.junit.jupiter.api.BeforeAll
	static void beforeAll() {
		System.out.println("GetObjectAttributes Start");
	}

	@org.junit.jupiter.api.AfterAll
	static void afterAll() {
		System.out.println("GetObjectAttributes End");
	}

	org.example.testV2.GetObjectAttributes testV2 = new org.example.testV2.GetObjectAttributes();

	@AfterEach
	void clear(TestInfo testInfo) {
		testV2.clear(testInfo);
	}

	/**
	 * 기본 GetObjectAttributes 테스트
	 * 모든 속성을 요청하고 응답이 올바른지 확인
	 */
	@Test
	@Tag("Basic")
	void testGetObjectAttributesBasic() {
		testV2.testGetObjectAttributesBasic();
	}

	/**
	 * 특정 속성만 요청하는 테스트
	 */
	@Test
	@Tag("SpecificAttributes")
	void testGetObjectAttributesSpecificAttributes() {
		testV2.testGetObjectAttributesSpecificAttributes();
	}

	/**
	 * 멀티파트 업로드된 객체에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("Multipart")
	void testGetObjectAttributesMultipart() {
		testV2.testGetObjectAttributesMultipart();
	}

	/**
	 * 체크섬 알고리즘을 사용한 객체에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("Checksum")
	void testGetObjectAttributesWithChecksum() {
		testV2.testGetObjectAttributesWithChecksum();
	}

	/**
	 * 존재하지 않는 객체에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("ERROR")
	void testGetObjectAttributesNonExistentObject() {
		testV2.testGetObjectAttributesNonExistentObject();
	}

	/**
	 * 존재하지 않는 버킷에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("ERROR")
	void testGetObjectAttributesNonExistentBucket() {
		testV2.testGetObjectAttributesNonExistentBucket();
	}

	/**
	 * 속성을 지정하지 않은 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("ERROR")
	void testGetObjectAttributesNoAttributes() {
		testV2.testGetObjectAttributesNoAttributes();
	}

	/**
	 * 버전 ID를 사용한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("Versioning")
	void testGetObjectAttributesWithVersionId() {
		testV2.testGetObjectAttributesWithVersionId();
	}

	/**
	 * 잘못된 버전 ID를 사용한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("ERROR")
	void testGetObjectAttributesInvalidVersionId() {
		testV2.testGetObjectAttributesInvalidVersionId();
	}

	/**
	 * 대용량 멀티파트 업로드 객체에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("LargeMultipart")
	void testGetObjectAttributesLargeMultipart() {
		testV2.testGetObjectAttributesLargeMultipart();
	}

	/**
	 * 메타데이터가 있는 객체에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("Metadata")
	void testGetObjectAttributesWithMetadata() {
		testV2.testGetObjectAttributesWithMetadata();
	}

	/**
	 * SSE-S3 암호화된 객체에 대한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("Encryption")
	void testGetObjectAttributesWithSSES3() {
		testV2.testGetObjectAttributesWithSSES3();
	}

	/**
	 * 비동기 클라이언트를 사용한 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("Async")
	void testGetObjectAttributesAsync() {
		testV2.testGetObjectAttributesAsync();
	}

	/**
	 * 비동기 클라이언트를 사용한 GetObjectAttributes 에러 테스트
	 */
	@Test
	@Tag("ERROR")
	void testGetObjectAttributesAsyncError() {
		testV2.testGetObjectAttributesAsyncError();
	}

	/**
	 * 모든 가능한 속성을 요청하는 GetObjectAttributes 테스트
	 */
	@Test
	@Tag("AllAttributes")
	void testGetObjectAttributesAllAttributes() {
		testV2.testGetObjectAttributesAllAttributes();
	}

	/**
	 * 알 수 없는 속성 이름이 있으면 400 InvalidArgument인지 확인
	 */
	@Test
	@Tag("ERROR")
	void testGetObjectAttributesInvalidAttribute() {
		testV2.testGetObjectAttributesInvalidAttribute();
	}

	/**
	 * 권한이 없는 사용자의 조회가 403 AccessDenied로 거부되는지 확인
	 */
	@Test
	@Tag("Access")
	void testGetObjectAttributesAccessDenied() {
		testV2.testGetObjectAttributesAccessDenied();
	}

	/**
	 * 최신 버전이 삭제 마커이면 404 NoSuchKey이고 버전을 지정하면 조회되는지 확인
	 */
	@Test
	@Tag("Version")
	void testGetObjectAttributesDeleteMarker() {
		testV2.testGetObjectAttributesDeleteMarker();
	}

	/**
	 * CRC32 COMPOSITE 멀티파트 객체의 ObjectParts 가 파트별 번호·크기·체크섬을 돌려주고,
	 * 객체 체크섬에 파트 수 접미사가 없는지 확인
	 */
	@Test
	@Tag("ObjectParts")
	void testGetObjectAttributesPartsComposite() {
		testV2.testGetObjectAttributesPartsComposite();
	}

	/**
	 * ObjectParts 의 MaxParts·PartNumberMarker 페이지 넘김과 TotalPartsCount·NextPartNumberMarker 확인
	 */
	@Test
	@Tag("ObjectParts")
	void testGetObjectAttributesPartsPagination() {
		testV2.testGetObjectAttributesPartsPagination();
	}

	/**
	 * CRC64NVME FULL_OBJECT 멀티파트 객체는 ObjectParts 에 파트 수만 있고 파트 목록이 없는지 확인
	 */
	@Test
	@Tag("ObjectParts")
	void testGetObjectAttributesPartsFullObject() {
		testV2.testGetObjectAttributesPartsFullObject();
	}

	/**
	 * HeadObject partNumber 응답의 체크섬이 COMPOSITE 는 그 파트의 값이고 FULL_OBJECT 는 없는지 확인
	 */
	@Test
	@Tag("ObjectParts")
	void testGetObjectAttributesPartNumberChecksum() {
		testV2.testGetObjectAttributesPartNumberChecksum();
	}

	/**
	 * ETag 가 PutObject·CompleteMultipartUpload 응답 값에서 따옴표를 뺀 값인지 확인
	 */
	@Test
	@Tag("ETag")
	void testGetObjectAttributesETag() {
		testV2.testGetObjectAttributesETag();
	}

	/**
	 * Last-Modified 헤더가 HeadObject 와 같은지 확인
	 */
	@Test
	@Tag("LastModified")
	void testGetObjectAttributesLastModified() {
		testV2.testGetObjectAttributesLastModified();
	}

	/**
	 * 버전 관리를 켠 적 없는 버킷은 버전 ID 가 없고, 켠 뒤 예전 오브젝트는 null 버전인지 확인
	 */
	@Test
	@Tag("Versioning")
	void testGetObjectAttributesUnversioned() {
		testV2.testGetObjectAttributesUnversioned();
	}

	/**
	 * 단일 PUT 오브젝트는 ObjectParts 를 요청해도 주지 않는지 확인
	 */
	@Test
	@Tag("ObjectParts")
	void testGetObjectAttributesSinglePartObject() {
		testV2.testGetObjectAttributesSinglePartObject();
	}

	/**
	 * 알고리즘별 단일 PUT 체크섬이 PutObject 응답 값과 같고 FULL_OBJECT 인지 확인
	 */
	@Test
	@Tag("Checksum")
	void testGetObjectAttributesChecksumAlgorithms() {
		testV2.testGetObjectAttributesChecksumAlgorithms();
	}

	/**
	 * 체크섬 없이 올린 오브젝트에 CRC64NVME 전체 체크섬이 있는지 확인
	 */
	@Test
	@Tag("Checksum")
	void testGetObjectAttributesDefaultChecksum() {
		testV2.testGetObjectAttributesDefaultChecksum();
	}

	/**
	 * 0바이트 오브젝트의 크기·ETag·스토리지 클래스 확인
	 */
	@Test
	@Tag("Basic")
	void testGetObjectAttributesEmptyObject() {
		testV2.testGetObjectAttributesEmptyObject();
	}

	/**
	 * 삭제 마커가 최신이면 404 에, 마커 버전을 지정하면 405 에 x-amz-delete-marker 헤더가 붙는지 확인
	 */
	@Test
	@Tag("Version")
	void testGetObjectAttributesDeleteMarkerVersionId() {
		testV2.testGetObjectAttributesDeleteMarkerVersionId();
	}

	/**
	 * SSE-C 오브젝트는 키가 없으면 400, 다른 키면 403, MD5 가 틀리면 400 인지 확인
	 */
	@Test
	@Tag("SSE-C")
	void testGetObjectAttributesSseC() {
		testV2.testGetObjectAttributesSseC();
	}

	/**
	 * SSE-C 로 올리지 않은 오브젝트에 SSE-C 키를 보내면 400 인지 확인
	 */
	@Test
	@Tag("SSE-C")
	void testGetObjectAttributesSseCNotEncrypted() {
		testV2.testGetObjectAttributesSseCNotEncrypted();
	}

	/**
	 * 조회 요청에 x-amz-server-side-encryption 헤더를 보내면 400 인지 확인
	 */
	@Test
	@Tag("Encryption")
	void testGetObjectAttributesSseS3Header() {
		testV2.testGetObjectAttributesSseS3Header();
	}

	/**
	 * If-Match 가 맞으면 200, 틀리면 412 인지 확인
	 */
	@Test
	@Tag("Conditional")
	void testGetObjectAttributesIfMatch() {
		testV2.testGetObjectAttributesIfMatch();
	}

	/**
	 * If-Unmodified-Since 가 마지막 수정 시각이면 200, 그 전이면 412 인지 확인
	 */
	@Test
	@Tag("Conditional")
	void testGetObjectAttributesIfUnmodifiedSince() {
		testV2.testGetObjectAttributesIfUnmodifiedSince();
	}

	/**
	 * If-Match 가 맞으면 If-Unmodified-Since 가 틀려도 200 인지 확인
	 */
	@Test
	@Tag("Conditional")
	void testGetObjectAttributesIfMatchAndUnmodifiedSince() {
		testV2.testGetObjectAttributesIfMatchAndUnmodifiedSince();
	}
}
