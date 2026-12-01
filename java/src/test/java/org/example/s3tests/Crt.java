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

/**
 * CRT 기반 S3 클라이언트 테스트 (Java SDK v2 전용, V1 짝 없음)
 */
class Crt {
	@org.junit.jupiter.api.BeforeAll
	static void beforeAll() {
		System.out.println("Crt Start");
	}

	@org.junit.jupiter.api.AfterAll
	static void afterAll() {
		System.out.println("Crt End");
	}

	org.example.testV2.Crt testV2 = new org.example.testV2.Crt();

	/**
	 * 테스트 정리 작업 수행
	 */
	@AfterEach
	void clear(TestInfo testInfo) {
		testV2.clear(testInfo);
	}

	/**
	 * 자동 멀티파트 기준값보다 1 바이트 작은 업로드는 단일 PutObject 로 올라가는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testCrtPutObjectBelowThreshold() {
		testV2.testCrtPutObjectBelowThreshold();
	}

	/**
	 * 기준값과 같은 크기의 업로드는 나뉘지 않고 단일 PutObject 로 올라가는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testCrtPutObjectAtThreshold() {
		testV2.testCrtPutObjectAtThreshold();
	}

	/**
	 * 기준값보다 1 바이트 큰 업로드가 5 MiB + 1 바이트 두 파트로 나뉘는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testCrtPutObjectAboveThreshold() {
		testV2.testCrtPutObjectAboveThreshold();
	}

	/**
	 * 파트 크기의 배수와 배수가 아닌 크기에서 파트별 크기가 맞는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testCrtPutObjectPartSizes() {
		testV2.testCrtPutObjectPartSizes();
	}

	/**
	 * 기준값과 파트 크기를 따로 지정했을 때 파트 크기대로 나뉘는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testCrtPutObjectLargerPartSize() {
		testV2.testCrtPutObjectLargerPartSize();
	}

	/**
	 * 0 바이트 오브젝트를 CRT 로 올리고 받을 수 있는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testCrtPutObjectEmpty() {
		testV2.testCrtPutObjectEmpty();
	}

	/**
	 * 없는 버킷에 단일 업로드·자동 멀티파트 업로드 모두 404 NoSuchBucket 인지 확인
	 */
	@Test
	@Tag("ERROR")
	void testCrtPutObjectNoSuchBucket() {
		testV2.testCrtPutObjectNoSuchBucket();
	}

	/**
	 * 자동 멀티파트 업로드에 메타데이터·Content-Type 등 헤더가 전달되는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testCrtMultipartMetadata() {
		testV2.testCrtMultipartMetadata();
	}

	/**
	 * 자동 멀티파트 업로드에 태그가 전달되는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testCrtMultipartTagging() {
		testV2.testCrtMultipartTagging();
	}

	/**
	 * 자동 멀티파트 업로드에 canned ACL 이 전달되는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testCrtMultipartAcl() {
		testV2.testCrtMultipartAcl();
	}

	/**
	 * 자동 멀티파트 업로드에 SSE-S3 가 적용되는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testCrtMultipartSseS3() {
		testV2.testCrtMultipartSseS3();
	}

	/**
	 * 자동 멀티파트 업로드와 병렬 GET 에 SSE-C 헤더가 파트마다 전달되는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testCrtMultipartSseC() {
		testV2.testCrtMultipartSseC();
	}

	/**
	 * 자동 멀티파트 업로드에 Object Lock 보존·Legal Hold 가 전달되는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testCrtMultipartObjectLock() {
		testV2.testCrtMultipartObjectLock();
	}

	/**
	 * CRT 트레일러 체크섬 업로드(http)가 알고리즘별로 저장되는지 확인
	 */
	@Test
	@Tag("Checksum")
	void testCrtPutObjectChecksum() {
		testV2.testCrtPutObjectChecksum();
	}

	/**
	 * CRT 트레일러 체크섬 업로드(https)가 알고리즘별로 저장되는지 확인
	 */
	@Test
	@Tag("Checksum")
	void testCrtPutObjectChecksumHttps() {
		testV2.testCrtPutObjectChecksumHttps();
	}

	/**
	 * RequestChecksumCalculation 설정에 따라 기본 체크섬이 붙거나 빠지는지 확인
	 */
	@Test
	@Tag("Checksum")
	void testCrtPutObjectChecksumDefault() {
		testV2.testCrtPutObjectChecksumDefault();
	}

	/**
	 * 자동 멀티파트 업로드의 체크섬이 알고리즘별로 저장되는지 확인
	 */
	@Test
	@Tag("Checksum")
	void testCrtMultipartChecksum() {
		testV2.testCrtMultipartChecksum();
	}

	/**
	 * 파트 경계 주변 크기의 오브젝트를 병렬 Range GET 으로 받을 수 있는지 확인
	 */
	@Test
	@Tag("ParallelGet")
	void testCrtGetObjectSizes() {
		testV2.testCrtGetObjectSizes();
	}

	/**
	 * 멀티파트 오브젝트를 업로드 파트와 다른 크기로 나눠 받을 수 있는지 확인
	 */
	@Test
	@Tag("ParallelGet")
	void testCrtGetObjectMultipartObject() {
		testV2.testCrtGetObjectMultipartObject();
	}

	/**
	 * 사용자 Range 가 파트 경계를 걸칠 때 Content-Range 와 내용이 맞는지 확인
	 */
	@Test
	@Tag("ParallelGet")
	void testCrtGetObjectRange() {
		testV2.testCrtGetObjectRange();
	}

	/**
	 * 오브젝트 크기를 넘는 Range 는 416 InvalidRange 인지 확인
	 */
	@Test
	@Tag("ERROR")
	void testCrtGetObjectRangeInvalid() {
		testV2.testCrtGetObjectRangeInvalid();
	}

	/**
	 * partNumber 를 지정한 GET 이 그 파트만 받는지 확인
	 */
	@Test
	@Tag("ParallelGet")
	void testCrtGetObjectPartNumber() {
		testV2.testCrtGetObjectPartNumber();
	}

	/**
	 * 병렬 GET 에서 If-Match·If-None-Match 조건이 맞게 처리되는지 확인
	 */
	@Test
	@Tag("ParallelGet")
	void testCrtGetObjectConditional() {
		testV2.testCrtGetObjectConditional();
	}

	/**
	 * 없는 키·버킷 GET 이 404 NoSuchKey·NoSuchBucket 인지 확인
	 */
	@Test
	@Tag("ERROR")
	void testCrtGetObjectNotFound() {
		testV2.testCrtGetObjectNotFound();
	}
}
