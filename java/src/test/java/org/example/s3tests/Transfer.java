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
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * 고수준 전송 도구(S3TransferManager + Java 멀티파트 클라이언트) 테스트 (Java SDK v2 전용, V1 짝 없음)
 */
class Transfer {
	@org.junit.jupiter.api.BeforeAll
	static void beforeAll() {
		System.out.println("Transfer Start");
	}

	@org.junit.jupiter.api.AfterAll
	static void afterAll() {
		System.out.println("Transfer End");
	}

	org.example.testV2.Transfer testV2 = new org.example.testV2.Transfer();

	/**
	 * 테스트 정리 작업 수행
	 */
	@AfterEach
	void clear(TestInfo testInfo) {
		testV2.clear(testInfo);
	}

	/**
	 * 기준값보다 1 바이트 작은 업로드는 단일 PutObject 로 올라가는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testTransferUploadBelowThreshold() {
		testV2.testTransferUploadBelowThreshold();
	}

	/**
	 * 기준값과 같은 크기의 업로드가 나뉘는지 확인 (Java 는 단일 PutObject)
	 */
	@Test
	@Tag("AutoMultipart")
	void testTransferUploadAtThreshold() {
		testV2.testTransferUploadAtThreshold();
	}

	/**
	 * 기준값보다 1 바이트 큰 업로드가 두 파트로 나뉘는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testTransferUploadAboveThreshold() {
		testV2.testTransferUploadAboveThreshold();
	}

	/**
	 * 파트 크기의 배수가 아니면 마지막 파트만 짧은지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testTransferUploadLastPartShort() {
		testV2.testTransferUploadLastPartShort();
	}

	/**
	 * 파트 크기의 배수면 모든 파트 크기가 같은지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testTransferUploadPartSizeMultiple() {
		testV2.testTransferUploadPartSizeMultiple();
	}

	/**
	 * 0 바이트 업로드가 단일 PutObject 로 올라가는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testTransferUploadEmpty() {
		testV2.testTransferUploadEmpty();
	}

	/**
	 * 없는 버킷에 업로드하면 단일·멀티파트 모두 404 NoSuchBucket 인지 확인
	 */
	@Test
	@Tag("ERROR")
	void testTransferUploadNoSuchBucket() {
		testV2.testTransferUploadNoSuchBucket();
	}

	/**
	 * 길이를 모르는 본문도 파트 크기로 나눠 올리는지 확인
	 */
	@Test
	@Tag("AutoMultipart")
	void testTransferUploadStream() {
		testV2.testTransferUploadStream();
	}

	/**
	 * 메타데이터·Content-Type·Cache-Control·Content-Disposition 이 멀티파트 업로드에 전달되는지 확인
	 */
	@Test
	@Tag("Header")
	void testTransferUploadMetadata() {
		testV2.testTransferUploadMetadata();
	}

	/**
	 * 태그가 멀티파트 업로드에 전달되는지 확인
	 */
	@Test
	@Tag("Header")
	void testTransferUploadTagging() {
		testV2.testTransferUploadTagging();
	}

	/**
	 * canned ACL 이 멀티파트 업로드에 전달되는지 확인
	 */
	@Test
	@Tag("Header")
	void testTransferUploadAcl() {
		testV2.testTransferUploadAcl();
	}

	/**
	 * SSE-S3 가 멀티파트 업로드에 전달되는지 확인
	 */
	@Test
	@Tag("Header")
	void testTransferUploadSseS3() {
		testV2.testTransferUploadSseS3();
	}

	/**
	 * SSE-C 키가 멀티파트 업로드의 모든 요청에 전달되는지 확인
	 */
	@Test
	@Tag("Header")
	void testTransferUploadSseC() {
		testV2.testTransferUploadSseC();
	}

	/**
	 * Object Lock 보존·Legal Hold 가 멀티파트 업로드에 전달되는지 확인
	 */
	@Test
	@Tag("Header")
	void testTransferUploadObjectLock() {
		testV2.testTransferUploadObjectLock();
	}

	/**
	 * 알고리즘을 주지 않은 업로드의 기본 체크섬과 타입 확인
	 */
	@Test
	@Tag("Checksum")
	void testTransferUploadChecksumDefault() {
		testV2.testTransferUploadChecksumDefault();
	}

	/**
	 * 체크섬 알고리즘 5종을 지정한 멀티파트 업로드의 체크섬 타입·값 확인
	 */
	@Test
	@Tag("Checksum")
	void testTransferUploadChecksumAlgorithm() {
		testV2.testTransferUploadChecksumAlgorithm();
	}

	/**
	 * 크기별 오브젝트를 파일로 받아 내용이 같은지 확인
	 */
	@Test
	@Tag("Download")
	void testTransferDownloadSizes() {
		testV2.testTransferDownloadSizes();
	}

	/**
	 * 멀티파트 오브젝트를 파일로 받아 내용이 같은지 확인
	 */
	@Test
	@Tag("Download")
	void testTransferDownloadMultipartObject() {
		testV2.testTransferDownloadMultipartObject();
	}

	/**
	 * 단일 오브젝트를 Range 요청으로 나눠 받는지 확인 (Java 는 지원하지 않음)
	 */
	@Test
	@Tag("Download")
	@Disabled("Java 멀티파트 클라이언트는 멀티파트 오브젝트만 partNumber 로 나눠 받고 Range 로 나누지 않는다")
	void testTransferDownloadRangeParallel() {
		testV2.testTransferDownloadRangeParallel();
	}

	/**
	 * 없는 키를 받으면 404 NoSuchKey 인지 확인
	 */
	@Test
	@Tag("ERROR")
	void testTransferDownloadNotFound() {
		testV2.testTransferDownloadNotFound();
	}

	/**
	 * SSE-C 멀티파트 오브젝트를 키를 붙여 받을 수 있는지 확인
	 */
	@Test
	@Tag("Download")
	void testTransferDownloadSseC() {
		testV2.testTransferDownloadSseC();
	}

	/**
	 * 업로드 본문이 중간에 실패했을 때 멀티파트 업로드가 남는지 확인 (Java 는 중단하지 않음)
	 */
	@Test
	@Tag("Abort")
	void testTransferUploadAbortOnFailure() {
		testV2.testTransferUploadAbortOnFailure();
	}

	/**
	 * If-None-Match:* 멀티파트 업로드는 없는 키에만 올라가고 있으면 412 인지 확인
	 */
	@Test
	@Tag("Conditional")
	void testTransferUploadIfNoneMatch() {
		testV2.testTransferUploadIfNoneMatch();
	}

	/**
	 * If-Match 멀티파트 업로드는 ETag 가 맞을 때만 덮어쓰고 틀리면 412 인지 확인
	 */
	@Test
	@Tag("Conditional")
	void testTransferUploadIfMatch() {
		testV2.testTransferUploadIfMatch();
	}

	/**
	 * 기준값보다 작은 단일 PutObject 에도 If-None-Match 가 적용되는지 확인
	 */
	@Test
	@Tag("Conditional")
	void testTransferUploadIfNoneMatchSingle() {
		testV2.testTransferUploadIfNoneMatchSingle();
	}

	/**
	 * 미리 계산한 전체 CRC32 로 멀티파트를 FULL_OBJECT 로 완료하는지 확인
	 */
	@Test
	@Tag("Checksum")
	void testTransferUploadChecksumFullObject() {
		testV2.testTransferUploadChecksumFullObject();
	}

	/**
	 * 틀린 전체 CRC32 로 올린 멀티파트가 400 으로 실패하는지 확인
	 */
	@Test
	@Tag("Checksum")
	void testTransferUploadChecksumMismatch() {
		testV2.testTransferUploadChecksumMismatch();
	}

	/**
	 * If-Match 다운로드는 ETag 가 맞을 때만 받고 틀리면 412 인지 확인
	 */
	@Test
	@Tag("Download")
	void testTransferDownloadIfMatch() {
		testV2.testTransferDownloadIfMatch();
	}

	/**
	 * 버전을 지정한 다운로드가 이전 버전을 받는지 확인
	 */
	@Test
	@Tag("Download")
	void testTransferDownloadVersion() {
		testV2.testTransferDownloadVersion();
	}

	/**
	 * 사용자가 지정한 Range 만 받는지 확인
	 */
	@Test
	@Tag("Download")
	void testTransferDownloadUserRange() {
		testV2.testTransferDownloadUserRange();
	}

	/**
	 * 응답 체크섬 검증을 켜고 단일·멀티파트 오브젝트를 받을 수 있는지 확인
	 */
	@Test
	@Tag("Download")
	void testTransferDownloadChecksumValidation() {
		testV2.testTransferDownloadChecksumValidation();
	}

	/**
	 * 업로드를 취소하면 오브젝트가 생기지 않는지 확인 (Java 는 멀티파트 업로드가 남음)
	 */
	@Test
	@Tag("Abort")
	void testTransferUploadCancel() {
		testV2.testTransferUploadCancel();
	}

	/**
	 * 진행 중인 업로드를 다른 클라이언트가 중단하면 404 NoSuchUpload 로 실패하는지 확인
	 */
	@Test
	@Tag("Abort")
	void testTransferUploadAbortedExternally() {
		testV2.testTransferUploadAbortedExternally();
	}
}
