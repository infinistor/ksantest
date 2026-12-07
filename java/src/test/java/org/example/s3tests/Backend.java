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
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

public class Backend {
	@org.junit.jupiter.api.BeforeAll
	static void beforeAll() {
		System.out.println("Backend Start");
	}

	@org.junit.jupiter.api.AfterAll
	static void afterAll() {
		System.out.println("Backend End");
	}

	org.example.testV2.Backend testV2 = new org.example.testV2.Backend();

	/**
	 * 테스트 완료 후 정리 작업을 수행합니다.
	 * 
	 * @param testInfo 테스트 정보
	 */
	@AfterEach
	void clear(TestInfo testInfo) {
		testV2.clear(testInfo);
	}

	// /**
	// * PutObject가 정상 동작하는지 확인
	// */
	// @Test
	// @Tag("PUT")
	// void testPutObject() {
	// testV2.testPutObject();
	// }

	// /**
	// * GetObject가 정상 동작하는지 확인
	// */
	// @Test
	// @Tag("GET")
	// void testGetObject() {
	// testV2.testGetObject();
	// }

	// /**
	// * GetObject => PutObject가 정상 동작하는지 확인
	// */
	// @Test
	// @Tag("GET")
	// void testGetPut() {
	// testV2.testGetPut();
	// }

	// /**
	// * DeleteObject가 정상 동작하는지 확인
	// */
	// @Test
	// @Tag("DELETE")
	// void testDeleteObject() {
	// testV2.testDeleteObject();
	// }

	// /**
	// * CopyObject가 정상 동작하는지 확인
	// */
	// @Test
	// @Tag("COPY")
	// void testCopyObject() {
	// testV2.testCopyObject();
	// }

	// /**
	// * MultipartUpload가 정상 동작하는지 확인
	// */
	// @Test
	// @Tag("MULTIPART")
	// void testMultipartUpload() {
	// testV2.testMultipartUpload();
	// }

	// /**
	// * PutObjectAcl가 정상 동작하는지 확인
	// */
	// @Test
	// @Tag("ACL")
	// void testPutObjectAcl() {
	// testV2.testPutObjectAcl();
	// }

	// /**
	// * GetObjectAcl가 정상 동작하는지 확인
	// */
	// @Test
	// @Tag("ACL")
	// void testGetObjectAcl() {
	// testV2.testGetObjectAcl();
	// }

	// /**
	// * PutObjectTagging가 정상 동작하는지 확인
	// */
	// @Test
	// @Tag("TAGGING")
	// void testPutObjectTagging() {
	// testV2.testPutObjectTagging();
	// }

	// /**
	// * GetObjectTagging가 정상 동작하는지 확인
	// */
	// @Test
	// @Tag("TAGGING")
	// void testGetObjectTagging() {
	// testV2.testGetObjectTagging();
	// }

	// /**
	// * DeleteObjectTagging가 정상 동작하는지 확인
	// */
	// @Test
	// @Tag("TAGGING")
	// void testDeleteObjectTagging() {
	// testV2.testDeleteObjectTagging();
	// }

	/**
	 * [Versioning] PutObject가 정상 동작하는지 확인
	 */
	@Test
	@Tag("PUT")
	void testPutObjectVersioning() {
		testV2.testPutObjectVersioning();
	}

	/**
	 * [Versioning] PutObject 버전 정보 추가시 정상 동작 확인
	 */
	@Test
	@Tag("PUT")
	void testPutObjectVersioningWithVersionId() {
		testV2.testPutObjectVersioningWithVersionId();
	}

	/**
	 * [Versioning] GetObject가 정상 동작하는지 확인
	 */
	@Test
	@Tag("GET")
	void testGetObjectVersioning() {
		testV2.testGetObjectVersioning();
	}

	/**
	 * [Versioning] DeleteObject가 정상 동작하는지 확인
	 */
	@Test
	@Tag("DELETE")
	void testDeleteObjectVersioning() {
		testV2.testDeleteObjectVersioning();
	}

	/**
	 * [Versioning] DeleteObjects가 정상 동작하는지 확인
	 */
	@Test
	@Tag("DELETE")
	void testDeleteObjectsVersioning() {
		testV2.testDeleteObjectsVersioning();
	}

	/**
	 * [Versioning] HeadObject가 정상 동작하는지 확인
	 */
	@Test
	@Tag("HEAD")
	void testHeadObjectVersioning() {
		testV2.testHeadObjectVersioning();
	}

	/**
	 * [Versioning] CopyObject가 정상 동작하는지 확인
	 */
	@Test
	@Tag("COPY")
	void testCopyObjectVersioning() {
		testV2.testCopyObjectVersioning();
	}

	/**
	 * [Versioning] MultipartUpload가 정상 동작하는지 확인
	 */
	@Test
	@Tag("MULTIPART")
	void testMultipartUploadVersioning() {
		testV2.testMultipartUploadVersioning();
	}

	/**
	 * [Versioning] PutObjectAcl가 정상 동작하는지 확인
	 */
	@Test
	@Tag("ACL")
	void testPutObjectAclVersioning() {
		testV2.testPutObjectAclVersioning();
	}

	/**
	 * [Versioning] GetObjectAcl가 정상 동작하는지 확인
	 */
	@Test
	@Tag("ACL")
	void testGetObjectAclVersioning() {
		testV2.testGetObjectAclVersioning();
	}

	/**
	 * [Versioning] PutObjectTagging가 정상 동작하는지 확인
	 */
	@Test
	@Tag("TAGGING")
	void testPutObjectTaggingVersioning() {
		testV2.testPutObjectTaggingVersioning();
	}

	/**
	 * [Versioning] GetObjectTagging가 정상 동작하는지 확인
	 */
	@Test
	@Tag("TAGGING")
	void testGetObjectTaggingVersioning() {
		testV2.testGetObjectTaggingVersioning();
	}

	/**
	 * [Versioning] DeleteObjectTagging가 정상 동작하는지 확인
	 */
	@Test
	@Tag("TAGGING")
	void testDeleteObjectTaggingVersioning() {
		testV2.testDeleteObjectTaggingVersioning();
	}

	/**
	 * [Versioning] PutObjectRetention가 정상 동작하는지 확인
	 */
	@Test
	@Tag("RETENTION")
	void testPutObjectRetentionVersioning() {
		testV2.testPutObjectRetentionVersioning();
	}

	/**
	 * [Versioning] GetObjectRetention가 정상 동작하는지 확인
	 */
	@Test
	@Tag("RETENTION")
	void testGetObjectRetentionVersioning() {
		testV2.testGetObjectRetentionVersioning();
	}

	/**
	 * [Versioning] PutObjectRetention 후 GetObjectRetention으로 조회가 정상 동작하는지 확인
	 */
	@Test
	@Tag("RETENTION")
	void testPutAndGetObjectRetentionVersioning() {
		testV2.testPutAndGetObjectRetentionVersioning();
	}

	/**
	 * PutObject 복제가 정상 동작하는지 확인
	 */
	@Test
	@Tag("Replication")
	void testPutObjectReplication() {
		testV2.testPutObjectReplication();
	}

	/**
	 * PutObject 태그가 복제되는지 확인
	 */
	@Test
	@Tag("Replication")
	void testPutObjectWithTaggingReplication() {
		testV2.testPutObjectWithTaggingReplication();
	}

	/**
	 * PutObject 헤더와 메타데이터가 복제되는지 확인
	 */
	@Test
	@Tag("Replication")
	void testPutObjectWithMetadataReplication() {
		testV2.testPutObjectWithMetadataReplication();
	}

	/**
	 * CopyObject 복제가 정상 동작하는지 확인
	 */
	@Test
	@Tag("Replication")
	void testCopyObjectReplication() {
		testV2.testCopyObjectReplication();
	}

	/**
	 * CopyObject 태그가 복제되는지 확인
	 */
	@Test
	@Tag("Replication")
	void testCopyObjectWithTaggingReplication() {
		testV2.testCopyObjectWithTaggingReplication();
	}

	/**
	 * CopyObject 헤더와 메타데이터가 복제되는지 확인
	 */
	@Test
	@Tag("Replication")
	void testCopyObjectWithMetadataReplication() {
		testV2.testCopyObjectWithMetadataReplication();
	}

	/**
	 * CopyObject 메타데이터가 Replace되었을 경우 복제되는지 확인
	 */
	@Test
	@Tag("Replication")
	void testCopyObjectMetadataReplaceReplication() {
		testV2.testCopyObjectMetadataReplaceReplication();
	}

	/**
	 * MultipartUpload 복제가 정상 동작하는지 확인
	 */
	@Test
	@Tag("Replication")
	void testMultipartUploadReplication() {
		testV2.testMultipartUploadReplication();
	}

	/**
	 * MultipartUpload 태그가 복제되는지 확인
	 */
	@Test
	@Tag("Replication")
	void testMultipartUploadWithTaggingReplication() {
		testV2.testMultipartUploadWithTaggingReplication();
	}

	/**
	 * MultipartUpload 헤더와 메타데이터가 복제되는지 확인
	 */
	@Test
	@Tag("Replication")
	void testMultipartUploadWithMetadataReplication() {
		testV2.testMultipartUploadWithMetadataReplication();
	}

	/**
	 * PutObjectAcl 복제가 정상 동작하는지 확인
	 */
	@Test
	@Tag("Replication")
	void testPutObjectAclReplication() {
		testV2.testPutObjectAclReplication();
	}

	/**
	 * putObjectTagging 복제가 정상 동작하는지 확인
	 */
	@Test
	@Tag("Replication")
	void testPutObjectTaggingReplication() {
		testV2.testPutObjectTaggingReplication();
	}

	/**
	 * deleteObject 복제가 정상 동작하는지 확인
	 */
	@Test
	@Tag("Replication")
	void testDeleteObjectReplication() {
		testV2.testDeleteObjectReplication();
	}

	/**
	 * deleteObjectTagging 복제가 정상 동작하는지 확인
	 */
	@Test
	@Tag("Replication")
	void testDeleteObjectTaggingReplication() {
		testV2.testDeleteObjectTaggingReplication();
	}

	/**
	 * [Versioning] Backend 헤더로 체크섬 값을 지정해 업로드하면 일반 업로드와 같이 체크섬이 저장되는지 확인
	 */
	@Test
	@Tag("PUT")
	void testPutObjectChecksumVersioning() {
		testV2.testPutObjectChecksumVersioning();
	}

	/**
	 * [Versioning] 복제와 같이 원본 버전 ID와 체크섬 값을 지정해 Backend 헤더로 업로드하면 체크섬이 보존되는지 확인
	 */
	@Test
	@Tag("PUT")
	void testPutObjectChecksumVersioningWithVersionId() {
		testV2.testPutObjectChecksumVersioningWithVersionId();
	}

	/**
	 * [Versioning] Backend 헤더로 FULL_OBJECT 체크섬을 지정해 멀티파트 업로드하면 일반 업로드와 같이 체크섬이 저장되는지 확인
	 */
	@Test
	@Tag("MULTIPART")
	void testMultipartUploadChecksumVersioning() {
		testV2.testMultipartUploadChecksumVersioning();
	}

	/**
	 * [Versioning] 복제기와 같이 원본 체크섬 헤더(객체 전체 값)를 멀티파트 시작 요청에 복사하고 파트를 다르게 나눠
	 * Backend 헤더로 업로드해도 성공하는지 확인 (COMPOSITE, FULL_OBJECT)
	 */
	@Test
	@Tag("MULTIPART")
	void testMultipartUploadChecksumReplication() {
		testV2.testMultipartUploadChecksumReplication();
	}

	/**
	 * GOVERNANCE 보존을 bypass + 빈 Retention 으로 제거하면 복제 대상의 보존도 제거되는지 확인
	 */
	@Test
	@Tag("Replication")
	void testPutObjectRetentionRemoveReplication() {
		testV2.testPutObjectRetentionRemoveReplication();
	}

	/**
	 * 복제 상태 갱신 요청(PUT /{bucket}/-)으로 원본의 x-amz-replication-status 가 COMPLETED, FAILED 로 바뀌는지 확인
	 */
	@Test
	@Tag("Replication")
	void testPutObjectReplicationStatus() {
		testV2.testPutObjectReplicationStatus();
	}

	/**
	 * 복제 상태 갱신 요청에 REPLICA 상태나 빈 ObjectList 를 보내면 InvalidArgument 로 거부되는지 확인
	 */
	@Test
	@Tag("Replication")
	void testPutObjectReplicationStatusInvalid() {
		testV2.testPutObjectReplicationStatusInvalid();
	}

	/**
	 * 수명주기 삭제(Backend DeleteObjects)는 보존·Legal Hold 가 걸린 버전을 지우지 못하고, 잠기지 않은 버전만 지우는지 확인
	 */
	@Test
	@Tag("Lifecycle")
	void testLifecycleDeleteObjectsObjectLock() {
		testV2.testLifecycleDeleteObjectsObjectLock();
	}

	/**
	 * 수명주기 만료(버전 지정 없는 Backend DeleteObjects)는 보존이 걸린 오브젝트에도 삭제 마커를 만드는지 확인
	 */
	@Test
	@Tag("Lifecycle")
	void testLifecycleExpireLockedCurrentVersion() {
		testV2.testLifecycleExpireLockedCurrentVersion();
	}

	/**
	 * 수명주기의 미완료 멀티파트 정리(Backend AbortMultipartUpload)로 사용자의 업로드가 중단되는지 확인
	 */
	@Test
	@Tag("Lifecycle")
	void testLifecycleAbortMultipartUpload() {
		testV2.testLifecycleAbortMultipartUpload();
	}

	/**
	 * 버전 관리를 쓰지 않는 버킷에 복제가 아닌 백엔드 PUT(로그 전달)을 하면 null 버전 하나로 덮어쓰는지 확인
	 */
	@Test
	@Tag("PUT")
	void testPutObjectBackendUnversioned() {
		testV2.testPutObjectBackendUnversioned();
	}

	/**
	 * 버전 관리가 Enabled 가 아닌 버킷에는 복제 PUT 이 BadRequest 로 거부되는지 확인
	 */
	@Test
	@Tag("ERROR")
	void testPutObjectReplicationVersioningNotEnabled() {
		testV2.testPutObjectReplicationVersioningNotEnabled();
	}

	/**
	 * 같은 버전 ID 로 복제를 다시 보내면(재시도) 버전이 늘지 않고 내용만 바뀌는지 확인
	 */
	@Test
	@Tag("Replication")
	void testPutObjectReplicationSameVersionId() {
		testV2.testPutObjectReplicationSameVersionId();
	}

	/**
	 * 백엔드 헤더는 백엔드 키로 서명한 요청에서만 통하는지 확인
	 */
	@Test
	@Tag("ERROR")
	void testBackendHeaderAuthentication() {
		testV2.testBackendHeaderAuthentication();
	}

	/**
	 * 일반 사용자 요청의 버전 ID 헤더(x-ksan-version-id, x-ifs-version-id)는 무시하고 최신 버전을 돌려주는지 확인
	 */
	@Test
	@Tag("GET")
	void testVersionIdHeaderIgnoredForUser() {
		testV2.testVersionIdHeaderIgnoredForUser();
	}

	/**
	 * 백엔드 단건 DeleteObject 도 보존·Legal Hold 가 걸린 버전은 지우지 못하고, 잠기지 않은 버전만 지우는지 확인
	 */
	@Test
	@Tag("Lifecycle")
	void testBackendDeleteObjectObjectLock() {
		testV2.testBackendDeleteObjectObjectLock();
	}

	/**
	 * 버전 지정 액션을 허용받지 못한 사용자가 버전 ID 헤더를 붙여도 옛 버전을 읽거나 지우지 못하고, 헤더 없는 요청과 같게 처리되는지 확인
	 */
	@Test
	@Tag("Policy")
	void testVersionIdHeaderIgnoredWithPolicy() {
		testV2.testVersionIdHeaderIgnoredWithPolicy();
	}

	/**
	 * Backend GetObject·HeadObject 가 일반 요청과 같은 x-amz-checksum-* 응답 헤더를 돌려주는지 확인
	 * (GW KsanGetObject·KsanHeadObject 체크섬 누락 회귀 확인, replication-usage TC11)
	 */
	@Test
	@Tag("GET")
	void testBackendGetHeadObjectChecksumHeaders() {
		testV2.testBackendGetHeadObjectChecksumHeaders();
	}

	/**
	 * Backend PutObject 복제의 원본(일반·SSE) × 대상 버킷(일반·기본 암호화) 4가지 암호화·내용 확인
	 */
	@Test
	@Tag("Replication")
	void testBackendPutObjectEncryptionReplication() {
		testV2.testBackendPutObjectEncryptionReplication();
	}

	/**
	 * Backend CopyObject 복제의 원본(일반·SSE) × 대상 버킷(일반·기본 암호화) 4가지 암호화·내용 확인
	 * (암호화는 일반 CopyObject 결과와 같아야 한다)
	 */
	@Test
	@Tag("Replication")
	void testBackendCopyObjectEncryptionReplication() {
		testV2.testBackendCopyObjectEncryptionReplication();
	}

	/**
	 * Backend 멀티파트 복제의 원본(일반·SSE) × 대상 버킷(일반·기본 암호화) 4가지 암호화·내용 확인
	 * (일반→기본 암호화 칸은 GW KsanCreateMultipartUpload 기본 암호화 누락 회귀 확인, replication-usage TC23)
	 */
	@Test
	@Tag("Replication")
	void testBackendMultipartUploadEncryptionReplication() {
		testV2.testBackendMultipartUploadEncryptionReplication();
	}

	/**
	 * Backend GetObjectAttributes 가 고르지 않은 파트 멀티파트의 구성(파트 수·크기·체크섬)을 일반 요청과 같게
	 * 돌려주는지 확인 (원본 파트 구성대로 하는 복제의 전제, ObjectParts 이어 받기 포함)
	 */
	@Test
	@Tag("Replication")
	void testBackendGetObjectAttributesParts() {
		testV2.testBackendGetObjectAttributesParts();
	}

	/**
	 * 원본 파트 구성대로 Backend 멀티파트 복제한 복제본의 ETag·체크섬·파트 구성·내용이 원본과 같은지 확인
	 * (replication-usage MP01 과 같은 기준)
	 */
	@Test
	@Tag("Replication")
	void testBackendMultipartUploadLayoutReplication() {
		testV2.testBackendMultipartUploadLayoutReplication();
	}

	/**
	 * Backend HeadObject partNumber 가 일반 HeadObject 와 같이 파트 크기·x-amz-mp-parts-count 를 돌려주는지 확인
	 * (GW KsanHeadObject 가 partNumber 를 무시하는지)
	 */
	@Test
	@Tag("Replication")
	void testBackendHeadObjectPartNumber() {
		testV2.testBackendHeadObjectPartNumber();
	}

	/**
	 * storagemove 에 StorageClass 가 없거나 비어 있으면 400 이고 오브젝트가 그대로인지 확인
	 */
	@Test
	@Tag("StorageMove")
	void testBackendStorageMoveNoStorageClass() throws Exception {
		testV2.testBackendStorageMoveNoStorageClass();
	}

	/**
	 * storagemove 에 사용자 디스크 풀에 없는 StorageClass 를 주면 400 이고 오브젝트가 그대로인지 확인
	 */
	@Test
	@Tag("StorageMove")
	void testBackendStorageMoveUnknownStorageClass() throws Exception {
		testV2.testBackendStorageMoveUnknownStorageClass();
	}

	/**
	 * 이미 STANDARD 인 오브젝트에 StorageClass=STANDARD 로 두 번 보내면 둘 다 200 이고 아무것도 바뀌지 않는지 확인
	 */
	@Test
	@Tag("StorageMove")
	void testBackendStorageMoveSameClass() throws Exception {
		testV2.testBackendStorageMoveSameClass();
	}

	/**
	 * StorageClass=GLACIER 로 옮기면 HeadObject 의 StorageClass 가 GLACIER 가 되고, 다시 보내도 그대로인지 확인
	 */
	@Test
	@Tag("StorageMove")
	void testBackendStorageMoveArchive() throws Exception {
		testV2.testBackendStorageMoveArchive();
	}

	/**
	 * 버전 관리 버킷에서 비현재 버전을 옮겨도 현재 버전이 그대로인지 확인
	 */
	@Test
	@Tag("StorageMove")
	void testBackendStorageMoveNoncurrentVersion() throws Exception {
		testV2.testBackendStorageMoveNoncurrentVersion();
	}

	/**
	 * 삭제 마커 버전에 storagemove 를 보내면 200(아무것도 하지 않음)이고 버전 목록이 그대로인지 확인
	 */
	@Test
	@Tag("StorageMove")
	void testBackendStorageMoveDeleteMarker() throws Exception {
		testV2.testBackendStorageMoveDeleteMarker();
	}

	/**
	 * storagemove 도중 같은 오브젝트를 지우면 이동이 끝난 뒤에도 다시 생기지 않는지 확인
	 */
	@Test
	@Tag("StorageMove")
	void testBackendStorageMoveDeleteDuringMove() throws Exception {
		testV2.testBackendStorageMoveDeleteDuringMove();
	}

	/**
	 * 버전 관리 없는 버킷에서 storagemove 도중 같은 키에 새로 올리면 이동이 끝난 뒤 새 내용이 남는지 확인
	 */
	@Test
	@Tag("StorageMove")
	void testBackendStorageMoveOverwriteDuringMove() throws Exception {
		testV2.testBackendStorageMoveOverwriteDuringMove();
	}
}
