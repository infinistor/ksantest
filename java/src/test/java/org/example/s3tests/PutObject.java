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

import java.io.IOException;
import java.net.MalformedURLException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

class PutObject {
	@org.junit.jupiter.api.BeforeAll
	static void beforeAll() {
		System.out.println("PutObject Start");
	}

	@org.junit.jupiter.api.AfterAll
	static void afterAll() {
		System.out.println("PutObject End");
	}


	org.example.test.PutObject test = new org.example.test.PutObject();
	org.example.testV2.PutObject testV2 = new org.example.testV2.PutObject();

	@AfterEach
	void clear(TestInfo testInfo) {
		test.clear(testInfo);
		testV2.clear(testInfo);
	}

	@Test
	@Tag("PUT")
	// 오브젝트가 올바르게 생성되는지 확인
	void testBucketListDistinct() {
		test.testBucketListDistinct();
		testV2.testBucketListDistinct();
	}

	@Test
	@Tag("ERROR")
	// 존재하지 않는 버킷에 오브젝트 업로드할 경우 실패 확인
	void testObjectWriteToNonExistBucket() {
		test.testObjectWriteToNonExistBucket();
		testV2.testObjectWriteToNonExistBucket();
	}

	@Test
	@Tag("Metadata")
	// 0바이트로 업로드한 오브젝트가 실제로 0바이트인지 확인
	void testObjectHeadZeroBytes() {
		test.testObjectHeadZeroBytes();
		testV2.testObjectHeadZeroBytes();
	}

	@Test
	@Tag("Metadata")
	// 업로드한 오브젝트의 ETag가 올바른지 확인
	void testObjectWriteCheckEtag() {
		test.testObjectWriteCheckEtag();
		testV2.testObjectWriteCheckEtag();
	}

	@Test
	@Tag("CacheControl")
	// 캐시(시간)를 설정하고 업로드한 오브젝트가 올바르게 반영되었는지 확인
	void testObjectWriteCacheControl() {
		test.testObjectWriteCacheControl();
		testV2.testObjectWriteCacheControl();
	}

	@Test
	@Disabled("JAVA에서는 헤더만료일시 설정이 내부전용으로 되어있어 설정되지 않음")
	@Tag("Expires")
	// 캐시(날짜)를 설정하고 업로드한 오브젝트가 올바르게 반영되었는지 확인
	void testObjectWriteExpires() {
		test.testObjectWriteExpires();
		testV2.testObjectWriteExpires();
	}

	@Test
	@Tag("Update")
	// 오브젝트의 기본 작업을 모드 올바르게 할 수 있는지 확인(read, write, update, delete)
	void testObjectWriteReadUpdateReadDelete() {
		test.testObjectWriteReadUpdateReadDelete();
		testV2.testObjectWriteReadUpdateReadDelete();
	}

	@Test
	@Tag("Metadata")
	// 오브젝트에 메타데이터를 추가하여 업로드 할 경우 올바르게 적용되었는지 확인
	void testObjectSetGetMetadataNoneToGood() {
		test.testObjectSetGetMetadataNoneToGood();
		testV2.testObjectSetGetMetadataNoneToGood();
	}

	@Test
	@Tag("Metadata")
	// 오브젝트에 빈 메타데이터를 추가하여 업로드 할 경우 올바르게 적용되었는지 확인
	void testObjectSetGetMetadataNoneToEmpty() {
		test.testObjectSetGetMetadataNoneToEmpty();
		testV2.testObjectSetGetMetadataNoneToEmpty();
	}

	@Test
	@Tag("Metadata")
	// 메타 데이터 업데이트가 올바르게 적용되었는지 확인
	void testObjectSetGetMetadataOverwriteToEmpty() {
		test.testObjectSetGetMetadataOverwriteToEmpty();
		testV2.testObjectSetGetMetadataOverwriteToEmpty();
	}

	@Test
	@Disabled("JAVA에서는 메타데이터에 특수문자 사용시 예외처리되어 에러가 발생하지 않음")
	@Tag("Metadata")
	// 메타데이터에 올바르지 않는 문자열[EOF(\x04)를 사용할 경우 실패 확인
	void testObjectSetGetNonUtf8Metadata() {
		test.testObjectSetGetNonUtf8Metadata();
		testV2.testObjectSetGetNonUtf8Metadata();
	}

	@Test
	@Disabled("JAVA에서는 메타데이터에 특수문자 사용시 예외처리되어 에러가 발생하지 않음")
	@Tag("Metadata")
	// 메타데이터에 올바르지 않는 문자[EOF(\x04)를 문자열 맨앞에 사용할 경우 실패 확인
	void testObjectSetGetMetadataEmptyToUnreadablePrefix() {
		test.testObjectSetGetMetadataEmptyToUnreadablePrefix();
		testV2.testObjectSetGetMetadataEmptyToUnreadablePrefix();
	}

	@Test
	@Disabled("JAVA에서는 메타데이터에 특수문자 사용시 예외처리되어 에러가 발생하지 않음")
	@Tag("Metadata")
	// 메타데이터에 올바르지 않는 문자[EOF(\x04)를 문자열 맨뒤에 사용할 경우 실패 확인
	void testObjectSetGetMetadataEmptyToUnreadableSuffix() {
		test.testObjectSetGetMetadataEmptyToUnreadableSuffix();
		testV2.testObjectSetGetMetadataEmptyToUnreadableSuffix();
	}

	@Test
	@Tag("Metadata")
	// 오브젝트를 메타데이타 없이 덮어쓰기 했을 때, 메타데이타 값이 비어있는지 확인
	void testObjectMetadataReplacedOnPut() {
		test.testObjectMetadataReplacedOnPut();
		testV2.testObjectMetadataReplacedOnPut();
	}

	@Test
	@Tag("Encoding")
	// body의 내용을utf-8로 인코딩한 오브젝트를 업로드 했을때 올바르게 업로드 되었는지 확인
	void testObjectWriteFile() {
		test.testObjectWriteFile();
		testV2.testObjectWriteFile();
	}

	@Test
	@Tag("SpecialKeyName")
	// 오브젝트 이름과 내용이 모두 특수문자인 오브젝트 여러개를 업로드 할 경우 모두 재대로 업로드 되는지 확인
	void testBucketCreateSpecialKeyNames() {
		test.testBucketCreateSpecialKeyNames();
		testV2.testBucketCreateSpecialKeyNames();
	}

	@Test
	@Tag("SpecialKeyName")
	// [_], [/]가 포함된 이름을 가진 오브젝트를 업로드 한뒤 prefix정보를 설정한 GetObjectList가 가능한지
	// 확인
	void testBucketListSpecialPrefix() {
		test.testBucketListSpecialPrefix();
		testV2.testBucketListSpecialPrefix();
	}

	@Test
	@Tag("Lock")
	// [버킷의 Lock옵션을 활성화] LegalHold와 Lock유지기한을 설정하여 오브젝트 업로드할 경우 설정이 적용되는지
	// 메타데이터를 통해 확인
	void testObjectLockUploadingObj() {
		test.testObjectLockUploadingObj();
		testV2.testObjectLockUploadingObj();
	}

	@Test
	@Tag("Space")
	// 오브젝트의 중간에 공백문자가 들어갔을 경우 올바르게 동작하는지 확인
	void testObjectInfixSpace() {
		test.testObjectInfixSpace();
		testV2.testObjectInfixSpace();
	}

	@Test
	@Tag("Space")
	// 오브젝트의 마지막에 공백문자가 들어갔을 경우 올바르게 동작하는지 확인
	void testObjectSuffixSpace() {
		test.testObjectSuffixSpace();
		testV2.testObjectSuffixSpace();
	}

	@Test
	@Tag("SpecialCharacters")
	// [AWS SDK V1 전용][SignatureVersion2] 특수문자를 포함한 비어있는 오브젝트 업로드 성공 확인
	void testPutEmptyObjectSignatureVersion_2() {
		test.testPutEmptyObjectSignatureV2();
	}

	@Test
	@Tag("SpecialCharacters")
	// [AWS SDK V1 전용][SignatureVersion4] 특수문자를 포함한 비어있는 오브젝트 업로드 성공 확인
	void testPutEmptyObjectSignatureVersion_4() {
		test.testPutEmptyObjectSignatureV4();
	}

	@Test
	@Tag("SpecialCharacters")
	// [AWS SDK V1 전용][SignatureVersion2] 특수문자를 포함한 오브젝트 업로드 성공 확인
	void testPutObjectSignatureVersion_2() {
		test.testPutObjectSignatureV2();
	}

	@Test
	@Tag("SpecialCharacters")
	// [AWS SDK V1 전용][SignatureVersion4] 특수문자를 포함한 오브젝트 업로드 성공 확인
	void testPutObjectSignatureVersion_4() {
		test.testPutObjectSignatureV4();
	}

	@Test
	@Tag("Encoding")
	// [AWS SDK V1 전용][SignatureVersion4, UseChunkEncoding = true] 특수문자를 포함한 오브젝트 업로드 성공 확인
	void testPutObjectUseChunkEncoding() {
		test.testPutObjectUseChunkEncoding();
	}

	@Test
	@Tag("Encoding")
	// [AWS SDK V1 전용][SignatureVersion4, UseChunkEncoding = true, DisablePayloadSigning =
	// true] 특수문자를 포함한 오브젝트 업로드 성공 확인
	void testPutObjectUseChunkEncodingAndDisablePayloadSigning() {
		test.testPutObjectUseChunkEncodingAndDisablePayloadSigning();
	}

	@Test
	@Tag("Encoding")
	// [AWS SDK V1 전용][SignatureVersion4, UseChunkEncoding = false] 특수문자를 포함한 오브젝트 업로드 성공 확인
	void testPutObjectNotChunkEncoding() {
		test.testPutObjectNotChunkEncoding();
	}

	@Test
	@Tag("Encoding")
	// [AWS SDK V1 전용][SignatureVersion4, UseChunkEncoding = false, DisablePayloadSigning =
	// true] 특수문자를 포함한 오브젝트 업로드 성공 확인
	void testPutObjectNotChunkEncodingAndDisablePayloadSigning() {
		test.testPutObjectNotChunkEncodingAndDisablePayloadSigning();
	}

	@Test
	@Tag("SpecialCharacters")
	// [AWS SDK V2] 특수문자를 포함한 오브젝트 업로드 성공 확인
	void testPutObjectSpecialCharacters() {
		testV2.testPutObjectSpecialCharacters();
	}

	@Test
	@Tag("Encoding")
	// [AWS SDK V2, UseChunkEncoding = true] 특수문자를 포함한 오브젝트 업로드 성공 확인
	void testPutObjectSpecialCharactersUseChunkEncoding() {
		testV2.testPutObjectSpecialCharactersUseChunkEncoding();
	}

	@Test
	@Tag("Encoding")
	// [AWS SDK V2, UseChunkEncoding = true, DisablePayloadSigning = true] 특수문자를 포함한 오브젝트 업로드 성공 확인
	void testPutObjectUseSpecialCharactersChunkEncodingAndDisablePayloadSigning() {
		testV2.testPutObjectUseSpecialCharactersChunkEncodingAndDisablePayloadSigning();
	}

	@Test
	@Tag("Encoding")
	// [AWS SDK V2, UseChunkEncoding = false] 특수문자를 포함한 오브젝트 업로드 성공 확인
	void testPutObjectSpecialCharactersNotChunkEncoding() {
		testV2.testPutObjectSpecialCharactersNotChunkEncoding();
	}

	@Test
	@Tag("Encoding")
	// [AWS SDK V2, UseChunkEncoding = false, DisablePayloadSigning = true] 특수문자를 포함한 오브젝트 업로드 성공 확인
	void testPutObjectSpecialCharactersNotChunkEncodingAndDisablePayloadSigning() {
		testV2.testPutObjectSpecialCharactersNotChunkEncodingAndDisablePayloadSigning();
	}

	@Test
	@Tag("Directory")
	// 폴더의 이름과 동일한 오브젝트 업로드가 가능한지 확인
	void testPutObjectDirAndFile() {
		test.testPutObjectDirAndFile();
		testV2.testPutObjectDirAndFile();
	}

	@Test
	@Tag("Overwrite")
	// 오브젝트를 여러번 업로드 했을때 올바르게 반영되는지 확인
	void testObjectOverwrite() {
		test.testObjectOverwrite();
		testV2.testObjectOverwrite();
	}

	@Test
	@Tag("PUT")
	// 오브젝트 이름에 이모지가 포함될 경우 올바르게 업로드 되는지 확인
	void testObjectEmoji() {
		test.testObjectEmoji();
		testV2.testObjectEmoji();
	}

	@Test
	@Tag("metadata")
	// 메타데이터에 utf-8이 포함될 경우 올바르게 업로드 되는지 확인
	void testObjectSetGetMetadataUtf8() {
		test.testObjectSetGetMetadataUtf8();
		testV2.testObjectSetGetMetadataUtf8();
	}

	@Test
	@Tag("Metadata")
	// 유저 메타데이터 키가 대소문자가 섞여 있어도 소문자로 반환되는지 확인
	void testObjectSetGetMetadataMixedCaseKey() {
		test.testObjectSetGetMetadataMixedCaseKey();
		testV2.testObjectSetGetMetadataMixedCaseKey();
	}

	@Test
	@Tag("checksum")
	// useChunkEncoding을 사용하는 오브젝트 업로드 시 체크섬 계산 및 검증 확인
	void testPutObjectChecksumUseChunkEncoding() {
		testV2.testPutObjectChecksumUseChunkEncoding();
	}

	@Test
	@Tag("checksum")
	// useChunkEncoding을 사용하지 않는 오브젝트 업로드 시 체크섬 계산 및 검증 확인
	void testPutObjectChecksum() {
		testV2.testPutObjectChecksum();
	}

	@Test
	@Tag("checksum")
	// 사전 계산한 체크섬 값을 직접 지정하여 오브젝트 업로드 시 검증 성공 확인
	void testPutObjectChecksumWithValue() {
		testV2.testPutObjectChecksumWithValue();
	}

	@Test
	@Tag("checksum-failure")
	// 잘못된 체크섬 값을 지정하여 오브젝트 업로드 시 BadDigest 실패 확인
	void testPutObjectChecksumFailure() {
		testV2.testPutObjectChecksumFailure();
	}

	@Test
	@Tag("IfMatch")
	// 일치하는 If-Match 조건으로 오브젝트 덮어쓰기 성공 확인
	void testPutObjectIfMatchGood() {
		testV2.testPutObjectIfMatchGood();
	}

	@Test
	@Tag("IfMatch")
	// 일치하지 않는 If-Match 조건으로 오브젝트 덮어쓰기 시 412 실패 확인
	void testPutObjectIfMatchFailed() {
		testV2.testPutObjectIfMatchFailed();
	}

	@Test
	@Tag("IfNoneMatch")
	// 존재하지 않는 키에 If-None-Match: * 조건으로 업로드 성공 확인
	void testPutObjectIfNoneMatchGood() {
		testV2.testPutObjectIfNoneMatchGood();
	}

	@Test
	@Tag("IfNoneMatch")
	// 이미 존재하는 키에 If-None-Match: * 조건으로 업로드 시 412 실패 확인
	void testPutObjectIfNoneMatchFailed() {
		testV2.testPutObjectIfNoneMatchFailed();
	}

	@Test
	@Tag("IfMatch")
	@Tag("IfNoneMatch")
	// If-Match와 If-None-Match를 함께 지정하면 501로 거부되는지 확인
	void testPutObjectIfMatchAndIfNoneMatch() {
		testV2.testPutObjectIfMatchAndIfNoneMatch();
	}

	@Test
	@Tag("KeyLength")
	// 최대 길이(1024자)의 오브젝트 키로 업로드 성공 확인
	void testPutObjectKeyMaxLength() {
		test.testPutObjectKeyMaxLength();
		testV2.testPutObjectKeyMaxLength();
	}

	@Test
	@Tag("KeyLength")
	// 최소 길이(1자)의 오브젝트 키로 업로드 성공 확인
	void testPutObjectKeyMinLength() {
		test.testPutObjectKeyMinLength();
		testV2.testPutObjectKeyMinLength();
	}

	@Test
	@Tag("KeyLength")
	// 최대 길이(1024자)를 초과하는 오브젝트 키로 업로드 실패 확인
	void testPutObjectKeyTooLong() {
		test.testPutObjectKeyTooLong();
		testV2.testPutObjectKeyTooLong();
	}

	@Test
	@Tag("KeyLength")
	// 특수문자로 시작하는 오브젝트 키로 업로드 성공 확인
	void testPutObjectKeySpecialCharactersAtStart() {
		test.testPutObjectKeySpecialCharactersAtStart();
		testV2.testPutObjectKeySpecialCharactersAtStart();
	}

	@Test
	@Tag("KeyLength")
	// 특수문자로 끝나는 오브젝트 키로 업로드 성공 확인
	void testPutObjectKeySpecialCharactersAtEnd() {
		test.testPutObjectKeySpecialCharactersAtEnd();
		testV2.testPutObjectKeySpecialCharactersAtEnd();
	}

	@Test
	@Tag("KeyLength")
	// 유니코드 문자를 포함한 오브젝트 키로 업로드 성공 확인
	void testPutObjectKeyUnicodeCharacters() {
		test.testPutObjectKeyUnicodeCharacters();
		testV2.testPutObjectKeyUnicodeCharacters();
	}

	@Test
	@Tag("KeyLength")
	// 1024바이트를 초과하는 키로 업로드 실패 확인
	void testPutObjectKeyUnicodeCharactersTooLong() {
		test.testPutObjectKeyUnicodeCharactersTooLong();
		testV2.testPutObjectKeyUnicodeCharactersTooLong();
	}

	@Test
	@Tag("KeyLength")
	// 앞뒤 공백문자를 포함한 오브젝트 키로 업로드 성공 확인
	void testPutObjectKeyWithLeadingAndTrailingSpaces() {
		test.testPutObjectKeyWithLeadingAndTrailingSpaces();
		testV2.testPutObjectKeyWithLeadingAndTrailingSpaces();
	}

	@Test
	@Tag("KeyLength")
	// 연속된 슬래시를 포함한 오브젝트 키로 업로드 성공 확인
	void testPutObjectKeyWithConsecutiveSlashes() {
		test.testPutObjectKeyWithConsecutiveSlashes();
		testV2.testPutObjectKeyWithConsecutiveSlashes();
	}

	@Test
	@Tag("KeyLength")
	// 다양한 경계 길이의 오브젝트 키로 업로드 성공 확인
	void testPutObjectKeyBoundaryLengths() {
		test.testPutObjectKeyBoundaryLengths();
		testV2.testPutObjectKeyBoundaryLengths();
	}

	@Test
	@Tag("ContentEncoding")
	// aws-chunked로 업로드한 오브젝트에 Content-Encoding: aws-chunked가 저장되지 않는지 확인
	void testPutObjectAwsChunkedNotStored() throws MalformedURLException {
		test.testPutObjectAwsChunkedNotStored();
		testV2.testPutObjectAwsChunkedNotStored();
	}

	@Test
	@Tag("ContentEncoding")
	// Content-Encoding: aws-chunked,gzip으로 업로드하면 gzip만 저장되는지 확인
	void testPutObjectAwsChunkedWithGzip() throws MalformedURLException {
		test.testPutObjectAwsChunkedWithGzip();
		testV2.testPutObjectAwsChunkedWithGzip();
	}

	@Test
	@Tag("ContentEncoding")
	// 본문 해시를 서명하지 않은 PutObject에 Content-Encoding: aws-chunked를 실으면 400 InvalidArgument인지 확인
	void testPutObjectAwsChunkedUnsignedPayload() {
		test.testPutObjectAwsChunkedUnsignedPayload();
		testV2.testPutObjectAwsChunkedUnsignedPayload();
	}

	@Test
	@Tag("ContentEncoding")
	// 본문 해시를 서명한 PutObject의 Content-Encoding: aws-chunked는 그대로 저장되는지 확인
	void testPutObjectAwsChunkedSignedPayload() {
		test.testPutObjectAwsChunkedSignedPayload();
		testV2.testPutObjectAwsChunkedSignedPayload();
	}

	@Test
	@Tag("ContentMD5")
	// 본문과 일치하는 Content-MD5를 지정한 업로드가 성공하는지 확인
	void testPutObjectContentMd5() {
		test.testPutObjectContentMd5();
		testV2.testPutObjectContentMd5();
	}

	@Test
	@Tag("ContentMD5")
	// 본문과 다른 Content-MD5를 지정하면 400 BadDigest로 거부되고 저장되지 않는지 확인
	void testPutObjectContentMd5Mismatch() {
		test.testPutObjectContentMd5Mismatch();
		testV2.testPutObjectContentMd5Mismatch();
	}

	@Test
	@Tag("ContentMD5")
	// 형식이 잘못된 Content-MD5를 지정하면 400 InvalidDigest로 거부되는지 확인
	void testPutObjectContentMd5Invalid() {
		test.testPutObjectContentMd5Invalid();
		testV2.testPutObjectContentMd5Invalid();
	}

	@Test
	@Tag("StorageClass")
	// 잘못된 스토리지 클래스를 지정하면 400 InvalidStorageClass로 거부되는지 확인
	void testPutObjectInvalidStorageClass() {
		test.testPutObjectInvalidStorageClass();
		testV2.testPutObjectInvalidStorageClass();
	}

	@Test
	@Tag("Header")
	// 업로드 때 지정한 Content-* 헤더가 그대로 저장되는지 확인
	void testPutObjectContentHeaders() {
		test.testPutObjectContentHeaders();
		testV2.testPutObjectContentHeaders();
	}

	@Test
	@Tag("Header")
	// 웹사이트 리다이렉트 위치가 저장되고 형식이 잘못되면 400 InvalidRedirectLocation인지 확인
	void testPutObjectWebsiteRedirectLocation() {
		test.testPutObjectWebsiteRedirectLocation();
		testV2.testPutObjectWebsiteRedirectLocation();
	}

	@Test
	@Tag("Metadata")
	// 사용자 메타데이터가 2KB를 넘으면 400 MetadataTooLarge로 거부되는지 확인
	void testPutObjectMetadataTooLarge() {
		test.testPutObjectMetadataTooLarge();
		testV2.testPutObjectMetadataTooLarge();
	}

	@Test
	@Tag("ACL")
	// 잘못된 canned ACL을 지정하면 400 InvalidArgument로 거부되는지 확인
	// SDK V1은 ACL을 열거형으로만 받아 잘못된 값을 보낼 수 없으므로 V2만 테스트한다.
	void testPutObjectInvalidAcl() {
		testV2.testPutObjectInvalidAcl();
	}

	@Test
	@Tag("Access")
	// 권한이 없는 사용자와 익명 사용자의 업로드가 403 AccessDenied로 거부되는지 확인
	void testPutObjectAccessDenied() {
		test.testPutObjectAccessDenied();
		testV2.testPutObjectAccessDenied();
	}

	@Test
	@Tag("SpecialCharacters")
	// 키의 대괄호를 인코딩하지 않고 보내도 업로드, 조회, 삭제가 되는지 확인
	// SDK를 거치지 않고 직접 서명해 보내므로 V2만 테스트한다.
	void testPutObjectUnescapedBrackets() throws IOException {
		testV2.testPutObjectUnescapedBrackets();
	}
}
