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

import java.net.MalformedURLException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * 버킷의 정책 기능을 테스트하는 클래스
 */
class Policy {
	@org.junit.jupiter.api.BeforeAll
	static void beforeAll() {
		System.out.println("Policy Start");
	}

	@org.junit.jupiter.api.AfterAll
	static void afterAll() {
		System.out.println("Policy End");
	}


	org.example.test.Policy test = new org.example.test.Policy();
	org.example.testV2.Policy testV2 = new org.example.testV2.Policy();

	/**
	 * 테스트 정리 작업 수행
	 * 
	 * @param testInfo 테스트 정보
	 */
	@AfterEach
	void clear(TestInfo testInfo) {
		test.clear(testInfo);
		testV2.clear(testInfo);
	}

	/**
	 * 버킷에 정책 설정이 올바르게 적용되는지 확인
	 */
	@Test
	@Tag("Check")
	void testBucketPolicy() {
		test.testBucketPolicy();
		testV2.testBucketPolicy();
	}

	/**
	 * 버킷에 정책 설정이 올바르게 적용되는지 확인(ListObjectsV2)
	 */
	@Test
	@Tag("Check")
	void testBucketV2Policy() {
		test.testBucketV2Policy();
		testV2.testBucketV2Policy();
	}

	/**
	 * 버킷에 정책과 acl설정을 할 경우 정책 설정이 우선시됨을 확인
	 */
	@Test
	@Tag("Priority")
	void testBucketPolicyAcl() {
		test.testBucketPolicyAcl();
		testV2.testBucketPolicyAcl();
	}

	/**
	 * 버킷에 정책과 acl설정을 할 경우 정책 설정이 우선시됨을 확인(ListObjectsV2)
	 */
	@Test
	@Tag("Priority")
	void testBucketV2PolicyAcl() {
		test.testBucketV2PolicyAcl();
		testV2.testBucketV2PolicyAcl();
	}

	/**
	 * 정책설정으로 오브젝트의 태그목록 읽기를 public-read로 설정했을때 올바르게 동작하는지 확인
	 */
	@Test
	@Tag("Tagging")
	void testGetTagsAclPublic() {
		test.testGetTagsAclPublic();
		testV2.testGetTagsAclPublic();
	}

	/**
	 * 정책설정으로 오브젝트의 태그 입력을 public-read로 설정했을때 올바르게 동작하는지 확인
	 */
	@Test
	@Tag("Tagging")
	void testPutTagsAclPublic() {
		test.testPutTagsAclPublic();
		testV2.testPutTagsAclPublic();
	}

	/**
	 * 정책설정으로 오브젝트의 태그 삭제를 public-read로 설정했을때 올바르게 동작하는지 확인
	 */
	@Test
	@Tag("Tagging")
	void testDeleteTagsObjPublic() {
		test.testDeleteTagsObjPublic();
		testV2.testDeleteTagsObjPublic();
	}

	/**
	 * [오브젝트의 태그에 'security'키 이름이 존재하며 키값이 public 일때만 모든유저에게 GetObject허용]
	 * 조건부 정책설정시 올바르게 동작하는지 확인
	 */
	@Test
	@Tag("TagOptions")
	void testBucketPolicyGetObjExistingTag() {
		test.testBucketPolicyGetObjExistingTag();
		testV2.testBucketPolicyGetObjExistingTag();
	}

	/**
	 * [오브젝트의 태그에 'security'키 이름이 존재하며 키값이 public 일때만 모든유저에게 GetObjectTagging허용]
	 * 조건부 정책설정시 올바르게 동작하는지 확인
	 */
	@Test
	@Tag("TagOptions")
	void testBucketPolicyGetObjTaggingExistingTag() {
		test.testBucketPolicyGetObjTaggingExistingTag();
		testV2.testBucketPolicyGetObjTaggingExistingTag();
	}

	/**
	 * [오브젝트의 태그에 'security'키 이름이 존재하며 키값이 public 일때만 모든유저에게 PutObjectTagging허용]
	 * 조건부 정책설정시 올바르게 동작하는지 확인
	 */
	@Test
	@Tag("TagOptions")
	void testBucketPolicyPutObjTaggingExistingTag() {
		test.testBucketPolicyPutObjTaggingExistingTag();
		testV2.testBucketPolicyPutObjTaggingExistingTag();
	}

	/**
	 * [복사하려는 경로명이 'bucketName/public/*'에 해당할 경우에만 모든유저에게 PutObject허용]
	 * 조건부 정책설정시 올바르게 동작하는지 확인
	 */
	@Test
	@Tag("PathOptions")
	void testBucketPolicyPutObjCopySource() {
		test.testBucketPolicyPutObjCopySource();
		testV2.testBucketPolicyPutObjCopySource();
	}

	/**
	 * [오브젝트의 메타데이터값이 'x-amz-metadata-directive=COPY'일 경우에만 모든유저에게 PutObject허용]
	 * 조건부 정책설정시 올바르게 동작하는지 확인
	 */
	@Test
	@Tag("MetadataOptions")
	void testBucketPolicyPutObjCopySourceMeta() {
		test.testBucketPolicyPutObjCopySourceMeta();
		testV2.testBucketPolicyPutObjCopySourceMeta();
	}

	/**
	 * [PutObject는 모든유저에게 허용하지만 권한설정에 'public*'이 포함되면 업로드허용하지 않음]
	 * 조건부 정책설정시 올바르게 동작하는지 확인
	 */
	@Test
	@Tag("ACLOptions")
	void testBucketPolicyPutObjAcl() {
		test.testBucketPolicyPutObjAcl();
		testV2.testBucketPolicyPutObjAcl();
	}

	/**
	 * [오브젝트의 grant-full-control이 메인유저일 경우에만 모든유저에게 PutObject허용]
	 * 조건부 정책설정시 올바르게 동작하는지 확인
	 */
	@Test
	@Tag("GrantOptions")
	void testBucketPolicyPutObjGrant() {
		test.testBucketPolicyPutObjGrant();
		testV2.testBucketPolicyPutObjGrant();
	}

	/**
	 * [오브젝트의 태그에 'security'키 이름이 존재하며 키값이 public 일때만 모든유저에게 GetObjectACL허용]
	 * 조건부 정책설정시 올바르게 동작하는지 확인
	 */
	@Test
	@Tag("TagOptions")
	void testBucketPolicyGetObjAclExistingTag() {
		test.testBucketPolicyGetObjAclExistingTag();
		testV2.testBucketPolicyGetObjAclExistingTag();
	}

	/**
	 * 모든 사용자가 버킷에 접근 가능(public으으로 간주)
	 */
	@Test
	@Tag("Status")
	void testBucketPolicyStatusWithAllUser() {
		test.testBucketPolicyStatusWithAllUser();
		testV2.testBucketPolicyStatusWithAllUser();
	}

	/**
	 * 특정 사용자만 버킷에 접근 가능(private)
	 */
	@Test
	@Tag("Status")
	void testBucketPolicyStatusWithSpecificUserAccess() {
		test.testBucketPolicyStatusWithSpecificUserAccess();
		testV2.testBucketPolicyStatusWithSpecificUserAccess();
	}

	/**
	 * 너무 넓은 IP 범위를 가진 정책 (public으으로 간주)
	 */
	@Test
	@Tag("Status")
	void testBucketPolicyStatusWithWideIPRange() {
		test.testBucketPolicyStatusWithWideIPRange();
		testV2.testBucketPolicyStatusWithWideIPRange();
	}

	/**
	 * 특정 IP 범위를 가진 정책 (private)
	 */
	@Test
	@Tag("Status")
	void testBucketPolicyStatusWithIPRange() {
		test.testBucketPolicyStatusWithIPRange();
		testV2.testBucketPolicyStatusWithIPRange();
	}

	/**
	 * 매우 제한적인 시간에 대한 접근 허용 정책 (public으로 간주)
	 */
	@Test
	@Tag("Status")
	void testBucketPolicyStatusWithTimeCondition() {
		test.testBucketPolicyStatusWithTimeCondition();
		testV2.testBucketPolicyStatusWithTimeCondition();
	}

	/**
	 * 특정 태그를 가진 오브젝트에 대한 접근 허용용 정책 (public으로 간주)
	 */
	@Test
	@Tag("Status")
	void testBucketPolicyStatusWithTagCondition() {
		test.testBucketPolicyStatusWithTagCondition();
		testV2.testBucketPolicyStatusWithTagCondition();
	}

	/**
	 * 정책이 없는 버킷의 정책·정책 상태 조회가 NoSuchBucketPolicy 인지 확인
	 */
	@Test
	@Tag("Get")
	void testBucketPolicyGetNotExist() {
		test.testBucketPolicyGetNotExist();
		testV2.testBucketPolicyGetNotExist();
	}

	/**
	 * 정책이 없는 버킷의 정책 삭제가 성공하는지 확인
	 */
	@Test
	@Tag("Delete")
	void testBucketPolicyDeleteNotExist() {
		test.testBucketPolicyDeleteNotExist();
		testV2.testBucketPolicyDeleteNotExist();
	}

	/**
	 * 정책을 설정·조회·삭제하고 삭제 뒤에는 NoSuchBucketPolicy 인지 확인
	 */
	@Test
	@Tag("Check")
	void testBucketPolicyPutGetDelete() {
		test.testBucketPolicyPutGetDelete();
		testV2.testBucketPolicyPutGetDelete();
	}

	/**
	 * 없는 버킷의 정책 조회·설정·삭제가 NoSuchBucket 인지 확인
	 */
	@Test
	@Tag("ERROR")
	void testBucketPolicyBucketNotExist() {
		test.testBucketPolicyBucketNotExist();
		testV2.testBucketPolicyBucketNotExist();
	}

	/**
	 * 다른 사용자의 정책 조회·설정·삭제가 AccessDenied 이고 정책이 그대로인지 확인
	 */
	@Test
	@Tag("Access")
	void testBucketPolicyAccessDenied() {
		test.testBucketPolicyAccessDenied();
		testV2.testBucketPolicyAccessDenied();
	}

	/**
	 * JSON 이 아니거나 Statement 가 비었거나 Version 이 잘못된 정책이 MalformedPolicy 인지 확인
	 */
	@Test
	@Tag("ERROR")
	void testBucketPolicyInvalidJson() {
		test.testBucketPolicyInvalidJson();
		testV2.testBucketPolicyInvalidJson();
	}

	/**
	 * Effect·Action·Principal·Condition 이 올바르지 않은 정책이 MalformedPolicy 인지 확인
	 */
	@Test
	@Tag("ERROR")
	void testBucketPolicyInvalidElement() {
		test.testBucketPolicyInvalidElement();
		testV2.testBucketPolicyInvalidElement();
	}

	/**
	 * 다른 버킷 리소스, 액션과 맞지 않는 리소스, Resource·Principal 누락이 MalformedPolicy 인지 확인
	 */
	@Test
	@Tag("ERROR")
	void testBucketPolicyInvalidResource() {
		test.testBucketPolicyInvalidResource();
		testV2.testBucketPolicyInvalidResource();
	}

	/**
	 * 20KB 를 넘는 정책이 MalformedPolicy 인지 확인
	 */
	@Test
	@Tag("Max")
	void testBucketPolicyTooLarge() {
		test.testBucketPolicyTooLarge();
		testV2.testBucketPolicyTooLarge();
	}

	/**
	 * 허용한 사용자가 허용한 액션만 할 수 있고 나머지는 AccessDenied 인지 확인
	 */
	@Test
	@Tag("Effect")
	void testBucketPolicyAllowUser() {
		test.testBucketPolicyAllowUser();
		testV2.testBucketPolicyAllowUser();
	}

	/**
	 * Allow 와 Deny 가 겹치면 Deny 가 이기는지 확인
	 */
	@Test
	@Tag("Effect")
	void testBucketPolicyDenyOverridesAllow() {
		test.testBucketPolicyDenyOverridesAllow();
		testV2.testBucketPolicyDenyOverridesAllow();
	}

	/**
	 * 명시적 Deny 가 버킷 소유자에게도 적용되는지 확인
	 */
	@Test
	@Tag("Effect")
	void testBucketPolicyDenyOwner() {
		test.testBucketPolicyDenyOwner();
		testV2.testBucketPolicyDenyOwner();
	}

	/**
	 * Deny 의 NotAction 에 없는 액션만 거부되는지 확인
	 */
	@Test
	@Tag("NotAction")
	void testBucketPolicyNotActionDeny() {
		test.testBucketPolicyNotActionDeny();
		testV2.testBucketPolicyNotActionDeny();
	}

	/**
	 * Allow 의 NotAction 에 없는 액션만 허용되는지 확인
	 */
	@Test
	@Tag("NotAction")
	void testBucketPolicyNotActionAllow() {
		test.testBucketPolicyNotActionAllow();
		testV2.testBucketPolicyNotActionAllow();
	}

	/**
	 * Allow 의 NotResource 에 해당하지 않는 오브젝트만 허용되는지 확인
	 */
	@Test
	@Tag("NotResource")
	void testBucketPolicyNotResourceAllow() {
		test.testBucketPolicyNotResourceAllow();
		testV2.testBucketPolicyNotResourceAllow();
	}

	/**
	 * Deny 의 NotResource 에 해당하지 않는 오브젝트만 거부되는지 확인
	 */
	@Test
	@Tag("NotResource")
	void testBucketPolicyNotResourceDeny() {
		test.testBucketPolicyNotResourceDeny();
		testV2.testBucketPolicyNotResourceDeny();
	}

	/**
	 * NotPrincipal 은 Deny 에만 쓸 수 있고 그 주체만 거부를 피하는지 확인
	 */
	@Test
	@Tag("NotPrincipal")
	void testBucketPolicyNotPrincipal() {
		test.testBucketPolicyNotPrincipal();
		testV2.testBucketPolicyNotPrincipal();
	}

	/**
	 * Resource 의 *, ? 와일드카드와 대소문자 구분을 확인
	 */
	@Test
	@Tag("Wildcard")
	void testBucketPolicyResourceWildcard() {
		test.testBucketPolicyResourceWildcard();
		testV2.testBucketPolicyResourceWildcard();
	}

	/**
	 * Action 의 와일드카드(s3:Get*)가 해당 액션만 허용하는지 확인
	 */
	@Test
	@Tag("Wildcard")
	void testBucketPolicyActionWildcard() {
		test.testBucketPolicyActionWildcard();
		testV2.testBucketPolicyActionWildcard();
	}

	/**
	 * Action 이름이 대소문자를 구분하지 않는지 확인
	 */
	@Test
	@Tag("Wildcard")
	void testBucketPolicyActionCaseInsensitive() {
		test.testBucketPolicyActionCaseInsensitive();
		testV2.testBucketPolicyActionCaseInsensitive();
	}

	/**
	 * s3:ListBucket 만 허용하면 목록 조회만 되는지 확인
	 */
	@Test
	@Tag("Resource")
	void testBucketPolicyListBucketResource() {
		test.testBucketPolicyListBucketResource();
		testV2.testBucketPolicyListBucketResource();
	}

	/**
	 * s3:prefix 조건과 일치하는 목록 조회만 허용되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyListPrefixCondition() {
		test.testBucketPolicyListPrefixCondition();
		testV2.testBucketPolicyListPrefixCondition();
	}

	/**
	 * 조건 연산자가 여럿이면 모두 맞아야 허용되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyListConditionKeys() {
		test.testBucketPolicyListConditionKeys();
		testV2.testBucketPolicyListConditionKeys();
	}

	/**
	 * s3:prefix 조건의 Deny 가 요청의 prefix 값만 보는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyListDenyPrefix() {
		test.testBucketPolicyListDenyPrefix();
		testV2.testBucketPolicyListDenyPrefix();
	}

	/**
	 * s3:max-keys 조건이 요청 값으로 판정되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyListMaxKeys() {
		test.testBucketPolicyListMaxKeys();
		testV2.testBucketPolicyListMaxKeys();
	}

	/**
	 * aws:SecureTransport 조건으로 http 요청만 거부되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicySecureTransport() {
		test.testBucketPolicySecureTransport();
		testV2.testBucketPolicySecureTransport();
	}

	/**
	 * aws:SourceIp 조건(IpAddress, NotIpAddress)이 올바르게 판정되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicySourceIp() {
		test.testBucketPolicySourceIp();
		testV2.testBucketPolicySourceIp();
	}

	/**
	 * 암호화 헤더가 AES256 이 아닌 업로드·멀티파트·복사가 거부되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyDenyUnencryptedPut() {
		test.testBucketPolicyDenyUnencryptedPut();
		testV2.testBucketPolicyDenyUnencryptedPut();
	}

	/**
	 * Null 조건으로 암호화 헤더가 없는 업로드가 거부되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyNullCondition() {
		test.testBucketPolicyNullCondition();
		testV2.testBucketPolicyNullCondition();
	}

	/**
	 * 버전을 지정한 조회는 s3:GetObjectVersion 이 필요한지 확인
	 */
	@Test
	@Tag("Version")
	void testBucketPolicyGetObjectVersionAction() {
		test.testBucketPolicyGetObjectVersionAction();
		testV2.testBucketPolicyGetObjectVersionAction();
	}

	/**
	 * s3:VersionId 조건과 일치하는 버전만 조회되는지 확인
	 */
	@Test
	@Tag("Version")
	void testBucketPolicyVersionIdCondition() {
		test.testBucketPolicyVersionIdCondition();
		testV2.testBucketPolicyVersionIdCondition();
	}

	/**
	 * 버전을 지정한 삭제는 s3:DeleteObjectVersion 이 필요한지 확인
	 */
	@Test
	@Tag("Version")
	void testBucketPolicyDeleteObjectVersionAction() {
		test.testBucketPolicyDeleteObjectVersionAction();
		testV2.testBucketPolicyDeleteObjectVersionAction();
	}

	/**
	 * s3:RequestObjectTagKeys 조건으로 허용한 태그 키만 올릴 수 있는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyRequestObjectTagKeys() {
		test.testBucketPolicyRequestObjectTagKeys();
		testV2.testBucketPolicyRequestObjectTagKeys();
	}

	/**
	 * s3:PutObject 가 허용하는 범위(업로드·멀티파트)와 허용하지 않는 범위를 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyPutObjectAction() {
		test.testBucketPolicyPutObjectAction();
		testV2.testBucketPolicyPutObjectAction();
	}

	/**
	 * 멀티파트 목록 액션만 허용하면 목록 조회만 되는지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyMultipartListActions() {
		test.testBucketPolicyMultipartListActions();
		testV2.testBucketPolicyMultipartListActions();
	}

	/**
	 * 버킷 설정 액션을 허용한 만큼만 조회·설정·삭제되는지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyBucketConfigActions() {
		test.testBucketPolicyBucketConfigActions();
		testV2.testBucketPolicyBucketConfigActions();
	}

	/**
	 * Statement 단일 객체, Version 생략, Id·Sid, 여러 주체 형식을 받는지 확인
	 */
	@Test
	@Tag("Form")
	void testBucketPolicyStatementForms() {
		test.testBucketPolicyStatementForms();
		testV2.testBucketPolicyStatementForms();
	}

	/**
	 * 형식이 올바르지 않은 문장이 MalformedPolicy 인지 확인
	 */
	@Test
	@Tag("ERROR")
	void testBucketPolicyInvalidStatement() {
		test.testBucketPolicyInvalidStatement();
		testV2.testBucketPolicyInvalidStatement();
	}

	/**
	 * 정책을 삭제하면 허용했던 권한이 사라지는지 확인
	 */
	@Test
	@Tag("Delete")
	void testBucketPolicyDeleteRevokes() {
		test.testBucketPolicyDeleteRevokes();
		testV2.testBucketPolicyDeleteRevokes();
	}

	/**
	 * 다른 사용자가 정책으로 올린 오브젝트를 소유자와 그 사용자가 읽고 지울 수 있는지 확인
	 */
	@Test
	@Tag("Effect")
	void testBucketPolicyOtherUserWrite() {
		test.testBucketPolicyOtherUserWrite();
		testV2.testBucketPolicyOtherUserWrite();
	}

	/**
	 * 익명 사용자에게 허용한 접두어의 오브젝트만 읽을 수 있는지 확인
	 */
	@Test
	@Tag("Effect")
	void testBucketPolicyAnonymousPrefix() {
		test.testBucketPolicyAnonymousPrefix();
		testV2.testBucketPolicyAnonymousPrefix();
	}

	/**
	 * 계정 ID 주체로 허용하고, 저장된 주체가 root ARN 으로 바뀌는지 확인
	 */
	@Test
	@Tag("Principal")
	void testBucketPolicyPrincipalAccountId() {
		test.testBucketPolicyPrincipalAccountId();
		testV2.testBucketPolicyPrincipalAccountId();
	}

	/**
	 * root ARN 주체로 서브 사용자를 허용하고 소유자를 거부할 수 있는지 확인
	 */
	@Test
	@Tag("Principal")
	void testBucketPolicyPrincipalRootArn() {
		test.testBucketPolicyPrincipalRootArn();
		testV2.testBucketPolicyPrincipalRootArn();
	}

	/**
	 * CanonicalUser 주체가 어떤 형식으로 저장되는지 확인
	 */
	@Test
	@Tag("Principal")
	void testBucketPolicyPrincipalCanonicalStored() {
		test.testBucketPolicyPrincipalCanonicalStored();
		testV2.testBucketPolicyPrincipalCanonicalStored();
	}

	/**
	 * "*" 와 {"AWS": "*"} 주체가 익명·인증 요청에 같은 효과인지 확인
	 */
	@Test
	@Tag("Principal")
	void testBucketPolicyPrincipalAnyForms() {
		test.testBucketPolicyPrincipalAnyForms();
		testV2.testBucketPolicyPrincipalAnyForms();
	}

	/**
	 * 한 주체에 AWS 와 CanonicalUser 를 함께 적을 수 있는지 확인
	 */
	@Test
	@Tag("Principal")
	void testBucketPolicyPrincipalMixed() {
		test.testBucketPolicyPrincipalMixed();
		testV2.testBucketPolicyPrincipalMixed();
	}

	/**
	 * 없는 계정, 틀린 ARN, 잘못된 주체 종류는 MalformedPolicy 인지 확인
	 */
	@Test
	@Tag("Principal")
	void testBucketPolicyPrincipalInvalid() {
		test.testBucketPolicyPrincipalInvalid();
		testV2.testBucketPolicyPrincipalInvalid();
	}

	/**
	 * NotPrincipal 에 계정 형식을 쓸 수 있는지 확인
	 */
	@Test
	@Tag("Principal")
	void testBucketPolicyNotPrincipalAccountId() {
		test.testBucketPolicyNotPrincipalAccountId();
		testV2.testBucketPolicyNotPrincipalAccountId();
	}

	/**
	 * Deny 만 있는 정책은 공개가 아닌지 확인
	 */
	@Test
	@Tag("Status")
	void testBucketPolicyStatusDenyOnly() {
		test.testBucketPolicyStatusDenyOnly();
		testV2.testBucketPolicyStatusDenyOnly();
	}

	/**
	 * 계정·CanonicalUser 주체 정책은 공개가 아닌지 확인
	 */
	@Test
	@Tag("Status")
	void testBucketPolicyStatusAccountPrincipal() {
		test.testBucketPolicyStatusAccountPrincipal();
		testV2.testBucketPolicyStatusAccountPrincipal();
	}

	/**
	 * 주체가 * 여도 접근 주체를 좁히는 조건이 있으면 공개가 아닌지 확인
	 */
	@Test
	@Tag("Status")
	void testBucketPolicyStatusRestrictingCondition() {
		test.testBucketPolicyStatusRestrictingCondition();
		testV2.testBucketPolicyStatusRestrictingCondition();
	}

	/**
	 * 공개 Allow 와 Deny 를 섞은 정책의 공개 판정 확인
	 */
	@Test
	@Tag("Status")
	void testBucketPolicyStatusMixed() {
		test.testBucketPolicyStatusMixed();
		testV2.testBucketPolicyStatusMixed();
	}

	/**
	 * 문자열 조건 연산자(대소문자 구분·무시, 부정, ?)가 맞게 판정되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyStringOperators() {
		test.testBucketPolicyStringOperators();
		testV2.testBucketPolicyStringOperators();
	}

	/**
	 * 숫자 조건 연산자가 맞게 판정되고, 숫자가 아닌 값은 거부되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyNumericOperators() {
		test.testBucketPolicyNumericOperators();
		testV2.testBucketPolicyNumericOperators();
	}

	/**
	 * 날짜 조건(aws:CurrentTime, aws:EpochTime)이 실제 허용·거부에 반영되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyDateCondition() {
		test.testBucketPolicyDateCondition();
		testV2.testBucketPolicyDateCondition();
	}

	/**
	 * ...IfExists 조건은 키가 없으면 참인지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyIfExists() {
		test.testBucketPolicyIfExists();
		testV2.testBucketPolicyIfExists();
	}

	/**
	 * ForAnyValue 조건은 값 하나만 맞으면 되고, 값이 없으면 거짓인지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyForAnyValue() {
		test.testBucketPolicyForAnyValue();
		testV2.testBucketPolicyForAnyValue();
	}

	/**
	 * 조건 값이 여럿이면 OR, 조건 키가 여럿이면 AND 인지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyConditionValuesOr() {
		test.testBucketPolicyConditionValuesOr();
		testV2.testBucketPolicyConditionValuesOr();
	}

	/**
	 * 조건 키 이름은 대소문자를 무시하고, 연산자 이름은 구분하는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyConditionKeyCase() {
		test.testBucketPolicyConditionKeyCase();
		testV2.testBucketPolicyConditionKeyCase();
	}

	/**
	 * 액션에 쓸 수 없는 조건 키를 쓴 정책은 거부되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyConditionKeyAction() {
		test.testBucketPolicyConditionKeyAction();
		testV2.testBucketPolicyConditionKeyAction();
	}

	/**
	 * aws:Referer 조건이 Referer 헤더로 판정되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyReferer() {
		test.testBucketPolicyReferer();
		testV2.testBucketPolicyReferer();
	}

	/**
	 * aws:UserAgent 조건이 User-Agent 헤더로 판정되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyUserAgent() {
		test.testBucketPolicyUserAgent();
		testV2.testBucketPolicyUserAgent();
	}

	/**
	 * s3:authType 이 presigned·헤더 서명·POST 를 구분하는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyAuthType() throws MalformedURLException {
		test.testBucketPolicyAuthType();
		testV2.testBucketPolicyAuthType();
	}

	/**
	 * s3:signatureversion 조건으로 SigV4 요청을 구분하는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicySignatureVersion() throws MalformedURLException {
		test.testBucketPolicySignatureVersion();
		testV2.testBucketPolicySignatureVersion();
	}

	/**
	 * s3:signatureAge 조건으로 오래전에 서명한 presigned URL 을 거부하는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicySignatureAge() throws MalformedURLException {
		test.testBucketPolicySignatureAge();
		testV2.testBucketPolicySignatureAge();
	}

	/**
	 * s3:x-amz-content-sha256 조건으로 UNSIGNED-PAYLOAD 업로드를 거부하는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyContentSha256() throws MalformedURLException {
		test.testBucketPolicyContentSha256();
		testV2.testBucketPolicyContentSha256();
	}

	/**
	 * s3:TlsVersion 조건이 https 와 http 요청에 맞게 판정되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyTlsVersion() {
		test.testBucketPolicyTlsVersion();
		testV2.testBucketPolicyTlsVersion();
	}

	/**
	 * s3:RequestObjectTag 조건이 업로드·태그 설정의 태그 값으로 판정되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyRequestObjectTag() {
		test.testBucketPolicyRequestObjectTag();
		testV2.testBucketPolicyRequestObjectTag();
	}

	/**
	 * s3:x-amz-storage-class 조건으로 스토리지 클래스를 제한하는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyStorageClass() {
		test.testBucketPolicyStorageClass();
		testV2.testBucketPolicyStorageClass();
	}

	/**
	 * s3:ExistingObjectTag 조건이 ACL·태그 조회와 태그 삭제에도 적용되는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyExistingTagOtherActions() {
		test.testBucketPolicyExistingTagOtherActions();
		testV2.testBucketPolicyExistingTagOtherActions();
	}

	/**
	 * 버전 지정 태그·ACL 요청은 버전 액션(GetObjectVersionTagging 등)으로 판정되는지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyVersionTaggingActions() {
		test.testBucketPolicyVersionTaggingActions();
		testV2.testBucketPolicyVersionTaggingActions();
	}

	/**
	 * ACL 헤더를 붙인 업로드와 오브젝트 ACL 요청에 PutObjectAcl·GetObjectAcl 이 필요한지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyObjectAclActions() {
		test.testBucketPolicyObjectAclActions();
		testV2.testBucketPolicyObjectAclActions();
	}

	/**
	 * UploadPartCopy 에 원본 GetObject 와 대상 PutObject 가 모두 필요한지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyUploadPartCopy() {
		test.testBucketPolicyUploadPartCopy();
		testV2.testBucketPolicyUploadPartCopy();
	}

	/**
	 * 다른 사용자가 시작한 업로드의 파트·완료는 PutObject, 중단은 AbortMultipartUpload 로 판정되는지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyCompleteMultipart() {
		test.testBucketPolicyCompleteMultipart();
		testV2.testBucketPolicyCompleteMultipart();
	}

	/**
	 * GetObjectAttributes 가 s3:GetObjectAttributes 로 판정되는지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyGetObjectAttributes() throws MalformedURLException {
		test.testBucketPolicyGetObjectAttributes();
		testV2.testBucketPolicyGetObjectAttributes();
	}

	/**
	 * 버전을 지정한 GetObjectAttributes 는 s3:GetObjectVersion 과 s3:GetObjectVersionAttributes 로 판정되는지 확인
	 */
	@Test
	@Tag("Version")
	void testBucketPolicyGetObjectVersionAttributes() throws MalformedURLException {
		test.testBucketPolicyGetObjectVersionAttributes();
		testV2.testBucketPolicyGetObjectVersionAttributes();
	}

	/**
	 * 없는 키의 GetObjectAttributes 가 s3:ListBucket 이 없으면 403, 있으면 404 인지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyGetObjectAttributesMissingKey() throws MalformedURLException {
		test.testBucketPolicyGetObjectAttributesMissingKey();
		testV2.testBucketPolicyGetObjectAttributesMissingKey();
	}

	/**
	 * 수명주기·암호화·Object Lock 설정과 PutBucketAcl 액션이 정책대로 판정되는지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyBucketConfigActionsMore() {
		test.testBucketPolicyBucketConfigActionsMore();
		testV2.testBucketPolicyBucketConfigActionsMore();
	}

	/**
	 * 버킷 소유자가 아닌 사용자는 정책 권한을 받아도 정책을 다룰 수 없는지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyManagePolicyByOther() {
		test.testBucketPolicyManagePolicyByOther();
		testV2.testBucketPolicyManagePolicyByOther();
	}

	/**
	 * presigned URL 요청에도 서명한 사용자 기준으로 정책이 적용되는지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyPresigned() throws MalformedURLException {
		test.testBucketPolicyPresigned();
		testV2.testBucketPolicyPresigned();
	}

	/**
	 * POST 업로드에도 정책의 Allow·Deny 가 적용되는지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyPostObject() throws MalformedURLException {
		test.testBucketPolicyPostObject();
		testV2.testBucketPolicyPostObject();
	}

	/**
	 * 보존·Legal Hold 조회와 설정이 각각의 액션으로 판정되는지 확인
	 */
	@Test
	@Tag("ObjectLock")
	void testBucketPolicyObjectLockActions() {
		test.testBucketPolicyObjectLockActions();
		testV2.testBucketPolicyObjectLockActions();
	}

	/**
	 * Object Lock 조건 키(모드, Legal Hold, 보존 기한, 남은 보존 일수)가 판정되는지 확인
	 */
	@Test
	@Tag("ObjectLock")
	void testBucketPolicyObjectLockConditions() {
		test.testBucketPolicyObjectLockConditions();
		testV2.testBucketPolicyObjectLockConditions();
	}

	/**
	 * GOVERNANCE 우회는 s3:BypassGovernanceRetention 이 있어야 되는지 확인
	 */
	@Test
	@Tag("ObjectLock")
	void testBucketPolicyBypassGovernance() {
		test.testBucketPolicyBypassGovernance();
		testV2.testBucketPolicyBypassGovernance();
	}

	/**
	 * ACL 로 받은 권한보다 정책의 Deny 가 앞서는지 확인
	 */
	@Test
	@Tag("ACL")
	void testBucketPolicyDenyOverridesAclGrant() {
		test.testBucketPolicyDenyOverridesAclGrant();
		testV2.testBucketPolicyDenyOverridesAclGrant();
	}

	/**
	 * 익명 업로드를 허용했을 때 소유권 설정별로 오브젝트 소유자가 누구인지 확인
	 */
	@Test
	@Tag("Anonymous")
	void testBucketPolicyAnonymousWrite() {
		test.testBucketPolicyAnonymousWrite();
		testV2.testBucketPolicyAnonymousWrite();
	}

	/**
	 * 익명 목록 조회를 prefix 조건으로 제한할 수 있는지 확인
	 */
	@Test
	@Tag("Anonymous")
	void testBucketPolicyAnonymousList() {
		test.testBucketPolicyAnonymousList();
		testV2.testBucketPolicyAnonymousList();
	}

	/**
	 * public-read 오브젝트도 Deny * 정책이 막는지 확인
	 */
	@Test
	@Tag("Anonymous")
	void testBucketPolicyDenyAnonymousPublicAcl() {
		test.testBucketPolicyDenyAnonymousPublicAcl();
		testV2.testBucketPolicyDenyAnonymousPublicAcl();
	}

	/**
	 * 정책을 다시 넣으면 전체가 바뀌는지 확인
	 */
	@Test
	@Tag("Overwrite")
	void testBucketPolicyOverwrite() {
		test.testBucketPolicyOverwrite();
		testV2.testBucketPolicyOverwrite();
	}

	/**
	 * 정책 업로드의 Content-MD5 검사 확인
	 */
	@Test
	@Tag("ContentMD5")
	void testBucketPolicyContentMd5() {
		test.testBucketPolicyContentMd5();
		testV2.testBucketPolicyContentMd5();
	}

	/**
	 * x-amz-confirm-remove-self-bucket-access 헤더를 붙여도 정책을 넣을 수 있는지 확인
	 */
	@Test
	@Tag("Header")
	void testBucketPolicyConfirmRemoveSelf() {
		test.testBucketPolicyConfirmRemoveSelf();
		testV2.testBucketPolicyConfirmRemoveSelf();
	}

	/**
	 * 버킷을 지우고 다시 만들면 정책이 없는지 확인
	 */
	@Test
	@Tag("Bucket")
	void testBucketPolicyRecreateBucket() {
		test.testBucketPolicyRecreateBucket();
		testV2.testBucketPolicyRecreateBucket();
	}

	/**
	 * 정책 크기 20KB 경계(공백 제외)와 첫 바이트 검사 확인
	 */
	@Test
	@Tag("Max")
	void testBucketPolicySizeBoundary() {
		test.testBucketPolicySizeBoundary();
		testV2.testBucketPolicySizeBoundary();
	}

	/**
	 * s3:x-amz-server-side-encryption 조건으로 암호화 헤더 없는 업로드를 막는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyServerSideEncryption() {
		test.testBucketPolicyServerSideEncryption();
		testV2.testBucketPolicyServerSideEncryption();
	}

	/**
	 * aws:PrincipalArn·aws:userid 조건과 ArnEquals·ArnLike 연산자 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyPrincipalArnCondition() {
		test.testBucketPolicyPrincipalArnCondition();
		testV2.testBucketPolicyPrincipalArnCondition();
	}

	/**
	 * Resource 의 정책 변수가 요청한 주체 값으로 바뀌는지 확인
	 */
	@Test
	@Tag("Variable")
	void testBucketPolicyVariable() {
		test.testBucketPolicyVariable();
		testV2.testBucketPolicyVariable();
	}

	/**
	 * 서비스 주체가 저장되고 사용자 요청에는 맞지 않는지 확인
	 */
	@Test
	@Tag("Principal")
	void testBucketPolicyServicePrincipal() {
		test.testBucketPolicyServicePrincipal();
		testV2.testBucketPolicyServicePrincipal();
	}

	/**
	 * Sid 중복·공백·기호가 그대로 저장되는지 확인
	 */
	@Test
	@Tag("Sid")
	void testBucketPolicySid() {
		test.testBucketPolicySid();
		testV2.testBucketPolicySid();
	}

	/**
	 * IPv6 범위 조건의 저장과 판정 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyIpv6() {
		test.testBucketPolicyIpv6();
		testV2.testBucketPolicyIpv6();
	}

	/**
	 * 웹사이트·로그·알림·복제·소유권·공개 차단·버전 관리·인벤토리·메트릭 설정 액션이 각 API 와 맞는지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyBucketConfigActionsExtra() {
		test.testBucketPolicyBucketConfigActionsExtra();
		testV2.testBucketPolicyBucketConfigActionsExtra();
	}

	/**
	 * s3:DeleteBucket 을 받은 다른 사용자가 빈 버킷을 지울 수 있는지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyDeleteBucket() {
		test.testBucketPolicyDeleteBucket();
		testV2.testBucketPolicyDeleteBucket();
	}

	/**
	 * DeleteObjects 가 키마다 s3:DeleteObject 로 판정되는지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyDeleteObjects() {
		test.testBucketPolicyDeleteObjects();
		testV2.testBucketPolicyDeleteObjects();
	}

	/**
	 * 버전 지정 복사·태그 삭제·ACL 설정이 버전 액션으로 판정되는지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyVersionActionsMore() {
		test.testBucketPolicyVersionActionsMore();
		testV2.testBucketPolicyVersionActionsMore();
	}

	/**
	 * 태그 있는 원본 복사에 s3:GetObjectTagging·s3:PutObjectTagging 이 필요한지 확인
	 */
	@Test
	@Tag("Action")
	void testBucketPolicyCopyTagging() {
		test.testBucketPolicyCopyTagging();
		testV2.testBucketPolicyCopyTagging();
	}

	/**
	 * aws:ResourceAccount·s3:ResourceAccount 조건 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyResourceAccount() {
		test.testBucketPolicyResourceAccount();
		testV2.testBucketPolicyResourceAccount();
	}

	/**
	 * s3:if-none-match 조건으로 조건부 쓰기만 받는지 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyConditionalWriteKey() {
		test.testBucketPolicyConditionalWriteKey();
		testV2.testBucketPolicyConditionalWriteKey();
	}

	/**
	 * ArnNotEquals·ArnNotLike·DateEquals·DateNotEquals·ForAllValues·IfExists 경계 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyOperatorsMore() {
		test.testBucketPolicyOperatorsMore();
		testV2.testBucketPolicyOperatorsMore();
	}

	/**
	 * aws:PrincipalType·MultiFactorAuthPresent·PrincipalOrgID·PrincipalIsAWSService·SourceArn·RequestedRegion 전역 조건 키 확인
	 */
	@Test
	@Tag("Condition")
	void testBucketPolicyGlobalConditionKeys() {
		test.testBucketPolicyGlobalConditionKeys();
		testV2.testBucketPolicyGlobalConditionKeys();
	}

	/**
	 * 정책 변수의 ${*}·${?}·${$}·기본값 문법과 조건 값의 정책 변수 확인
	 */
	@Test
	@Tag("Variable")
	void testBucketPolicyVariableSpecialChars() {
		test.testBucketPolicyVariableSpecialChars();
		testV2.testBucketPolicyVariableSpecialChars();
	}
}
