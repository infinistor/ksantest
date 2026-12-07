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
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using Amazon.S3;
using Amazon.S3.Model;
using Newtonsoft.Json.Linq;
using s3tests.Signers;
using s3tests.Utils;
using Xunit;

namespace s3tests.Test
{
	public class Backend : TestBase
	{
		public Backend(Xunit.Abstractions.ITestOutputHelper output) => Output = output;

		private const string AllUsers = "http://acs.amazonaws.com/groups/global/AllUsers";

		/// <summary>메인 유저의 FULL_CONTROL 권한과 AllUsers 그룹의 권한으로 구성된 acl 목록을 생성한다.</summary>
		private List<S3Grant> PublicAcl(params S3Permission[] permissions)
		{
			var grants = new List<S3Grant>()
			{
				new() { Permission = S3Permission.FULL_CONTROL, Grantee = new S3Grantee() { CanonicalUser = Config.MainUser.UserId, DisplayName = Config.MainUser.DisplayName } }
			};
			foreach (var permission in permissions)
				grants.Add(new S3Grant() { Permission = permission, Grantee = new S3Grantee() { URI = AllUsers } });
			return grants;
		}

		// [SkippableFact]
		// [Trait(MainData.Major, "Backend")]
		// [Trait(MainData.Minor, "PutObject")]
		// [Trait(MainData.Explanation, "Backend 헤더를 사용하여 오브젝트를 업로드할 수 있는지 확인")]
		// [Trait(MainData.Result, MainData.ResultSuccess)]
		// public void TestPutObject()
		// {
		// 	TestId = 1;
		// 	SkipIfAws();
		// 	var client = GetClient();
		// 	var backendClient = GetBackendClient();
		// 	var bucketName = GetNewBucket();
		// 	var key = "testPutObject";
		// 	var content = "test content";

		// 	// Backend 클라이언트로 업로드
		// 	var response = backendClient.PutObject(bucketName, key, body: content);
		// 	Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);

		// 	// 일반 클라이언트로 다운로드하여 확인
		// 	var getResponse = client.GetObject(bucketName, key);
		// 	var body = GetBody(getResponse);
		// 	Assert.Equal(content, body);
		// }

		// [SkippableFact]
		// [Trait(MainData.Major, "Backend")]
		// [Trait(MainData.Minor, "GetObject")]
		// [Trait(MainData.Explanation, "Backend 헤더를 사용하여 오브젝트를 다운로드할 수 있는지 확인")]
		// [Trait(MainData.Result, MainData.ResultSuccess)]
		// public void TestGetObject()
		// {
		// 	TestId = 2;
		// 	SkipIfAws();
		// 	var client = GetClient();
		// 	var backendClient = GetBackendClient();
		// 	var bucketName = GetNewBucket();
		// 	var key = "testGetObject";
		// 	var content = "test content";

		// 	// 일반 클라이언트로 업로드
		// 	client.PutObject(bucketName, key, body: content);

		// 	// Backend 클라이언트로 다운로드
		// 	var response = backendClient.GetObject(bucketName, key);
		// 	var body = GetBody(response);
		// 	Assert.Equal(content, body);
		// }

		// [SkippableFact]
		// [Trait(MainData.Major, "Backend")]
		// [Trait(MainData.Minor, "DeleteObject")]
		// [Trait(MainData.Explanation, "Backend 헤더를 사용하여 오브젝트를 삭제할 수 있는지 확인")]
		// [Trait(MainData.Result, MainData.ResultSuccess)]
		// public void TestDeleteObject()
		// {
		// 	TestId = 3;
		// 	SkipIfAws();
		// 	var client = GetClient();
		// 	var backendClient = GetBackendClient();
		// 	var bucketName = GetNewBucket();
		// 	var key = "testDeleteObject";
		// 	var content = "test content";

		// 	// 일반 클라이언트로 업로드
		// 	client.PutObject(bucketName, key, body: content);

		// 	// Backend 클라이언트로 삭제
		// 	var response = backendClient.DeleteObject(bucketName, key);
		// 	Assert.Equal(HttpStatusCode.NoContent, response.HttpStatusCode);

		// 	// 일반 클라이언트로 오브젝트 목록 확인
		// 	var listResponse = client.ListObjectsV2(bucketName);
		// 	Assert.Empty(listResponse.S3Objects);
		// }

		// [SkippableFact]
		// [Trait(MainData.Major, "Backend")]
		// [Trait(MainData.Minor, "CopyObject")]
		// [Trait(MainData.Explanation, "Backend 헤더를 사용하여 오브젝트를 복사할 수 있는지 확인")]
		// [Trait(MainData.Result, MainData.ResultSuccess)]
		// public void TestCopyObject()
		// {
		// 	TestId = 4;
		// 	SkipIfAws();
		// 	var client = GetClient();
		// 	var backendClient = GetBackendClient();
		// 	var sourceBucket = GetNewBucket();
		// 	var targetBucket = GetNewBucket();
		// 	var sourceKey = "sourceKey";
		// 	var targetKey = "targetKey";
		// 	var content = "test content";

		// 	// 일반 클라이언트로 소스 오브젝트 업로드
		// 	client.PutObject(sourceBucket, sourceKey, body: content);

		// 	// Backend 클라이언트로 복사
		// 	var response = backendClient.CopyObject(sourceBucket, sourceKey, targetBucket, targetKey);
		// 	Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);

		// 	// 일반 클라이언트로 타겟 오브젝트 확인
		// 	var getResponse = client.GetObject(targetBucket, targetKey);
		// 	var body = GetBody(getResponse);
		// 	Assert.Equal(content, body);
		// }

		// [SkippableFact]
		// [Trait(MainData.Major, "Backend")]
		// [Trait(MainData.Minor, "Multipart")]
		// [Trait(MainData.Explanation, "Backend 헤더를 사용하여 멀티파트 업로드를 수행할 수 있는지 확인")]
		// [Trait(MainData.Result, MainData.ResultSuccess)]
		// public void TestMultipartUpload()
		// {
		// 	TestId = 5;
		// 	SkipIfAws();
		// 	var client = GetClient();
		// 	var backendClient = GetBackendClient();
		// 	var bucketName = GetNewBucket();
		// 	var key = "testMultipartUpload";
		// 	var size = 10 * MainData.MB;

		// 	// Backend 클라이언트로 멀티파트 업로드
		// 	var uploadData = S3Utils.SetupMultipartUpload(backendClient, bucketName, key, size);
		// 	var completeResponse = backendClient.CompleteMultipartUpload(bucketName, key, uploadData.UploadId, uploadData.Parts);
		// 	var versionId = completeResponse.VersionId;

		// 	// 일반 클라이언트로 확인
		// 	var response = client.GetObjectMetadata(bucketName, key, versionId: versionId);
		// 	Assert.Equal(size, response.ContentLength);

		// 	CheckContentUsingRange(client, bucketName, key, uploadData.Body, MainData.MB);
		// }

		// [SkippableFact]
		// [Trait(MainData.Major, "Backend")]
		// [Trait(MainData.Minor, "PutObjectAcl")]
		// [Trait(MainData.Explanation, "Backend 헤더를 사용하여 오브젝트 ACL을 설정할 수 있는지 확인")]
		// [Trait(MainData.Result, MainData.ResultSuccess)]
		// public void TestPutObjectAcl()
		// {
		// 	TestId = 6;
		// 	SkipIfAws();
		// 	var client = GetClient();
		// 	var backendClient = GetBackendClient();
		// 	var bucketName = GetNewBucketCannedAcl(client);
		// 	var key = "testPutObjectAcl";
		// 	var content = "test content";

		// 	// 일반 클라이언트로 업로드
		// 	client.PutObject(bucketName, key, body: content);

		// 	// Backend 클라이언트로 ACL 설정
		// 	var response = backendClient.PutObjectACL(bucketName, key, acl: S3CannedACL.PublicRead);
		// 	Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);

		// 	// 일반 클라이언트로 ACL 확인
		// 	var aclResponse = client.GetObjectACL(bucketName, key);
		// 	Assert.Equal(2, aclResponse.AccessControlList.Grants.Count);
		// }

		// [SkippableFact]
		// [Trait(MainData.Major, "Backend")]
		// [Trait(MainData.Minor, "GetObjectAcl")]
		// [Trait(MainData.Explanation, "Backend 헤더를 사용하여 오브젝트 ACL을 조회할 수 있는지 확인")]
		// [Trait(MainData.Result, MainData.ResultSuccess)]
		// public void TestGetObjectAcl()
		// {
		// 	TestId = 7;
		// 	SkipIfAws();
		// 	var client = GetClient();
		// 	var backendClient = GetBackendClient();
		// 	var bucketName = GetNewBucketCannedAcl(client);
		// 	var key = "testGetObjectAcl";
		// 	var content = "test content";

		// 	// 일반 클라이언트로 업로드 및 ACL 설정
		// 	client.PutObject(bucketName, key, body: content, acl: S3CannedACL.PublicRead);

		// 	// Backend 클라이언트로 ACL 조회
		// 	var response = backendClient.GetObjectACL(bucketName, key);
		// 	Assert.Equal(2, response.AccessControlList.Grants.Count);
		// }

		// [SkippableFact]
		// [Trait(MainData.Major, "Backend")]
		// [Trait(MainData.Minor, "PutObjectTagging")]
		// [Trait(MainData.Explanation, "Backend 헤더를 사용하여 오브젝트 태그를 설정할 수 있는지 확인")]
		// [Trait(MainData.Result, MainData.ResultSuccess)]
		// public void TestPutObjectTagging()
		// {
		// 	TestId = 8;
		// 	SkipIfAws();
		// 	var client = GetClient();
		// 	var backendClient = GetBackendClient();
		// 	var bucketName = GetNewBucket();
		// 	var key = "testPutObjectTagging";
		// 	var content = "test content";

		// 	// 일반 클라이언트로 업로드
		// 	client.PutObject(bucketName, key, body: content);

		// 	// Backend 클라이언트로 태그 설정
		// 	var tagging = new Tagging() { TagSet = [new() { Key = "testKey", Value = "testValue" }] };
		// 	var response = backendClient.PutObjectTagging(bucketName, key, tagging);
		// 	Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);

		// 	// 일반 클라이언트로 태그 확인
		// 	var getResponse = client.GetObjectTagging(bucketName, key);
		// 	Assert.Single(getResponse.Tagging);
		// 	Assert.Equal("testKey", getResponse.Tagging[0].Key);
		// 	Assert.Equal("testValue", getResponse.Tagging[0].Value);
		// }

		// [SkippableFact]
		// [Trait(MainData.Major, "Backend")]
		// [Trait(MainData.Minor, "GetObjectTagging")]
		// [Trait(MainData.Explanation, "Backend 헤더를 사용하여 오브젝트 태그를 조회할 수 있는지 확인")]
		// [Trait(MainData.Result, MainData.ResultSuccess)]
		// public void TestGetObjectTagging()
		// {
		// 	TestId = 9;
		// 	SkipIfAws();
		// 	var client = GetClient();
		// 	var backendClient = GetBackendClient();
		// 	var bucketName = GetNewBucket();
		// 	var key = "testGetObjectTagging";
		// 	var content = "test content";
		// 	var tagSet = new List<Tag>() { new() { Key = "testKey", Value = "testValue" } };

		// 	// 일반 클라이언트로 업로드 및 태그 설정
		// 	client.PutObject(bucketName, key, body: content, tagSet: tagSet);

		// 	// Backend 클라이언트로 태그 조회
		// 	var response = backendClient.GetObjectTagging(bucketName, key);
		// 	Assert.Single(response.Tagging);
		// 	Assert.Equal("testKey", response.Tagging[0].Key);
		// 	Assert.Equal("testValue", response.Tagging[0].Value);
		// }

		// [SkippableFact]
		// [Trait(MainData.Major, "Backend")]
		// [Trait(MainData.Minor, "DeleteObjectTagging")]
		// [Trait(MainData.Explanation, "Backend 헤더를 사용하여 오브젝트 태그를 삭제할 수 있는지 확인")]
		// [Trait(MainData.Result, MainData.ResultSuccess)]
		// public void TestDeleteObjectTagging()
		// {
		// 	TestId = 10;
		// 	SkipIfAws();
		// 	var client = GetClient();
		// 	var backendClient = GetBackendClient();
		// 	var bucketName = GetNewBucket();
		// 	var key = "testDeleteObjectTagging";
		// 	var content = "test content";
		// 	var tagSet = new List<Tag>() { new() { Key = "testKey", Value = "testValue" } };

		// 	// 일반 클라이언트로 업로드 및 태그 설정
		// 	client.PutObject(bucketName, key, body: content, tagSet: tagSet);

		// 	// Backend 클라이언트로 태그 삭제
		// 	var response = backendClient.DeleteObjectTagging(bucketName, key);
		// 	Assert.Equal(HttpStatusCode.NoContent, response.HttpStatusCode);

		// 	// 일반 클라이언트로 태그 확인
		// 	var getResponse = client.GetObjectTagging(bucketName, key);
		// 	Assert.Empty(getResponse.Tagging);
		// }

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] PutObject가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectVersioning()
		{
			TestId = 11;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var key = "TestPutObjectVersioning";
			var content = "test content";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// Backend 클라이언트로 업로드
			var response = backendClient.PutObject(bucketName, key, body: content);
			Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);

			// 일반 클라이언트로 다운로드하여 확인
			var getResponse = client.GetObject(bucketName, key);
			var body = GetBody(getResponse);
			Assert.Equal(content, body);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] PutObject 버전 정보 추가시 정상 동작 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectVersioningWithVersionId()
		{
			TestId = 12;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var key = "TestPutObjectVersioningWithVersionId";
			var key2 = "TestPutObjectVersioningWithVersionId-001";
			var content = "test content";
			var content2 = "test content2";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(bucketName, key, body: content);
			var versionId = putResponse.VersionId;

			// Backend 클라이언트로 업로드
			var response = backendClient.PutObject(bucketName, key2, body: content2,
				headerList: [
					new(BackendHeaders.IFS_VERSION_ID, versionId),
					new(BackendHeaders.KSAN_VERSION_ID, versionId),
				]);
			Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);

			// 일반 클라이언트로 다운로드하여 버전 정보가 일치하는지 확인
			var getResponse = client.GetObject(bucketName, key2, versionId: versionId);
			var body = GetBody(getResponse);
			Assert.Equal(content2, body);
			Assert.Equal(versionId, getResponse.VersionId);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] GetObject가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectVersioning()
		{
			TestId = 13;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var key = "TestGetObjectVersioning";
			var content = "test content";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(bucketName, key, body: content);
			var versionId = putResponse.VersionId;

			// Backend 클라이언트로 다운로드
			var response = backendClient.GetObject(bucketName, key, versionId: versionId);
			var body = GetBody(response);
			Assert.Equal(content, body);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] DeleteObject가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestDeleteObjectVersioning()
		{
			TestId = 14;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var key = "TestDeleteObjectVersioning";
			var content = "test content";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(bucketName, key, body: content);
			var versionId = putResponse.VersionId;

			// Backend 클라이언트로 삭제 (삭제 마커 생성)
			var response = backendClient.DeleteObject(bucketName, key);
			Assert.Equal(HttpStatusCode.NoContent, response.HttpStatusCode);

			// 일반 클라이언트로 버전 목록 확인 (삭제 마커가 생성됨)
			var listResponse = client.ListVersions(bucketName);
			Assert.Equal(1, GetDeleteMarkerCount(listResponse.Versions));

			// Backend 클라이언트로 버전 포함하여 삭제
			var deleteResponse = backendClient.DeleteObject(bucketName, key, versionId: versionId);
			Assert.Equal(HttpStatusCode.NoContent, deleteResponse.HttpStatusCode);

			// 일반 클라이언트로 버전 목록 확인
			listResponse = client.ListVersions(bucketName);
			Assert.Empty(GetVersions(listResponse.Versions));
			Assert.Equal(1, GetDeleteMarkerCount(listResponse.Versions));
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] DeleteObjects가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestDeleteObjectsVersioning()
		{
			TestId = 15;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var methodName = "testDeleteObjectsVersioning";
			var keyNames = new List<string>()
			{
				methodName + "-0",
				methodName + "-1",
				methodName + "-2",
				methodName + "-3",
				methodName + "-4",
			};
			var content = "test content";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 5개의 파일을 일반 클라이언트로 업로드
			foreach (var key in keyNames) client.PutObject(bucketName, key, body: content);

			// Backend 클라이언트로 DeleteObjects 삭제 (삭제 마커 생성)
			var deleteResponse = backendClient.DeleteObjects(bucketName, GetKeyVersions(keyNames));
			Assert.Equal(5, deleteResponse.DeletedObjects.Count);

			// 일반 클라이언트로 버전 목록 확인 (삭제 마커가 생성됨)
			var listResponse = client.ListVersions(bucketName);
			Assert.Equal(5, GetDeleteMarkerCount(listResponse.Versions));
			Assert.Equal(5, GetVersions(listResponse.Versions).Count);

			// Backend 클라이언트로 버전 정보 포함하여 DeleteObjects로 삭제
			// 모든 버전과 삭제 마커를 삭제 리스트에 추가
			var deleteList = new List<KeyVersion>();
			foreach (var version in listResponse.Versions)
				deleteList.Add(new KeyVersion() { Key = version.Key, VersionId = version.VersionId });

			var finalDeleteResponse = backendClient.DeleteObjects(bucketName, deleteList);
			Assert.Equal(10, finalDeleteResponse.DeletedObjects.Count);

			// 일반 클라이언트로 버전 목록 확인 (모두 삭제됨)
			listResponse = client.ListVersions(bucketName);
			Assert.Empty(GetVersions(listResponse.Versions));
			Assert.Equal(0, GetDeleteMarkerCount(listResponse.Versions));
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] HeadObject가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestHeadObjectVersioning()
		{
			TestId = 16;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var key = "TestHeadObjectVersioning";
			var content = "test content";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(bucketName, key, body: content);
			var versionId = putResponse.VersionId;

			// Backend 클라이언트로 헤더 조회
			var response = backendClient.GetObjectMetadata(bucketName, key, versionId: versionId);
			Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);
			Assert.Equal(content.Length, response.ContentLength);
			Assert.Equal(versionId, response.VersionId);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] CopyObject가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestCopyObjectVersioning()
		{
			TestId = 17;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var sourceBucket = GetNewBucket();
			var targetBucket = GetNewBucket();
			var sourceKey = "TestCopyObjectVersioningSource";
			var sourceKey2 = "TestCopyObjectVersioningSource-001";
			var targetKey = "TestCopyObjectVersioningTarget";
			var content = "test content";

			// 소스/타겟 버킷에 버저닝 활성화
			CheckConfigureVersioningRetry(sourceBucket, VersionStatus.Enabled);
			CheckConfigureVersioningRetry(targetBucket, VersionStatus.Enabled);

			// 일반 클라이언트로 소스 오브젝트 업로드 및 복사
			var putResponse = client.PutObject(sourceBucket, sourceKey, body: content);
			var sourceVid = putResponse.VersionId;

			var copyResponse = client.CopyObject(sourceBucket, sourceKey, sourceBucket, sourceKey2, versionId: sourceVid);
			var targetVid = copyResponse.VersionId;

			// Backend 클라이언트로 복사
			backendClient.CopyObject(sourceBucket, sourceKey2, targetBucket, targetKey, versionId: targetVid,
				headerList: [
					new(BackendHeaders.IFS_VERSION_ID, targetVid),
					new(BackendHeaders.KSAN_VERSION_ID, targetVid),
				]);

			// 일반 클라이언트로 타겟 오브젝트 확인
			var getResponse = client.GetObject(targetBucket, targetKey);
			var body = GetBody(getResponse);
			Assert.Equal(content, body);
			Assert.Equal(targetVid, getResponse.VersionId);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] MultipartUpload가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestMultipartUploadVersioning()
		{
			TestId = 18;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var key = "TestMultipartUploadVersioning";
			var size = 10 * MainData.MB;

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// Backend 클라이언트로 멀티파트 업로드
			var uploadData = S3Utils.SetupMultipartUpload(backendClient, bucketName, key, size);
			var completeResponse = backendClient.CompleteMultipartUpload(bucketName, key, uploadData.UploadId, uploadData.Parts);
			var versionId = completeResponse.VersionId;

			// 일반 클라이언트로 확인
			var response = client.GetObjectMetadata(bucketName, key, versionId: versionId);
			Assert.Equal(size, response.ContentLength);

			CheckContentUsingRange(client, bucketName, key, uploadData.Body, MainData.MB);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] PutObjectAcl가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectAclVersioning()
		{
			TestId = 19;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucketCannedAcl(client);
			var key = "TestPutObjectAclVersioning";
			var content = "test content";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(bucketName, key, body: content);
			var versionId = putResponse.VersionId;

			// Backend 클라이언트로 ACL 설정
			var response = backendClient.PutObjectACL(bucketName, key, acl: S3CannedACL.PublicRead, versionId: versionId);
			Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);

			// 일반 클라이언트로 ACL 확인
			var aclResponse = client.GetObjectACL(bucketName, key, versionId: versionId);
			Assert.Equal(2, aclResponse.AccessControlList.Grants.Count);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] GetObjectAcl가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAclVersioning()
		{
			TestId = 20;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucketCannedAcl(client);
			var key = "TestGetObjectAclVersioning";
			var content = "test content";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드 및 ACL 설정
			client.PutObject(bucketName, key, body: content, acl: S3CannedACL.PublicRead);

			// Backend 클라이언트로 ACL 조회
			var response = backendClient.GetObjectACL(bucketName, key);
			Assert.Equal(2, response.AccessControlList.Grants.Count);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] PutObjectTagging가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectTaggingVersioning()
		{
			TestId = 21;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var key = "TestPutObjectTaggingVersioning";
			var content = "test content";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			client.PutObject(bucketName, key, body: content);

			// Backend 클라이언트로 태그 설정
			var tagging = new Tagging() { TagSet = [new() { Key = "testKey", Value = "testValue" }] };
			var response = backendClient.PutObjectTagging(bucketName, key, tagging);
			Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);

			// 일반 클라이언트로 태그 확인
			var getResponse = client.GetObjectTagging(bucketName, key);
			Assert.Single(getResponse.Tagging);
			Assert.Equal("testKey", getResponse.Tagging[0].Key);
			Assert.Equal("testValue", getResponse.Tagging[0].Value);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] GetObjectTagging가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectTaggingVersioning()
		{
			TestId = 22;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var key = "TestGetObjectTaggingVersioning";
			var content = "test content";
			var tagSet = new List<Tag>() { new() { Key = "testKey", Value = "testValue" } };

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드 및 태그 설정
			client.PutObject(bucketName, key, body: content, tagSet: tagSet);

			// Backend 클라이언트로 태그 조회
			var response = backendClient.GetObjectTagging(bucketName, key);
			Assert.Single(response.Tagging);
			Assert.Equal("testKey", response.Tagging[0].Key);
			Assert.Equal("testValue", response.Tagging[0].Value);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] DeleteObjectTagging가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestDeleteObjectTaggingVersioning()
		{
			TestId = 23;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var key = "TestDeleteObjectTaggingVersioning";
			var content = "test content";
			var tagSet = new List<Tag>() { new() { Key = "testKey", Value = "testValue" } };

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드 및 태그 설정
			client.PutObject(bucketName, key, body: content, tagSet: tagSet);

			// Backend 클라이언트로 태그 삭제
			var response = backendClient.DeleteObjectTagging(bucketName, key);
			Assert.Equal(HttpStatusCode.NoContent, response.HttpStatusCode);

			// 일반 클라이언트로 태그 확인
			var getResponse = client.GetObjectTagging(bucketName, key);
			Assert.Empty(getResponse.Tagging);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] PutObjectRetention가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectRetentionVersioning()
		{
			TestId = 24;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucketName();
			var key = "TestPutObjectRetentionVersioning";
			var content = "test content";

			// 버킷 생성
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(bucketName, key, body: content);

			// Backend 클라이언트로 보존 설정
			var retention = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
			};
			var response = backendClient.PutObjectRetention(bucketName, key, retention, bypassGovernanceRetention: true);
			Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);

			client.DeleteObject(bucketName, key, versionId: putResponse.VersionId, bypassGovernanceRetention: true);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] GetObjectRetention가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectRetentionVersioning()
		{
			TestId = 25;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucketName();
			var key = "TestGetObjectRetentionVersioning";
			var content = "test content";

			// 버킷 생성
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			client.PutObject(bucketName, key, body: content);

			// Backend 클라이언트로 보존 설정 조회
			// 보존 설정이 되어있지 않은 경우 예외 발생
			Assert.Throws<AggregateException>(() => backendClient.GetObjectRetention(bucketName, key));
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] PutObjectRetention 후 GetObjectRetention으로 조회가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutAndGetObjectRetentionVersioning()
		{
			TestId = 26;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucketName();
			var key = "TestPutAndGetObjectRetentionVersioning";
			var content = "test content";

			// 버킷 생성
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(bucketName, key, body: content);

			// Backend 클라이언트로 보존 설정
			var retention = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
			};
			var putRetentionResponse = backendClient.PutObjectRetention(bucketName, key, retention, bypassGovernanceRetention: true);
			Assert.Equal(HttpStatusCode.OK, putRetentionResponse.HttpStatusCode);

			// Backend 클라이언트로 보존 설정 조회
			var getRetentionResponse = backendClient.GetObjectRetention(bucketName, key);
			Assert.Equal(HttpStatusCode.OK, getRetentionResponse.HttpStatusCode);
			Assert.Equal(ObjectLockRetentionMode.Governance, getRetentionResponse.Retention.Mode);
			Assert.Equal(retention.RetainUntilDate, getRetentionResponse.Retention.RetainUntilDate);

			// 정리
			client.DeleteObject(bucketName, key, versionId: putResponse.VersionId, bypassGovernanceRetention: true);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "PutObject 복제가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectReplication()
		{
			TestId = 27;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var sourceBucketName = GetNewBucket();
			var targetBucketName = GetNewBucket();
			var key = "TestPutObjectReplication";
			var content = "test content";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(sourceBucketName, VersionStatus.Enabled);
			CheckConfigureVersioningRetry(targetBucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(sourceBucketName, key, body: content);
			var versionId = putResponse.VersionId;

			// Backend 클라이언트로 복사
			BackendPutObject(backendClient, sourceBucketName, key, targetBucketName, key, versionId);

			// 일반 클라이언트로 확인
			var getResponse = client.GetObject(targetBucketName, key);
			var body = GetBody(getResponse);
			Assert.Equal(content, body);
			Assert.Equal(versionId, getResponse.VersionId);
			// 복제본은 REPLICA 로 표시되고 원본의 수정 시각을 그대로 갖는다
			Assert.Equal(ReplicationStatus.Replica, getResponse.ReplicationStatus);
			var sourceResponse = client.HeadObject(sourceBucketName, key, versionId: versionId);
			Assert.Equal(sourceResponse.LastModified, getResponse.LastModified);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "PutObject 태그가 복제되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectWithTaggingReplication()
		{
			TestId = 28;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var sourceBucketName = GetNewBucket();
			var targetBucketName = GetNewBucket();
			var key = "TestPutObjectWithTaggingReplication";
			var content = "test content";
			var tagSet = new List<Tag>() { new() { Key = "testKey", Value = "testValue" } };

			// 버저닝 활성화
			CheckConfigureVersioningRetry(sourceBucketName, VersionStatus.Enabled);
			CheckConfigureVersioningRetry(targetBucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(sourceBucketName, key, body: content, tagSet: tagSet);
			var versionId = putResponse.VersionId;

			// Backend 클라이언트로 복사
			BackendPutObject(backendClient, sourceBucketName, key, targetBucketName, key, versionId);

			// 일반 클라이언트로 확인
			var getResponse = client.GetObject(targetBucketName, key);
			var body = GetBody(getResponse);
			Assert.Equal(content, body);
			Assert.Equal(versionId, getResponse.VersionId);

			var tagResponse = client.GetObjectTagging(targetBucketName, key);
			TaggingCompare(tagSet, tagResponse.Tagging);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "PutObject 헤더와 메타데이터가 복제되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectWithMetadataReplication()
		{
			TestId = 29;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var sourceBucketName = GetNewBucket();
			var targetBucketName = GetNewBucket();
			var key = "TestPutObjectWithMetadataReplication";
			var content = "test content";
			var metadataList = new List<KeyValuePair<string, string>>() { new("x-amz-meta-test-key", "testValue") };

			// 버저닝 활성화
			CheckConfigureVersioningRetry(sourceBucketName, VersionStatus.Enabled);
			CheckConfigureVersioningRetry(targetBucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(sourceBucketName, key, body: content, metadataList: metadataList);
			var versionId = putResponse.VersionId;

			// Backend 클라이언트로 복사
			BackendPutObject(backendClient, sourceBucketName, key, targetBucketName, key, versionId);

			// 일반 클라이언트로 확인
			var getResponse = client.GetObject(targetBucketName, key);
			var body = GetBody(getResponse);
			Assert.Equal(content, body);
			Assert.Equal(versionId, getResponse.VersionId);
			Assert.Equal("testValue", getResponse.Metadata["x-amz-meta-test-key"]);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "CopyObject 복제가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestCopyObjectReplication()
		{
			TestId = 30;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucket = GetNewBucket();
			var sourceKey = "TestCopyObjectReplicationSource";
			var sourceKey2 = "TestCopyObjectReplicationSource-001";
			var targetKey = "TestCopyObjectReplicationTarget";
			var content = "test content";

			// 버킷에 버저닝 활성화
			CheckConfigureVersioningRetry(bucket, VersionStatus.Enabled);

			// 일반 클라이언트로 소스 오브젝트 업로드 및 복사
			var putResponse = client.PutObject(bucket, sourceKey, body: content);
			var sourceVid = putResponse.VersionId;

			var copyResponse = client.CopyObject(bucket, sourceKey, bucket, sourceKey2, versionId: sourceVid);
			var targetVid = copyResponse.VersionId;

			// Backend 클라이언트로 복사
			BackendCopyObject(backendClient, bucket, sourceKey2, bucket, targetKey, targetVid, targetVid);

			// 일반 클라이언트로 타겟 오브젝트 확인
			var getResponse = client.GetObject(bucket, targetKey);
			var body = GetBody(getResponse);
			Assert.Equal(content, body);
			Assert.Equal(targetVid, getResponse.VersionId);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "CopyObject 태그가 복제되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestCopyObjectWithTaggingReplication()
		{
			TestId = 31;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucket = GetNewBucket();
			var sourceKey = "TestCopyObjectWithTaggingReplicationSource";
			var sourceKey2 = "TestCopyObjectWithTaggingReplicationSource-001";
			var targetKey = "TestCopyObjectWithTaggingReplicationTarget";
			var content = "test content";
			var tagSet = new List<Tag>() { new() { Key = "testKey", Value = "testValue" } };

			// 버킷에 버저닝 활성화
			CheckConfigureVersioningRetry(bucket, VersionStatus.Enabled);

			// 일반 클라이언트로 소스 오브젝트 업로드 및 복사
			var putResponse = client.PutObject(bucket, sourceKey, body: content, tagSet: tagSet);
			var sourceVid = putResponse.VersionId;

			var copyResponse = client.CopyObject(bucket, sourceKey, bucket, sourceKey2, versionId: sourceVid);
			var targetVid = copyResponse.VersionId;

			// Backend 클라이언트로 복사
			BackendCopyObject(backendClient, bucket, sourceKey2, bucket, targetKey, targetVid, targetVid);

			// 일반 클라이언트로 타겟 오브젝트 확인
			var getResponse = client.GetObject(bucket, targetKey);
			var body = GetBody(getResponse);
			Assert.Equal(content, body);
			Assert.Equal(targetVid, getResponse.VersionId);

			var tagResponse = client.GetObjectTagging(bucket, targetKey);
			TaggingCompare(tagSet, tagResponse.Tagging);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "CopyObject 헤더와 메타데이터가 복제되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestCopyObjectWithMetadataReplication()
		{
			TestId = 32;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucket = GetNewBucket();
			var sourceKey = "TestCopyObjectWithMetadataReplicationSource";
			var sourceKey2 = "TestCopyObjectWithMetadataReplicationSource-001";
			var targetKey = "TestCopyObjectWithMetadataReplicationTarget";
			var content = "test content";
			var metadataList = new List<KeyValuePair<string, string>>() { new("x-amz-meta-test-key", "testValue") };

			// 버킷에 버저닝 활성화
			CheckConfigureVersioningRetry(bucket, VersionStatus.Enabled);

			// 일반 클라이언트로 소스 오브젝트 업로드 및 복사
			var putResponse = client.PutObject(bucket, sourceKey, body: content, metadataList: metadataList);
			var sourceVid = putResponse.VersionId;

			var copyResponse = client.CopyObject(bucket, sourceKey, bucket, sourceKey2, versionId: sourceVid);
			var targetVid = copyResponse.VersionId;

			// Backend 클라이언트로 복사
			BackendCopyObject(backendClient, bucket, sourceKey2, bucket, targetKey, targetVid, targetVid);

			// 일반 클라이언트로 타겟 오브젝트 확인
			var getResponse = client.GetObject(bucket, targetKey);
			var body = GetBody(getResponse);
			Assert.Equal(content, body);
			Assert.Equal(targetVid, getResponse.VersionId);
			Assert.Equal("testValue", getResponse.Metadata["x-amz-meta-test-key"]);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "CopyObject 메타데이터가 Replace되었을 경우 복제되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestCopyObjectMetadataReplaceReplication()
		{
			TestId = 33;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucket = GetNewBucket();
			var sourceKey = "TestCopyObjectMetadataReplaceReplicationSource";
			var sourceKey2 = "TestCopyObjectMetadataReplaceReplicationSource-001";
			var targetKey = "TestCopyObjectMetadataReplaceReplicationTarget";
			var content = "test content";
			var metadataList = new List<KeyValuePair<string, string>>() { new("x-amz-meta-test-key", "testValue") };
			var metadataList2 = new List<KeyValuePair<string, string>>() { new("x-amz-meta-test-key2", "testValue2") };

			// 버킷에 버저닝 활성화
			CheckConfigureVersioningRetry(bucket, VersionStatus.Enabled);

			// 일반 클라이언트로 소스 오브젝트 업로드 및 복사
			var putResponse = client.PutObject(bucket, sourceKey, body: content, metadataList: metadataList);
			var sourceVid = putResponse.VersionId;

			var copyResponse = client.CopyObject(bucket, sourceKey, bucket, sourceKey2, versionId: sourceVid,
				metadataList: metadataList2, metadataDirective: S3MetadataDirective.REPLACE);
			var targetVid = copyResponse.VersionId;

			// Backend 클라이언트로 복사
			BackendCopyObject(backendClient, bucket, sourceKey2, bucket, targetKey, targetVid, targetVid);

			// 일반 클라이언트로 타겟 오브젝트 확인
			var getResponse = client.GetObject(bucket, targetKey);
			var body = GetBody(getResponse);
			Assert.Equal(content, body);
			Assert.Equal(targetVid, getResponse.VersionId);
			Assert.Equal("testValue2", getResponse.Metadata["x-amz-meta-test-key2"]);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "MultipartUpload 복제가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestMultipartUploadReplication()
		{
			TestId = 34;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var sourceKey = "TestMultipartUploadReplicationSource";
			var targetKey = "TestMultipartUploadReplicationTarget";
			var size = 10 * MainData.MB;

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 멀티파트 업로드
			var uploadData = S3Utils.SetupMultipartUpload(client, bucketName, sourceKey, size);
			var completeResponse = client.CompleteMultipartUpload(bucketName, sourceKey, uploadData.UploadId, uploadData.Parts);
			var versionId = completeResponse.VersionId;

			// Backend 클라이언트로 멀티파트 업로드
			BackendMultipartUpload(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

			// 일반 클라이언트로 타겟 오브젝트 확인
			var getResponse = client.GetObjectMetadata(bucketName, targetKey, versionId: versionId);
			Assert.Equal(size, getResponse.ContentLength);
			Assert.Equal(versionId, getResponse.VersionId);
			// 복제본은 REPLICA 로 표시된다
			Assert.Equal(ReplicationStatus.Replica, getResponse.ReplicationStatus);

			CheckContentUsingRange(client, bucketName, targetKey, uploadData.Body, MainData.MB);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "MultipartUpload 태그가 복제되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestMultipartUploadWithTaggingReplication()
		{
			TestId = 35;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var sourceKey = "TestMultipartUploadWithTaggingReplicationSource";
			var targetKey = "TestMultipartUploadWithTaggingReplicationTarget";
			var size = 10 * MainData.MB;
			var tagSet = new List<Tag>() { new() { Key = "testKey", Value = "testValue" } };

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 멀티파트 업로드 (태그 포함)
			var initUploadData = new MultipartUploadData
			{
				UploadId = client.InitiateMultipartUpload(bucketName, sourceKey, tagSet: tagSet).UploadId
			};
			var uploadData = S3Utils.SetupMultipartUpload(client, bucketName, sourceKey, size, uploadData: initUploadData);

			var completeResponse = client.CompleteMultipartUpload(bucketName, sourceKey, uploadData.UploadId, uploadData.Parts);
			var versionId = completeResponse.VersionId;

			// 일반 클라이언트로 태그 확인
			var tagResponse = client.GetObjectTagging(bucketName, sourceKey);
			TaggingCompare(tagSet, tagResponse.Tagging);

			// Backend 클라이언트로 멀티파트 업로드
			BackendMultipartUpload(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

			// 일반 클라이언트로 타겟 오브젝트 확인
			var getResponse = client.GetObjectMetadata(bucketName, targetKey, versionId: versionId);
			Assert.Equal(size, getResponse.ContentLength);
			Assert.Equal(versionId, getResponse.VersionId);

			// 태그 확인
			tagResponse = client.GetObjectTagging(bucketName, targetKey);
			TaggingCompare(tagSet, tagResponse.Tagging);

			CheckContentUsingRange(client, bucketName, targetKey, uploadData.Body, MainData.MB);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "MultipartUpload 헤더와 메타데이터가 복제되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestMultipartUploadWithMetadataReplication()
		{
			TestId = 36;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var sourceKey = "TestMultipartUploadWithMetadataReplicationSource";
			var targetKey = "TestMultipartUploadWithMetadataReplicationTarget";
			var size = 10 * MainData.MB;
			var metadataList = new List<KeyValuePair<string, string>>() { new("x-amz-meta-test-key", "testValue") };

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 멀티파트 업로드 (메타데이터 포함)
			var uploadData = S3Utils.SetupMultipartUpload(client, bucketName, sourceKey, size, metadataList: metadataList);
			var completeResponse = client.CompleteMultipartUpload(bucketName, sourceKey, uploadData.UploadId, uploadData.Parts);
			var versionId = completeResponse.VersionId;

			// 일반 클라이언트로 메타데이터 확인
			var metadataResponse = client.GetObjectMetadata(bucketName, sourceKey);
			Assert.Equal("testValue", metadataResponse.Metadata["x-amz-meta-test-key"]);

			// Backend 클라이언트로 멀티파트 업로드
			BackendMultipartUpload(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

			// 일반 클라이언트로 타겟 오브젝트 확인
			var getResponse = client.GetObjectMetadata(bucketName, targetKey, versionId: versionId);
			Assert.Equal(size, getResponse.ContentLength);
			Assert.Equal(versionId, getResponse.VersionId);
			Assert.Equal("testValue", getResponse.Metadata["x-amz-meta-test-key"]);

			CheckContentUsingRange(client, bucketName, targetKey, uploadData.Body, MainData.MB);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "PutObjectAcl 복제가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectAclReplication()
		{
			TestId = 37;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucketCannedAcl(client);
			var sourceKey = "TestPutObjectAclReplicationSource";
			var targetKey = "TestPutObjectAclReplicationTarget";
			var content = "test content";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(bucketName, sourceKey, body: content);
			var versionId = putResponse.VersionId;

			// 일반 클라이언트로 ACL 변경
			client.PutObjectACL(bucketName, sourceKey, acl: S3CannedACL.PublicRead);

			// Backend 클라이언트로 복사
			BackendPutObject(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

			// Backend 클라이언트로 ACL 설정
			BackendPutObjectAcl(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

			// 일반 클라이언트로 복제 확인
			var getResponse = client.GetObject(bucketName, targetKey);
			var body = GetBody(getResponse);
			Assert.Equal(content, body);
			Assert.Equal(versionId, getResponse.VersionId);

			// ACL 확인
			var aclResponse = client.GetObjectACL(bucketName, targetKey);
			Assert.Equal(2, aclResponse.AccessControlList.Grants.Count);
			CheckGrants(PublicAcl(S3Permission.READ), aclResponse.AccessControlList.Grants);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "putObjectTagging 복제가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectTaggingReplication()
		{
			TestId = 38;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var sourceKey = "TestPutObjectTaggingReplicationSource";
			var targetKey = "TestPutObjectTaggingReplicationTarget";
			var content = "test content";
			var tagSet = new List<Tag>() { new() { Key = "testKey", Value = "testValue" } };

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(bucketName, sourceKey, body: content, tagSet: tagSet);
			var versionId = putResponse.VersionId;

			// Backend 클라이언트로 복사
			BackendPutObject(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

			// Backend 클라이언트로 태그 설정
			BackendPutObjectTagging(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

			// 일반 클라이언트로 복제 확인
			var getResponse = client.GetObject(bucketName, targetKey);
			var body = GetBody(getResponse);
			Assert.Equal(content, body);
			Assert.Equal(versionId, getResponse.VersionId);

			// 태그 확인
			var tagResponse = client.GetObjectTagging(bucketName, targetKey);
			TaggingCompare(tagSet, tagResponse.Tagging);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "deleteObject 복제가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestDeleteObjectReplication()
		{
			TestId = 39;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var sourceKey = "TestDeleteObjectReplicationSource";
			var targetKey = "TestDeleteObjectReplicationTarget";
			var content = "test content";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(bucketName, sourceKey, body: content);
			var versionId = putResponse.VersionId;

			// Backend 클라이언트로 복사
			BackendPutObject(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

			// 일반 클라이언트로 삭제
			var deleteResponse = client.DeleteObject(bucketName, sourceKey);
			var markerVersionId = deleteResponse.VersionId;

			// Backend 클라이언트로 삭제
			BackendDeleteObject(backendClient, bucketName, targetKey, markerVersionId);

			// 일반 클라이언트로 DeleteMarker 확인
			var listResponse = client.ListVersions(bucketName);

			var deleteMarkers = GetDeleteMarkers(listResponse.Versions);
			Assert.Equal(2, deleteMarkers.Count);
			Assert.Equal(markerVersionId, deleteMarkers[0].VersionId);
			Assert.Equal(markerVersionId, deleteMarkers[1].VersionId);

			var versions = GetVersions(listResponse.Versions);
			Assert.Equal(2, versions.Count);
			Assert.Equal(versionId, versions[0].VersionId);
			Assert.Equal(versionId, versions[1].VersionId);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "deleteObjectTagging 복제가 정상 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestDeleteObjectTaggingReplication()
		{
			TestId = 40;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var sourceKey = "TestDeleteObjectTaggingReplicationSource";
			var targetKey = "TestDeleteObjectTaggingReplicationTarget";
			var content = "test content";
			var tagSet = new List<Tag>() { new() { Key = "testKey", Value = "testValue" } };

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(bucketName, sourceKey, body: content);
			var versionId = putResponse.VersionId;

			// Backend 클라이언트로 복사
			BackendPutObject(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

			// 일반 클라이언트로 태그 설정
			client.PutObjectTagging(bucketName, sourceKey, new Tagging() { TagSet = tagSet });

			// Backend 클라이언트로 태그 복사
			BackendPutObjectTagging(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

			// 일반 클라이언트로 태그 확인
			var tagResponse = client.GetObjectTagging(bucketName, targetKey);
			TaggingCompare(tagSet, tagResponse.Tagging);

			var tagResponse2 = client.GetObjectTagging(bucketName, sourceKey);
			TaggingCompare(tagSet, tagResponse2.Tagging);

			// 일반 클라이언트로 태그 삭제
			client.DeleteObjectTagging(bucketName, targetKey);

			// Backend 클라이언트로 태그 삭제
			BackendDeleteObjectTagging(backendClient, bucketName, targetKey, versionId);

			// 일반 클라이언트로 태그 확인
			var tagResponse3 = client.GetObjectTagging(bucketName, sourceKey);
			TaggingCompare(tagSet, tagResponse3.Tagging);

			var tagResponse4 = client.GetObjectTagging(bucketName, targetKey);
			Assert.Empty(tagResponse4.Tagging);
		}

		/// <summary>
		/// 복제 시 원본 GetObject 응답에서 대상으로 넘어오는 체크섬 알고리즘 목록
		/// </summary>
		static readonly List<ChecksumAlgorithm> ReplicationChecksums =
		[
			ChecksumAlgorithm.CRC32,
			ChecksumAlgorithm.CRC32C,
			ChecksumAlgorithm.CRC64NVME,
			ChecksumAlgorithm.SHA1,
			ChecksumAlgorithm.SHA256,
		];

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] Backend 헤더로 체크섬 값을 지정해 업로드하면 일반 업로드와 같이 체크섬이 저장되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectChecksumVersioning()
		{
			TestId = 41;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			foreach (var checksum in ReplicationChecksums)
			{
				var key = $"client/{checksum.Value}";
				var backendKey = $"backend/{checksum.Value}";
				var value = CheckSum.CalculateChecksum(checksum, key);
				var backendValue = CheckSum.CalculateChecksum(checksum, backendKey);

				// 대조군: 일반 클라이언트로 업로드하면 체크섬이 저장된다
				client.PutObject(bucketName, key, body: key, checksumAlgorithm: checksum, checksumValue: value);
				CheckStoredChecksum(client, bucketName, key, null, checksum, value);

				// Backend 클라이언트로 업로드
				backendClient.PutObject(bucketName, backendKey, body: backendKey, checksumAlgorithm: checksum,
					checksumValue: backendValue);
				CheckStoredChecksum(client, bucketName, backendKey, null, checksum, backendValue);
			}
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] 복제와 같이 원본 버전 ID와 체크섬 값을 지정해 Backend 헤더로 업로드하면 체크섬이 보존되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectChecksumVersioningWithVersionId()
		{
			TestId = 42;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var content = "test content";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			foreach (var checksum in ReplicationChecksums)
			{
				var sourceKey = $"source/{checksum.Value}";
				var targetKey = $"target/{checksum.Value}";
				var value = CheckSum.CalculateChecksum(checksum, content);

				// 일반 클라이언트로 업로드
				var putResponse = client.PutObject(bucketName, sourceKey, body: content, checksumAlgorithm: checksum,
					checksumValue: value);
				var versionId = putResponse.VersionId;
				CheckStoredChecksum(client, bucketName, sourceKey, versionId, checksum, value);

				// Backend 클라이언트로 원본과 같은 버전 ID, 체크섬 값을 지정해 업로드
				backendClient.PutObject(bucketName, targetKey, body: content, checksumAlgorithm: checksum,
					checksumValue: value,
					headerList: [
						new(BackendHeaders.IFS_VERSION_ID, versionId),
						new(BackendHeaders.KSAN_VERSION_ID, versionId),
					]);
				CheckStoredChecksum(client, bucketName, targetKey, versionId, checksum, value);
			}
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] Backend 헤더로 FULL_OBJECT 체크섬을 지정해 멀티파트 업로드하면 일반 업로드와 같이 체크섬이 저장되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestMultipartUploadChecksumVersioning()
		{
			TestId = 43;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			foreach (var checksum in CheckSum.FullObjectAlgorithms)
			{
				var key = $"client/{checksum.Value}";
				var backendKey = $"backend/{checksum.Value}";

				// 대조군: 일반 클라이언트로 업로드하면 체크섬이 저장된다
				var body = ChecksumMultipartUpload(client, bucketName, key, checksum);
				CheckStoredChecksum(client, bucketName, key, null, checksum, CheckSum.CalculateChecksum(checksum, body));

				// Backend 클라이언트로 업로드
				var backendBody = ChecksumMultipartUpload(backendClient, bucketName, backendKey, checksum);
				CheckStoredChecksum(client, bucketName, backendKey, null, checksum,
					CheckSum.CalculateChecksum(checksum, backendBody));
			}
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "[Versioning] 복제기와 같이 원본 체크섬 헤더(객체 전체 값)를 멀티파트 시작 요청에 복사하고 파트를 다르게 나눠 Backend 헤더로 업로드해도 성공하는지 확인 (COMPOSITE, FULL_OBJECT)")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestMultipartUploadChecksumReplication()
		{
			TestId = 47;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			foreach (var type in new[] { ChecksumType.COMPOSITE, ChecksumType.FULL_OBJECT })
			{
				var algorithms = type == ChecksumType.COMPOSITE ? CheckSum.CompositeAlgorithms : CheckSum.FullObjectAlgorithms;
				foreach (var checksum in ReplicationChecksums)
				{
					if (!((IList<ChecksumAlgorithm>)algorithms).Contains(checksum))
						continue;
					var sourceKey = $"source/{type.Value}/{checksum.Value}";
					var targetKey = $"target/{type.Value}/{checksum.Value}";

					// 일반 클라이언트로 6MB + 5MB 멀티파트 업로드
					var uploadData = new MultipartUploadData();
					uploadData.UploadId = client.InitiateMultipartUpload(bucketName, sourceKey, checksumAlgorithm: checksum,
						checksumType: type).UploadId;
					var partChecksums = new List<string>();
					foreach (var part in new[] { S3Utils.RandomTextToLong(6 * MainData.MB), S3Utils.RandomTextToLong(5 * MainData.MB) })
					{
						uploadData.AppendBody(part);
						var partResponse = client.UploadPart(bucketName, sourceKey, uploadData.UploadId, part,
							uploadData.NextPartNumber, checksumAlgorithm: checksum);
						partChecksums.Add(CheckSum.GetChecksum(partResponse, checksum));
						uploadData.AddPart(checksum, partResponse);
					}
					var versionId = client.CompleteMultipartUpload(bucketName, sourceKey, uploadData.UploadId, uploadData.Parts,
						checksumType: type).VersionId;
					var body = uploadData.Body;
					var value = type == ChecksumType.COMPOSITE
						? CheckSum.CalculateChecksumByBase64(checksum, partChecksums)
						: CheckSum.CalculateChecksum(checksum, body);
					CheckStoredChecksum(client, bucketName, sourceKey, versionId, checksum, value);

					// 복제기와 같이 Backend 클라이언트로 원본을 HEAD 하고 체크섬 헤더를 멀티파트 시작 요청에 복사
					var head = backendClient.HeadObject(bucketName, sourceKey, versionId: versionId);
					var checksumHeaders = new List<KeyValuePair<string, string>>();
					foreach (var algorithm in ReplicationChecksums)
					{
						var headerValue = CheckSum.GetChecksum(head, algorithm);
						if (headerValue != null)
							checksumHeaders.Add(new($"x-amz-checksum-{algorithm.Value.ToLowerInvariant()}", headerValue));
					}
					if (head.ChecksumType != null)
						checksumHeaders.Add(new("x-amz-checksum-type", head.ChecksumType.Value));
					var targetUploadId = backendClient.InitiateMultipartUpload(bucketName, targetKey,
						headerList: checksumHeaders).UploadId;

					// 원본과 다른 경계(5MB 단위)로 나눠 체크섬 없이 업로드
					var targetParts = new MultipartUploadData();
					for (var start = 0; start < body.Length; start += 5 * MainData.MB)
					{
						var part = body.Substring(start, Math.Min(5 * MainData.MB, body.Length - start));
						var partResponse = backendClient.UploadPart(bucketName, targetKey, targetUploadId, part,
							targetParts.NextPartNumber);
						targetParts.AddPart(partResponse.ETag);
					}
					backendClient.CompleteMultipartUpload(bucketName, targetKey, targetUploadId, targetParts.Parts,
						headerList: [
							new(BackendHeaders.IFS_VERSION_ID, versionId),
							new(BackendHeaders.KSAN_VERSION_ID, versionId),
						]);

					// 업로드가 성공하고 내용이 같다. 대상 체크섬은 보지 않는다
					var getResponse = client.GetObject(bucketName, targetKey, versionId: versionId);
					Assert.True(body == S3Utils.GetBody(getResponse), targetKey);
				}
			}
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "GOVERNANCE 보존을 bypass + 빈 Retention 으로 제거하면 복제 대상의 보존도 제거되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectRetentionRemoveReplication()
		{
			TestId = 44;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucketName();
			var sourceKey = "TestPutObjectRetentionRemoveReplicationSource";
			var targetKey = "TestPutObjectRetentionRemoveReplicationTarget";
			var content = "test content";
			var now = DateTime.UtcNow.AddDays(1);
			var retention = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, now.Second, DateTimeKind.Utc),
			};

			// 버킷 생성
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var putResponse = client.PutObject(bucketName, sourceKey, body: content);
			var versionId = putResponse.VersionId;

			try
			{
				// Backend 클라이언트로 복사
				BackendPutObject(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);

				// 원본에 GOVERNANCE 보존 설정 후 Backend 클라이언트로 보존 복제
				client.PutObjectRetention(bucketName, sourceKey, retention);
				BackendPutObjectRetention(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);
				var targetResponse = client.GetObjectRetention(bucketName, targetKey, versionId: versionId);
				Assert.Equal(retention.Mode, targetResponse.Retention.Mode);
				Assert.Equal(retention.RetainUntilDate, targetResponse.Retention.RetainUntilDate);

				// bypass 없이 빈 Retention 으로 제거하면 거부
				var e = Assert.Throws<AggregateException>(()
					=> client.PutObjectRetention(bucketName, sourceKey, new ObjectLockRetention()));
				Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
				Assert.Equal(MainData.ACCESS_DENIED, GetErrorCode(e));

				// bypass + 빈 Retention 으로 원본 보존 제거
				client.PutObjectRetention(bucketName, sourceKey, new ObjectLockRetention(), bypassGovernanceRetention: true);
				AssertNoRetention(client, bucketName, sourceKey, versionId);

				// Backend 클라이언트로 보존 제거 복제
				BackendPutObjectRetention(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);
				AssertNoRetention(client, bucketName, targetKey, versionId);

				// 제거 뒤 다시 설정한 보존도 복제
				client.PutObjectRetention(bucketName, sourceKey, retention);
				BackendPutObjectRetention(backendClient, bucketName, sourceKey, bucketName, targetKey, versionId);
				var againResponse = client.GetObjectRetention(bucketName, targetKey, versionId: versionId);
				Assert.Equal(retention.Mode, againResponse.Retention.Mode);
				Assert.Equal(retention.RetainUntilDate, againResponse.Retention.RetainUntilDate);
			}
			finally
			{
				// 정리
				foreach (var key in new[] { sourceKey, targetKey })
					client.DeleteObject(bucketName, key, versionId: versionId, bypassGovernanceRetention: true);
			}
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "복제 상태 갱신 요청(PUT /{bucket}/-)으로 원본의 x-amz-replication-status 가 COMPLETED, FAILED 로 바뀌는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectReplicationStatus()
		{
			TestId = 45;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var key = "TestPutObjectReplicationStatus";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드. 갱신 전에는 복제 상태가 없다
			var versionId = client.PutObject(bucketName, key, body: key).VersionId;
			Assert.Null(client.HeadObject(bucketName, key, versionId: versionId).ReplicationStatus);

			var objects = new List<KeyVersion>()
			{
				new() { Key = key, VersionId = versionId },
				new() { Key = "not-exist-key", VersionId = versionId },
			};

			// Backend 클라이언트로 COMPLETED 기록. 없는 객체가 섞여 있어도 200
			var response = BackendPutReplicationStatus(backendClient, bucketName,
				BackendHeaders.HEADER_REPLICATION_STATUS_COMPLETED, objects);
			Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);
			Assert.Equal(ReplicationStatus.Completed, client.HeadObject(bucketName, key, versionId: versionId).ReplicationStatus);
			Assert.Equal(ReplicationStatus.Completed, client.GetObject(bucketName, key, versionId: versionId).ReplicationStatus);

			// Backend 클라이언트로 FAILED 기록
			BackendPutReplicationStatus(backendClient, bucketName, BackendHeaders.HEADER_REPLICATION_STATUS_FAILED, objects);
			Assert.Equal(ReplicationStatus.Failed, client.HeadObject(bucketName, key, versionId: versionId).ReplicationStatus);

			// 갱신 요청이 "-" 객체나 새 버전을 만들지 않는다
			var listResponse = client.ListVersions(bucketName);
			Assert.Single(listResponse.Versions);
			Assert.Equal(key, listResponse.Versions[0].Key);
			Assert.Equal(versionId, listResponse.Versions[0].VersionId);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "복제 상태 갱신 요청에 REPLICA 상태나 빈 ObjectList 를 보내면 InvalidArgument 로 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestPutObjectReplicationStatusInvalid()
		{
			TestId = 46;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var key = "TestPutObjectReplicationStatusInvalid";

			// 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 일반 클라이언트로 업로드
			var versionId = client.PutObject(bucketName, key, body: key).VersionId;
			var objects = new List<KeyVersion>() { new() { Key = key, VersionId = versionId } };

			// REPLICA 는 갱신할 수 없다
			var e = Assert.Throws<AggregateException>(() => BackendPutReplicationStatus(backendClient, bucketName,
				BackendHeaders.HEADER_REPLICATION_STATUS_REPLICA, objects));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.INVALID_ARGUMENT, GetErrorCode(e));

			// 빈 ObjectList 는 거부된다
			e = Assert.Throws<AggregateException>(() => BackendPutReplicationStatus(backendClient, bucketName,
				BackendHeaders.HEADER_REPLICATION_STATUS_COMPLETED, []));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.INVALID_ARGUMENT, GetErrorCode(e));

			// 복제 상태는 그대로 없고, "-" 객체도 만들어지지 않는다
			Assert.Null(client.HeadObject(bucketName, key, versionId: versionId).ReplicationStatus);
			var listResponse = client.ListVersions(bucketName);
			Assert.Single(listResponse.Versions);
			Assert.Equal(key, listResponse.Versions[0].Key);
		}

		#region 복제 외 백엔드 요청과 요청 판별 (KSAN 송신기 동작 기준)

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Lifecycle")]
		[Trait(MainData.Explanation, "수명주기 삭제(Backend DeleteObjects)는 보존·Legal Hold 가 걸린 버전을 지우지 못하고, 잠기지 않은 버전만 지우는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestLifecycleDeleteObjectsObjectLock()
		{
			TestId = 48;
			SkipIfAws();
			var client = GetClient();
			var lifecycleClient = GetBackendClient(BackendHeaders.LIFECYCLE_HEADERS);
			var bucketName = GetNewBucketName();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var until = RetainUntilTomorrow();
			var versions = new List<KeyVersion>();
			try
			{
				versions.Add(new() { Key = "retention", VersionId = client.PutObject(bucketName, "retention", body: "test content",
					objectLockMode: ObjectLockMode.Governance, objectLockRetainUntilDate: until).VersionId });
				versions.Add(new() { Key = "legal-hold", VersionId = client.PutObject(bucketName, "legal-hold", body: "test content",
					objectLockLegalHoldStatus: ObjectLockLegalHoldStatus.On).VersionId });
				versions.Add(new() { Key = "free", VersionId = client.PutObject(bucketName, "free", body: "test content").VersionId });

				var response = DeleteObjectsAllowErrors(lifecycleClient, bucketName, versions);
				Assert.Equal(["free"], (response.DeletedObjects ?? []).Select(d => d.Key).ToList());
				var errors = (response.DeleteErrors ?? []).ToDictionary(e => e.Key, e => e.Code);
				Assert.Equal(2, errors.Count);
				Assert.Equal(MainData.ACCESS_DENIED, errors["retention"]);
				Assert.Equal(MainData.ACCESS_DENIED, errors["legal-hold"]);

				var remains = GetVersions(client.ListVersions(bucketName).Versions ?? []);
				Assert.Equal(["legal-hold", "retention"], remains.Select(v => v.Key).OrderBy(k => k, StringComparer.Ordinal).ToList());
			}
			finally
			{
				RemoveLockedVersions(client, bucketName);
			}
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Lifecycle")]
		[Trait(MainData.Explanation, "수명주기 만료(버전 지정 없는 Backend DeleteObjects)는 보존이 걸린 오브젝트에도 삭제 마커를 만드는지 확인. Object Lock 은 버전 삭제만 막고 삭제 마커 생성은 막지 않는다(일반 DeleteObjects 와 같다)")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestLifecycleExpireLockedCurrentVersion()
		{
			TestId = 49;
			SkipIfAws();
			var client = GetClient();
			var lifecycleClient = GetBackendClient(BackendHeaders.LIFECYCLE_HEADERS);
			var bucketName = GetNewBucketName();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var key = "TestLifecycleExpireLockedCurrentVersion";
			var until = RetainUntilTomorrow();
			try
			{
				var versionId = client.PutObject(bucketName, key, body: "test content",
					objectLockMode: ObjectLockMode.Governance, objectLockRetainUntilDate: until).VersionId;

				var response = DeleteObjectsAllowErrors(lifecycleClient, bucketName, [new() { Key = key }]);
				Assert.Empty(response.DeleteErrors ?? []);
				Assert.Single(response.DeletedObjects ?? []);
				Assert.True(response.DeletedObjects[0].DeleteMarker);

				var listResponse = client.ListVersions(bucketName);
				Assert.Equal(1, GetDeleteMarkerCount(listResponse.Versions));
				// 잠긴 버전은 그대로 남는다
				Assert.Equal([versionId], GetVersions(listResponse.Versions ?? []).Select(v => v.VersionId).ToList());
			}
			finally
			{
				RemoveLockedVersions(client, bucketName);
			}
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Lifecycle")]
		[Trait(MainData.Explanation, "수명주기의 미완료 멀티파트 정리(Backend AbortMultipartUpload)로 사용자의 업로드가 중단되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestLifecycleAbortMultipartUpload()
		{
			TestId = 50;
			SkipIfAws();
			var client = GetClient();
			var lifecycleClient = GetBackendClient(BackendHeaders.LIFECYCLE_HEADERS);
			var bucketName = GetNewBucket();
			var key = "TestLifecycleAbortMultipartUpload";

			var uploadId = client.InitiateMultipartUpload(bucketName, key).UploadId;
			client.UploadPart(bucketName, key, uploadId, new string('a', MainData.KB), 1);

			var response = lifecycleClient.AbortMultipartUpload(bucketName, key, uploadId);
			Assert.Equal(HttpStatusCode.NoContent, response.HttpStatusCode);
			Assert.Empty(client.ListMultipartUploads(bucketName).MultipartUploads ?? []);

			// 이미 중단된 업로드는 NoSuchUpload
			var e = Assert.Throws<AggregateException>(() => lifecycleClient.AbortMultipartUpload(bucketName, key, uploadId));
			Assert.Equal(HttpStatusCode.NotFound, GetStatus(e));
			Assert.Equal(MainData.NO_SUCH_UPLOAD, GetErrorCode(e));
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "PUT")]
		[Trait(MainData.Explanation, "버전 관리를 쓰지 않는 버킷에 복제가 아닌 백엔드 PUT(로그 전달)을 하면 null 버전 하나로 덮어쓰는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectBackendUnversioned()
		{
			TestId = 51;
			SkipIfAws();
			var client = GetClient();
			var loggingClient = GetBackendClient(BackendHeaders.LOGGING_HEADERS);
			var bucketName = GetNewBucket();
			var key = "TestPutObjectBackendUnversioned";

			client.PutObject(bucketName, key, body: "user content");
			loggingClient.PutObject(bucketName, key, body: "first");
			loggingClient.PutObject(bucketName, key, body: "second");

			var getResponse = client.GetObject(bucketName, key);
			Assert.Equal("second", GetBody(getResponse));

			var versions = GetVersions(client.ListVersions(bucketName).Versions ?? []);
			Assert.Equal([(key, BackendHeaders.S3_NULL_VERSION)], versions.Select(v => (v.Key, v.VersionId)).ToList());
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "버전 관리가 Enabled 가 아닌 버킷에는 복제 PUT 이 BadRequest 로 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestPutObjectReplicationVersioningNotEnabled()
		{
			TestId = 52;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var key = "TestPutObjectReplicationVersioningNotEnabled";

			// 버전 관리 미사용
			var e = Assert.Throws<AggregateException>(() => backendClient.PutObject(bucketName, key, body: "test content"));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.BAD_REQUEST, GetErrorCode(e));

			// 버전 관리 중지
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Suspended);
			e = Assert.Throws<AggregateException>(() => backendClient.PutObject(bucketName, key, body: "test content"));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.BAD_REQUEST, GetErrorCode(e));
			Assert.Empty(GetVersions(client.ListVersions(bucketName).Versions ?? []));
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "같은 버전 ID 로 복제를 다시 보내면(재시도) 버전이 늘지 않고 내용만 바뀌는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectReplicationSameVersionId()
		{
			TestId = 53;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var sourceKey = "TestPutObjectReplicationSameVersionIdSource";
			var targetKey = "TestPutObjectReplicationSameVersionIdTarget";

			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var versionId = client.PutObject(bucketName, sourceKey, body: "first").VersionId;

			List<KeyValuePair<string, string>> versionHeaders =
			[
				new(BackendHeaders.IFS_VERSION_ID, versionId),
				new(BackendHeaders.KSAN_VERSION_ID, versionId),
			];
			backendClient.PutObject(bucketName, targetKey, body: "first", headerList: versionHeaders);
			backendClient.PutObject(bucketName, targetKey, body: "second", headerList: versionHeaders);

			var getResponse = client.GetObject(bucketName, targetKey, versionId: versionId);
			Assert.Equal("second", GetBody(getResponse));

			var versions = GetVersions(client.ListVersions(bucketName, prefix: targetKey).Versions ?? []);
			Assert.Equal([(versionId, (long?)"second".Length)], versions.Select(v => (v.VersionId, (long?)v.Size)).ToList());
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "백엔드 헤더는 백엔드 키로 서명한 요청에서만 통하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBackendHeaderAuthentication()
		{
			TestId = 54;
			SkipIfAws();
			var client = GetClient();
			var bucketName = GetNewBucket();
			var key = "TestBackendHeaderAuthentication";
			client.PutObject(bucketName, key, body: "test content");

			// 일반 사용자 키 + 백엔드 헤더(backend·admin 네 가지, GW 모드와 무관): 백엔드 키 목록에 없는 키라 거부
			foreach (var header in new[] { BackendHeaders.KSAN_BACKEND, BackendHeaders.IFS_BACKEND,
				BackendHeaders.KSAN_ADMIN, BackendHeaders.IFS_ADMIN })
			{
				var userClient = new S3Client(Config.S3, Config.IsSecure, Config.MainUser, Output,
					clientHeaders: [new(header, BackendHeaders.HEADER_DATA)]);
				FailedGetObject(userClient, bucketName, key, HttpStatusCode.Forbidden, MainData.INVALID_ACCESS_KEY_ID);
				var e = Assert.Throws<AggregateException>(() => userClient.PutObject(bucketName, key, body: "changed"));
				Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
				Assert.Equal(MainData.INVALID_ACCESS_KEY_ID, GetErrorCode(e));
			}

			// 백엔드 키 + 백엔드 헤더 없음: 일반 사용자 키 목록에 없는 키라 거부
			var noHeaderClient = new S3Client(Config.S3, Config.IsSecure, Config.BackendUser, Output);
			FailedGetObject(noHeaderClient, bucketName, key, HttpStatusCode.Forbidden, MainData.INVALID_ACCESS_KEY_ID);

			// 서명 없는 요청 + 백엔드 헤더: 헤더를 무시하고 익명 요청으로 처리
			var anonymousClient = new S3Client(Config.S3, Config.IsSecure, null, Output,
				clientHeaders: [new(BackendHeaders.KSAN_BACKEND, BackendHeaders.HEADER_DATA)]);
			FailedGetObject(anonymousClient, bucketName, key, HttpStatusCode.Forbidden, MainData.ACCESS_DENIED);

			// 복제 헤더만으로는 백엔드 요청이 되지 않는다(일반 요청으로 처리)
			var replicationOnlyClient = new S3Client(Config.S3, Config.IsSecure, Config.MainUser, Output,
				clientHeaders: [new(BackendHeaders.KSAN_REPLICATION, BackendHeaders.HEADER_DATA)]);
			replicationOnlyClient.PutObject(bucketName, key, body: "test content");

			var getResponse = client.GetObject(bucketName, key);
			Assert.Equal("test content", GetBody(getResponse));
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "GET")]
		[Trait(MainData.Explanation, "일반 사용자 요청의 버전 ID 헤더(x-ksan-version-id, x-ifs-version-id)는 무시하고 최신 버전을 돌려주는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestVersionIdHeaderIgnoredForUser()
		{
			TestId = 55;
			SkipIfAws();
			var client = GetClient();
			var bucketName = GetNewBucket();
			var key = "TestVersionIdHeaderIgnoredForUser";

			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var oldVersionId = client.PutObject(bucketName, key, body: "first").VersionId;
			var newVersionId = client.PutObject(bucketName, key, body: "second").VersionId;

			foreach (var header in new[] { BackendHeaders.KSAN_VERSION_ID, BackendHeaders.IFS_VERSION_ID })
			{
				var userClient = new S3Client(Config.S3, Config.IsSecure, Config.MainUser, Output,
					clientHeaders: [new(header, oldVersionId)]);
				var getResponse = userClient.GetObject(bucketName, key);
				Assert.True("second" == GetBody(getResponse), header);
				Assert.True(newVersionId == getResponse.VersionId, header);
			}
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Lifecycle")]
		[Trait(MainData.Explanation, "백엔드 단건 DeleteObject 도 보존·Legal Hold 가 걸린 버전은 지우지 못하고, 잠기지 않은 버전만 지우는지 확인(Backend DeleteObjects 와 같다)")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendDeleteObjectObjectLock()
		{
			TestId = 56;
			SkipIfAws();
			var client = GetClient();
			var lifecycleClient = GetBackendClient(BackendHeaders.LIFECYCLE_HEADERS);
			var bucketName = GetNewBucketName();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var until = RetainUntilTomorrow();
			var versions = new Dictionary<string, string>();
			try
			{
				versions["retention"] = client.PutObject(bucketName, "retention", body: "test content",
					objectLockMode: ObjectLockMode.Governance, objectLockRetainUntilDate: until).VersionId;
				versions["legal-hold"] = client.PutObject(bucketName, "legal-hold", body: "test content",
					objectLockLegalHoldStatus: ObjectLockLegalHoldStatus.On).VersionId;
				versions["free"] = client.PutObject(bucketName, "free", body: "test content").VersionId;

				foreach (var key in new[] { "retention", "legal-hold" })
				{
					var e = Assert.Throws<AggregateException>(() => lifecycleClient.DeleteObject(bucketName, key, versionId: versions[key]));
					Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
					Assert.Equal(MainData.ACCESS_DENIED, GetErrorCode(e));
				}
				var response = lifecycleClient.DeleteObject(bucketName, "free", versionId: versions["free"]);
				Assert.Equal(HttpStatusCode.NoContent, response.HttpStatusCode);

				var remains = GetVersions(client.ListVersions(bucketName).Versions ?? []);
				Assert.Equal(["legal-hold", "retention"], remains.Select(v => v.Key).OrderBy(k => k, StringComparer.Ordinal).ToList());
			}
			finally
			{
				RemoveLockedVersions(client, bucketName);
			}
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Policy")]
		[Trait(MainData.Explanation, "버전 지정 액션(s3:GetObjectVersion, s3:DeleteObjectVersion)을 허용받지 못한 사용자가 버전 ID 헤더를 붙여도 옛 버전을 읽거나 지우지 못하고, 헤더 없는 요청과 같게 처리되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestVersionIdHeaderIgnoredWithPolicy()
		{
			TestId = 57;
			SkipIfAws();
			var client = GetClient();
			var altClient = GetAltClient();
			var bucketName = GetNewBucket();
			var key = "TestVersionIdHeaderIgnoredWithPolicy";

			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var oldVersionId = client.PutObject(bucketName, key, body: "first").VersionId;
			var newVersionId = client.PutObject(bucketName, key, body: "second").VersionId;

			var policy = new JObject()
			{
				{ MainData.PolicyVersion, MainData.PolicyVersionDate },
				{ MainData.PolicyStatement, new JArray()
					{
						new JObject()
						{
							{ MainData.PolicyEffect, MainData.PolicyEffectAllow },
							{ MainData.PolicyPrincipal, new JObject() { { "CanonicalUser", Config.AltUser.UserId } } },
							{ MainData.PolicyAction, new JArray() { "s3:GetObject", "s3:DeleteObject" } },
							{ MainData.PolicyResource, S3Utils.MakeArnResource($"{bucketName}/*") },
						}
					}
				},
			};
			client.PutBucketPolicy(bucketName, policy.ToString());

			// 쿼리로 버전을 지정하면 버전 지정 액션이 필요하다
			var e = Assert.Throws<AggregateException>(() => altClient.GetObject(bucketName, key, versionId: oldVersionId));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
			Assert.Equal(MainData.ACCESS_DENIED, GetErrorCode(e));
			e = Assert.Throws<AggregateException>(() => altClient.DeleteObject(bucketName, key, versionId: oldVersionId));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
			Assert.Equal(MainData.ACCESS_DENIED, GetErrorCode(e));

			// 헤더는 무시된다: 조회는 최신 버전
			foreach (var header in new[] { BackendHeaders.KSAN_VERSION_ID, BackendHeaders.IFS_VERSION_ID })
			{
				var headerClient = new S3Client(Config.S3, Config.IsSecure, Config.AltUser, Output,
					clientHeaders: [new(header, oldVersionId)]);
				var getResponse = headerClient.GetObject(bucketName, key);
				Assert.True("second" == GetBody(getResponse), header);
				Assert.True(newVersionId == getResponse.VersionId, header);
			}

			// 헤더는 무시된다: 삭제는 삭제 마커를 만들고 옛 버전은 남는다
			var deleteClient = new S3Client(Config.S3, Config.IsSecure, Config.AltUser, Output,
				clientHeaders: [new(BackendHeaders.KSAN_VERSION_ID, oldVersionId)]);
			var deleteResponse = deleteClient.DeleteObject(bucketName, key);
			Assert.Equal("true", deleteResponse.DeleteMarker, ignoreCase: true);

			var listResponse = client.ListVersions(bucketName);
			Assert.Equal(1, GetDeleteMarkerCount(listResponse.Versions));
			Assert.Equal(new[] { oldVersionId, newVersionId }.OrderBy(v => v, StringComparer.Ordinal).ToList(),
				GetVersions(listResponse.Versions ?? []).Select(v => v.VersionId).OrderBy(v => v, StringComparer.Ordinal).ToList());
		}

		/// <summary>수명주기 전이·복원에서 쓰는 아카이브 스토리지 클래스. 사용자 디스크 풀에 GLACIER 풀이 있어야 한다.
		/// 이 클래스로 옮기는 첫 요청이 400 이면 GLACIER 풀이 없는 것으로 보고 건너뛴다.</summary>
		const string StorageMoveArchiveClass = "GLACIER";

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Lifecycle")]
		[Trait(MainData.Explanation, "storagemove 에 StorageClass 가 없거나 비어 있으면 400 이고 오브젝트가 그대로인지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBackendStorageMoveNoStorageClass()
		{
			TestId = 65;
			SkipIfAws();
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "testBackendStorageMoveNoStorageClass";
			client.PutObject(bucketName, key, body: key);
			var before = client.HeadObject(bucketName, key);

			AssertStorageMoveStatus(HttpStatusCode.BadRequest, BackendStorageMove(bucketName, key, null, null), "StorageClass 없음");
			AssertStorageMoveStatus(HttpStatusCode.BadRequest, BackendStorageMove(bucketName, key, "", null), "StorageClass 빈 값");

			AssertObjectUnchanged(client, bucketName, key, null, before, key);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Lifecycle")]
		[Trait(MainData.Explanation, "storagemove 에 사용자 디스크 풀에 없는 StorageClass 를 주면 400 이고 오브젝트가 그대로인지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBackendStorageMoveUnknownStorageClass()
		{
			TestId = 66;
			SkipIfAws();
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "testBackendStorageMoveUnknownStorageClass";
			client.PutObject(bucketName, key, body: key);
			var before = client.HeadObject(bucketName, key);

			AssertStorageMoveStatus(HttpStatusCode.BadRequest, BackendStorageMove(bucketName, key, "NOT_EXIST_CLASS", null), "없는 클래스");

			AssertObjectUnchanged(client, bucketName, key, null, before, key);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Lifecycle")]
		[Trait(MainData.Explanation, "이미 STANDARD 인 오브젝트에 StorageClass=STANDARD 로 두 번 보내면 둘 다 200 이고 아무것도 바뀌지 않는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendStorageMoveSameClass()
		{
			TestId = 67;
			SkipIfAws();
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "testBackendStorageMoveSameClass";
			client.PutObject(bucketName, key, body: key);
			var before = client.HeadObject(bucketName, key);

			for (var i = 1; i <= 2; i++)
			{
				AssertStorageMoveStatus(HttpStatusCode.OK, BackendStorageMove(bucketName, key, "STANDARD", null), $"{i}번째");
				AssertObjectUnchanged(client, bucketName, key, null, before, key);
			}
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Lifecycle")]
		[Trait(MainData.Explanation, "StorageClass 로 옮기면 HeadObject 의 StorageClass 가 그 값이 되고, 같은 요청을 다시 보내도 200 이고 그대로인지 확인(GW 수정 전에는 StorageClass 를 보지 않고 STANDARD↔GLACIER 를 뒤집는다)")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendStorageMoveArchive()
		{
			TestId = 68;
			SkipIfAws();
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "testBackendStorageMoveArchive";
			client.PutObject(bucketName, key, body: key);
			var before = client.HeadObject(bucketName, key);

			for (var i = 1; i <= 2; i++)
			{
				var result = BackendStorageMove(bucketName, key, StorageMoveArchiveClass, null);
				if (i == 1) SkipIfNoArchivePool(result);
				AssertStorageMoveStatus(HttpStatusCode.OK, result, $"{i}번째");
				var archived = client.HeadObject(bucketName, key);
				Assert.True(StorageMoveArchiveClass == archived.StorageClass?.Value, $"{i}번째 : StorageClass={archived.StorageClass?.Value}");
				Assert.True(before.ETag == archived.ETag, $"{i}번째 : ETag");
				Assert.True(before.ContentLength == archived.ContentLength, $"{i}번째 : ContentLength");
			}

			// STANDARD 로 되돌리면 내용도 그대로 읽힌다
			AssertStorageMoveStatus(HttpStatusCode.OK, BackendStorageMove(bucketName, key, "STANDARD", null), "STANDARD 로 복귀");
			var head = client.HeadObject(bucketName, key);
			Assert.True(head.StorageClass == null || head.StorageClass == S3StorageClass.Standard, $"StorageClass={head.StorageClass?.Value}");
			Assert.Equal(before.ETag, head.ETag);
			Assert.Equal(key, GetBody(client.GetObject(bucketName, key)));
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Lifecycle")]
		[Trait(MainData.Explanation, "버전 관리 버킷에서 비현재 버전을 옮겨도 현재 버전이 그대로인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendStorageMoveNoncurrentVersion()
		{
			TestId = 69;
			SkipIfAws();
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "testBackendStorageMoveNoncurrentVersion";
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var oldVersionId = client.PutObject(bucketName, key, body: "old").VersionId;
			var currentVersionId = client.PutObject(bucketName, key, body: "current").VersionId;
			var current = client.HeadObject(bucketName, key);

			var result = BackendStorageMove(bucketName, key, StorageMoveArchiveClass, oldVersionId);
			SkipIfNoArchivePool(result);
			AssertStorageMoveStatus(HttpStatusCode.OK, result, "비현재 버전 이동");

			// 옮긴 비현재 버전만 클래스가 바뀐다
			var moved = client.HeadObject(bucketName, key, versionId: oldVersionId);
			Assert.Equal(StorageMoveArchiveClass, moved.StorageClass?.Value);
			Assert.Equal(oldVersionId, moved.VersionId);

			// 현재 버전은 그대로다
			AssertObjectUnchanged(client, bucketName, key, null, current, "current");
			Assert.Equal(currentVersionId, client.HeadObject(bucketName, key).VersionId);
			var versions = GetVersions(client.ListVersions(bucketName).Versions ?? []);
			Assert.Equal(2, versions.Count);
			foreach (var version in versions)
				Assert.True((version.VersionId == currentVersionId) == version.IsLatest, version.VersionId);
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Lifecycle")]
		[Trait(MainData.Explanation, "버전 관리 버킷에서 삭제 마커 버전에 storagemove 를 보내면 200(아무것도 하지 않음)이고 버전 목록이 그대로인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendStorageMoveDeleteMarker()
		{
			TestId = 70;
			SkipIfAws();
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "testBackendStorageMoveDeleteMarker";
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var versionId = client.PutObject(bucketName, key, body: key).VersionId;
			var markerVersionId = client.DeleteObject(bucketName, key).VersionId;
			var before = client.HeadObject(bucketName, key, versionId: versionId);

			var result = BackendStorageMove(bucketName, key, StorageMoveArchiveClass, markerVersionId);
			SkipIfNoArchivePool(result);
			AssertStorageMoveStatus(HttpStatusCode.OK, result, "삭제 마커");

			// 삭제 마커가 여전히 최신이고 이전 버전도 그대로다
			var response = client.ListVersions(bucketName).Versions ?? [];
			var markers = GetDeleteMarkers(response);
			Assert.Single(markers);
			Assert.Equal(markerVersionId, markers[0].VersionId);
			Assert.True(markers[0].IsLatest);
			Assert.Single(GetVersions(response));
			AssertObjectUnchanged(client, bucketName, key, versionId, before, key);
		}

		/// <summary>이동 중 경합 테스트의 오브젝트 크기. storagemove 가 충분히 오래 걸려 그 사이에 다른 요청이 끼어들 수 있어야 한다.</summary>
		const int StorageMoveRaceSize = 256 * MainData.MB;
		/// <summary>이동과 다른 요청이 겹치지 않으면 다시 시도하는 횟수</summary>
		const int StorageMoveRaceAttempts = 3;
		/// <summary>storagemove 를 보낸 뒤 다른 요청을 보내기까지 기다리는 시간. GW 가 원본 메타를 읽은 뒤에 끼어들게 한다.</summary>
		const int StorageMoveRaceDelayMs = 500;

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Lifecycle")]
		[Trait(MainData.Explanation, "storagemove 가 진행되는 동안 같은 오브젝트를 지우면, 이동이 끝난 뒤에도 오브젝트가 다시 생기지 않는지 확인(storagemove 응답은 404 여도 된다. GW 수정 전에는 이동이 지운 오브젝트를 GLACIER 로 다시 넣는다)")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendStorageMoveDeleteDuringMove()
		{
			TestId = 71;
			SkipIfAws();
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "testBackendStorageMoveDeleteDuringMove";
			var data = new byte[StorageMoveRaceSize];

			var overlapped = false;
			for (var attempt = 1; attempt <= StorageMoveRaceAttempts && !overlapped; attempt++)
			{
				client.PutObject(bucketName, key, byteBody: data);
				overlapped = RunDuringStorageMove(bucketName, key, () => client.DeleteObject(bucketName, key));
			}
			Skip.IfNot(overlapped, $"storagemove 와 DeleteObject 가 {StorageMoveRaceAttempts}번 모두 겹치지 않았다");

			// 지운 오브젝트가 다시 생기지 않는다
			var e = Assert.Throws<AggregateException>(() => client.HeadObject(bucketName, key));
			Assert.Equal(HttpStatusCode.NotFound, GetStatus(e));
			var versions = client.ListVersions(bucketName).Versions ?? [];
			Assert.True(GetVersions(versions).Count == 0, string.Join(", ", GetVersions(versions).Select(v => $"{v.Key}:{v.VersionId}:{v.StorageClass?.Value}")));
			Assert.Empty(GetDeleteMarkers(versions));
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Lifecycle")]
		[Trait(MainData.Explanation, "버전 관리 없는 버킷에서 storagemove 가 진행되는 동안 같은 키에 다른 내용을 올리면, 이동이 끝난 뒤 새 내용이 남는지 확인(GW 수정 전에는 이동이 처음 읽은 옛 메타를 다시 넣어 새 내용을 덮어쓸 수 있다)")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendStorageMoveOverwriteDuringMove()
		{
			TestId = 72;
			SkipIfAws();
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "testBackendStorageMoveOverwriteDuringMove";
			var data = new byte[StorageMoveRaceSize];
			var newContent = "new content";
			string newETag = null;

			var overlapped = false;
			for (var attempt = 1; attempt <= StorageMoveRaceAttempts && !overlapped; attempt++)
			{
				client.PutObject(bucketName, key, byteBody: data);
				overlapped = RunDuringStorageMove(bucketName, key, () => newETag = client.PutObject(bucketName, key, body: newContent).ETag);
			}
			Skip.IfNot(overlapped, $"storagemove 와 PutObject 가 {StorageMoveRaceAttempts}번 모두 겹치지 않았다");

			// 이동이 끝난 뒤에도 새로 올린 내용이 남는다
			var head = client.HeadObject(bucketName, key);
			Assert.Equal(newETag, head.ETag);
			Assert.Equal(newContent.Length, head.ContentLength);
			Assert.Equal(newContent, GetBody(client.GetObject(bucketName, key)));
			Assert.Single(GetVersions(client.ListVersions(bucketName).Versions ?? []));
		}

		/// <summary>
		/// storagemove(GLACIER) 를 다른 Task 에서 보내고, StorageMoveRaceDelayMs 뒤 그때까지 응답이 없으면 action 을 실행한다.
		/// action 이 storagemove 응답보다 먼저 끝났으면(이동 도중에 끼어들었으면) true 를 돌려준다.
		/// </summary>
		bool RunDuringStorageMove(string bucketName, string key, Action action)
		{
			var move = System.Threading.Tasks.Task.Run(() => BackendStorageMove(bucketName, key, StorageMoveArchiveClass, null));
			System.Threading.Thread.Sleep(StorageMoveRaceDelayMs);
			if (move.IsCompleted)
			{
				SkipIfNoArchivePool(move.Result);
				return false;
			}
			action();
			var overlapped = !move.IsCompleted;
			Assert.True(move.Wait(TimeSpan.FromMinutes(10)), "storagemove 응답 없음");
			var result = move.Result;
			SkipIfNoArchivePool(result);
			Assert.True((int)result.StatusCode < 500, $"storagemove : {(int)result.StatusCode} {result.Message}");
			return overlapped;
		}

		/// <summary>
		/// 수명주기 송신기(KsanClient.storageMove)와 같이 Backend 헤더를 붙여 POST /{bucket}/{key}?storagemove 를 보낸다.
		/// storageClass·versionId 가 null 이면 해당 쿼리를 빼고, 빈 문자열이면 빈 값으로 보낸다.
		/// 버전 ID 는 GW 가 읽는 versionId 로 보낸다(수명주기 KsanClient 는 VersionId 로 보내 GW 가 읽지 못한다).
		/// </summary>
		MyResult BackendStorageMove(string bucketName, string key, string storageClass, string versionId)
		{
			var query = new List<KeyValuePair<string, string>>() { new("storagemove", null), new("encoding-type", "url") };
			if (storageClass != null) query.Add(new("StorageClass", storageClass));
			if (versionId != null) query.Add(new("versionId", versionId));
			var queryString = string.Join("&", query.Select(p => p.Value == null ? p.Key : $"{p.Key}={HttpHelpers.UrlEncode(p.Value)}"));
			var endpoint = new Uri($"{GetURL(bucketName, key)}?{queryString}");

			// 서명기가 Host·X-Amz-Date 를 넣는다. User-Agent 는 송신기처럼 서명 뒤에 붙인다
			var user = Config.BackendUser ?? Config.MainUser;
			var region = string.IsNullOrWhiteSpace(Config.S3.RegionName) ? "us-east-1" : Config.S3.RegionName;
			var headers = new Dictionary<string, string>()
			{
				{ AWS4SignerBase.X_Amz_Content_SHA256, AWS4SignerBase.EMPTY_BODY_SHA256 },
				{ BackendHeaders.KSAN_BACKEND, BackendHeaders.HEADER_DATA },
				{ BackendHeaders.KSAN_LIFECYCLE, BackendHeaders.HEADER_DATA },
			};
			var signer = new AWS4SignerForAuthorizationHeader { EndpointUri = endpoint, HttpMethod = "POST", Service = "s3", Region = region };
			headers.Add("Authorization", signer.ComputeSignature(headers, queryString, AWS4SignerBase.EMPTY_BODY_SHA256, user.AccessKey, user.SecretKey));
			headers.Remove("Host");
			headers.Add(BackendHeaders.HEADER_USER_AGENT, BackendHeaders.HEADER_USER_AGENT_LIFECYCLE);

			// 큰 오브젝트 이동은 기본 타임아웃(100초)을 넘길 수 있다
			using var httpClient = new HttpClient() { Timeout = TimeSpan.FromMinutes(10) };
			using var request = new HttpRequestMessage(HttpMethod.Post, endpoint) { Content = new ByteArrayContent([]) };
			foreach (var header in headers)
				request.Headers.TryAddWithoutValidation(header.Key, header.Value);
			using var response = httpClient.Send(request);
			var text = response.Content.ReadAsStringAsync().GetAwaiter().GetResult();
			return new MyResult()
			{
				URL = endpoint.AbsoluteUri,
				StatusCode = response.StatusCode,
				ErrorCode = S3Utils.GetXmlValue(text, "Code"),
				Message = text,
			};
		}

		/// <summary>StorageMoveArchiveClass 로 옮기는 요청이 400 이면 사용자 디스크 풀에 GLACIER 풀이 없는 것으로 보고 건너뛴다.</summary>
		static void SkipIfNoArchivePool(MyResult result)
		{
			Assert.NotNull(result);
			Skip.If(result.StatusCode == HttpStatusCode.BadRequest, $"사용자 디스크 풀에 {StorageMoveArchiveClass} 풀이 없다 : {result.Message}");
		}

		static void AssertStorageMoveStatus(HttpStatusCode expected, MyResult result, string message)
		{
			Assert.NotNull(result);
			Assert.True(expected == result.StatusCode, $"{message} : expected={(int)expected} actual={(int)result.StatusCode} {result.Message}");
		}

		/// <summary>오브젝트(버전)의 ETag·크기·수정 시각·버전 ID·StorageClass·내용이 before 와 같은지 확인</summary>
		static void AssertObjectUnchanged(S3Client client, string bucketName, string key, string versionId,
			GetObjectMetadataResponse before, string content)
		{
			var head = client.HeadObject(bucketName, key, versionId: versionId);
			Assert.Equal(before.ETag, head.ETag);
			Assert.Equal(before.ContentLength, head.ContentLength);
			Assert.Equal(before.LastModified, head.LastModified);
			Assert.Equal(before.VersionId, head.VersionId);
			Assert.Equal(before.StorageClass?.Value, head.StorageClass?.Value);
			Assert.Equal(content, GetBody(client.GetObject(bucketName, key, versionId: versionId)));
		}

		#endregion

		/// <summary>내일까지의 보존 기한(초 단위)</summary>
		static DateTime RetainUntilTomorrow()
		{
			var now = DateTime.UtcNow.AddDays(1);
			return new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, now.Second, DateTimeKind.Utc);
		}

		/// <summary>.NET SDK는 키별 오류가 있으면 DeleteObjectsException을 던지므로 예외에서 응답을 꺼낸다.</summary>
		static DeleteObjectsResponse DeleteObjectsAllowErrors(S3Client client, string bucketName, List<KeyVersion> keyList)
		{
			try { return client.DeleteObjects(bucketName, keyList); }
			catch (AggregateException e) when (e.InnerException is DeleteObjectsException de) { return de.Response; }
		}

		/// <summary>보존·Legal Hold 가 걸린 버전까지 모두 지운다(버킷 정리가 실패하지 않게)</summary>
		static void RemoveLockedVersions(S3Client client, string bucketName)
		{
			foreach (var item in client.ListVersions(bucketName).Versions ?? [])
			{
				try
				{
					client.PutObjectLegalHold(bucketName, item.Key, new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.Off },
						versionId: item.VersionId);
				}
				catch (AggregateException) { }
				client.DeleteObject(bucketName, item.Key, versionId: item.VersionId, bypassGovernanceRetention: true);
			}
		}

		/// <summary>
		/// 복제 상태 갱신 API 의 객체 이름. GW 는 Backend 헤더 + PUT + 이 이름 + x-amz-replication-status 헤더를 이 API 로 처리한다.
		/// </summary>
		const string ReplicationStatusKey = "-";

		/// <summary>
		/// 복제기와 같이 원본 객체들의 복제 상태를 갱신한다.
		/// PUT /{bucket}/- 에 x-amz-replication-status 헤더와 {"ObjectList":[{"path","versionId"}]} 본문을 보낸다.
		/// </summary>
		static PutObjectResponse BackendPutReplicationStatus(S3Client backendClient, string bucketName, string status,
			List<KeyVersion> objects)
		{
			var items = new List<string>();
			foreach (var item in objects)
				items.Add($"{{\"path\":\"{item.Key}\",\"versionId\":\"{item.VersionId}\"}}");
			var body = $"{{\"ObjectList\":[{string.Join(",", items)}]}}";

			return backendClient.PutObject(bucketName, ReplicationStatusKey, body: body, headerList: [
				new(BackendHeaders.HEADER_REPLICATION_STATUS, status),
				new(BackendHeaders.KSAN_REPLICATION, BackendHeaders.HEADER_DATA),
			]);
		}

		/// <summary>
		/// 복제기와 같이 원본 보존을 읽어 대상에 설정한다. 원본에 보존이 없으면 빈 Retention 으로 대상 보존을 제거한다.
		/// 복제기는 bypass 헤더를 보내지 않는다(Backend 요청은 GOVERNANCE 보존을 bypass 없이 바꿀 수 있다).
		/// </summary>
		static void BackendPutObjectRetention(S3Client backendClient, string sourceBucketName, string sourceKey,
			string targetBucketName, string targetKey, string versionId)
		{
			ObjectLockRetention retention;
			try
			{
				retention = backendClient.GetObjectRetention(sourceBucketName, sourceKey, versionId: versionId).Retention;
			}
			catch (AggregateException e)
			{
				Assert.Equal(MainData.NO_SUCH_OBJECT_LOCK_CONFIGURATION, GetErrorCode(e));
				retention = new ObjectLockRetention();
			}
			var response = backendClient.PutObjectRetention(targetBucketName, targetKey, retention,
				versionId: versionId);
			Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);
		}

		/// <summary>
		/// GetObjectRetention 이 NoSuchObjectLockConfiguration(404) 인지 확인
		/// </summary>
		static void AssertNoRetention(S3Client client, string bucketName, string key, string versionId)
		{
			var e = Assert.Throws<AggregateException>(() => client.GetObjectRetention(bucketName, key, versionId: versionId));
			Assert.Equal(HttpStatusCode.NotFound, GetStatus(e));
			Assert.Equal(MainData.NO_SUCH_OBJECT_LOCK_CONFIGURATION, GetErrorCode(e));
		}

		/// <summary>
		/// FULL_OBJECT 체크섬을 지정해 파트 2개로 멀티파트 업로드하고 업로드한 본문을 반환
		/// </summary>
		static string ChecksumMultipartUpload(S3Client client, string bucketName, string key, ChecksumAlgorithm checksum)
		{
			var uploadData = new MultipartUploadData();
			uploadData.UploadId = client.InitiateMultipartUpload(bucketName, key, checksumAlgorithm: checksum,
				checksumType: ChecksumType.FULL_OBJECT).UploadId;

			foreach (var part in new[] { S3Utils.RandomTextToLong(5 * MainData.MB), S3Utils.RandomTextToLong(MainData.MB) })
			{
				uploadData.AppendBody(part);
				var partResponse = client.UploadPart(bucketName, key, uploadData.UploadId, part, uploadData.NextPartNumber,
					checksumAlgorithm: checksum);
				uploadData.AddPart(checksum, partResponse);
			}

			client.CompleteMultipartUpload(bucketName, key, uploadData.UploadId, uploadData.Parts,
				checksumType: ChecksumType.FULL_OBJECT);
			return uploadData.Body;
		}

		/// <summary>
		/// 일반 클라이언트로 HeadObject(ChecksumMode=ENABLED)해 저장된 체크섬이 기대값과 같은지 확인
		/// </summary>
		static void CheckStoredChecksum(S3Client client, string bucketName, string key, string versionId,
			ChecksumAlgorithm checksum, string expected)
		{
			var response = client.HeadObject(bucketName, key, versionId: versionId, checksumMode: ChecksumMode.ENABLED);
			var actual = CheckSum.GetChecksum(response, checksum);
			Assert.True(expected == actual, $"{key} {checksum.Value} 체크섬: expected={expected} actual={actual}");
			if (versionId != null) Assert.Equal(versionId, response.VersionId);
		}
	}
}
