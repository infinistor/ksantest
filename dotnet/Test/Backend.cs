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
using Amazon.S3;
using Amazon.S3.Model;
using Newtonsoft.Json.Linq;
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

			// 원본보다 5초 늦게 복제해, 복제 시각이 아니라 원본 수정 시각을 옮기는지 확인한다
			Delay(5000);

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

		#endregion

		#region 복제기가 읽고 쓰는 백엔드 API 응답 (GW KsanGetObject·KsanHeadObject·KsanCreateMultipartUpload)

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "Backend GetObject·HeadObject 가 일반 GetObject·HeadObject(ChecksumMode ENABLED)와 같은 x-amz-checksum-<알고리즘>, x-amz-checksum-type(FULL_OBJECT) 응답 헤더를 돌려주는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendGetHeadObjectChecksumHeaders()
		{
			TestId = 58;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();

			// 복제 원본과 같이 버저닝 활성화
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			var failures = new List<string>();
			foreach (var checksum in ReplicationChecksums)
			{
				var key = $"checksum/{checksum.Value}";
				var value = CheckSum.CalculateChecksum(checksum, key);
				var versionId = client.PutObject(bucketName, key, body: key, checksumAlgorithm: checksum, checksumValue: value).VersionId;
				var checksumHeader = $"x-amz-checksum-{checksum.Value.ToLowerInvariant()}";

				// 대조군: 일반 GetObject·HeadObject(ChecksumMode ENABLED)
				// .NET SDK 응답 객체에는 헤더 맵이 없어 S3Client 가 HTTP 계층에서 잡아 둔 마지막 응답 헤더를 읽는다
				GetBody(client.GetObject(bucketName, key, versionId: versionId, checksumMode: ChecksumMode.ENABLED));
				var getHeaders = GetChecksumHeaders(client.GetRawResponseHeaders());
				client.HeadObject(bucketName, key, versionId: versionId, checksumMode: ChecksumMode.ENABLED);
				var headHeaders = GetChecksumHeaders(client.GetRawResponseHeaders());
				Assert.True(value == getHeaders.GetValueOrDefault(checksumHeader), $"{key} 일반 GetObject {checksumHeader}");
				Assert.True(value == headHeaders.GetValueOrDefault(checksumHeader), $"{key} 일반 HeadObject {checksumHeader}");

				// Backend GetObject·HeadObject 도 같은 체크섬 헤더를 돌려줘야 한다
				GetBody(backendClient.GetObject(bucketName, key, versionId: versionId, checksumMode: ChecksumMode.ENABLED));
				var backendGetHeaders = GetChecksumHeaders(backendClient.GetRawResponseHeaders());
				backendClient.HeadObject(bucketName, key, versionId: versionId, checksumMode: ChecksumMode.ENABLED);
				var backendHeadHeaders = GetChecksumHeaders(backendClient.GetRawResponseHeaders());
				// 단일 PUT 체크섬은 FULL_OBJECT 다. 일반 GetObject 가 x-amz-checksum-type 을 빠뜨려도 Backend 에는 요구한다
				var expected = DictText(new SortedDictionary<string, string>(StringComparer.Ordinal)
				{
					{ checksumHeader, value },
					{ "x-amz-checksum-type", ChecksumType.FULL_OBJECT.Value },
				});
				if (expected != DictText(backendGetHeaders))
					failures.Add($"{key} Backend GetObject(KsanGetObject): 기대 {expected}, 실제 {DictText(backendGetHeaders)} (일반 GetObject {DictText(getHeaders)})");
				if (expected != DictText(backendHeadHeaders))
					failures.Add($"{key} Backend HeadObject(KsanHeadObject): 기대 {expected}, 실제 {DictText(backendHeadHeaders)} (일반 HeadObject {DictText(headHeaders)})");
			}

			AssertNoFailures(failures, "Backend GetObject·HeadObject 의 x-amz-checksum-* 응답이 일반 요청과 다름"
				+ " (GW KsanGetObject·KsanHeadObject 체크섬 헤더 누락, replication-usage TC11)");
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "[Replication] 복제기와 같이 Backend PutObject(원본 GetObject 응답 헤더를 옮김)로 복제할 때 원본(일반·SSE-S3) × 대상 버킷(일반·기본 암호화 SSE-S3) 4가지 모두 암호화와 내용이 맞는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendPutObjectEncryptionReplication()
		{
			TestId = 60;
			CheckBackendEncryptionReplication("PutObject");
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "[Replication] Backend CopyObject(원본 버전 ID 지정)로 복제할 때 원본(일반·SSE-S3) × 대상 버킷(일반·기본 암호화 SSE-S3) 4가지 모두 일반 CopyObject 와 같은 암호화이고 내용이 맞는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendCopyObjectEncryptionReplication()
		{
			TestId = 61;
			CheckBackendEncryptionReplication("CopyObject");
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "[Replication] 복제기와 같이 Backend 멀티파트 업로드(원본 HeadObject 응답 헤더를 CreateMultipartUpload 에 옮김)로 복제할 때 원본(일반·SSE-S3 멀티파트) × 대상 버킷(일반·기본 암호화 SSE-S3) 4가지 모두 암호화와 내용이 맞는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendMultipartUploadEncryptionReplication()
		{
			TestId = 59;
			CheckBackendEncryptionReplication("MultipartUpload");
		}

		/// <summary>응답 헤더 중 x-amz-checksum-* 만 이름을 소문자로 바꿔 모은다</summary>
		static SortedDictionary<string, string> GetChecksumHeaders(IEnumerable<KeyValuePair<string, string>> headers)
		{
			var result = new SortedDictionary<string, string>(StringComparer.Ordinal);
			foreach (var header in headers)
			{
				var lower = header.Key.ToLowerInvariant();
				if (lower.StartsWith("x-amz-checksum-") && header.Value != null)
					result[lower] = header.Value;
			}
			return result;
		}

		/// <summary>비교·출력용 "{이름=값, ...}" (Java Map.toString 과 같은 모양)</summary>
		static string DictText(SortedDictionary<string, string> map)
			=> "{" + string.Join(", ", map.Select(e => $"{e.Key}={e.Value}")) + "}";

		/// <summary>모아 둔 실패를 마지막에 한 번에 단언한다 (Java assertEquals(List.of(), failures, message))</summary>
		static void AssertNoFailures(List<string> failures, string message)
			=> Assert.True(failures.Count == 0, $"{message}\n{string.Join("\n", failures)}");

		/// <summary>SSE 표시를 비교용 문자열로. 암호화하지 않으면 null</summary>
		static string SseText(ServerSideEncryptionMethod method)
			=> string.IsNullOrEmpty(method?.Value) ? null : method.Value;

		/// <summary>복제 암호화 행렬에서 원본·대상 한 칸</summary>
		record EncryptionCase(string Label, bool Sse);

		static readonly List<EncryptionCase> EncryptionCases = [new("일반", false), new("SSE", true)];

		/// <summary>
		/// 원본 버킷에 일반·SSE-S3 오브젝트를 하나씩 올리고, 일반 대상 버킷과 기본 암호화(SSE-S3) 대상 버킷에
		/// operation(PutObject·CopyObject·MultipartUpload) 방식의 Backend 요청으로 복제해 4가지 결과를 한 번에 확인한다.
		/// </summary>
		void CheckBackendEncryptionReplication(string operation)
		{
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var multipart = operation == "MultipartUpload";
			var sourceBucketName = GetNewBucket();
			var targetBucketNames = new Dictionary<bool, string>() { { false, GetNewBucket() }, { true, GetNewBucket() } };

			// 버저닝 활성화, SSE 대상 버킷은 기본 암호화(SSE-S3)
			CheckConfigureVersioningRetry(sourceBucketName, VersionStatus.Enabled);
			foreach (var targetBucketName in targetBucketNames.Values)
				CheckConfigureVersioningRetry(targetBucketName, VersionStatus.Enabled);
			client.PutBucketEncryption(targetBucketNames[true], new ServerSideEncryptionConfiguration()
			{
				ServerSideEncryptionRules =
				[
					new()
					{
						ServerSideEncryptionByDefault = new ServerSideEncryptionByDefault()
						{
							ServerSideEncryptionAlgorithm = ServerSideEncryptionMethod.AES256
						}
					}
				]
			});

			var failures = new List<string>();
			foreach (var source in EncryptionCases)
			{
				// 일반 클라이언트로 원본 업로드 (멀티파트는 5MB + 1MB)
				var sourceKey = $"source-{source.Label}";
				var sse = source.Sse ? ServerSideEncryptionMethod.AES256 : null;
				string body;
				string versionId;
				if (multipart)
				{
					var parts = new[] { S3Utils.RandomTextToLong(5 * MainData.MB), S3Utils.RandomTextToLong(MainData.MB) };
					body = string.Concat(parts);
					var uploadId = client.InitiateMultipartUpload(sourceBucketName, sourceKey, sseKey: sse).UploadId;
					var uploadData = new MultipartUploadData();
					foreach (var part in parts)
					{
						var partNumber = uploadData.NextPartNumber;
						var partResponse = client.UploadPart(sourceBucketName, sourceKey, uploadId, part, partNumber);
						uploadData.AddPart(partNumber, partResponse.ETag);
					}
					versionId = client.CompleteMultipartUpload(sourceBucketName, sourceKey, uploadId, uploadData.Parts).VersionId;
				}
				else
				{
					body = S3Utils.RandomTextToLong(10 * MainData.KB);
					versionId = client.PutObject(sourceBucketName, sourceKey, body: body, sseKey: sse).VersionId;
				}
				// 대조군: 원본 암호화 상태
				var sourceHead = client.HeadObject(sourceBucketName, sourceKey, versionId: versionId);
				Assert.True(SseText(sse) == SseText(sourceHead.ServerSideEncryptionMethod),
					$"{sourceKey} 원본 x-amz-server-side-encryption: 기대 {SseText(sse)}, 실제 {SseText(sourceHead.ServerSideEncryptionMethod)}");

				foreach (var target in EncryptionCases)
				{
					var targetBucketName = targetBucketNames[target.Sse];
					var targetKey = $"{source.Label}-to-{target.Label}";
					var label = $"{source.Label}→{target.Label}({operation})";
					try
					{
						switch (operation)
						{
							case "PutObject":
								BackendPutObject(backendClient, sourceBucketName, sourceKey, targetBucketName, targetKey, versionId);
								break;
							case "CopyObject":
								BackendCopyObject(backendClient, sourceBucketName, sourceKey, targetBucketName, targetKey, versionId, versionId);
								break;
							default:
								BackendMultipartUpload(backendClient, sourceBucketName, sourceKey, targetBucketName, targetKey, versionId);
								break;
						}
					}
					catch (AggregateException e)
					{
						failures.Add($"{label}: Backend 요청 실패 {(int)GetStatus(e)} {GetErrorCode(e)}");
						continue;
					}

					// 복제 PUT·멀티파트는 원본 헤더(SSE 포함)를 옮기므로 원본 SSE 또는 대상 기본 암호화를 따른다.
					// 복제 CopyObject 는 일반 CopyObject 결과와 같아야 한다
					string expected;
					if (operation == "CopyObject")
					{
						var userKey = targetKey + "-user";
						client.CopyObject(sourceBucketName, sourceKey, targetBucketName, userKey, versionId: versionId);
						expected = SseText(client.HeadObject(targetBucketName, userKey).ServerSideEncryptionMethod);
					}
					else
						expected = source.Sse || target.Sse ? ServerSideEncryptionMethod.AES256.Value : null;
					var targetHead = client.HeadObject(targetBucketName, targetKey, versionId: versionId);
					var actual = SseText(targetHead.ServerSideEncryptionMethod);
					if (actual != expected)
						failures.Add($"{label}: x-amz-server-side-encryption 기대 {expected ?? "null"}, 실제 {actual ?? "null"}");
					var targetBody = GetBody(client.GetObject(targetBucketName, targetKey, versionId: versionId));
					if (body != targetBody)
						failures.Add($"{label}: 내용 기대 {body.Length}바이트 MD5 {S3Utils.GetMD5(body)}, 실제 {targetBody.Length}바이트 MD5 {S3Utils.GetMD5(targetBody)}");
				}
			}

			AssertNoFailures(failures, $"Backend {operation} 복제의 암호화·내용이 기대와 다름"
				+ " (PUT·멀티파트: 원본이 SSE 이거나 대상 버킷에 기본 암호화가 있으면 AES256, CopyObject: 일반 CopyObject 와 같아야 함."
				+ " GW Ksan* 백엔드 API 문제)");
		}

		#endregion

		#region 원본 파트 구성대로 복제 (Backend GetObjectAttributes)

		/// <summary>원본 멀티파트 파트 크기. 복제기 PartSize(기본 1GB, 11.151 은 MultipartSize 5MB)와 다른 경계이고 마지막만 5MB 미만이다</summary>
		static readonly List<int> LayoutPartSizes = [5 * MainData.MB, 7 * MainData.MB, 5 * MainData.MB + 1, MainData.MB - 17];

		/// <summary>GetObjectAttributes ObjectParts 이어 받기를 보려고 한 번에 받을 파트 수를 일부러 작게 준다</summary>
		const int LayoutMaxParts = 2;

		/// <summary>원본 체크섬 조합. Algorithm 이 null 이면 체크섬 없이 올린다</summary>
		record LayoutCase(ChecksumAlgorithm Algorithm, ChecksumType Type)
		{
			public string Label => Algorithm == null ? "none" : $"{Type.Value}/{Algorithm.Value}";
		}

		/// <summary>체크섬 없음 + COMPOSITE(CRC32·CRC32C·SHA1·SHA256) + FULL_OBJECT(CRC32·CRC32C·CRC64NVME)</summary>
		static List<LayoutCase> LayoutCases()
		{
			var cases = new List<LayoutCase>() { new(null, null) };
			foreach (var type in new[] { ChecksumType.COMPOSITE, ChecksumType.FULL_OBJECT })
			{
				var algorithms = type == ChecksumType.COMPOSITE ? CheckSum.CompositeAlgorithms : CheckSum.FullObjectAlgorithms;
				foreach (var checksum in ReplicationChecksums)
					if (algorithms.Contains(checksum))
						cases.Add(new(checksum, type));
			}
			return cases;
		}

		/// <summary>일반 클라이언트로 LayoutPartSizes 대로 멀티파트 업로드하고 (versionId, 본문)을 돌려준다</summary>
		static (string VersionId, string Body) UploadLayoutSource(S3Client client, string bucketName, string key, LayoutCase layout)
		{
			var uploadData = new MultipartUploadData();
			uploadData.UploadId = client.InitiateMultipartUpload(bucketName, key, checksumAlgorithm: layout.Algorithm,
				checksumType: layout.Type).UploadId;
			foreach (var size in LayoutPartSizes)
			{
				var part = S3Utils.RandomTextToLong(size);
				uploadData.AppendBody(part);
				var partNumber = uploadData.NextPartNumber;
				var partResponse = client.UploadPart(bucketName, key, uploadData.UploadId, part, partNumber,
					checksumAlgorithm: layout.Algorithm);
				if (layout.Algorithm == null)
					uploadData.AddPart(partNumber, partResponse.ETag);
				else
					uploadData.AddPart(layout.Algorithm, partResponse);
			}
			var versionId = client.CompleteMultipartUpload(bucketName, key, uploadData.UploadId, uploadData.Parts,
				checksumType: layout.Type).VersionId;
			return (versionId, uploadData.Body);
		}

		static string ChecksumValue(ChecksumAlgorithm algorithm, string crc32, string crc32c, string crc64, string sha1, string sha256)
		{
			if (algorithm == ChecksumAlgorithm.CRC32) return crc32;
			if (algorithm == ChecksumAlgorithm.CRC32C) return crc32c;
			if (algorithm == ChecksumAlgorithm.CRC64NVME) return crc64;
			if (algorithm == ChecksumAlgorithm.SHA1) return sha1;
			if (algorithm == ChecksumAlgorithm.SHA256) return sha256;
			throw new ArgumentException($"Unsupported: {algorithm}");
		}

		/// <summary>체크섬 값들을 "알고리즘=값" 으로 (Checksum·ObjectPart·HeadObject 응답 공용). 없으면 빈 문자열</summary>
		static string ChecksumText(Func<ChecksumAlgorithm, string> getChecksum)
		{
			var values = new List<string>();
			foreach (var algorithm in ReplicationChecksums)
			{
				var value = getChecksum(algorithm);
				if (value != null)
					values.Add($"{algorithm.Value}={value}");
			}
			return string.Join(",", values);
		}

		static string ChecksumText(Checksum checksum) => ChecksumText(a => ChecksumValue(a, checksum.ChecksumCRC32,
			checksum.ChecksumCRC32C, checksum.ChecksumCRC64NVME, checksum.ChecksumSHA1, checksum.ChecksumSHA256));

		static string ChecksumText(ObjectPart part) => ChecksumText(a => ChecksumValue(a, part.ChecksumCRC32,
			part.ChecksumCRC32C, part.ChecksumCRC64NVME, part.ChecksumSHA1, part.ChecksumSHA256));

		static string ChecksumText(GetObjectMetadataResponse response) => ChecksumText(a => CheckSum.GetChecksum(response, a));

		/// <summary>
		/// GetObjectAttributes(ETag·Checksum·ObjectParts·ObjectSize) 비교용 값.
		/// Java 는 LinkedHashMap 으로 비교하지만, 여기서는 파트 목록 외의 값을 문자열 하나(Rest)로 만들어 비교한다
		/// </summary>
		sealed class LayoutAttributes
		{
			public string ETag;
			public long? ObjectSize;
			public string Checksum;
			public string ChecksumType;
			public int? TotalPartsCount;
			public List<string> Parts = [];

			static string Text(object value) => value?.ToString() ?? "null";
			public string Rest => $"{{ETag={Text(ETag)}, ObjectSize={Text(ObjectSize)}, Checksum={Text(Checksum)}, ChecksumType={Text(ChecksumType)}, TotalPartsCount={Text(TotalPartsCount)}}}";
			public string PartsText => "[" + string.Join(", ", Parts) + "]";
			public override string ToString() => $"{Rest[..^1]}, Parts={PartsText}}}";
		}

		/// <summary>
		/// GetObjectAttributes(ETag·Checksum·ObjectParts·ObjectSize)를 비교용으로 읽는다.
		/// ObjectParts 는 maxParts 단위로 NextPartNumberMarker 를 따라 끝까지 이어 받고, 파트는 "번호:크기:체크섬" 이다
		/// </summary>
		static LayoutAttributes ObjectAttributesOf(S3Client client, string bucketName, string key, string versionId, int maxParts)
		{
			var result = new LayoutAttributes();
			int? marker = null;
			for (var page = 1; ; page++)
			{
				var response = client.GetObjectAttributes(bucketName, key,
					[ObjectAttributes.ETag, ObjectAttributes.Checksum, ObjectAttributes.ObjectParts, ObjectAttributes.ObjectSize],
					versionId: versionId, maxParts: maxParts, partNumberMarker: marker);
				if (page == 1)
				{
					result.ETag = response.ETag?.Replace("\"", "");
					result.ObjectSize = response.ObjectSize;
					result.Checksum = response.Checksum == null ? null : ChecksumText(response.Checksum);
					result.ChecksumType = response.Checksum?.ChecksumType?.Value;
				}
				var objectParts = response.ObjectParts;
				if (objectParts == null)
					break;
				result.TotalPartsCount ??= objectParts.TotalPartsCount;
				foreach (var part in objectParts.Parts ?? [])
					result.Parts.Add($"{part.PartNumber}:{part.Size}:{ChecksumText(part)}");
				if (objectParts.IsTruncated != true || objectParts.NextPartNumberMarker == null || page >= 100)
					break;
				marker = objectParts.NextPartNumberMarker;
			}
			return result;
		}

		/// <summary>HeadObject partNumber=1..N 의 "번호:Content-Length:x-amz-mp-parts-count". N 은 partNumber=1 의 파트 수</summary>
		static List<string> PartHeads(S3Client client, string bucketName, string key, string versionId)
		{
			var heads = new List<string>();
			var first = client.HeadObject(bucketName, key, versionId: versionId, partNumber: 1);
			var count = first.PartsCount ?? 1;
			heads.Add($"1:{first.ContentLength}:{first.PartsCount?.ToString() ?? "null"}");
			for (var partNumber = 2; partNumber <= count; partNumber++)
			{
				var head = client.HeadObject(bucketName, key, versionId: versionId, partNumber: partNumber);
				heads.Add($"{partNumber}:{head.ContentLength}:{head.PartsCount?.ToString() ?? "null"}");
			}
			return heads;
		}

		/// <summary>올린 본문과 LayoutPartSizes 로 만든 실제 파트 구성 "번호:크기:알고리즘=파트 체크섬" (체크섬 없음은 "번호:크기:")</summary>
		static List<string> LayoutParts(string body, LayoutCase layout)
		{
			var parts = new List<string>();
			var offset = 0;
			for (var index = 0; index < LayoutPartSizes.Count; index++)
			{
				var size = LayoutPartSizes[index];
				var part = body.Substring(offset, size);
				offset += size;
				parts.Add($"{index + 1}:{size}:" + (layout.Algorithm == null ? ""
					: $"{layout.Algorithm.Value}={CheckSum.CalculateChecksum(layout.Algorithm, part)}"));
			}
			return parts;
		}

		static string ListText(List<string> list) => "[" + string.Join(", ", list) + "]";

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "[Replication] 복제기가 원본 파트 구성을 읽을 Backend GetObjectAttributes 가 일반 요청과 같은 값을 돌려주는지 확인 (고르지 않은 파트, 체크섬 없음·COMPOSITE·FULL_OBJECT, max-parts 2 로 이어 받기)")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendGetObjectAttributesParts()
		{
			TestId = 62;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();

			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			var failures = new List<string>();
			foreach (var layout in LayoutCases())
			{
				var key = $"source/{layout.Label}";
				var (versionId, body) = UploadLayoutSource(client, bucketName, key, layout);
				var actualParts = LayoutParts(body, layout);

				// 대조군: 일반 GetObjectAttributes. COMPOSITE 는 실제 파트 구성을 그대로 준다
				var expected = ObjectAttributesOf(client, bucketName, key, versionId, LayoutMaxParts);
				Assert.True(LayoutPartSizes.Count == expected.TotalPartsCount, $"{key} 일반 TotalPartsCount: {expected.TotalPartsCount}");
				if (layout.Type == ChecksumType.COMPOSITE)
					Assert.True(ListText(actualParts) == expected.PartsText,
						$"{key} 일반 ObjectParts: 기대 {ListText(actualParts)}, 실제 {expected.PartsText}");

				LayoutAttributes got;
				try
				{
					got = ObjectAttributesOf(backendClient, bucketName, key, versionId, LayoutMaxParts);
				}
				catch (AggregateException e)
				{
					failures.Add($"{key} Backend GetObjectAttributes 실패 {(int)GetStatus(e)} {GetErrorCode(e)}");
					continue;
				}
				// 파트 목록 외에는 일반 요청과 같아야 한다
				if (expected.Rest != got.Rest)
					failures.Add($"{key} Backend GetObjectAttributes: 기대 {expected.Rest}, 실제 {got.Rest}");
				if (got.PartsText != expected.PartsText && got.PartsText != ListText(actualParts))
					failures.Add($"{key} Backend ObjectParts: 일반 {expected.PartsText} 또는 실제 구성 {ListText(actualParts)} 이어야 하는데 {got.PartsText}");
			}

			AssertNoFailures(failures, "Backend GetObjectAttributes 가 일반 요청과 다름 (복제기가 원본 파트 구성을 읽을 수 없음)");
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "[Replication] Backend HeadObject 에 partNumber 를 주면 일반 HeadObject 와 같이 그 파트의 크기와 x-amz-mp-parts-count 를 돌려주는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendHeadObjectPartNumber()
		{
			TestId = 64;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();

			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			var failures = new List<string>();
			foreach (var layout in new LayoutCase[] { new(null, null), new(ChecksumAlgorithm.CRC32, ChecksumType.COMPOSITE),
				new(ChecksumAlgorithm.CRC32, ChecksumType.FULL_OBJECT) })
			{
				var key = $"source/{layout.Label}";
				var versionId = UploadLayoutSource(client, bucketName, key, layout).VersionId;

				// 대조군: 일반 HeadObject partNumber
				var expected = PartHeads(client, bucketName, key, versionId);
				Assert.True(LayoutPartSizes.Count == expected.Count, $"{key} 일반 HeadObject partNumber 수: {ListText(expected)}");
				try
				{
					var got = PartHeads(backendClient, bucketName, key, versionId);
					if (ListText(expected) != ListText(got))
						failures.Add($"{key} Backend HeadObject partNumber: 기대 {ListText(expected)}, 실제 {ListText(got)}");
				}
				catch (AggregateException e)
				{
					failures.Add($"{key} Backend HeadObject partNumber 실패 {(int)GetStatus(e)} {GetErrorCode(e)}");
				}
			}

			AssertNoFailures(failures, "Backend HeadObject partNumber 가 일반 HeadObject 와 다름"
				+ " (\"번호:Content-Length:x-amz-mp-parts-count\", GW KsanHeadObject partNumber 무시)");
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "[Replication] 원본 파트 구성대로 복제하는 복제기와 같이 Backend 요청만으로 멀티파트 복제하면 복제본의 ETag·체크섬·파트 수·파트별 크기·체크섬·내용이 원본과 같은지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBackendMultipartUploadLayoutReplication()
		{
			TestId = 63;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();

			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			var failures = new List<string>();
			foreach (var layout in LayoutCases())
			{
				var sourceKey = $"source/{layout.Label}";
				var targetKey = $"target/{layout.Label}";
				var (versionId, sourceBody) = UploadLayoutSource(client, bucketName, sourceKey, layout);

				try
				{
					BackendLayoutMultipartUpload(client, backendClient, bucketName, sourceKey, bucketName, targetKey,
						versionId, failures);
				}
				catch (AggregateException e)
				{
					failures.Add($"{targetKey} Backend 멀티파트 복제 실패 {(int)GetStatus(e)} {GetErrorCode(e)}");
					continue;
				}

				// 일반 클라이언트로 원본·복제본 비교
				var expected = ObjectAttributesOf(client, bucketName, sourceKey, versionId, LayoutMaxParts).ToString();
				var got = ObjectAttributesOf(client, bucketName, targetKey, versionId, LayoutMaxParts).ToString();
				if (expected != got)
					failures.Add($"{targetKey} GetObjectAttributes: 원본 {expected}, 복제본 {got}");
				var expectedHeads = ListText(PartHeads(client, bucketName, sourceKey, versionId));
				var gotHeads = ListText(PartHeads(client, bucketName, targetKey, versionId));
				if (expectedHeads != gotHeads)
					failures.Add($"{targetKey} HeadObject partNumber: 원본 {expectedHeads}, 복제본 {gotHeads}");
				var expectedChecksum = ChecksumText(client.HeadObject(bucketName, sourceKey, versionId: versionId,
					checksumMode: ChecksumMode.ENABLED));
				var gotChecksum = ChecksumText(client.HeadObject(bucketName, targetKey, versionId: versionId,
					checksumMode: ChecksumMode.ENABLED));
				if (expectedChecksum != gotChecksum)
					failures.Add($"{targetKey} HeadObject 체크섬: 원본 {expectedChecksum}, 복제본 {gotChecksum}");
				var body = GetBody(client.GetObject(bucketName, targetKey, versionId: versionId));
				if (sourceBody != body)
					failures.Add($"{targetKey} 내용: 기대 {sourceBody.Length}바이트 MD5 {S3Utils.GetMD5(sourceBody)}, 실제 {body.Length}바이트 MD5 {S3Utils.GetMD5(body)}");
			}

			AssertNoFailures(failures, "원본 파트 구성대로 한 Backend 멀티파트 복제본이 원본과 다름");
		}

		[SkippableFact]
		[Trait(MainData.Major, "Backend")]
		[Trait(MainData.Minor, "Replication")]
		[Trait(MainData.Explanation, "[Replication] 1~9일에 수정된 객체의 Last-Modified 헤더 원문이 일자를 두 자리(\"01 Nov\")로 쓰는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutObjectReplicationLastModifiedFormat()
		{
			TestId = 65;
			SkipIfAws();
			var client = GetClient();
			var backendClient = GetBackendClient();
			var bucketName = GetNewBucket();
			var sourceKey = "source/TestPutObjectReplicationLastModifiedFormat";
			var targetKey = "target/TestPutObjectReplicationLastModifiedFormat";
			var lastModified = new DateTimeOffset(2026, 11, 1, 0, 35, 33, TimeSpan.Zero).ToUnixTimeSeconds() * 1_000_000_000L; // 나노초
			var expected = "Sun, 01 Nov 2026 00:35:33 GMT";

			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var versionId = client.PutObject(bucketName, sourceKey, body: "test content").VersionId;

			// 수정 시각을 1일로 지정해 복제 (실행 날짜와 상관없이 한 자리 일자를 확인한다). 헤더는 ksan·ifs 모드가 다르다.
			// 2026-12-15 227(ifs 모드): FAIL. Ifs32PutObject 가 x-ifs-timestamp 를 Last-Modified 에 반영하지 않는다.
			backendClient.PutObject(bucketName, targetKey, body: "test content", headerList: [
				new(BackendHeaders.IFS_VERSION_ID, versionId),
				new(BackendHeaders.KSAN_VERSION_ID, versionId),
				new(BackendHeaders.HEADER_REPLICATION_STATUS, BackendHeaders.HEADER_REPLICATION_STATUS_REPLICA),
				new(BackendHeaders.KSAN_LAST_MODIFIED, lastModified.ToString()),
				new(BackendHeaders.IFS_TIMESTAMP, (long.MaxValue - lastModified + 1).ToString()),
			]);

			// SDK 는 한 자리 일자도 받아들이므로 파싱된 값이 아니라 헤더 원문을 비교한다
			var failures = new List<string>();
			foreach (var (name, target) in new[] { ("일반", client), ("Backend", backendClient) })
			{
				GetBody(target.GetObject(bucketName, targetKey));
				var get = RawLastModified(target);
				if (expected != get) failures.Add($"{name} GetObject: 기대 {expected}, 실제 {get}");
				target.HeadObject(bucketName, targetKey);
				var head = RawLastModified(target);
				if (expected != head) failures.Add($"{name} HeadObject: 기대 {expected}, 실제 {head}");
			}

			AssertNoFailures(failures, "Last-Modified 헤더 원문이 HTTP 날짜 형식과 다름");
		}

		/// <summary>마지막 응답의 Last-Modified 헤더 원문. 없으면 null</summary>
		static string RawLastModified(S3Client client) => client.GetRawResponseHeaders()
			.FirstOrDefault(h => h.Key.Equals("Last-Modified", StringComparison.OrdinalIgnoreCase)).Value;

		/// <summary>
		/// 원본 파트 구성대로 복제하는 복제기와 같이 Backend 요청만으로 멀티파트 복제한다.
		/// Backend GetObjectAttributes 가 실패하면 failures 에 적고 일반 클라이언트(client)로 구성을 읽는다.
		/// </summary>
		static void BackendLayoutMultipartUpload(S3Client client, S3Client backendClient, string sourceBucketName,
			string sourceKey, string targetBucketName, string targetKey, string versionId, List<string> failures)
		{
			LayoutAttributes attributes;
			var layoutClient = backendClient; // 파트 구성을 읽는 클라이언트
			try
			{
				attributes = ObjectAttributesOf(backendClient, sourceBucketName, sourceKey, versionId, 1000);
			}
			catch (AggregateException e)
			{
				failures.Add($"{sourceKey} Backend GetObjectAttributes 실패 {(int)GetStatus(e)} {GetErrorCode(e)} (일반 요청으로 구성을 읽어 계속)");
				layoutClient = client;
				attributes = ObjectAttributesOf(client, sourceBucketName, sourceKey, versionId, 1000);
			}
			// 체크섬 알고리즘·타입: "CRC32=값" 의 알고리즘과 ChecksumType
			var checksumValue = attributes.Checksum;
			var algorithm = string.IsNullOrEmpty(checksumValue) ? null
				: ChecksumAlgorithm.FindValue(checksumValue[..checksumValue.IndexOf('=')]);
			var type = attributes.ChecksumType == null ? null : ChecksumType.FindValue(attributes.ChecksumType);

			// 파트 경계: ObjectParts 가 있으면 그 크기·체크섬, 없으면 HeadObject partNumber 크기
			var sizes = new List<long>();
			var partChecksums = new List<string>();
			if (attributes.Parts.Count > 0)
			{
				foreach (var part in attributes.Parts)
				{
					var fields = part.Split(':', 3);
					sizes.Add(long.Parse(fields[1]));
					partChecksums.Add(fields[2].Length == 0 ? null : fields[2][(fields[2].IndexOf('=') + 1)..]);
				}
			}
			else
			{
				foreach (var partHead in PartHeads(layoutClient, sourceBucketName, sourceKey, versionId))
				{
					sizes.Add(long.Parse(partHead.Split(':')[1]));
					partChecksums.Add(null);
				}
			}

			// 원본 HeadObject 헤더(메타데이터·체크섬 헤더 포함)를 옮기고 체크섬 알고리즘·타입을 지정해 시작
			var head = backendClient.HeadObject(sourceBucketName, sourceKey, versionId: versionId);
			var headHeaders = backendClient.GetRawResponseHeaders();
			var uploadId = backendClient.InitiateMultipartUpload(targetBucketName, targetKey,
				metadataList: CopyBackendMetadata(head.Metadata), headerList: CopyBackendHeaders(headHeaders),
				checksumAlgorithm: algorithm, checksumType: algorithm == null ? null : type).UploadId;

			var completedParts = new List<PartETag>();
			long offset = 0;
			for (var index = 0; index < sizes.Count; index++)
			{
				var partNumber = index + 1;
				var range = new ByteRange(offset, offset + sizes[index] - 1);
				offset += sizes[index];
				var part = GetBody(backendClient.GetObject(sourceBucketName, sourceKey, versionId: versionId, range: range));
				// 파트 체크섬: ObjectParts 값, 없으면(FULL_OBJECT) 파트 내용으로 계산
				var partChecksum = algorithm == null ? null
					: partChecksums[index] ?? CheckSum.CalculateChecksum(algorithm, part);
				var partResponse = backendClient.UploadPart(targetBucketName, targetKey, uploadId, part, partNumber,
					checksumAlgorithm: partChecksum == null ? null : algorithm, checksumValue: partChecksum);
				var completed = new PartETag(partNumber, partResponse.ETag);
				if (partChecksum != null)
					CheckSum.SetChecksum(completed, algorithm, partChecksum);
				completedParts.Add(completed);
			}
			backendClient.CompleteMultipartUpload(targetBucketName, targetKey, uploadId, completedParts, checksumType: type,
				headerList: [
					new(BackendHeaders.IFS_VERSION_ID, versionId),
					new(BackendHeaders.KSAN_VERSION_ID, versionId),
				]);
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
