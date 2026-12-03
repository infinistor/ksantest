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
using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;
using s3tests.Utils;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Threading.Tasks;
using Xunit;

namespace s3tests.Test
{
	public class GetObjectAttributes : TestBase
	{
		public GetObjectAttributes(Xunit.Abstractions.ITestOutputHelper Output) => this.Output = Output;

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Basic")]
		[Trait(MainData.Explanation, "기본 GetObjectAttributes — 모든 속성 요청 및 응답 검증")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesBasic()
		{
			TestId = 1;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAttributesBasic";

			client.PutObject(bucketName, key, body: key);

			var response = client.GetObjectAttributes(bucketName, key,
			[
				ObjectAttributes.ObjectSize,
				ObjectAttributes.StorageClass,
				ObjectAttributes.ETag
			]);

			Assert.NotNull(response);
			Assert.Equal(key.Length, response.ObjectSize);
			Assert.Equal(S3StorageClass.Standard, response.StorageClass);
			Assert.NotNull(response.ETag);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "SpecificAttributes")]
		[Trait(MainData.Explanation, "특정 속성만 요청하는 GetObjectAttributes")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesSpecificAttributes()
		{
			TestId = 2;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAttributesSpecificAttributes";

			client.PutObject(bucketName, key, body: key);

			var sizeResponse = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ObjectSize]);
			Assert.NotNull(sizeResponse);
			Assert.Equal(key.Length, sizeResponse.ObjectSize);
			Assert.Null(sizeResponse.Checksum);

			var etagResponse = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag]);
			Assert.NotNull(etagResponse);
			Assert.NotNull(etagResponse.ETag);
			Assert.Null(etagResponse.ObjectSize);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Multipart")]
		[Trait(MainData.Explanation, "멀티파트 업로드 객체 GetObjectAttributes (ObjectParts 포함)")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesMultipart()
		{
			TestId = 3;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAttributesMultipart";
			var size = 10 * MainData.MB;

			var uploadData = S3Utils.SetupMultipartUpload(client, bucketName, key, size);
			client.CompleteMultipartUpload(bucketName, key, uploadData.UploadId, uploadData.Parts);

			var response = client.GetObjectAttributes(bucketName, key,
			[
				ObjectAttributes.ObjectSize,
				ObjectAttributes.StorageClass,
				ObjectAttributes.ETag,
				ObjectAttributes.ObjectParts
			]);

			Assert.NotNull(response);
			Assert.Equal(size, response.ObjectSize);
			Assert.Equal(S3StorageClass.Standard, response.StorageClass);
			Assert.NotNull(response.ETag);
			Assert.NotNull(response.ObjectParts);
			Assert.True(response.ObjectParts.TotalPartsCount > 0);
			Assert.Equal(uploadData.Parts.Count, response.ObjectParts.TotalPartsCount);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Checksum")]
		[Trait(MainData.Explanation, "체크섬 알고리즘을 사용한 객체 GetObjectAttributes")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesWithChecksum()
		{
			TestId = 4;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAttributesWithChecksum";
			var checksumAlgorithm = ChecksumAlgorithm.SHA256;

			client.PutObject(bucketName, key, body: key, checksumAlgorithm: checksumAlgorithm);

			var response = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.Checksum]);

			Assert.NotNull(response);
			Assert.NotNull(response.Checksum);
			ChecksumCompare(checksumAlgorithm, key, response);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "존재하지 않는 객체 GetObjectAttributes 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectAttributesNonExistentObject()
		{
			TestId = 5;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAttributesNonExistentObject";

			var e = Assert.Throws<AggregateException>(() => client.GetObjectAttributes(bucketName, key,
				[ObjectAttributes.ObjectSize]));

			Assert.Equal(HttpStatusCode.NotFound, GetStatus(e));
			Assert.Equal(MainData.NO_SUCH_KEY, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "존재하지 않는 버킷 GetObjectAttributes 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectAttributesNonExistentBucket()
		{
			TestId = 6;
			var client = GetClient();
			var bucketName = "non-existent-bucket-" + S3Utils.RandomText(10).ToLowerInvariant();
			var key = "TestGetObjectAttributesNonExistentBucket";

			var e = Assert.Throws<AggregateException>(() => client.GetObjectAttributes(bucketName, key,
				[ObjectAttributes.ObjectSize]));

			Assert.Equal(HttpStatusCode.NotFound, GetStatus(e));
			Assert.Equal(MainData.NO_SUCH_BUCKET, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "속성 미지정 GetObjectAttributes 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectAttributesNoAttributes()
		{
			TestId = 7;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAttributesNoAttributes";

			client.PutObject(bucketName, key, body: key);

			var e = Assert.Throws<AggregateException>(() => client.GetObjectAttributes(bucketName, key));

			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.INVALID_REQUEST, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "버전 ID를 사용한 GetObjectAttributes")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesWithVersionId()
		{
			TestId = 8;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAttributesWithVersionId";

			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			var content1 = key + "-v1";
			client.PutObject(bucketName, key, body: content1);

			var content2 = key + "-v2";
			client.PutObject(bucketName, key, body: content2);

			var listResponse = client.ListVersions(bucketName, prefix: key);
			var versions = listResponse.Versions.Where(v => v.IsDeleteMarker != true).ToList();
			Assert.Equal(2, versions.Count);

			var firstVersionId = versions[1].VersionId;
			var firstVersionResponse = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ObjectSize],
				versionId: firstVersionId);

			var secondVersionId = versions[0].VersionId;
			var secondVersionResponse = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ObjectSize],
				versionId: secondVersionId);

			Assert.Equal(content1.Length, firstVersionResponse.ObjectSize);
			Assert.Equal(content2.Length, secondVersionResponse.ObjectSize);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "잘못된 버전 ID GetObjectAttributes 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectAttributesInvalidVersionId()
		{
			TestId = 9;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAttributesInvalidVersionId";

			client.PutObject(bucketName, key, body: key);

			var e = Assert.Throws<AggregateException>(() => client.GetObjectAttributes(bucketName, key,
				[ObjectAttributes.ObjectSize], versionId: "f0lPRNkF3bFOqnocdRx5wLUxaJoESQ59"));

			Assert.Equal(HttpStatusCode.NotFound, GetStatus(e));
			Assert.Equal(MainData.NO_SUCH_VERSION, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "LargeMultipart")]
		[Trait(MainData.Explanation, "대용량 멀티파트 객체 GetObjectAttributes")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesLargeMultipart()
		{
			TestId = 10;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAttributesLargeMultipart";
			var size = 100 * MainData.MB;
			var partSize = 5 * MainData.MB;

			var initResponse = client.InitiateMultipartUpload(bucketName, key);
			var uploadId = initResponse.UploadId;
			var parts = new List<PartETag>();
			var partCount = size / partSize;

			for (int i = 0; i < partCount; i++)
			{
				var partNumber = i + 1;
				var partContent = S3Utils.RandomTextToLong(partSize);
				var partResponse = client.UploadPart(bucketName, key, uploadId, partContent, partNumber);
				parts.Add(new PartETag(partNumber, partResponse.ETag));
			}

			client.CompleteMultipartUpload(bucketName, key, uploadId, parts);

			var response = client.GetObjectAttributes(bucketName, key,
			[
				ObjectAttributes.ObjectSize,
				ObjectAttributes.ObjectParts
			]);

			Assert.NotNull(response);
			Assert.Equal(size, response.ObjectSize);
			Assert.NotNull(response.ObjectParts);
			Assert.Equal(partCount, response.ObjectParts.TotalPartsCount);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Metadata")]
		[Trait(MainData.Explanation, "메타데이터가 있는 객체 GetObjectAttributes")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesWithMetadata()
		{
			TestId = 11;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAttributesWithMetadata";
			var metadata = new List<KeyValuePair<string, string>>
			{
				new("custom-key1", "custom-value1"),
				new("custom-key2", "custom-value2")
			};

			client.PutObject(bucketName, key, body: key, metadataList: metadata);

			var response = client.GetObjectAttributes(bucketName, key,
			[
				ObjectAttributes.ObjectSize,
				ObjectAttributes.ETag
			]);

			Assert.NotNull(response);
			Assert.Equal(key.Length, response.ObjectSize);

			var headResponse = client.GetObjectMetadata(bucketName, key);
			CheckMetaData(metadata, headResponse.Metadata);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Encryption")]
		[Trait(MainData.Explanation, "SSE-S3 암호화 객체 GetObjectAttributes")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesWithSSES3()
		{
			TestId = 12;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAttributesWithSSES3";

			client.PutObject(bucketName, key, body: key, sseKey: ServerSideEncryptionMethod.AES256);

			var response = client.GetObjectAttributes(bucketName, key,
			[
				ObjectAttributes.ObjectSize,
				ObjectAttributes.ETag
			]);

			Assert.NotNull(response);
			Assert.Equal(key.Length, response.ObjectSize);

			var headResponse = client.GetObjectMetadata(bucketName, key);
			Assert.Equal(ServerSideEncryptionMethod.AES256, headResponse.ServerSideEncryptionMethod);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Async")]
		[Trait(MainData.Explanation, "비동기 GetObjectAttributes")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public async Task TestGetObjectAttributesAsync()
		{
			TestId = 13;
			var client = GetClient();
			var asyncClient = GetClient(RequestChecksumCalculation.WHEN_REQUIRED, ResponseChecksumValidation.WHEN_REQUIRED);
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAttributesAsync";

			client.PutObject(bucketName, key, body: key);

			var request = new GetObjectAttributesRequest
			{
				BucketName = bucketName,
				Key = key,
				ObjectAttributes = [ObjectAttributes.ObjectSize, ObjectAttributes.ETag]
			};
			var response = await asyncClient.Client.GetObjectAttributesAsync(request);

			Assert.NotNull(response);
			Assert.Equal(key.Length, response.ObjectSize);
			Assert.NotNull(response.ETag);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "비동기 GetObjectAttributes 에러")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public async Task TestGetObjectAttributesAsyncError()
		{
			TestId = 14;
			var asyncClient = GetClient(RequestChecksumCalculation.WHEN_REQUIRED,
				ResponseChecksumValidation.WHEN_REQUIRED);
			var bucketName = GetNewBucketName(false);
			var key = "TestGetObjectAttributesAsyncError";

			var request = new GetObjectAttributesRequest
			{
				BucketName = bucketName,
				Key = key,
				ObjectAttributes = [ObjectAttributes.ObjectSize]
			};

			var e = await Assert.ThrowsAsync<AmazonS3Exception>(() =>
				asyncClient.Client.GetObjectAttributesAsync(request));

			Assert.Equal(HttpStatusCode.NotFound, e.StatusCode);
			Assert.Equal(MainData.NO_SUCH_BUCKET, e.ErrorCode);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "AllAttributes")]
		[Trait(MainData.Explanation, "모든 가능한 속성 GetObjectAttributes")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesAllAttributes()
		{
			TestId = 15;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAttributesAllAttributes";
			var size = 10 * MainData.MB;
			var checksumType = ChecksumType.FULL_OBJECT;
			var checksumAlgorithm = ChecksumAlgorithm.CRC64NVME;

			var initResponse = client.InitiateMultipartUpload(bucketName, key,
				checksumAlgorithm: checksumAlgorithm, checksumType: checksumType);
			var uploadId = initResponse.UploadId;
			var partContent = S3Utils.RandomTextToLong(size);
			var partResponse = client.UploadPart(bucketName, key, uploadId, partContent, 1,
				checksumAlgorithm: checksumAlgorithm);
			var parts = new List<PartETag> { new(1, partResponse.ETag) };

			client.CompleteMultipartUpload(bucketName, key, uploadId, parts, checksumType: checksumType);

			var response = client.GetObjectAttributes(bucketName, key,
			[
				ObjectAttributes.ObjectSize,
				ObjectAttributes.StorageClass,
				ObjectAttributes.ETag,
				ObjectAttributes.ObjectParts,
				ObjectAttributes.Checksum
			]);

			Assert.NotNull(response);
			Assert.Equal(size, response.ObjectSize);
			Assert.Equal(S3StorageClass.Standard, response.StorageClass);
			Assert.NotNull(response.ETag);
			Assert.NotNull(response.ObjectParts);
			Assert.Equal(1, response.ObjectParts.TotalPartsCount);
			Assert.NotNull(response.Checksum);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "알 수 없는 속성 이름이 하나라도 있으면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectAttributesInvalidAttribute()
		{
			TestId = 16;
			var key = "TestGetObjectAttributesInvalidAttribute";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");

			// 알 수 없는 속성 이름이 하나라도 있으면 거부된다
			var invalid = new ObjectAttributes("Invalid");
			foreach (var attributes in new List<List<ObjectAttributes>> { new() { invalid }, new() { ObjectAttributes.ETag, invalid } })
				AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_ARGUMENT,
					() => client.GetObjectAttributes(bucketName, key, attributes));
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Access")]
		[Trait(MainData.Explanation, "권한이 없는 사용자의 GetObjectAttributes가 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectAttributesAccessDenied()
		{
			TestId = 17;
			var key = "TestGetObjectAttributesAccessDenied";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");

			AssertS3Error(HttpStatusCode.Forbidden, MainData.ACCESS_DENIED,
				() => GetAltClient().GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag, ObjectAttributes.ObjectSize]));
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Version")]
		[Trait(MainData.Explanation, "최신 버전이 삭제 마커이면 없는 키로 취급하고, 버전을 지정하면 그 아래 버전이 조회되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesDeleteMarker()
		{
			TestId = 18;
			var key = "TestGetObjectAttributesDeleteMarker";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var versionId = client.PutObject(bucketName, key, body: "content").VersionId;
			client.DeleteObject(bucketName, key);

			// 최신 버전이 삭제 마커이면 없는 키로 취급한다
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_KEY,
				() => client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag]));
			// 버전을 지정하면 삭제 마커 아래의 버전을 조회할 수 있다
			var response = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ObjectSize], versionId: versionId);
			Assert.Equal(versionId, response.VersionId);
			Assert.Equal(7, response.ObjectSize);
		}

		/// <summary>파트 크기: 5 MiB, 5 MiB, 1 KiB (마지막 파트만 짧다)</summary>
		private static readonly List<int> PartSizes = [5 * MainData.MB, 5 * MainData.MB, MainData.KB];

		/// <summary>
		/// PartSizes 3파트를 CRC32 COMPOSITE 또는 CRC64NVME FULL_OBJECT 로 올리고 완료한다.
		/// 완료 응답의 객체 체크섬과 UploadPart 응답의 파트 체크섬을 돌려준다.
		/// </summary>
		private (string Checksum, List<string> PartChecksums) UploadChecksumParts(S3Client client, string bucketName, string key, ChecksumType checksumType)
		{
			var composite = checksumType == ChecksumType.COMPOSITE;
			var algorithm = composite ? ChecksumAlgorithm.CRC32 : ChecksumAlgorithm.CRC64NVME;
			var uploadId = client.InitiateMultipartUpload(bucketName, key, checksumAlgorithm: algorithm, checksumType: checksumType).UploadId;
			var parts = new List<PartETag>();
			var partChecksums = new List<string>();
			for (var index = 0; index < PartSizes.Count; index++)
			{
				var partNumber = index + 1;
				var response = client.UploadPart(bucketName, key, uploadId, S3Utils.RandomTextToLong(PartSizes[index]), partNumber,
					checksumAlgorithm: algorithm);
				var partChecksum = composite ? response.ChecksumCRC32 : response.ChecksumCRC64NVME;
				partChecksums.Add(partChecksum);
				var part = new PartETag(partNumber, response.ETag);
				if (composite) part.ChecksumCRC32 = partChecksum;
				parts.Add(part);
			}
			var complete = client.CompleteMultipartUpload(bucketName, key, uploadId, parts, checksumType: checksumType);
			return (composite ? complete.ChecksumCRC32 : complete.ChecksumCRC64NVME, partChecksums);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "ObjectParts")]
		[Trait(MainData.Explanation, "CRC32 COMPOSITE 멀티파트 객체의 ObjectParts 가 파트별 번호·크기·체크섬을 돌려주고, 객체 체크섬에 파트 수 접미사가 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesPartsComposite()
		{
			TestId = 19;
			var key = "TestGetObjectAttributesPartsComposite";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var (checksum, partChecksums) = UploadChecksumParts(client, bucketName, key, ChecksumType.COMPOSITE);

			var response = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.Checksum, ObjectAttributes.ObjectParts]);

			// 객체 체크섬은 완료 응답의 값에서 파트 수 접미사(-3)를 뺀 값이다
			Assert.EndsWith($"-{PartSizes.Count}", checksum);
			Assert.Equal(checksum[..checksum.LastIndexOf('-')], response.Checksum.ChecksumCRC32);
			Assert.Equal(ChecksumType.COMPOSITE, response.Checksum.ChecksumType);

			// COMPOSITE 객체는 파트마다 번호·크기·체크섬을 돌려준다
			var objectParts = response.ObjectParts;
			Assert.Equal(PartSizes.Count, objectParts.TotalPartsCount);
			Assert.False(objectParts.IsTruncated ?? false);
			Assert.Equal([1, 2, 3], objectParts.Parts.Select(p => p.PartNumber ?? 0).ToList());
			Assert.Equal(PartSizes.Select(s => (long)s).ToList(), objectParts.Parts.Select(p => p.Size ?? 0).ToList());
			Assert.Equal(partChecksums, objectParts.Parts.Select(p => p.ChecksumCRC32).ToList());
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "ObjectParts")]
		[Trait(MainData.Explanation, "ObjectParts 의 MaxParts·PartNumberMarker 페이지 넘김과 TotalPartsCount·NextPartNumberMarker 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesPartsPagination()
		{
			TestId = 20;
			var key = "TestGetObjectAttributesPartsPagination";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			UploadChecksumParts(client, bucketName, key, ChecksumType.COMPOSITE);

			// MaxParts 로 잘라도 TotalPartsCount 는 전체 파트 수이고, 다음 마커는 마지막으로 돌려준 파트 번호다
			var first = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ObjectParts], maxParts: 2).ObjectParts;
			Assert.Equal(PartSizes.Count, first.TotalPartsCount);
			Assert.Equal(2, first.MaxParts);
			Assert.True(first.IsTruncated);
			Assert.Equal(2, first.NextPartNumberMarker);
			Assert.Equal([1, 2], first.Parts.Select(p => p.PartNumber ?? 0).ToList());

			// PartNumberMarker 는 그 번호 다음 파트부터 돌려준다
			var second = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ObjectParts],
				partNumberMarker: first.NextPartNumberMarker).ObjectParts;
			Assert.Equal(PartSizes.Count, second.TotalPartsCount);
			Assert.Equal(2, second.PartNumberMarker);
			Assert.False(second.IsTruncated ?? false);
			Assert.Equal([3], second.Parts.Select(p => p.PartNumber ?? 0).ToList());
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "ObjectParts")]
		[Trait(MainData.Explanation, "CRC64NVME FULL_OBJECT 멀티파트 객체는 ObjectParts 에 파트 수만 있고 파트 목록이 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesPartsFullObject()
		{
			TestId = 21;
			var key = "TestGetObjectAttributesPartsFullObject";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var (checksum, _) = UploadChecksumParts(client, bucketName, key, ChecksumType.FULL_OBJECT);

			var response = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.Checksum, ObjectAttributes.ObjectParts]);

			// 객체 체크섬은 완료 응답의 값 그대로다
			Assert.Equal(checksum, response.Checksum.ChecksumCRC64NVME);
			Assert.Equal(ChecksumType.FULL_OBJECT, response.Checksum.ChecksumType);
			// FULL_OBJECT 객체는 파트 수만 돌려주고 파트 목록은 없다
			Assert.Equal(PartSizes.Count, response.ObjectParts.TotalPartsCount);
			Assert.Empty(response.ObjectParts.Parts ?? []);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "ObjectParts")]
		[Trait(MainData.Explanation, "HeadObject partNumber 응답의 체크섬이 COMPOSITE 는 그 파트의 값이고 FULL_OBJECT 는 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesPartNumberChecksum()
		{
			TestId = 22;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var (_, partChecksums) = UploadChecksumParts(client, bucketName, "composite", ChecksumType.COMPOSITE);
			UploadChecksumParts(client, bucketName, "full-object", ChecksumType.FULL_OBJECT);

			// COMPOSITE 객체를 partNumber 로 받으면 그 파트의 체크섬이 온다
			foreach (var partNumber in new[] { 1, 3 })
			{
				var head = client.HeadObject(bucketName, "composite", partNumber: partNumber, checksumMode: ChecksumMode.ENABLED);
				Assert.Equal(partChecksums[partNumber - 1], head.ChecksumCRC32);
				Assert.Equal(ChecksumType.COMPOSITE, head.ChecksumType);
			}
			// FULL_OBJECT 객체를 partNumber 로 받으면 체크섬이 오지 않는다
			var fullHead = client.HeadObject(bucketName, "full-object", partNumber: 1, checksumMode: ChecksumMode.ENABLED);
			Assert.Null(fullHead.ChecksumCRC64NVME);
			Assert.Equal(PartSizes[0], fullHead.ContentLength);
		}

		/// <summary>32바이트 0 으로 만든 다른 SSE-C 키와 그 MD5</summary>
		private const string OtherSseKey = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
		private const string OtherSseKeyMD5 = "cLyPS3KoaSFGi/joRB3OUQ==";
		private const string SseKey = "pO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs=";
		private const string SseKeyMD5 = "DWygnHRtgiJ77HCm+1rvHw==";

		private static SSECustomerKey SseC(string key, string md5) => new(ServerSideEncryptionCustomerMethod.AES256, key, md5);

		/// <summary>조건부 헤더용 HTTP 날짜</summary>
		private static string HttpDate(DateTime time) => time.ToUniversalTime().ToString("r");

		private static List<KeyValuePair<string, string>> Headers(params (string Name, string Value)[] headers)
			=> headers.Select(h => new KeyValuePair<string, string>(h.Name, h.Value)).ToList();

		private static string Unquote(string eTag) => eTag.Replace("\"", "");

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "ETag")]
		[Trait(MainData.Explanation, "ETag 가 PutObject·CompleteMultipartUpload 응답 값에서 따옴표를 뺀 값인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesETag()
		{
			TestId = 23;
			var client = GetClient();
			var bucketName = GetNewBucket(client);

			// ETag 는 PutObject·CompleteMultipartUpload 응답의 값에서 따옴표를 뺀 값이다
			var put = client.PutObject(bucketName, "single", body: "content");
			var single = client.GetObjectAttributes(bucketName, "single", [ObjectAttributes.ETag]);
			Assert.Equal(Unquote(put.ETag), single.ETag);

			var upload = S3Utils.SetupMultipartUpload(client, bucketName, "multipart", 6 * MainData.MB);
			var complete = client.CompleteMultipartUpload(bucketName, "multipart", upload.UploadId, upload.Parts);
			var multipart = client.GetObjectAttributes(bucketName, "multipart", [ObjectAttributes.ETag]);
			Assert.Equal(Unquote(complete.ETag), multipart.ETag);
			Assert.EndsWith($"-{upload.Parts.Count}", multipart.ETag);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "LastModified")]
		[Trait(MainData.Explanation, "Last-Modified 헤더가 HeadObject 와 같은지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesLastModified()
		{
			TestId = 24;
			var key = "TestGetObjectAttributesLastModified";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");

			// 어떤 속성을 요청해도 Last-Modified 헤더가 오고 HeadObject 와 같다
			var head = client.HeadObject(bucketName, key);
			var response = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ObjectSize]);
			Assert.NotNull(response.LastModified);
			Assert.Equal(head.LastModified, response.LastModified);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "버전 관리를 켠 적 없는 버킷은 버전 ID 가 없고, 켠 뒤 예전 오브젝트는 null 버전인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesUnversioned()
		{
			TestId = 25;
			var key = "TestGetObjectAttributesUnversioned";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");

			// 버전 관리를 켠 적 없는 버킷은 x-amz-version-id 를 주지 않는다
			Assert.Null(client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ObjectSize]).VersionId);

			// 버전 관리를 켜면 그 전에 올린 오브젝트는 null 버전이라 versionId=null 로 조회된다.
			// AWS 는 버전 관리를 켜기 전에 쓰던 연결에서는 계속 버전 ID 를 주지 않아 새 클라이언트로 본다
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var nullVersion = GetClient().GetObjectAttributes(bucketName, key, [ObjectAttributes.ObjectSize], versionId: "null");
			Assert.Equal("null", nullVersion.VersionId);
			Assert.Equal(7, nullVersion.ObjectSize);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "ObjectParts")]
		[Trait(MainData.Explanation, "단일 PUT 오브젝트는 ObjectParts 를 요청해도 주지 않는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesSinglePartObject()
		{
			TestId = 26;
			var key = "TestGetObjectAttributesSinglePartObject";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");

			// 멀티파트로 올리지 않은 오브젝트는 ObjectParts 를 요청해도 주지 않는다
			var response = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ObjectParts, ObjectAttributes.ObjectSize]);
			Assert.Null(response.ObjectParts);
			Assert.Equal(7, response.ObjectSize);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Checksum")]
		[Trait(MainData.Explanation, "알고리즘별 단일 PUT 체크섬이 PutObject 응답 값과 같고 FULL_OBJECT 인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesChecksumAlgorithms()
		{
			TestId = 27;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var unexpected = new List<string>();

			// 단일 PUT 의 체크섬은 알고리즘마다 PutObject 응답 값 그대로 FULL_OBJECT 로 돌려준다
			foreach (var algorithm in new[] { ChecksumAlgorithm.CRC32, ChecksumAlgorithm.CRC32C, ChecksumAlgorithm.SHA1,
				ChecksumAlgorithm.SHA256, ChecksumAlgorithm.CRC64NVME })
			{
				var key = $"checksum-{algorithm.Value}";
				var put = client.PutObject(bucketName, key, body: key, checksumAlgorithm: algorithm);
				var response = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.Checksum]);
				var expected = CheckSum.GetChecksum(put, algorithm);
				var actual = CheckSum.GetChecksum(response, algorithm);
				var type = response.Checksum?.ChecksumType;
				if (expected == null || expected != actual || type != ChecksumType.FULL_OBJECT)
					unexpected.Add($"{algorithm.Value} put={expected} got={actual} type={type?.Value}");
			}
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Checksum")]
		[Trait(MainData.Explanation, "체크섬 없이 올린 오브젝트에 CRC64NVME 전체 체크섬이 있는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesDefaultChecksum()
		{
			TestId = 28;
			var key = "TestGetObjectAttributesDefaultChecksum";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			// 체크섬 없이 올려도 S3 가 CRC64NVME 전체 체크섬을 계산해 둔다
			client.PutObject(bucketName, key, body: key);

			var response = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.Checksum]);
			Assert.NotNull(response.Checksum);
			Assert.Equal(CheckSum.CalculateChecksum(ChecksumAlgorithm.CRC64NVME, key), response.Checksum.ChecksumCRC64NVME);
			Assert.Equal(ChecksumType.FULL_OBJECT, response.Checksum.ChecksumType);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Basic")]
		[Trait(MainData.Explanation, "0바이트 오브젝트의 크기·ETag·스토리지 클래스 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesEmptyObject()
		{
			TestId = 29;
			var key = "TestGetObjectAttributesEmptyObject";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "");

			var response = client.GetObjectAttributes(bucketName, key,
				[ObjectAttributes.ETag, ObjectAttributes.ObjectSize, ObjectAttributes.StorageClass]);
			Assert.Equal(0, response.ObjectSize);
			Assert.Equal("d41d8cd98f00b204e9800998ecf8427e", response.ETag);
			Assert.Equal(S3StorageClass.Standard, response.StorageClass);
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Version")]
		[Trait(MainData.Explanation, "삭제 마커가 최신이면 404, 마커의 버전을 지정하면 405 인지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectAttributesDeleteMarkerVersionId()
		{
			TestId = 30;
			var key = "TestGetObjectAttributesDeleteMarkerVersionId";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			client.PutObject(bucketName, key, body: "content");
			var markerId = client.DeleteObject(bucketName, key).VersionId;

			// .NET SDK 는 오류 응답의 헤더를 주지 않아 x-amz-delete-marker·x-amz-version-id 는 확인하지 않는다
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_KEY,
				() => client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag]));
			// 삭제 마커의 버전 ID 를 지정하면 405 MethodNotAllowed 다
			AssertS3Error(HttpStatusCode.MethodNotAllowed, MainData.METHOD_NOT_ALLOWED,
				() => client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag], versionId: markerId));
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "SSE-C")]
		[Trait(MainData.Explanation, "SSE-C 오브젝트는 키가 없으면 400, 다른 키면 403, MD5 가 틀리면 400 인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesSseC()
		{
			TestId = 31;
			var key = "TestGetObjectAttributesSseC";
			var client = GetClientHttps();
			var bucketName = GetNewBucket(client);
			UnblockSseC(bucketName);
			var put = client.PutObject(bucketName, key, body: "content", sseCustomerKey: SseC(SseKey, SseKeyMD5));

			// SSE-C 오브젝트는 키 없이 조회할 수 없다
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_REQUEST,
				() => client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag]));
			// 올린 키로는 조회된다
			var response = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag, ObjectAttributes.ObjectSize],
				sseCustomerKey: SseC(SseKey, SseKeyMD5));
			Assert.Equal(Unquote(put.ETag), response.ETag);
			Assert.Equal(7, response.ObjectSize);
			// 다른 키는 403, 키와 맞지 않는 MD5 는 400 이다
			AssertS3Error(HttpStatusCode.Forbidden, MainData.ACCESS_DENIED,
				() => client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag], sseCustomerKey: SseC(OtherSseKey, OtherSseKeyMD5)));
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_ARGUMENT,
				() => client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag], sseCustomerKey: SseC(SseKey, OtherSseKeyMD5)));
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "SSE-C")]
		[Trait(MainData.Explanation, "SSE-C 로 올리지 않은 오브젝트에 SSE-C 키를 보내면 400 인지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectAttributesSseCNotEncrypted()
		{
			TestId = 32;
			var key = "TestGetObjectAttributesSseCNotEncrypted";
			var client = GetClientHttps();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");

			// SSE-C 로 올리지 않은 오브젝트에 SSE-C 키를 보내면 400 이다
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_REQUEST,
				() => client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag], sseCustomerKey: SseC(SseKey, SseKeyMD5)));
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Encryption")]
		[Trait(MainData.Explanation, "조회 요청에 x-amz-server-side-encryption 헤더를 보내면 400 인지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectAttributesSseS3Header()
		{
			TestId = 33;
			var key = "TestGetObjectAttributesSseS3Header";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content", sseKey: ServerSideEncryptionMethod.AES256);

			// 조회 요청에 x-amz-server-side-encryption 헤더를 보내면 400 이다
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_ARGUMENT,
				() => client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag],
					headerList: Headers(("x-amz-server-side-encryption", "AES256"))));
		}

		// 조건부 헤더: API 문서의 요청 문법에는 없지만 설명에 있고 AWS 가 반영한다.
		// 304 가 되어야 하는 If-None-Match 일치·If-Modified-Since 이후 날짜는 AWS 가 500 InternalError 를 돌려주어
		// 테스트하지 않는다(2026-12-03 실측).
		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Conditional")]
		[Trait(MainData.Explanation, "If-Match 가 맞으면 200, 틀리면 412 인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesIfMatch()
		{
			TestId = 34;
			var key = "TestGetObjectAttributesIfMatch";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var eTag = client.PutObject(bucketName, key, body: "content").ETag;

			var response = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag], headerList: Headers(("If-Match", eTag)));
			Assert.Equal(Unquote(eTag), response.ETag);
			AssertS3Error(HttpStatusCode.PreconditionFailed, MainData.PRECONDITION_FAILED,
				() => client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag],
					headerList: Headers(("If-Match", "\"00000000000000000000000000000000\""))));
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Conditional")]
		[Trait(MainData.Explanation, "If-Unmodified-Since 가 마지막 수정 시각이면 200, 그 전이면 412 인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesIfUnmodifiedSince()
		{
			TestId = 35;
			var key = "TestGetObjectAttributesIfUnmodifiedSince";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			var lastModified = client.HeadObject(bucketName, key).LastModified.Value;

			// 마지막 수정 시각 이후로 바뀌지 않았으면 200, 그 전 날짜면 412 다
			var response = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ObjectSize],
				headerList: Headers(("If-Unmodified-Since", HttpDate(lastModified))));
			Assert.Equal(7, response.ObjectSize);
			AssertS3Error(HttpStatusCode.PreconditionFailed, MainData.PRECONDITION_FAILED,
				() => client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ObjectSize],
					headerList: Headers(("If-Unmodified-Since", HttpDate(lastModified.AddDays(-1))))));
		}

		[Fact]
		[Trait(MainData.Major, "GetObjectAttributes")]
		[Trait(MainData.Minor, "Conditional")]
		[Trait(MainData.Explanation, "If-Match 가 맞으면 If-Unmodified-Since 가 틀려도 200 인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectAttributesIfMatchAndUnmodifiedSince()
		{
			TestId = 36;
			var key = "TestGetObjectAttributesIfMatchAndUnmodifiedSince";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var eTag = client.PutObject(bucketName, key, body: "content").ETag;
			var lastModified = client.HeadObject(bucketName, key).LastModified.Value;

			// If-Match 가 맞으면 If-Unmodified-Since 가 틀려도 200 이다
			var response = client.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag],
				headerList: Headers(("If-Match", eTag), ("If-Unmodified-Since", HttpDate(lastModified.AddDays(-1)))));
			Assert.Equal(Unquote(eTag), response.ETag);
		}
	}
}
