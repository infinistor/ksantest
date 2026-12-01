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
using Amazon.S3.Transfer;
using s3tests.Utils;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Text;
using System.Threading.Tasks;
using Xunit;

namespace s3tests.Test
{
	/// <summary>
	/// 고수준 전송 도구(TransferUtility)의 자동 멀티파트 업로드·병렬 다운로드를 검증한다.
	/// java testV2 Transfer(S3TransferManager + Java 멀티파트 클라이언트)와 1:1 로 맞춘다.
	/// 기준값·파트 크기·동시 수는 언어별 기본값이 달라서 모든 테스트에서 직접 지정한다.
	/// 준비와 검증은 일반 클라이언트로 하고, 검증 대상 호출만 TransferUtility 로 한다.
	/// </summary>
	public class Transfer : TestBase
	{
		public Transfer(Xunit.Abstractions.ITestOutputHelper Output) => this.Output = Output;

		/// <summary>멀티파트 시작 기준값</summary>
		const int THRESHOLD = 8 * MainData.MB;
		/// <summary>파트 크기. KSAN·AWS 의 최소 파트 크기</summary>
		const int PART_SIZE = 5 * MainData.MB;
		/// <summary>동시에 보내는 파트 요청 수</summary>
		const int CONCURRENCY = 4;
		/// <summary>5 + 5 + 2 MiB 로 나뉘어 마지막 파트가 짧은 크기</summary>
		const int MULTIPART_SIZE = 12 * MainData.MB;

		/// <summary>어떤 오브젝트와도 맞지 않는 ETag</summary>
		const string WRONG_ETAG = "\"00000000000000000000000000000000\"";

		const string ALL_USERS = "http://acs.amazonaws.com/groups/global/AllUsers";

		static readonly SSECustomerKey SSE_C = new(ServerSideEncryptionCustomerMethod.AES256,
			"pO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs=", "DWygnHRtgiJ77HCm+1rvHw==");

		#region helpers

		/// <summary>전송 도구와 그 아래 클라이언트. 체크섬은 다른 언어와 같이 WHEN_SUPPORTED 로 둔다</summary>
		sealed class Tm(S3Client client) : IDisposable
		{
			public readonly S3Client Client = client;
			public readonly TransferUtility Utility = new(client.Client, new TransferUtilityConfig()
			{
				MinSizeBeforePartUpload = THRESHOLD,
				ConcurrentServiceRequests = CONCURRENCY,
			});

			public void Dispose()
			{
				Utility.Dispose();
				Client.Client.Dispose();
			}
		}

		Tm CreateTransfer(bool isSecure) => new(new S3Client(Config.S3, isSecure, Config.MainUser, Output,
			RequestChecksumCalculation.WHEN_SUPPORTED, ResponseChecksumValidation.WHEN_SUPPORTED));

		Tm GetTransfer() => CreateTransfer(Config.IsSecure);

		Tm GetTransferHttps() => CreateTransfer(true);

		static T Sync<T>(Task<T> task) => task.GetAwaiter().GetResult();

		static byte[] RandomBytes(int size) => Encoding.ASCII.GetBytes(S3Utils.RandomTextToLong(size));

		static TransferUtilityUploadResponse Upload(Tm tm, TransferUtilityUploadRequest request, byte[] data)
			=> Upload(tm, request, new MemoryStream(data));

		static TransferUtilityUploadResponse Upload(Tm tm, TransferUtilityUploadRequest request, Stream body)
		{
			request.InputStream = body;
			request.PartSize = PART_SIZE;
			return Sync(tm.Utility.UploadWithResponseAsync(request));
		}

		static TransferUtilityUploadResponse Upload(Tm tm, string bucketName, string key, byte[] data)
			=> Upload(tm, new TransferUtilityUploadRequest() { BucketName = bucketName, Key = key }, data);

		/// <summary>전송 도구로 임시 파일에 받아 내용을 돌려준다</summary>
		static byte[] Download(Tm tm, TransferUtilityDownloadRequest request)
		{
			var path = Path.Combine(Path.GetTempPath(), $"transfer-{Guid.NewGuid():N}.bin");
			try
			{
				request.FilePath = path;
				request.PartSize = PART_SIZE;
				Sync(tm.Utility.DownloadWithResponseAsync(request));
				return File.ReadAllBytes(path);
			}
			finally
			{
				if (File.Exists(path)) File.Delete(path);
			}
		}

		static byte[] Download(Tm tm, string bucketName, string key)
			=> Download(tm, bucketName, key, MultipartDownloadType.PART);

		static byte[] Download(Tm tm, string bucketName, string key, MultipartDownloadType type)
			=> Download(tm, new TransferUtilityDownloadRequest()
			{
				BucketName = bucketName,
				Key = key,
				MultipartDownloadType = type,
			});

		static GetObjectMetadataResponse Head(S3Client client, string bucketName, string key, int? partNumber = null,
			bool checksum = false)
		{
			var request = new GetObjectMetadataRequest() { BucketName = bucketName, Key = key };
			if (partNumber.HasValue) request.PartNumber = partNumber.Value;
			if (checksum) request.ChecksumMode = ChecksumMode.ENABLED;
			return Sync(client.Client.GetObjectMetadataAsync(request));
		}

		static byte[] GetBytes(S3Client client, GetObjectRequest request)
		{
			using var response = Sync(client.Client.GetObjectAsync(request));
			using var stream = new MemoryStream();
			response.ResponseStream.CopyTo(stream);
			return stream.ToArray();
		}

		static void CheckContent(S3Client client, string bucketName, string key, byte[] data)
			=> Assert.Equal(data, GetBytes(client, new GetObjectRequest() { BucketName = bucketName, Key = key }));

		/// <summary>ETag 의 "-N" 접미사로 파트 수를 얻는다. 단일 PUT 이면 0</summary>
		static int EtagParts(string eTag)
		{
			var value = eTag.Replace("\"", "");
			var index = value.LastIndexOf('-');
			return index < 0 ? 0 : int.Parse(value[(index + 1)..]);
		}

		/// <summary>업로드가 기대한 파트 수·파트 크기로 나뉘었는지 확인한다. 파트 크기가 비어 있으면 단일 PUT 이다</summary>
		static void CheckParts(S3Client client, string bucketName, string key, TransferUtilityUploadResponse response,
			List<long> partSizes)
		{
			Assert.Equal(partSizes.Count, EtagParts(response.ETag));
			var head = Head(client, bucketName, key);
			Assert.Equal(response.ETag, head.ETag);
			var sizes = new List<long>();
			for (var i = 1; i <= partSizes.Count; i++)
				sizes.Add(Head(client, bucketName, key, i).ContentLength);
			Assert.Equal(partSizes, sizes);
		}

		static string ChecksumOf(ChecksumAlgorithm algorithm, byte[] data)
			=> Convert.ToBase64String(CheckSum.CalculateChecksumBytes(algorithm, data));

		/// <summary>파트별 체크섬을 이어 붙여 다시 체크섬을 낸 COMPOSITE 값 ("값-N")</summary>
		static string CompositeChecksum(ChecksumAlgorithm algorithm, byte[] data, int partSize)
		{
			var parts = new List<string>();
			for (var offset = 0; offset < data.Length; offset += partSize)
				parts.Add(ChecksumOf(algorithm, data[offset..Math.Min(data.Length, offset + partSize)]));
			return CheckSum.CalculateChecksumByBase64(algorithm, parts);
		}

		/// <summary>
		/// 요청이 S3 오류로 실패하는지 확인한다. errorCode 가 null 이면 상태 코드만 확인한다.
		/// 이 스위트는 Task 를 GetAwaiter 로 기다려서 AggregateException 으로 감싸지지 않은 예외도 받는다
		/// </summary>
		static new void AssertS3Error(HttpStatusCode statusCode, string errorCode, Action action)
		{
			var e = Assert.ThrowsAny<Exception>(action);
			while (e is AggregateException && e.InnerException != null) e = e.InnerException;
			var s3 = Assert.IsAssignableFrom<AmazonS3Exception>(e);
			Assert.Equal(statusCode, s3.StatusCode);
			if (errorCode != null) Assert.Equal(errorCode, s3.ErrorCode);
		}

		/// <summary>동기 클라이언트로 파트 크기대로 멀티파트 업로드한다 (다운로드 테스트 준비용)</summary>
		static void PutMultipart(S3Client client, string bucketName, string key, byte[] data, bool sseC)
		{
			var create = new InitiateMultipartUploadRequest() { BucketName = bucketName, Key = key };
			if (sseC)
			{
				create.ServerSideEncryptionCustomerMethod = SSE_C.Method;
				create.ServerSideEncryptionCustomerProvidedKey = SSE_C.ProvidedKey;
				create.ServerSideEncryptionCustomerProvidedKeyMD5 = SSE_C.MD5;
			}
			var uploadId = Sync(client.Client.InitiateMultipartUploadAsync(create)).UploadId;
			var parts = new List<PartETag>();
			for (var offset = 0; offset < data.Length; offset += PART_SIZE)
			{
				var request = new UploadPartRequest()
				{
					BucketName = bucketName,
					Key = key,
					UploadId = uploadId,
					PartNumber = parts.Count + 1,
					InputStream = new MemoryStream(data[offset..Math.Min(data.Length, offset + PART_SIZE)]),
				};
				if (sseC)
				{
					request.ServerSideEncryptionCustomerMethod = SSE_C.Method;
					request.ServerSideEncryptionCustomerProvidedKey = SSE_C.ProvidedKey;
					request.ServerSideEncryptionCustomerProvidedKeyMD5 = SSE_C.MD5;
				}
				var response = Sync(client.Client.UploadPartAsync(request));
				parts.Add(new PartETag(request.PartNumber.Value, response.ETag));
			}
			Sync(client.Client.CompleteMultipartUploadAsync(new CompleteMultipartUploadRequest()
			{
				BucketName = bucketName,
				Key = key,
				UploadId = uploadId,
				PartETags = parts,
			}));
		}

		/// <summary>모든 버전의 Legal Hold 를 풀고 GOVERNANCE 를 우회해 지운다</summary>
		void UnlockAll(S3Client client, string bucketName)
		{
			foreach (var version in client.ListVersions(bucketName).Versions ?? [])
			{
				try
				{
					client.PutObjectLegalHold(bucketName, version.Key,
						new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.Off }, version.VersionId);
				}
				catch (Exception)
				{
					// Legal Hold 를 건 적이 없으면 무시한다
				}
				client.DeleteObject(bucketName, version.Key, version.VersionId, bypassGovernanceRetention: true);
			}
		}

		/// <summary>길이를 알려 주지 않는(탐색 불가) 스트림</summary>
		sealed class UnknownLengthStream(byte[] data) : Stream
		{
			readonly MemoryStream inner = new(data);
			public override bool CanRead => true;
			public override bool CanSeek => false;
			public override bool CanWrite => false;
			public override long Length => throw new NotSupportedException();
			public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
			public override void Flush() { }
			public override int Read(byte[] buffer, int offset, int count) => inner.Read(buffer, offset, count);
			public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
			public override void SetLength(long value) => throw new NotSupportedException();
			public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
		}

		/// <summary>정해진 위치까지 읽으면 IOException 을 던지는 스트림</summary>
		sealed class FailingStream(byte[] data, int failAt) : MemoryStream(data)
		{
			public override int Read(byte[] buffer, int offset, int count)
			{
				if (Position >= failAt) throw new IOException($"upload source failed at {Position}");
				return base.Read(buffer, offset, (int)Math.Min(count, failAt - Position));
			}

			public override Task<int> ReadAsync(byte[] buffer, int offset, int count, System.Threading.CancellationToken cancellationToken)
				=> Task.FromResult(Read(buffer, offset, count));

			public override ValueTask<int> ReadAsync(Memory<byte> buffer, System.Threading.CancellationToken cancellationToken = default)
			{
				if (Position >= failAt) throw new IOException($"upload source failed at {Position}");
				var count = (int)Math.Min(buffer.Length, failAt - Position);
				return base.ReadAsync(buffer[..count], cancellationToken);
			}
		}

		/// <summary>정해진 위치에 처음 닿으면 hook 을 실행하고 그 뒤로는 그대로 읽히는 스트림</summary>
		sealed class HookStream(byte[] data, int at, Action hook) : MemoryStream(data)
		{
			bool fired;

			void Fire()
			{
				if (fired || Position < at) return;
				fired = true;
				hook();
			}

			int Limit(int count) => fired ? count : (int)Math.Min(count, at - Position);

			public override int Read(byte[] buffer, int offset, int count)
			{
				Fire();
				return base.Read(buffer, offset, Limit(count));
			}

			public override Task<int> ReadAsync(byte[] buffer, int offset, int count, System.Threading.CancellationToken cancellationToken)
				=> Task.FromResult(Read(buffer, offset, count));

			public override ValueTask<int> ReadAsync(Memory<byte> buffer, System.Threading.CancellationToken cancellationToken = default)
			{
				Fire();
				return base.ReadAsync(buffer[..Limit(buffer.Length)], cancellationToken);
			}
		}

		/// <summary>key 의 멀티파트 업로드가 보일 때까지 기다려 업로드 ID 를 돌려준다 (최대 10초)</summary>
		static string WaitUploadId(S3Client client, string bucketName, string key)
		{
			for (var i = 0; i < 100; i++)
			{
				var uploads = Sync(client.Client.ListMultipartUploadsAsync(
					new ListMultipartUploadsRequest() { BucketName = bucketName, Prefix = key })).MultipartUploads ?? [];
				if (uploads.Count > 0) return uploads[0].UploadId;
				System.Threading.Thread.Sleep(100);
			}
			throw new InvalidOperationException($"multipart upload not found: {key}");
		}

		/// <summary>업로드에 파트가 count 개 올라갈 때까지 기다린다 (최대 30초)</summary>
		static void WaitParts(S3Client client, string bucketName, string key, string uploadId, int count)
		{
			for (var i = 0; i < 300; i++)
			{
				var parts = Sync(client.Client.ListPartsAsync(
					new ListPartsRequest() { BucketName = bucketName, Key = key, UploadId = uploadId })).Parts ?? [];
				if (parts.Count >= count) return;
				System.Threading.Thread.Sleep(100);
			}
			throw new InvalidOperationException($"parts not uploaded: {key}");
		}

		/// <summary>남은 멀티파트 업로드 수. 비동기로 정리하는 SDK 가 있어 기대값이 될 때까지 잠시 기다리며 센다</summary>
		static int RemainingUploads(S3Client client, string bucketName, int expected)
		{
			var count = 0;
			for (var i = 0; i < 20; i++)
			{
				count = (Sync(client.Client.ListMultipartUploadsAsync(
					new ListMultipartUploadsRequest() { BucketName = bucketName })).MultipartUploads ?? []).Count;
				if (count == expected) break;
				System.Threading.Thread.Sleep(500);
			}
			return count;
		}

		#endregion

		#region 멀티파트 시작 기준·파트 분할

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "AutoMultipart")]
		[Trait(MainData.Explanation, "기준값보다 1 바이트 작은 업로드는 단일 PutObject 로 올라가는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadBelowThreshold()
		{
			TestId = 1;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "below";
			var data = RandomBytes(THRESHOLD - 1);

			using var tm = GetTransfer();
			// 기준값보다 작으면 단일 PutObject 로 올라간다
			var response = Upload(tm, bucketName, key, data);
			CheckParts(client, bucketName, key, response, []);
			CheckContent(client, bucketName, key, data);
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "AutoMultipart")]
		[Trait(MainData.Explanation, "기준값과 같은 크기의 업로드가 나뉘는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadAtThreshold()
		{
			TestId = 2;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "at";
			var data = RandomBytes(THRESHOLD);

			using var tm = GetTransfer();
			// TransferUtility 는 기준값과 같으면 멀티파트(5 + 3 MiB)로 올린다.
			// Java 멀티파트 클라이언트는 단일 PutObject 로 올린다
			var response = Upload(tm, bucketName, key, data);
			CheckParts(client, bucketName, key, response, [PART_SIZE, THRESHOLD - PART_SIZE]);
			CheckContent(client, bucketName, key, data);
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "AutoMultipart")]
		[Trait(MainData.Explanation, "기준값보다 1 바이트 큰 업로드가 두 파트로 나뉘는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadAboveThreshold()
		{
			TestId = 3;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "above";
			var data = RandomBytes(THRESHOLD + 1);

			using var tm = GetTransfer();
			var response = Upload(tm, bucketName, key, data);
			CheckParts(client, bucketName, key, response, [PART_SIZE, THRESHOLD + 1 - PART_SIZE]);
			CheckContent(client, bucketName, key, data);
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "AutoMultipart")]
		[Trait(MainData.Explanation, "파트 크기의 배수가 아니면 마지막 파트만 짧은지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadLastPartShort()
		{
			TestId = 4;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "short";
			var data = RandomBytes(MULTIPART_SIZE);

			using var tm = GetTransfer();
			var response = Upload(tm, bucketName, key, data);
			CheckParts(client, bucketName, key, response, [PART_SIZE, PART_SIZE, MULTIPART_SIZE - 2 * PART_SIZE]);
			CheckContent(client, bucketName, key, data);
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "AutoMultipart")]
		[Trait(MainData.Explanation, "파트 크기의 배수면 모든 파트 크기가 같은지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadPartSizeMultiple()
		{
			TestId = 5;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "multiple";
			var data = RandomBytes(3 * PART_SIZE);

			using var tm = GetTransfer();
			var response = Upload(tm, bucketName, key, data);
			CheckParts(client, bucketName, key, response, [PART_SIZE, PART_SIZE, PART_SIZE]);
			CheckContent(client, bucketName, key, data);
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "AutoMultipart")]
		[Trait(MainData.Explanation, "0 바이트 업로드가 단일 PutObject 로 올라가는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadEmpty()
		{
			TestId = 6;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "empty";

			using var tm = GetTransfer();
			var response = Upload(tm, bucketName, key, []);
			CheckParts(client, bucketName, key, response, []);
			Assert.Equal(0, Head(client, bucketName, key).ContentLength);
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "없는 버킷에 업로드하면 단일·멀티파트 모두 404 NoSuchBucket 인지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestTransferUploadNoSuchBucket()
		{
			TestId = 7;
			var bucketName = GetNewBucketName(false);

			using var tm = GetTransfer();
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_BUCKET,
				() => Upload(tm, bucketName, "single", RandomBytes(100)));
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_BUCKET,
				() => Upload(tm, bucketName, "multipart", RandomBytes(THRESHOLD + 1)));
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "AutoMultipart")]
		[Trait(MainData.Explanation, "길이를 모르는 본문도 파트 크기로 나눠 올리는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadStream()
		{
			TestId = 8;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "stream";
			var data = RandomBytes(MULTIPART_SIZE);

			using var tm = GetTransfer();
			var response = Upload(tm, new TransferUtilityUploadRequest() { BucketName = bucketName, Key = key },
				new UnknownLengthStream(data));
			// TransferUtility 는 길이를 모르면 8 KiB 씩 읽어 파트 크기를 넘길 때 자른다 (AWS 실측: 5 MiB + 8 KiB).
			// 그래서 파트 수와 각 파트가 파트 크기 이상인지만 본다
			Assert.Equal(3, EtagParts(response.ETag));
			Assert.Equal(response.ETag, Head(client, bucketName, key).ETag);
			var sizes = Enumerable.Range(1, 3).Select(i => Head(client, bucketName, key, i).ContentLength).ToList();
			Assert.All(sizes[..2], size => Assert.True(size >= PART_SIZE, $"part size {size}"));
			Assert.Equal(MULTIPART_SIZE, sizes.Sum());
			CheckContent(client, bucketName, key, data);
		}

		#endregion

		#region 헤더 전달

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Header")]
		[Trait(MainData.Explanation, "메타데이터·Content-Type·Cache-Control·Content-Disposition 이 멀티파트 업로드에 전달되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadMetadata()
		{
			TestId = 9;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "metadata";

			using var tm = GetTransfer();
			var request = new TransferUtilityUploadRequest()
			{
				BucketName = bucketName,
				Key = key,
				ContentType = "text/x-transfer",
			};
			request.Metadata.Add("x-test-a", "value-a");
			request.Metadata.Add("x-test-b", "value-b");
			request.Headers.CacheControl = "max-age=60";
			request.Headers.ContentDisposition = "attachment";
			var response = Upload(tm, request, RandomBytes(MULTIPART_SIZE));
			Assert.Equal(3, EtagParts(response.ETag));

			// CreateMultipartUpload 로 넘어간 헤더가 최종 오브젝트에 남는다
			var head = Head(client, bucketName, key);
			Assert.Equal(2, head.Metadata.Count);
			Assert.Equal("value-a", head.Metadata["x-test-a"]);
			Assert.Equal("value-b", head.Metadata["x-test-b"]);
			Assert.Equal("text/x-transfer", head.Headers.ContentType);
			Assert.Equal("max-age=60", head.Headers.CacheControl);
			Assert.Equal("attachment", head.Headers.ContentDisposition);
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Header")]
		[Trait(MainData.Explanation, "태그가 멀티파트 업로드에 전달되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadTagging()
		{
			TestId = 10;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "tagging";

			using var tm = GetTransfer();
			var response = Upload(tm, new TransferUtilityUploadRequest()
			{
				BucketName = bucketName,
				Key = key,
				TagSet = [new Tag() { Key = "a", Value = "1" }, new Tag() { Key = "b", Value = "2" }],
			}, RandomBytes(MULTIPART_SIZE));
			Assert.Equal(3, EtagParts(response.ETag));

			var tags = client.GetObjectTagging(bucketName, key).Tagging;
			Assert.Equal(2, tags.Count);
			Assert.Equal(new Dictionary<string, string>() { ["a"] = "1", ["b"] = "2" },
				tags.ToDictionary(t => t.Key, t => t.Value));
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Header")]
		[Trait(MainData.Explanation, "canned ACL 이 멀티파트 업로드에 전달되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadAcl()
		{
			TestId = 11;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);
			var key = "acl";
			var data = RandomBytes(MULTIPART_SIZE);

			using var tm = GetTransfer();
			var response = Upload(tm, new TransferUtilityUploadRequest()
			{
				BucketName = bucketName,
				Key = key,
				CannedACL = S3CannedACL.PublicRead,
			}, data);
			Assert.Equal(3, EtagParts(response.ETag));

			// public-read 가 CreateMultipartUpload 로 넘어가 AllUsers READ 가 붙는다
			var grants = client.GetObjectACL(bucketName, key).AccessControlList.Grants;
			Assert.Contains(grants, g => g.Grantee.Type == GranteeType.Group && g.Grantee.URI == ALL_USERS
				&& g.Permission == S3Permission.READ);
			CheckContent(GetPublicClient(), bucketName, key, data);
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Header")]
		[Trait(MainData.Explanation, "SSE-S3 가 멀티파트 업로드에 전달되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadSseS3()
		{
			TestId = 12;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "sse-s3";
			var data = RandomBytes(MULTIPART_SIZE);

			using var tm = GetTransfer();
			var response = Upload(tm, new TransferUtilityUploadRequest()
			{
				BucketName = bucketName,
				Key = key,
				ServerSideEncryptionMethod = ServerSideEncryptionMethod.AES256,
			}, data);
			Assert.Equal(3, EtagParts(response.ETag));

			Assert.Equal(ServerSideEncryptionMethod.AES256, Head(client, bucketName, key).ServerSideEncryptionMethod);
			CheckContent(client, bucketName, key, data);
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Header")]
		[Trait(MainData.Explanation, "SSE-C 키가 멀티파트 업로드의 모든 요청에 전달되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadSseC()
		{
			TestId = 13;
			var client = GetClientHttps();
			var bucketName = GetNewBucket(client);
			UnblockSseC(bucketName);
			var key = "sse-c";
			var data = RandomBytes(MULTIPART_SIZE);

			using var tm = GetTransferHttps();
			// SSE-C 헤더는 CreateMultipartUpload 뿐 아니라 UploadPart·CompleteMultipartUpload 에도 붙어야 한다
			var response = Upload(tm, new TransferUtilityUploadRequest()
			{
				BucketName = bucketName,
				Key = key,
				ServerSideEncryptionCustomerMethod = SSE_C.Method,
				ServerSideEncryptionCustomerProvidedKey = SSE_C.ProvidedKey,
				ServerSideEncryptionCustomerProvidedKeyMD5 = SSE_C.MD5,
			}, data);
			Assert.Equal(3, EtagParts(response.ETag));

			Assert.Equal(data, GetBytes(client, new GetObjectRequest()
			{
				BucketName = bucketName,
				Key = key,
				ServerSideEncryptionCustomerMethod = SSE_C.Method,
				ServerSideEncryptionCustomerProvidedKey = SSE_C.ProvidedKey,
				ServerSideEncryptionCustomerProvidedKeyMD5 = SSE_C.MD5,
			}));

			// 키 없이 받으면 400
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_REQUEST,
				() => GetBytes(client, new GetObjectRequest() { BucketName = bucketName, Key = key }));
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Header")]
		[Trait(MainData.Explanation, "Object Lock 보존·Legal Hold 가 멀티파트 업로드에 전달되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadObjectLock()
		{
			TestId = 14;
			var client = GetClient();
			var bucketName = GetNewBucketName();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var key = "lock";
			var now = DateTime.UtcNow.AddDays(1);
			var retainUntil = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, now.Second, DateTimeKind.Utc);

			try
			{
				using var tm = GetTransfer();
				var response = Upload(tm, new TransferUtilityUploadRequest()
				{
					BucketName = bucketName,
					Key = key,
					ObjectLockMode = ObjectLockMode.Governance,
					ObjectLockRetainUntilDate = retainUntil,
					ObjectLockLegalHoldStatus = ObjectLockLegalHoldStatus.On,
				}, RandomBytes(MULTIPART_SIZE));
				Assert.Equal(3, EtagParts(response.ETag));

				var retention = client.GetObjectRetention(bucketName, key).Retention;
				Assert.Equal(ObjectLockRetentionMode.Governance, retention.Mode);
				Assert.Equal(retainUntil, retention.RetainUntilDate.Value.ToUniversalTime());
				Assert.Equal(ObjectLockLegalHoldStatus.On, client.GetObjectLegalHold(bucketName, key).LegalHold.Status);
			}
			finally
			{
				UnlockAll(client, bucketName);
			}
		}

		#endregion

		#region 체크섬

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Checksum")]
		[Trait(MainData.Explanation, "알고리즘을 주지 않은 업로드의 기본 체크섬과 타입 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadChecksumDefault()
		{
			TestId = 16;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var single = RandomBytes(THRESHOLD - 1);
			var multipart = RandomBytes(MULTIPART_SIZE);

			using var tm = GetTransfer();
			// 알고리즘을 주지 않아도 CRC32 로 올라간다
			Upload(tm, bucketName, "single", single);
			var head = Head(client, bucketName, "single", checksum: true);
			Assert.Equal(ChecksumOf(ChecksumAlgorithm.CRC32, single), head.ChecksumCRC32);
			Assert.Equal(ChecksumType.FULL_OBJECT, head.ChecksumType);

			// TransferUtility 는 알고리즘을 주지 않은 멀티파트를 전체 객체 CRC32(FULL_OBJECT)로 완료한다 (AWS 실측).
			// Java·Python·Go 는 파트별 CRC32 를 모은 COMPOSITE 다
			Upload(tm, bucketName, "multipart", multipart);
			head = Head(client, bucketName, "multipart", checksum: true);
			Assert.Equal(ChecksumType.FULL_OBJECT, head.ChecksumType);
			Assert.Equal(ChecksumOf(ChecksumAlgorithm.CRC32, multipart), head.ChecksumCRC32);
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Checksum")]
		[Trait(MainData.Explanation, "체크섬 알고리즘 5종을 지정한 멀티파트 업로드의 체크섬 타입·값 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadChecksumAlgorithm()
		{
			TestId = 17;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var data = RandomBytes(MULTIPART_SIZE);

			using var tm = GetTransfer();
			foreach (var algorithm in CheckSum.AllAlgorithms)
			{
				var key = $"multipart/{algorithm}";
				var response = Upload(tm, new TransferUtilityUploadRequest()
				{
					BucketName = bucketName,
					Key = key,
					ChecksumAlgorithm = algorithm,
				}, data);
				Assert.Equal(3, EtagParts(response.ETag));

				// COMPOSITE 를 지원하지 않는 CRC64NVME 만 FULL_OBJECT 로 완료한다
				var head = Head(client, bucketName, key, checksum: true);
				if (algorithm == ChecksumAlgorithm.CRC64NVME)
				{
					Assert.Equal(ChecksumType.FULL_OBJECT, head.ChecksumType);
					Assert.Equal(ChecksumOf(algorithm, data), CheckSum.GetChecksum(head, algorithm));
				}
				else
				{
					Assert.Equal(ChecksumType.COMPOSITE, head.ChecksumType);
					Assert.Equal(CompositeChecksum(algorithm, data, PART_SIZE), CheckSum.GetChecksum(head, algorithm));
				}
			}
		}

		#endregion

		#region 다운로드

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Download")]
		[Trait(MainData.Explanation, "크기별 오브젝트를 파일로 받아 내용이 같은지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferDownloadSizes()
		{
			TestId = 18;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			int[] sizes = [0, 1, PART_SIZE - 1, PART_SIZE, PART_SIZE + 1, MULTIPART_SIZE];

			using var tm = GetTransfer();
			// 단일 PutObject 로 올린 오브젝트를 크기별로 받는다
			foreach (var size in sizes)
			{
				var key = $"size-{size}";
				var data = RandomBytes(size);
				Sync(client.Client.PutObjectAsync(new PutObjectRequest()
				{
					BucketName = bucketName,
					Key = key,
					InputStream = new MemoryStream(data),
				}));
				Assert.Equal(data, Download(tm, bucketName, key));
			}
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Download")]
		[Trait(MainData.Explanation, "멀티파트 오브젝트를 파일로 받아 내용이 같은지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferDownloadMultipartObject()
		{
			TestId = 19;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "multipart";
			var data = RandomBytes(MULTIPART_SIZE);
			PutMultipart(client, bucketName, key, data, false);
			Assert.Equal(3, Head(client, bucketName, key, 1).PartsCount);

			using var tm = GetTransfer();
			// 멀티파트 오브젝트는 파트 단위(PART)로 나눠 받는다
			Assert.Equal(data, Download(tm, bucketName, key));
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Download")]
		[Trait(MainData.Explanation, "단일 오브젝트를 Range 요청으로 나눠 받는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferDownloadRangeParallel()
		{
			TestId = 20;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "range";
			var data = RandomBytes(MULTIPART_SIZE);
			Sync(client.Client.PutObjectAsync(new PutObjectRequest()
			{
				BucketName = bucketName,
				Key = key,
				InputStream = new MemoryStream(data),
			}));

			using var tm = GetTransfer();
			// 단일 PutObject 로 올린 오브젝트를 파트 크기 단위 Range 요청으로 나눠 받는다
			Assert.Equal(data, Download(tm, bucketName, key, MultipartDownloadType.RANGE));
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "없는 키를 받으면 404 NoSuchKey 인지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestTransferDownloadNotFound()
		{
			TestId = 21;
			var client = GetClient();
			var bucketName = GetNewBucket(client);

			using var tm = GetTransfer();
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_KEY, () => Download(tm, bucketName, "missing"));
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Download")]
		[Trait(MainData.Explanation, "SSE-C 멀티파트 오브젝트를 키를 붙여 받을 수 있는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferDownloadSseC()
		{
			TestId = 22;
			var client = GetClientHttps();
			var bucketName = GetNewBucket(client);
			UnblockSseC(bucketName);
			var key = "sse-c";
			var data = RandomBytes(MULTIPART_SIZE);
			PutMultipart(client, bucketName, key, data, true);

			using var tm = GetTransferHttps();
			// 파트 요청마다 SSE-C 헤더를 붙여야 받을 수 있다
			Assert.Equal(data, Download(tm, new TransferUtilityDownloadRequest()
			{
				BucketName = bucketName,
				Key = key,
				MultipartDownloadType = MultipartDownloadType.PART,
				ServerSideEncryptionCustomerMethod = SSE_C.Method,
				ServerSideEncryptionCustomerProvidedKey = SSE_C.ProvidedKey,
				ServerSideEncryptionCustomerProvidedKeyMD5 = SSE_C.MD5,
			}));
		}

		#endregion

		#region 실패 정리

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Abort")]
		[Trait(MainData.Explanation, "업로드 본문이 중간에 실패하면 멀티파트 업로드를 중단해 남기지 않는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadAbortOnFailure()
		{
			TestId = 23;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "abort";
			var data = RandomBytes(MULTIPART_SIZE);

			using (var tm = GetTransfer())
			{
				// 7 MiB 지점에서 읽기가 실패하는 본문. 두 번째 파트를 만드는 중에 실패한다
				Assert.ThrowsAny<Exception>(() => Upload(tm,
					new TransferUtilityUploadRequest() { BucketName = bucketName, Key = key },
					new FailingStream(data, 7 * MainData.MB)));
			}

			// 실패하면 AbortMultipartUpload 로 진행 중인 업로드를 지운다
			var uploads = Sync(client.Client.ListMultipartUploadsAsync(
				new ListMultipartUploadsRequest() { BucketName = bucketName })).MultipartUploads ?? [];
			Assert.Empty(uploads);
			AssertS3Error(HttpStatusCode.NotFound, null, () => Head(client, bucketName, key));
		}

		#endregion

		#region 조건부 쓰기

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Conditional")]
		[Trait(MainData.Explanation, "If-None-Match:* 멀티파트 업로드는 없는 키에만 올라가고 있으면 412 인지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestTransferUploadIfNoneMatch()
		{
			TestId = 24;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "if-none-match";
			var data = RandomBytes(MULTIPART_SIZE);

			using var tm = GetTransfer();
			// 없는 키에는 올라간다
			var response = Upload(tm, new TransferUtilityUploadRequest() { BucketName = bucketName, Key = key, IfNoneMatch = "*" }, data);
			Assert.Equal(3, EtagParts(response.ETag));

			// 같은 키가 있으면 CompleteMultipartUpload 가 412 로 실패하고 기존 내용이 남는다
			AssertS3Error(HttpStatusCode.PreconditionFailed, MainData.PRECONDITION_FAILED, () => Upload(tm,
				new TransferUtilityUploadRequest() { BucketName = bucketName, Key = key, IfNoneMatch = "*" }, RandomBytes(MULTIPART_SIZE)));
			CheckContent(client, bucketName, key, data);
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Conditional")]
		[Trait(MainData.Explanation, "If-Match 멀티파트 업로드는 ETag 가 맞을 때만 덮어쓰고 틀리면 412 인지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestTransferUploadIfMatch()
		{
			TestId = 25;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "if-match";
			var etag = Sync(client.Client.PutObjectAsync(new PutObjectRequest() { BucketName = bucketName, Key = key, ContentBody = "old" })).ETag;
			var data = RandomBytes(MULTIPART_SIZE);

			using var tm = GetTransfer();
			// ETag 가 맞으면 덮어쓴다
			var response = Upload(tm, new TransferUtilityUploadRequest() { BucketName = bucketName, Key = key, IfMatch = etag }, data);
			Assert.Equal(3, EtagParts(response.ETag));
			CheckContent(client, bucketName, key, data);

			// 바뀌기 전 ETag 로는 412
			AssertS3Error(HttpStatusCode.PreconditionFailed, MainData.PRECONDITION_FAILED, () => Upload(tm,
				new TransferUtilityUploadRequest() { BucketName = bucketName, Key = key, IfMatch = etag }, RandomBytes(MULTIPART_SIZE)));
			CheckContent(client, bucketName, key, data);
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Conditional")]
		[Trait(MainData.Explanation, "기준값보다 작은 단일 PutObject 에도 If-None-Match 가 적용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestTransferUploadIfNoneMatchSingle()
		{
			TestId = 26;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "if-none-match-single";
			var data = RandomBytes(THRESHOLD - 1);

			using var tm = GetTransfer();
			// 기준값보다 작으면 단일 PutObject 에 If-None-Match 가 붙는다
			var response = Upload(tm, new TransferUtilityUploadRequest() { BucketName = bucketName, Key = key, IfNoneMatch = "*" }, data);
			Assert.Equal(0, EtagParts(response.ETag));

			AssertS3Error(HttpStatusCode.PreconditionFailed, MainData.PRECONDITION_FAILED, () => Upload(tm,
				new TransferUtilityUploadRequest() { BucketName = bucketName, Key = key, IfNoneMatch = "*" }, RandomBytes(100)));
			CheckContent(client, bucketName, key, data);
		}

		#endregion

		#region 전체 객체 체크섬

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Checksum")]
		[Trait(MainData.Explanation, "미리 계산한 전체 CRC32 로 멀티파트를 FULL_OBJECT 로 완료하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadChecksumFullObject()
		{
			TestId = 27;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "full-object";
			var data = RandomBytes(MULTIPART_SIZE);
			var crc32 = ChecksumOf(ChecksumAlgorithm.CRC32, data);

			using var tm = GetTransfer();
			// 미리 계산한 전체 CRC32 를 주면 FULL_OBJECT 로 완료한다
			var response = Upload(tm, new TransferUtilityUploadRequest() { BucketName = bucketName, Key = key, ChecksumCRC32 = crc32 }, data);
			Assert.Equal(3, EtagParts(response.ETag));

			var head = Head(client, bucketName, key, checksum: true);
			Assert.Equal(ChecksumType.FULL_OBJECT, head.ChecksumType);
			Assert.Equal(crc32, head.ChecksumCRC32);
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Checksum")]
		[Trait(MainData.Explanation, "틀린 전체 CRC32 로 올린 멀티파트가 400 으로 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestTransferUploadChecksumMismatch()
		{
			TestId = 28;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "mismatch";
			var data = RandomBytes(MULTIPART_SIZE);
			var wrong = ChecksumOf(ChecksumAlgorithm.CRC32, RandomBytes(100));

			using var tm = GetTransfer();
			// 틀린 전체 CRC32 는 CompleteMultipartUpload 에서 400 이고 오브젝트가 생기지 않는다
			AssertS3Error(HttpStatusCode.BadRequest, null, () => Upload(tm,
				new TransferUtilityUploadRequest() { BucketName = bucketName, Key = key, ChecksumCRC32 = wrong }, data));
			AssertS3Error(HttpStatusCode.NotFound, null, () => Head(client, bucketName, key));
		}

		#endregion

		#region 다운로드 옵션

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Download")]
		[Trait(MainData.Explanation, "If-Match 다운로드는 ETag 가 맞을 때만 받고 틀리면 412 인지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestTransferDownloadIfMatch()
		{
			TestId = 29;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "if-match";
			var data = RandomBytes(MULTIPART_SIZE);
			PutMultipart(client, bucketName, key, data, false);
			var etag = Head(client, bucketName, key).ETag;

			using var tm = GetTransfer();
			// ETag 가 맞으면 받고, 틀리면 412
			Assert.Equal(data, Download(tm, new TransferUtilityDownloadRequest()
			{
				BucketName = bucketName,
				Key = key,
				MultipartDownloadType = MultipartDownloadType.PART,
				IfMatch = etag,
			}));
			AssertS3Error(HttpStatusCode.PreconditionFailed, MainData.PRECONDITION_FAILED, () => Download(tm, new TransferUtilityDownloadRequest()
			{
				BucketName = bucketName,
				Key = key,
				MultipartDownloadType = MultipartDownloadType.PART,
				IfMatch = WRONG_ETAG,
			}));
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Download")]
		[Trait(MainData.Explanation, "버전을 지정한 다운로드가 이전 버전을 받는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferDownloadVersion()
		{
			TestId = 30;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var key = "version";
			var first = RandomBytes(MULTIPART_SIZE);
			PutMultipart(client, bucketName, key, first, false);
			var versionId = Head(client, bucketName, key).VersionId;
			var second = RandomBytes(PART_SIZE + 1);
			Sync(client.Client.PutObjectAsync(new PutObjectRequest() { BucketName = bucketName, Key = key, InputStream = new MemoryStream(second) }));

			using var tm = GetTransfer();
			// 버전을 지정하면 이전 버전(멀티파트)을, 안 하면 최신 버전을 받는다
			Assert.Equal(first, Download(tm, new TransferUtilityDownloadRequest()
			{
				BucketName = bucketName,
				Key = key,
				MultipartDownloadType = MultipartDownloadType.PART,
				VersionId = versionId,
			}));
			Assert.Equal(second, Download(tm, bucketName, key));
		}

		[Fact(Skip = "TransferUtilityDownloadRequest 에 Range 가 없어 사용자 범위를 지정할 수 없다")]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Download")]
		[Trait(MainData.Explanation, "사용자가 지정한 Range 만 받는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferDownloadUserRange()
		{
			TestId = 31;
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Download")]
		[Trait(MainData.Explanation, "응답 체크섬 검증을 켜고 단일·멀티파트 오브젝트를 받을 수 있는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferDownloadChecksumValidation()
		{
			TestId = 32;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var single = RandomBytes(THRESHOLD - 1);
			var multipart = RandomBytes(MULTIPART_SIZE);

			using var tm = GetTransfer();
			// CRC32 로 올린 단일·멀티파트 오브젝트를 응답 체크섬 검증을 켜고 받는다
			Upload(tm, new TransferUtilityUploadRequest() { BucketName = bucketName, Key = "single", ChecksumAlgorithm = ChecksumAlgorithm.CRC32 }, single);
			Upload(tm, new TransferUtilityUploadRequest() { BucketName = bucketName, Key = "multipart", ChecksumAlgorithm = ChecksumAlgorithm.CRC32 }, multipart);
			foreach (var (key, data) in new[] { ("single", single), ("multipart", multipart) })
			{
				Assert.Equal(data, Download(tm, new TransferUtilityDownloadRequest()
				{
					BucketName = bucketName,
					Key = key,
					MultipartDownloadType = MultipartDownloadType.PART,
					ChecksumMode = ChecksumMode.ENABLED,
				}));
			}
		}

		#endregion

		#region 취소·외부 중단

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Abort")]
		[Trait(MainData.Explanation, "업로드를 취소하면 오브젝트와 멀티파트 업로드가 남지 않는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestTransferUploadCancel()
		{
			TestId = 33;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "cancel";
			var data = RandomBytes(MULTIPART_SIZE);

			using (var tm = GetTransfer())
			using (var cts = new System.Threading.CancellationTokenSource())
			{
				// 두 번째 파트를 읽는 중(7 MiB)에 사용자가 업로드를 취소한다
				var body = new HookStream(data, 7 * MainData.MB, () =>
				{
					WaitUploadId(client, bucketName, key);
					cts.Cancel();
				});
				var request = new TransferUtilityUploadRequest() { BucketName = bucketName, Key = key, InputStream = body, PartSize = PART_SIZE };
				Assert.ThrowsAny<Exception>(() => Sync(tm.Utility.UploadWithResponseAsync(request, cts.Token)));
			}

			// 취소하면 오브젝트는 생기지 않고 진행 중인 멀티파트 업로드도 지운다
			Assert.Equal(0, RemainingUploads(client, bucketName, 0));
			AssertS3Error(HttpStatusCode.NotFound, null, () => Head(client, bucketName, key));
		}

		[Fact]
		[Trait(MainData.Major, "Transfer")]
		[Trait(MainData.Minor, "Abort")]
		[Trait(MainData.Explanation, "진행 중인 업로드를 다른 클라이언트가 중단하면 404 NoSuchUpload 로 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestTransferUploadAbortedExternally()
		{
			TestId = 34;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "aborted";
			var data = RandomBytes(MULTIPART_SIZE);

			using (var tm = GetTransfer())
			{
				// 세 번째 파트를 읽기 전(10 MiB)에 앞의 두 파트가 다 올라가기를 기다렸다가 다른 클라이언트가 업로드를 중단한다.
				// 보내는 중인 파트가 없어야 연결이 끊기지 않고, 세 번째 UploadPart 가 404 NoSuchUpload 로 실패한다
				var body = new HookStream(data, 2 * PART_SIZE, () =>
				{
					var uploadId = WaitUploadId(client, bucketName, key);
					WaitParts(client, bucketName, key, uploadId, 2);
					Sync(client.Client.AbortMultipartUploadAsync(new AbortMultipartUploadRequest() { BucketName = bucketName, Key = key, UploadId = uploadId }));
				});
				AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_UPLOAD, () => Upload(tm,
					new TransferUtilityUploadRequest() { BucketName = bucketName, Key = key }, body));
			}

			Assert.Equal(0, RemainingUploads(client, bucketName, 0));
			AssertS3Error(HttpStatusCode.NotFound, null, () => Head(client, bucketName, key));
		}

		#endregion
	}
}
