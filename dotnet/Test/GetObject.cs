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
using Amazon.S3;
using Amazon.S3.Model;
using s3tests.Utils;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using Xunit;

namespace s3tests.Test
{
	public class GetObject : TestBase
	{
		public GetObject(Xunit.Abstractions.ITestOutputHelper Output) => this.Output = Output;

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "버킷에 존재하지 않는 오브젝트 다운로드를 할 경우 실패 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectReadNotExist()
		{
			TestId = 1;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestObjectReadNotExist";

			var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key));
			Assert.Equal(HttpStatusCode.NotFound, GetStatus(e));
			Assert.Equal(MainData.NO_SUCH_KEY, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifmatch")]
		[Trait(MainData.Explanation, "존재하는 오브젝트 이름과 ETag 값으로 오브젝트를 가져오는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectIfMatchGood()
		{
			TestId = 2;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectIfMatchGood";

			var putResponse = client.PutObject(bucketName, key, body: key);
			var eTag = putResponse.ETag;

			var getResponse = client.GetObject(bucketName, key, ifMatch: eTag);
			var body = S3Utils.GetBody(getResponse);
			Assert.Equal(key, body);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifmatch")]
		[Trait(MainData.Explanation, "오브젝트와 일치하지 않는 ETag 값을 설정하여 오브젝트 조회 실패 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectIfMatchFailed()
		{
			TestId = 3;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectIfMatchFailed";

			client.PutObject(bucketName, key, body: key);

			var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key, ifMatch: "ABCORZ"));
			Assert.Equal(HttpStatusCode.PreconditionFailed, GetStatus(e));
			Assert.Equal(HttpStatusCode.PreconditionFailed.ToString(), GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifnonematch")]
		[Trait(MainData.Explanation, "오브젝트와 일치하는 ETag 값을 IfsNoneMatch에 설정하여 오브젝트 조회 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectIfNoneMatchGood()
		{
			TestId = 4;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectIfNoneMatchGood";

			var putResponse = client.PutObject(bucketName, key, body: key);
			var eTag = putResponse.ETag;

			var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key, ifNoneMatch: eTag));
			Assert.Equal(HttpStatusCode.NotModified, GetStatus(e));
			Assert.Equal(HttpStatusCode.NotModified.ToString(), GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifnonematch")]
		[Trait(MainData.Explanation, "오브젝트와 일치하지 않는 ETag 값을 IfsNoneMatch에 설정하여 오브젝트 조회 성공")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectIfNoneMatchFailed()
		{
			TestId = 5;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectIfNoneMatchFailed";

			client.PutObject(bucketName, key, body: key);

			var getResponse = client.GetObject(bucketName, key, ifNoneMatch: "ABCORZ");
			var body = S3Utils.GetBody(getResponse);
			Assert.Equal(key, body);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifmodifiedsince")]
		[Trait(MainData.Explanation, "[지정일을 오브젝트 업로드 시간 이전으로 설정] " +
							"지정일(ifmodifiedsince)보다 이후에 수정된 오브젝트를 조회 성공")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectIfModifiedSinceGood()
		{
			TestId = 6;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectIfModifiedSinceGood";

			client.PutObject(bucketName, key, body: key);

			var getResponse = client.GetObject(bucketName, key, ifModifiedSince: "Sat, 29 Oct 1994 19:43:31 GMT");
			var body = S3Utils.GetBody(getResponse);
			Assert.Equal(key, body);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifmodifiedsince")]
		[Trait(MainData.Explanation, "[지정일을 오브젝트 업로드 시간 이후로 설정] " +
							"지정일(ifmodifiedsince)보다 이전에 수정된 오브젝트 조회 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectIfModifiedSinceFailed()
		{
			TestId = 7;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectIfModifiedSinceFailed";

			client.PutObject(bucketName, key, body: key);
			var response = client.GetObject(bucketName, key);
			var lastModified = response.LastModified;
			var after = lastModified?.AddSeconds(1);
			Delay(1000);

			var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key, ifModifiedSinceDateTime: after));
			Assert.Equal(HttpStatusCode.NotModified, GetStatus(e));
			Assert.Equal(HttpStatusCode.NotModified.ToString(), GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifmatch")]
		public void TestGetObjectIfMatchWithIfUnmodifiedSince()
		{
			TestId = 10;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectIfMatchWithIfUnmodifiedSince";

			var eTag = client.PutObject(bucketName, key, body: "bar").ETag;
			var response = client.GetObject(bucketName, key, ifMatch: eTag, ifUnmodifiedSince: "Sat, 29 Oct 1994 19:43:31 GMT");
			Assert.Equal("bar", S3Utils.GetBody(response));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifnonematch")]
		public void TestGetObjectIfNoneMatchWithIfModifiedSince()
		{
			TestId = 11;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectIfNoneMatchWithIfModifiedSince";

			var eTag = client.PutObject(bucketName, key, body: "bar").ETag;
			var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key, ifNoneMatch: eTag, ifModifiedSince: "Sat, 29 Oct 1994 19:43:31 GMT"));
			Assert.Equal(HttpStatusCode.NotModified, GetStatus(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifmatch")]
		public void TestGetObjectIfMatchAndIfNoneMatch()
		{
			TestId = 12;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectIfMatchAndIfNoneMatch";

			var eTag = client.PutObject(bucketName, key, body: "bar").ETag;
			var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key, ifMatch: eTag, ifNoneMatch: eTag));
			Assert.Equal(HttpStatusCode.NotModified, GetStatus(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifmatch")]
		public void TestGetObjectIfMatchAndIfNoneMatchAny()
		{
			TestId = 13;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectIfMatchAndIfNoneMatchAny";

			var eTag = client.PutObject(bucketName, key, body: "bar").ETag;
			var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key, ifMatch: eTag, ifNoneMatch: "*"));
			Assert.Equal(HttpStatusCode.NotModified, GetStatus(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifmatch")]
		public void TestHeadObjectIfMatchGood()
		{
			TestId = 14;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestHeadObjectIfMatchGood";

			var eTag = client.PutObject(bucketName, key, body: "bar").ETag;
			var response = client.HeadObject(bucketName, key, ifMatch: eTag);
			Assert.Equal(eTag, response.ETag);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifmatch")]
		public void TestHeadObjectIfMatchFailed()
		{
			TestId = 15;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestHeadObjectIfMatchFailed";

			client.PutObject(bucketName, key, body: "bar");
			var e = Assert.Throws<AggregateException>(() => client.HeadObject(bucketName, key, ifMatch: "ABCDEFGHIJKLMNOPQRSTUVWXYZ"));
			Assert.Equal(HttpStatusCode.PreconditionFailed, GetStatus(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifnonematch")]
		public void TestHeadObjectIfNoneMatchGood()
		{
			TestId = 16;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestHeadObjectIfNoneMatchGood";

			var eTag = client.PutObject(bucketName, key, body: "bar").ETag;
			var e = Assert.Throws<AggregateException>(() => client.HeadObject(bucketName, key, ifNoneMatch: eTag));
			Assert.Equal(HttpStatusCode.NotModified, GetStatus(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifnonematch")]
		public void TestHeadObjectIfNoneMatchFailed()
		{
			TestId = 17;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestHeadObjectIfNoneMatchFailed";

			client.PutObject(bucketName, key, body: "bar");
			var response = client.HeadObject(bucketName, key, ifNoneMatch: "ABCDEFGHIJKLMNOPQRSTUVWXYZ");
			Assert.Equal(3, response.ContentLength);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifmodifiedsince")]
		public void TestHeadObjectIfModifiedSinceGood()
		{
			TestId = 18;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestHeadObjectIfModifiedSinceGood";

			client.PutObject(bucketName, key, body: "bar");
			var response = client.HeadObject(bucketName, key, ifModifiedSince: "Sat, 29 Oct 1994 19:43:31 GMT");
			Assert.Equal(3, response.ContentLength);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Ifmodifiedsince")]
		public void TestHeadObjectIfModifiedSinceFailed()
		{
			TestId = 19;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestHeadObjectIfModifiedSinceFailed";

			client.PutObject(bucketName, key, body: "bar");
			var response = client.HeadObject(bucketName, key);
			var after = response.LastModified?.AddSeconds(1);
			Delay(1000);

			var e = Assert.Throws<AggregateException>(() => client.HeadObject(bucketName, key, ifModifiedSinceDateTime: after));
			Assert.Equal(HttpStatusCode.NotModified, GetStatus(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "IfUnmodifiedSince")]
		public void TestHeadObjectIfUnmodifiedSinceGood()
		{
			TestId = 20;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestHeadObjectIfUnmodifiedSinceGood";

			client.PutObject(bucketName, key, body: "bar");
			var e = Assert.Throws<AggregateException>(() => client.HeadObject(bucketName, key, ifUnmodifiedSince: "Sat, 29 Oct 1994 19:43:31 GMT"));
			Assert.Equal(HttpStatusCode.PreconditionFailed, GetStatus(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "IfUnmodifiedSince")]
		public void TestHeadObjectIfUnmodifiedSinceFailed()
		{
			TestId = 21;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestHeadObjectIfUnmodifiedSinceFailed";

			client.PutObject(bucketName, key, body: "bar");
			var response = client.HeadObject(bucketName, key, ifUnmodifiedSince: "Fri, 29 Oct 2100 19:43:31 GMT");
			Assert.Equal(3, response.ContentLength);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Header")]
		public void TestObjectResponseHeaders()
		{
			TestId = 30;
			var key = "TestObjectResponseHeaders";
			var client = GetClient();
			var bucketName = SetupObjects(new List<string> { key }, body: key);

			var response = client.GetObject(bucketName, key,
				responseCacheControl: "no-cache",
				responseContentDisposition: "bla",
				responseContentEncoding: "aaa",
				responseContentLanguage: "esperanto",
				responseContentType: "foo/bar",
				responseExpires: DateTime.UtcNow.ToString("R"));

			Assert.Equal("no-cache", response.Headers.CacheControl);
			Assert.Equal("bla", response.Headers.ContentDisposition);
			Assert.Equal("aaa", response.Headers.ContentEncoding);
			Assert.Equal("esperanto", response.Headers.ContentLanguage);
			Assert.Equal("foo/bar", response.Headers.ContentType);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Range")]
		public void TestMultipartObjectRange()
		{
			TestId = 31;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestMultipartObjectRange";

			var uploadData = MultipartUpload(client, bucketName, key, 5 * MainData.MB, 5 * MainData.MB);
			var response = client.GetObject(bucketName, key, partNumber: 1);
			Assert.Equal(uploadData.Body[..(5 * MainData.MB)], S3Utils.GetBody(response));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Get")]
		public void TestGetObjectIgnore()
		{
			TestId = 32;
			var key = "TestGetObjectIgnore";
			var client = GetClient();
			var bucketName = SetupObjects(new List<string> { key }, body: key);

			var response = client.GetObject(bucketName, key);
			Assert.Equal(key.Length, response.ContentLength);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "ERROR")]
		public void TestGetObjectAfterDelete()
		{
			TestId = 33;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAfterDelete";
			const string body = "testContent";

			client.PutObject(bucketName, key, body: body);
			var getResponse = client.GetObject(bucketName, key);
			Assert.Equal(body, S3Utils.GetBody(getResponse));
			Assert.Equal(body.Length, getResponse.ContentLength);

			client.DeleteObject(bucketName, key);

			var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key));
			Assert.Equal(HttpStatusCode.NotFound, GetStatus(e));
			Assert.Equal(MainData.NO_SUCH_KEY, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "ERROR")]
		public void TestGetObjectAfterDeleteVersioning()
		{
			TestId = 34;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectAfterDeleteVersioning";
			const string body = "testContent";

			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			client.PutObject(bucketName, key, body: body);

			var getResponse = client.GetObject(bucketName, key);
			Assert.Equal(body, S3Utils.GetBody(getResponse));
			Assert.Equal(body.Length, getResponse.ContentLength);

			client.DeleteObject(bucketName, key);

			var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key));
			Assert.Equal(HttpStatusCode.NotFound, GetStatus(e));
			Assert.Equal(MainData.NO_SUCH_KEY, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Versioning")]
		public void TestGetObjectDeleteMarker()
		{
			TestId = 35;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectDeleteMarker";
			const string body = "testContent";

			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			client.PutObject(bucketName, key, body: body);

			var getResponse = client.GetObject(bucketName, key);
			Assert.Equal(body, S3Utils.GetBody(getResponse));

			client.DeleteObject(bucketName, key);

			var listResponse = client.ListVersions(bucketName);
			var deleteMarkers = GetDeleteMarkers(listResponse.Versions);
			var versions = GetVersions(listResponse.Versions);
			Assert.Single(deleteMarkers);
			Assert.Single(versions);

			var deleteMarker = deleteMarkers[0];
			var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key, versionId: deleteMarker.VersionId));
			Assert.Equal(HttpStatusCode.MethodNotAllowed, GetStatus(e));
			Assert.Equal(MainData.METHOD_NOT_ALLOWED, GetErrorCode(e));

			var version = versions[0];
			var response = client.GetObject(bucketName, key, versionId: version.VersionId);
			Assert.Equal(body, S3Utils.GetBody(response));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "IfUnmodifiedSince")]
		public void TestGetObjectIfUnmodifiedSinceGood()
		{
			TestId = 8;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectIfUnmodifiedSinceGood";

			client.PutObject(bucketName, key, body: key);

			var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key, ifUnmodifiedSince: "Sat, 29 Oct 1994 19:43:31 GMT"));
			Assert.Equal(HttpStatusCode.PreconditionFailed, GetStatus(e));
			Assert.Equal(HttpStatusCode.PreconditionFailed.ToString(), GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "IfUnmodifiedSince")]
		public void TestGetObjectIfUnmodifiedSinceFailed()
		{
			TestId = 9;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectIfUnmodifiedSinceFailed";

			client.PutObject(bucketName, key, body: key);

			var response = client.GetObject(bucketName, key, ifUnmodifiedSince: "Fri, 29 Oct 2100 19:43:31 GMT");
			Assert.Equal(key, S3Utils.GetBody(response));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Range")]
		public void TestRangedRequestResponseCode()
		{
			TestId = 22;
			var key = "TestRangedRequestResponseCode";
			var content = "testcontent";

			var client = GetClient();
			var bucketName = GetNewBucket(client);

			client.PutObject(bucketName, key, body: content);
			var response = client.GetObject(bucketName, key, range: new ByteRange(4, 7));

			Assert.Equal(content.Substring(4, 4), S3Utils.GetBody(response));
			Assert.Equal("bytes 4-7/11", response.ContentRange);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Range")]
		public void TestRangedBigRequestResponseCode()
		{
			TestId = 23;
			var key = "TestRangedBigRequestResponseCode";
			var content = S3Utils.RandomTextToLong(8 * MainData.MB);

			var client = GetClient();
			var bucketName = GetNewBucket(client);

			client.PutObject(bucketName, key, body: content);
			var response = client.GetObject(bucketName, key, range: new ByteRange(3145728, 5242880));

			Assert.Equal(content.Substring(3145728, 5242880 - 3145728 + 1), S3Utils.GetBody(response));
			Assert.Equal("bytes 3145728-5242880/8388608", response.ContentRange);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Range")]
		public void TestRangedRequestSkipLeadingBytesResponseCode()
		{
			TestId = 24;
			var key = "TestRangedRequestSkipLeadingBytesResponseCode";
			var content = "testcontent";

			var client = GetClient();
			var bucketName = GetNewBucket(client);

			client.PutObject(bucketName, key, body: content);
			var response = client.GetObject(bucketName, key, range: new ByteRange("bytes=4-"));

			Assert.Equal(content[4..], S3Utils.GetBody(response));
			Assert.Equal("bytes 4-10/11", response.ContentRange);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Range")]
		public void TestRangedRequestReturnTrailingBytesResponseCode()
		{
			TestId = 25;
			var key = "TestRangedRequestReturnTrailingBytesResponseCode";
			var content = "testcontent";

			var client = GetClient();
			var bucketName = GetNewBucket(client);

			client.PutObject(bucketName, key, body: content);
			var response = client.GetObject(bucketName, key, range: new ByteRange("bytes=-7"));

			Assert.Equal(content.Substring(content.Length - 7, 7), S3Utils.GetBody(response));
			Assert.Equal("bytes 4-10/11", response.ContentRange);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Range")]
		public void TestRangedRequestInvalidRange()
		{
			TestId = 26;
			var key = "TestRangedRequestInvalidRange";
			var content = "testcontent";

			var client = GetClient();
			var bucketName = GetNewBucket(client);

			client.PutObject(bucketName, key, body: content);
			var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key, range: new ByteRange(40, 50)));
			Assert.Equal(HttpStatusCode.RequestedRangeNotSatisfiable, GetStatus(e));
			Assert.Equal(MainData.INVALID_RANGE, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Range")]
		public void TestRangedRequestEmptyObject()
		{
			TestId = 27;
			var key = "TestRangedRequestEmptyObject";
			var client = GetClient();
			var bucketName = GetNewBucket(client);

			client.PutObject(bucketName, key, body: "");
			var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key, range: new ByteRange(40, 50)));
			Assert.Equal(HttpStatusCode.RequestedRangeNotSatisfiable, GetStatus(e));
			Assert.Equal(MainData.INVALID_RANGE, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Get")]
		public void TestGetObjectMany()
		{
			TestId = 28;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestGetObjectMany";
			var data = S3Utils.RandomTextToLong(15 * 1024 * 1024);

			client.PutObject(bucketName, key, body: data);
			CheckContent(client, bucketName, key, data, loopCount: 100);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Get")]
		public void TestRangeObjectMany()
		{
			TestId = 29;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "TestRangeObjectMany";
			var data = S3Utils.RandomTextToLong(15 * 1024 * 1024);

			client.PutObject(bucketName, key, body: data);
			CheckContentUsingRandomRange(client, bucketName, key, data, 100);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "checksum")]
		[Trait(MainData.Explanation, "모든 체크섬 알고리즘으로 업로드한 오브젝트의 Range 다운로드 내용 확인")]
		public void TestRangeGetChecksum()
		{
			TestId = 36;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var data = S3Utils.RandomTextToLong(5 * 1024 * 1024);

			foreach (var checksum in CheckSum.AllAlgorithms)
			{
				var key = $"TestRangeGetChecksum/{checksum.Value}";
				var response = client.PutObject(bucketName, key, body: data, checksumAlgorithm: checksum);

				ChecksumCompare(checksum, data, response);
				CheckContentUsingRandomRange(client, bucketName, key, data, 50);
			}
		}

		/// <summary>10바이트(0123456789) 오브젝트를 하나 넣은 버킷을 만든다. TestId를 먼저 대입해야 한다.</summary>
		private string PutDigits(S3Client client, string key)
		{
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: Digits);
			return bucketName;
		}

		private const string Digits = "0123456789";

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "없는 버킷의 오브젝트를 조회하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectBucketNotExist()
		{
			TestId = 37;
			var client = GetClient();
			var bucketName = GetNewBucketName(false);

			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_BUCKET, () => client.GetObject(bucketName, "key"));
			// HEAD 는 본문이 없어 상태 코드만 온다
			AssertS3Error(HttpStatusCode.NotFound, null, () => client.HeadObject(bucketName, "key"));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "없는 오브젝트에 HeadObject를 하면 404인지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestHeadObjectNotExist()
		{
			TestId = 38;
			var client = GetClient();
			var bucketName = GetNewBucket(client);

			AssertS3Error(HttpStatusCode.NotFound, null, () => client.HeadObject(bucketName, "key"));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Access")]
		[Trait(MainData.Explanation, "권한이 없는 사용자와 익명 사용자의 조회가 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectAccessDenied()
		{
			TestId = 39;
			var key = "TestGetObjectAccessDenied";
			var client = GetClient();
			var bucketName = PutDigits(client, key);

			foreach (var otherClient in new[] { GetAltClient(), GetPublicClient() })
			{
				AssertS3Error(HttpStatusCode.Forbidden, MainData.ACCESS_DENIED, () => otherClient.GetObject(bucketName, key));
				// 목록 권한이 없으면 없는 키도 404 가 아니라 403 이다
				AssertS3Error(HttpStatusCode.Forbidden, MainData.ACCESS_DENIED,
					() => otherClient.GetObject(bucketName, "not_exist"));
				AssertS3Error(HttpStatusCode.Forbidden, null, () => otherClient.HeadObject(bucketName, key));
			}
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Range")]
		[Trait(MainData.Explanation, "해석할 수 없는 Range는 무시하고 전체를 200으로 돌려주는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestRangedRequestIgnored()
		{
			TestId = 40;
			var key = "TestRangedRequestIgnored";
			var client = GetClient();
			var bucketName = PutDigits(client, key);

			// 여러 구간, 잘못된 형식, 다른 단위, 뒤집힌 구간은 무시하고 전체를 200 으로 돌려준다
			foreach (var value in new[] { "bytes=0-1,3-4", "bytes=abc", "items=0-1", "bytes=5-2" })
			{
				var response = client.GetObject(bucketName, key, range: new ByteRange(value));
				Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);
				Assert.True(string.IsNullOrEmpty(response.ContentRange));
				Assert.Equal(Digits, GetBody(response));
			}
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Range")]
		[Trait(MainData.Explanation, "Range가 오브젝트 끝을 넘으면 잘라서 돌려주고, 범위 밖이면 416인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestRangedRequestBeyondEnd()
		{
			TestId = 41;
			var key = "TestRangedRequestBeyondEnd";
			var client = GetClient();
			var bucketName = PutDigits(client, key);

			// 끝이 크기를 넘으면 마지막 바이트까지로 잘린다
			var response = client.GetObject(bucketName, key, range: new ByteRange("bytes=5-100"));
			Assert.Equal(HttpStatusCode.PartialContent, response.HttpStatusCode);
			Assert.Equal("bytes 5-9/10", response.ContentRange);
			Assert.Equal("56789", GetBody(response));

			// 뒤에서부터의 길이가 크기를 넘으면 전체를 206 으로 돌려준다
			response = client.GetObject(bucketName, key, range: new ByteRange("bytes=-100"));
			Assert.Equal(HttpStatusCode.PartialContent, response.HttpStatusCode);
			Assert.Equal("bytes 0-9/10", response.ContentRange);
			Assert.Equal(Digits, GetBody(response));

			// 시작이 크기와 같거나, 뒤에서 0바이트를 요청하면 416
			foreach (var value in new[] { "bytes=10-20", "bytes=-0" })
				AssertS3Error(HttpStatusCode.RequestedRangeNotSatisfiable, MainData.INVALID_RANGE,
					() => client.GetObject(bucketName, key, range: new ByteRange(value)));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Range")]
		[Trait(MainData.Explanation, "HeadObject에 Range를 주면 206과 해당 구간 정보를 돌려주는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestHeadObjectRange()
		{
			TestId = 42;
			var key = "TestHeadObjectRange";
			var client = GetClient();
			var bucketName = PutDigits(client, key);

			var response = client.HeadObject(bucketName, key, range: "bytes=0-4");
			Assert.Equal(HttpStatusCode.PartialContent, response.HttpStatusCode);
			Assert.Equal(5, response.ContentLength);
			Assert.Equal("bytes 0-4/10", response.ContentRange);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "PartNumber")]
		[Trait(MainData.Explanation, "멀티파트가 아닌 오브젝트는 1번 파트가 전체이고 2번 파트는 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectPartNumber()
		{
			TestId = 43;
			var key = "TestGetObjectPartNumber";
			var client = GetClient();
			var bucketName = PutDigits(client, key);

			// 멀티파트가 아닌 오브젝트는 1번 파트가 전체다
			var response = client.GetObject(bucketName, key, partNumber: 1);
			Assert.Equal(HttpStatusCode.PartialContent, response.HttpStatusCode);
			Assert.Equal("bytes 0-9/10", response.ContentRange);
			Assert.Null(response.PartsCount);
			Assert.Equal(Digits, GetBody(response));

			var headResponse = client.HeadObject(bucketName, key, partNumber: 1);
			Assert.Equal(HttpStatusCode.PartialContent, headResponse.HttpStatusCode);
			Assert.Equal(10, headResponse.ContentLength);

			AssertS3Error(HttpStatusCode.RequestedRangeNotSatisfiable, MainData.INVALID_PART_NUMBER,
				() => client.GetObject(bucketName, key, partNumber: 2));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "PartNumber")]
		[Trait(MainData.Explanation, "Range와 함께 쓴 partNumber는 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectPartNumberInvalid()
		{
			TestId = 44;
			var key = "TestGetObjectPartNumberInvalid";
			var client = GetClient();
			var bucketName = PutDigits(client, key);

			// 파트 번호는 1~10000 이지만, .NET SDK가 범위를 벗어난 값(0, 10001)을 요청 전에 ArgumentException으로 막아 보낼 수 없다
			// Range 와 partNumber 는 함께 쓸 수 없다
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_REQUEST,
				() => client.GetObject(bucketName, key, partNumber: 1, range: new ByteRange("bytes=0-1")));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Version")]
		[Trait(MainData.Explanation, "버저닝을 쓰지 않는 버킷에서 null 버전은 조회되고 잘못된 버전 ID는 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectVersionIdUnversioned()
		{
			TestId = 45;
			var key = "TestGetObjectVersionIdUnversioned";
			var client = GetClient();
			var bucketName = PutDigits(client, key);

			// 버저닝을 쓰지 않는 버킷의 오브젝트는 null 버전이다
			Assert.Equal(Digits, GetBody(client.GetObject(bucketName, key, versionId: "null")));
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_ARGUMENT,
				() => client.GetObject(bucketName, key, versionId: "invalid"));
			AssertS3Error(HttpStatusCode.BadRequest, null, () => client.HeadObject(bucketName, key, versionId: "invalid"));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Version")]
		[Trait(MainData.Explanation, "버저닝을 켠 뒤에 만든 오브젝트에는 null 버전이 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectNullVersionNotExist()
		{
			TestId = 46;
			var key = "TestGetObjectNullVersionNotExist";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			client.PutObject(bucketName, key, body: "content");

			// 버저닝을 켠 뒤에 만든 오브젝트에는 null 버전이 없다
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_VERSION,
				() => client.GetObject(bucketName, key, versionId: "null"));
			AssertS3Error(HttpStatusCode.NotFound, null, () => client.HeadObject(bucketName, key, versionId: "null"));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Header")]
		[Trait(MainData.Explanation, "익명 요청에 response-* 재정의를 쓰면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestGetObjectResponseHeadersAnonymous()
		{
			TestId = 47;
			var key = "TestGetObjectResponseHeadersAnonymous";
			var client = GetClient();
			var bucketName = PutDigits(client, key);

			// 익명 요청에는 response-* 재정의를 쓸 수 없다
			// .NET SDK는 익명 자격 증명에 response-* 재정의를 주면 요청 전에 NullReferenceException이 나므로 서명 없는 HTTP 요청으로 보낸다
			using var response = GetObject(GetURL(bucketName, key) + "?response-content-type=text/html");
			Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
			Assert.Equal(MainData.INVALID_REQUEST, GetResponseErrorCode(response.Content.ReadAsStream()));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Header")]
		[Trait(MainData.Explanation, "HeadObject에서도 response-* 재정의가 적용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestHeadObjectResponseHeaders()
		{
			TestId = 48;
			var key = "TestHeadObjectResponseHeaders";
			var client = GetClient();
			var bucketName = PutDigits(client, key);

			var response = client.HeadObject(bucketName, key,
				responseContentType: "text/html",
				responseContentDisposition: "inline",
				responseCacheControl: "max-age=1",
				responseContentEncoding: "identity",
				responseContentLanguage: "en");
			Assert.Equal("text/html", response.Headers.ContentType);
			Assert.Equal("inline", response.Headers.ContentDisposition);
			Assert.Equal("max-age=1", response.Headers.CacheControl);
			Assert.Equal("identity", response.Headers.ContentEncoding);
			Assert.Equal("en", response.ContentLanguage);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Header")]
		[Trait(MainData.Explanation, "아무 설정 없이 올린 오브젝트의 기본 응답 헤더 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectDefaultHeaders()
		{
			TestId = 49;
			var key = "TestGetObjectDefaultHeaders";
			var client = GetClient();
			var bucketName = PutDigits(client, key);
			var eTag = "\"781e5e245d69b566979b86e28d23f2c7\"";

			// 기본 Content-Type(binary/octet-stream)은 .NET SDK가 PutObject에 항상 Content-Type을 붙여 보내므로 확인할 수 없다
			using (var response = client.GetObject(bucketName, key))
			{
				Assert.Equal("bytes", response.AcceptRanges);
				Assert.Equal(10, response.ContentLength);
				Assert.Equal(eTag, response.ETag);
				Assert.NotNull(response.LastModified);
			}

			var headResponse = client.HeadObject(bucketName, key);
			Assert.Equal("bytes", headResponse.AcceptRanges);
			Assert.Equal(10, headResponse.ContentLength);
			Assert.Equal(eTag, headResponse.ETag);
			Assert.NotNull(headResponse.LastModified);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "IfMatch")]
		[Trait(MainData.Explanation, "If-Match: * 는 통과하고 If-None-Match: * 는 304인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectIfMatchWildcard()
		{
			TestId = 50;
			var key = "TestGetObjectIfMatchWildcard";
			var client = GetClient();
			var bucketName = PutDigits(client, key);

			// If-Match: * 는 오브젝트가 있으면 통과, If-None-Match: * 는 304
			Assert.Equal(Digits, GetBody(client.GetObject(bucketName, key, ifMatch: "*")));
			AssertS3Error(HttpStatusCode.NotModified, null, () => client.GetObject(bucketName, key, ifNoneMatch: "*"));
		}

		/// <summary>partNumber 테스트용 멀티파트 파트 크기: 5MB, 5MB, 1MB 로 고르지 않게 나눈다</summary>
		private static readonly int[] PartSizes = [5 * MainData.MB, 5 * MainData.MB, MainData.MB];
		private const int PartTotal = 11 * MainData.MB;

		private static int PartStart(int partNumber)
		{
			var start = 0;
			for (var i = 0; i < partNumber - 1; i++) start += PartSizes[i];
			return start;
		}

		/// <summary>partNumber 번 파트의 "bytes 시작-끝/전체"</summary>
		private static string PartContentRange(int partNumber)
		{
			var start = PartStart(partNumber);
			return $"bytes {start}-{start + PartSizes[partNumber - 1] - 1}/{PartTotal}";
		}

		private static string PartBody(string body, int partNumber)
			=> body.Substring(PartStart(partNumber), PartSizes[partNumber - 1]);

		private static SSECustomerKey PartNumberSseC() => new()
		{
			Method = ServerSideEncryptionCustomerMethod.AES256,
			ProvidedKey = "pO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs=",
			MD5 = "DWygnHRtgiJ77HCm+1rvHw==",
		};

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "PartNumber")]
		[Trait(MainData.Explanation, "멀티파트 오브젝트를 partNumber로 받으면 파트마다 206, Content-Range, 파트 수, 전체 ETag가 오고 없는 파트는 416인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectPartNumberMultipart()
		{
			TestId = 51;
			var key = "TestGetObjectPartNumberMultipart";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var uploadData = MultipartUpload(client, bucketName, key, PartTotal, 5 * MainData.MB);
			var eTag = client.HeadObject(bucketName, key).ETag;

			// 파트마다 그 파트만 206 으로 오고, ETag 는 오브젝트 전체 ETag, 파트 수는 3 이다
			for (var partNumber = 1; partNumber <= PartSizes.Length; partNumber++)
			{
				var response = client.GetObject(bucketName, key, partNumber: partNumber);
				Assert.Equal(HttpStatusCode.PartialContent, response.HttpStatusCode);
				Assert.Equal(PartContentRange(partNumber), response.ContentRange);
				Assert.Equal(PartSizes[partNumber - 1], response.ContentLength);
				Assert.Equal(PartSizes.Length, response.PartsCount);
				Assert.Equal(eTag, response.ETag);
				Assert.Equal(PartBody(uploadData.Body, partNumber), GetBody(response));

				var head = client.HeadObject(bucketName, key, partNumber: partNumber);
				Assert.Equal(HttpStatusCode.PartialContent, head.HttpStatusCode);
				Assert.Equal(PartContentRange(partNumber), head.ContentRange);
				Assert.Equal(PartSizes[partNumber - 1], head.ContentLength);
				Assert.Equal(PartSizes.Length, head.PartsCount);
				Assert.Equal(eTag, head.ETag);
			}

			// 파트 수를 넘는 번호는 416 InvalidPartNumber
			AssertS3Error(HttpStatusCode.RequestedRangeNotSatisfiable, MainData.INVALID_PART_NUMBER,
				() => client.GetObject(bucketName, key, partNumber: 4));
			AssertS3Error(HttpStatusCode.RequestedRangeNotSatisfiable, null,
				() => client.HeadObject(bucketName, key, partNumber: 4));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "PartNumber")]
		[Trait(MainData.Explanation, "versionId와 partNumber를 함께 주면 그 버전의 파트를 받고, 최신 버전(단일 PUT)은 2번 파트가 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectPartNumberVersionId()
		{
			TestId = 52;
			var key = "TestGetObjectPartNumberVersionId";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);

			// 이전 버전은 멀티파트, 최신 버전은 단일 PUT
			var uploadData = MultipartUpload(client, bucketName, key, PartTotal, 5 * MainData.MB);
			var oldVersionId = client.HeadObject(bucketName, key).VersionId;
			var newVersionId = client.PutObject(bucketName, key, body: Digits).VersionId;

			// versionId 를 주면 그 버전의 파트를 받는다
			var response = client.GetObject(bucketName, key, versionId: oldVersionId, partNumber: 2);
			Assert.Equal(HttpStatusCode.PartialContent, response.HttpStatusCode);
			Assert.Equal(oldVersionId, response.VersionId);
			Assert.Equal(PartContentRange(2), response.ContentRange);
			Assert.Equal(PartSizes.Length, response.PartsCount);
			Assert.Equal(PartBody(uploadData.Body, 2), GetBody(response));

			var head = client.HeadObject(bucketName, key, versionId: oldVersionId, partNumber: 3);
			Assert.Equal(oldVersionId, head.VersionId);
			Assert.Equal(PartSizes[2], head.ContentLength);
			Assert.Equal(PartSizes.Length, head.PartsCount);

			// versionId 가 없으면 최신 버전(단일 PUT)이라 1번 파트가 전체이고 2번은 없다
			var latest = client.GetObject(bucketName, key, partNumber: 1);
			Assert.Equal(newVersionId, latest.VersionId);
			Assert.Equal("bytes 0-9/10", latest.ContentRange);
			Assert.Null(latest.PartsCount);
			Assert.Equal(Digits, GetBody(latest));
			AssertS3Error(HttpStatusCode.RequestedRangeNotSatisfiable, MainData.INVALID_PART_NUMBER,
				() => client.GetObject(bucketName, key, partNumber: 2));
			AssertS3Error(HttpStatusCode.RequestedRangeNotSatisfiable, MainData.INVALID_PART_NUMBER,
				() => client.GetObject(bucketName, key, versionId: newVersionId, partNumber: 2));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "PartNumber")]
		[Trait(MainData.Explanation, "SSE-C 멀티파트 오브젝트를 키와 partNumber로 받을 수 있고, 키가 없으면 400인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectPartNumberSseC()
		{
			TestId = 53;
			var key = "TestGetObjectPartNumberSseC";
			var client = GetClientHttps();
			var bucketName = GetNewBucket(client);
			UnblockSseC(bucketName);
			var sseC = PartNumberSseC();
			var uploadData = S3Utils.SetupMultipartUpload(client, bucketName, key, PartTotal, sseCustomerKey: sseC);
			client.CompleteMultipartUpload(bucketName, key, uploadData.UploadId, uploadData.Parts);

			// 키를 주면 그 파트를 복호화해 받는다
			var response = client.GetObject(bucketName, key, sseCustomerKey: sseC, partNumber: 2);
			Assert.Equal(HttpStatusCode.PartialContent, response.HttpStatusCode);
			Assert.Equal(PartContentRange(2), response.ContentRange);
			Assert.Equal(PartSizes.Length, response.PartsCount);
			Assert.Equal(sseC.MD5, response.ServerSideEncryptionCustomerProvidedKeyMD5);
			Assert.Equal(PartBody(uploadData.Body, 2), GetBody(response));

			var head = client.HeadObject(bucketName, key, sseCustomerKey: sseC, partNumber: 3);
			Assert.Equal(PartSizes[2], head.ContentLength);
			Assert.Equal(PartSizes.Length, head.PartsCount);

			// 키가 없으면 partNumber 로도 받을 수 없다
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_REQUEST,
				() => client.GetObject(bucketName, key, partNumber: 2));
			AssertS3Error(HttpStatusCode.BadRequest, null, () => client.HeadObject(bucketName, key, partNumber: 2));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "PartNumber")]
		[Trait(MainData.Explanation, "partNumber 요청의 If-Match/If-None-Match는 파트 ETag가 아니라 오브젝트 전체 ETag와 비교하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectPartNumberConditional()
		{
			TestId = 54;
			var key = "TestGetObjectPartNumberConditional";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var uploadData = MultipartUpload(client, bucketName, key, PartTotal, 5 * MainData.MB);
			var eTag = client.HeadObject(bucketName, key).ETag;
			var partETag = uploadData.Parts[1].ETag;
			var part2 = PartBody(uploadData.Body, 2);

			// 조건은 파트 ETag 가 아니라 오브젝트 전체 ETag 와 비교한다
			var response = client.GetObject(bucketName, key, ifMatch: eTag, partNumber: 2);
			Assert.Equal(HttpStatusCode.PartialContent, response.HttpStatusCode);
			Assert.Equal(part2, GetBody(response));
			AssertS3Error(HttpStatusCode.PreconditionFailed, MainData.PRECONDITION_FAILED,
				() => client.GetObject(bucketName, key, ifMatch: partETag, partNumber: 2));

			AssertS3Error(HttpStatusCode.NotModified, null,
				() => client.GetObject(bucketName, key, ifNoneMatch: eTag, partNumber: 2));
			Assert.Equal(part2, GetBody(client.GetObject(bucketName, key, ifNoneMatch: partETag, partNumber: 2)));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "checksum")]
		[Trait(MainData.Explanation, "단일 PUT 오브젝트를 체크섬 모드로 GET 하면 저장한 체크섬과 FULL_OBJECT 타입이 오고, 모드가 없으면 체크섬 헤더가 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectChecksumMode()
		{
			TestId = 55;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var data = S3Utils.RandomTextToLong(MainData.KB);

			foreach (var checksum in CheckSum.AllAlgorithms)
			{
				var key = $"TestGetObjectChecksumMode/{checksum.Value}";
				client.PutObject(bucketName, key, body: data, checksumAlgorithm: checksum);

				// 체크섬 모드를 켜면 저장한 체크섬과 FULL_OBJECT 타입이 온다
				var response = client.GetObject(bucketName, key, checksumMode: ChecksumMode.ENABLED);
				Assert.Equal(CheckSum.CalculateChecksum(checksum, data), CheckSum.GetChecksum(response, checksum));
				Assert.Equal(ChecksumType.FULL_OBJECT, response.ChecksumType);
				Assert.Equal(data, GetBody(response));

				// 체크섬 모드가 없으면 체크섬 헤더가 오지 않는다
				var plain = client.GetObject(bucketName, key);
				Assert.Null(CheckSum.GetChecksum(plain, checksum));
				Assert.Null(plain.ChecksumType);
				Assert.Equal(data, GetBody(plain));
			}
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "checksum")]
		[Trait(MainData.Explanation, "Range GET 에는 체크섬 모드를 켜도 오브젝트 체크섬이 오지 않는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectChecksumModeRange()
		{
			TestId = 56;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var data = S3Utils.RandomTextToLong(MainData.KB);

			foreach (var checksum in new[] { ChecksumAlgorithm.CRC32, ChecksumAlgorithm.CRC64NVME, ChecksumAlgorithm.SHA256 })
			{
				var key = $"TestGetObjectChecksumModeRange/{checksum.Value}";
				client.PutObject(bucketName, key, body: data, checksumAlgorithm: checksum);

				// Range 로 일부만 받으면 체크섬 모드를 켜도 오브젝트 체크섬을 주지 않는다
				var response = client.GetObject(bucketName, key, range: new ByteRange(0, 99), checksumMode: ChecksumMode.ENABLED);
				Assert.Equal(HttpStatusCode.PartialContent, response.HttpStatusCode);
				Assert.Null(CheckSum.GetChecksum(response, checksum));
				Assert.Null(response.ChecksumType);
				Assert.Equal(data[..100], GetBody(response));
			}
		}

		/// <summary>PartSizes 3파트를 CRC32 COMPOSITE 또는 CRC64NVME FULL_OBJECT 로 올리고 완료한다.</summary>
		private static (string Body, string Checksum, List<string> PartChecksums) UploadChecksumParts(S3Client client,
			string bucketName, string key, ChecksumType checksumType)
		{
			var composite = checksumType == ChecksumType.COMPOSITE;
			var algorithm = composite ? ChecksumAlgorithm.CRC32 : ChecksumAlgorithm.CRC64NVME;
			var uploadId = client.InitiateMultipartUpload(bucketName, key, checksumAlgorithm: algorithm, checksumType: checksumType).UploadId;
			var body = new System.Text.StringBuilder();
			var parts = new List<PartETag>();
			var partChecksums = new List<string>();
			for (var index = 0; index < PartSizes.Length; index++)
			{
				var partNumber = index + 1;
				var data = S3Utils.RandomTextToLong(PartSizes[index]);
				body.Append(data);
				var response = client.UploadPart(bucketName, key, uploadId, data, partNumber, checksumAlgorithm: algorithm);
				var partChecksum = composite ? response.ChecksumCRC32 : response.ChecksumCRC64NVME;
				partChecksums.Add(partChecksum);
				var part = new PartETag(partNumber, response.ETag);
				if (composite) part.ChecksumCRC32 = partChecksum;
				parts.Add(part);
			}
			var complete = client.CompleteMultipartUpload(bucketName, key, uploadId, parts, checksumType: checksumType);
			return (body.ToString(), composite ? complete.ChecksumCRC32 : complete.ChecksumCRC64NVME, partChecksums);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "checksum")]
		[Trait(MainData.Explanation, "COMPOSITE 멀티파트는 GET 에 체크섬-파트수, partNumber GET 에 파트 체크섬이 오고, FULL_OBJECT 는 partNumber GET 에 체크섬이 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectChecksumModeMultipart()
		{
			TestId = 57;
			var client = GetClient();
			var bucketName = GetNewBucket(client);

			// COMPOSITE 는 전체 GET 에 "체크섬-파트수", partNumber GET 에 그 파트의 체크섬이 온다
			var composite = UploadChecksumParts(client, bucketName, "composite", ChecksumType.COMPOSITE);
			var response = client.GetObject(bucketName, "composite", checksumMode: ChecksumMode.ENABLED);
			Assert.Equal(composite.Checksum, response.ChecksumCRC32);
			Assert.EndsWith($"-{PartSizes.Length}", composite.Checksum);
			Assert.Equal(ChecksumType.COMPOSITE, response.ChecksumType);
			Assert.Equal(composite.Body, GetBody(response));
			for (var partNumber = 1; partNumber <= PartSizes.Length; partNumber++)
			{
				var part = client.GetObject(bucketName, "composite", partNumber: partNumber, checksumMode: ChecksumMode.ENABLED);
				Assert.Equal(composite.PartChecksums[partNumber - 1], part.ChecksumCRC32);
				Assert.Equal(ChecksumType.COMPOSITE, part.ChecksumType);
				Assert.Equal(PartBody(composite.Body, partNumber), GetBody(part));
			}

			// FULL_OBJECT 는 전체 GET 에 결합한 체크섬이 오고, partNumber GET 에는 체크섬이 없다
			var fullObject = UploadChecksumParts(client, bucketName, "full-object", ChecksumType.FULL_OBJECT);
			response = client.GetObject(bucketName, "full-object", checksumMode: ChecksumMode.ENABLED);
			Assert.Equal(fullObject.Checksum, response.ChecksumCRC64NVME);
			Assert.Equal(ChecksumType.FULL_OBJECT, response.ChecksumType);
			Assert.Equal(fullObject.Body, GetBody(response));
			var part2 = client.GetObject(bucketName, "full-object", partNumber: 2, checksumMode: ChecksumMode.ENABLED);
			Assert.Null(part2.ChecksumCRC64NVME);
			Assert.Equal(PartBody(fullObject.Body, 2), GetBody(part2));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Range")]
		[Trait(MainData.Explanation, "Range 와 If-Match/If-None-Match/If-Modified-Since/If-Unmodified-Since 를 함께 주면 통과는 206, 실패는 412·304인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectRangeConditional()
		{
			TestId = 58;
			var key = "TestGetObjectRangeConditional";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: Digits);
			var head = client.HeadObject(bucketName, key);
			var eTag = head.ETag;
			var lastModified = head.LastModified.Value.ToUniversalTime();
			var before = lastModified.AddDays(-1);
			var range = new ByteRange(0, 4);

			// 조건을 통과하면 Range 대로 206 이다
			foreach (var response in new[]
			{
				client.GetObject(bucketName, key, range: range, ifMatch: eTag),
				client.GetObject(bucketName, key, range: range, ifNoneMatch: "\"wrong\""),
				client.GetObject(bucketName, key, range: range, ifModifiedSinceDateTime: before),
				client.GetObject(bucketName, key, range: range, ifUnmodifiedSinceDateTime: lastModified),
			})
			{
				Assert.Equal(HttpStatusCode.PartialContent, response.HttpStatusCode);
				Assert.Equal("bytes 0-4/10", response.ContentRange);
				Assert.Equal("01234", GetBody(response));
			}

			// 조건에 걸리면 Range 와 상관없이 412·304 다
			AssertS3Error(HttpStatusCode.PreconditionFailed, MainData.PRECONDITION_FAILED,
				() => client.GetObject(bucketName, key, range: range, ifMatch: "\"wrong\""));
			AssertS3Error(HttpStatusCode.PreconditionFailed, MainData.PRECONDITION_FAILED,
				() => client.GetObject(bucketName, key, range: range, ifUnmodifiedSinceDateTime: before));
			AssertS3Error(HttpStatusCode.NotModified, null,
				() => client.GetObject(bucketName, key, range: range, ifNoneMatch: eTag));
			AssertS3Error(HttpStatusCode.NotModified, null,
				() => client.GetObject(bucketName, key, range: range, ifModifiedSinceDateTime: lastModified));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "IfModifiedSince")]
		[Trait(MainData.Explanation, "미래 날짜의 If-Modified-Since 와 날짜 형식이 아닌 If-Modified-Since·If-Unmodified-Since 는 무시하고 200인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectIfModifiedSinceIgnored()
		{
			TestId = 59;
			var key = "TestGetObjectIfModifiedSinceIgnored";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: Digits);
			var future = DateTime.UtcNow.AddDays(1);

			// 미래 날짜의 If-Modified-Since 는 무시하고 200 으로 준다
			var response = client.GetObject(bucketName, key, ifModifiedSinceDateTime: future);
			Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);
			Assert.Equal(Digits, GetBody(response));
			var head = client.HeadObject(bucketName, key, ifModifiedSinceDateTime: future);
			Assert.Equal(HttpStatusCode.OK, head.HttpStatusCode);

			// 날짜 형식이 아닌 If-Modified-Since·If-Unmodified-Since 도 무시한다
			foreach (var header in new[] { "If-Modified-Since", "If-Unmodified-Since" })
			{
				response = client.GetObject(bucketName, key, headerList: [new(header, "invalid-date")]);
				Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);
				Assert.Equal(Digits, GetBody(response));
			}
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Lock")]
		[Trait(MainData.Explanation, "GET 응답에 보존 모드·보존 기한·법적 보존 상태 헤더가 오고, 잠금이 없으면 헤더가 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectObjectLockHeaders()
		{
			TestId = 60;
			var key = "TestGetObjectObjectLockHeaders";
			var client = GetClient();
			var bucketName = GetNewBucketName();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var versionId = client.PutObject(bucketName, key, body: Digits).VersionId;

			// 잠금을 걸지 않은 오브젝트는 잠금 헤더가 없다
			var plain = client.GetObject(bucketName, key);
			Assert.Null(plain.ObjectLockMode);
			Assert.Null(plain.ObjectLockRetainUntilDate);
			Assert.Null(plain.ObjectLockLegalHoldStatus);
			Assert.Equal(Digits, GetBody(plain));

			var retainUntil = new DateTime(2030, 2, 1, 0, 0, 0, DateTimeKind.Utc);
			try
			{
				client.PutObjectRetention(bucketName, key,
					new ObjectLockRetention() { Mode = ObjectLockRetentionMode.Governance, RetainUntilDate = retainUntil });
				client.PutObjectLegalHold(bucketName, key, new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.On });

				// GET 응답에 보존 모드·보존 기한·법적 보존 상태가 온다
				var response = client.GetObject(bucketName, key);
				Assert.Equal(ObjectLockMode.Governance, response.ObjectLockMode);
				Assert.Equal(retainUntil, response.ObjectLockRetainUntilDate.Value.ToUniversalTime());
				Assert.Equal(ObjectLockLegalHoldStatus.On, response.ObjectLockLegalHoldStatus);
				Assert.Equal(Digits, GetBody(response));
			}
			finally
			{
				client.PutObjectLegalHold(bucketName, key, new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.Off });
				client.DeleteObject(bucketName, key, versionId: versionId, bypassGovernanceRetention: true);
			}
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "최신 버전이 삭제 마커면 GET·HEAD 404, 마커 버전 지정은 405 이고, 이전 버전은 그대로 받는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectDeleteMarkerHeaders()
		{
			TestId = 61;
			var key = "TestGetObjectDeleteMarkerHeaders";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var versionId = client.PutObject(bucketName, key, body: Digits).VersionId;
			var markerId = client.DeleteObject(bucketName, key).VersionId;
			Assert.NotNull(markerId);

			// .NET SDK 는 오류 응답의 헤더를 주지 않아 x-amz-delete-marker·x-amz-version-id 는 확인하지 않는다
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_KEY, () => client.GetObject(bucketName, key));
			AssertS3Error(HttpStatusCode.NotFound, null, () => client.HeadObject(bucketName, key));
			AssertS3Error(HttpStatusCode.MethodNotAllowed, MainData.METHOD_NOT_ALLOWED,
				() => client.GetObject(bucketName, key, versionId: markerId));
			AssertS3Error(HttpStatusCode.MethodNotAllowed, null, () => client.HeadObject(bucketName, key, versionId: markerId));

			// 이전 버전은 버전 ID 로 그대로 받고 삭제 마커 헤더가 없다
			var response = client.GetObject(bucketName, key, versionId: versionId);
			Assert.Equal(versionId, response.VersionId);
			Assert.NotEqual("true", response.DeleteMarker);
			Assert.Equal(Digits, GetBody(response));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Header")]
		[Trait(MainData.Explanation, "올릴 때 지정한 Content-Type·Disposition·Cache-Control·Language·Expires·website-redirect 가 GET·HEAD 에 오고, response-* 가 저장된 값을 덮어쓰는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectStoredHeaders()
		{
			TestId = 62;
			var key = "TestGetObjectStoredHeaders";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: Digits, contentType: "text/plain", websiteRedirectLocation: "/redirect",
				headerList:
				[
					new("Content-Disposition", "attachment; filename=\"digits.txt\""),
					new("Cache-Control", "no-cache"),
					new("Content-Language", "ko"),
					new("Expires", "Thu, 01 Jan 2037 00:00:00 GMT"),
				]);

			// 올릴 때 지정한 헤더가 GET·HEAD 에 그대로 온다
			var response = client.GetObject(bucketName, key);
			Assert.Equal("text/plain", response.Headers.ContentType);
			Assert.Equal("attachment; filename=\"digits.txt\"", response.Headers.ContentDisposition);
			Assert.Equal("no-cache", response.Headers.CacheControl);
			Assert.Equal("ko", response.ContentLanguage);
			Assert.Equal("Thu, 01 Jan 2037 00:00:00 GMT", response.ExpiresString);
			Assert.Equal("/redirect", response.WebsiteRedirectLocation);
			Assert.Equal(Digits, GetBody(response));

			var head = client.HeadObject(bucketName, key);
			Assert.Equal("text/plain", head.Headers.ContentType);
			Assert.Equal("attachment; filename=\"digits.txt\"", head.Headers.ContentDisposition);
			Assert.Equal("no-cache", head.Headers.CacheControl);
			Assert.Equal("ko", head.ContentLanguage);
			Assert.Equal("Thu, 01 Jan 2037 00:00:00 GMT", head.ExpiresString);
			Assert.Equal("/redirect", head.WebsiteRedirectLocation);

			// response-* 는 저장된 값을 덮어쓰고, 나머지 저장된 헤더는 그대로 온다
			var overridden = client.GetObject(bucketName, key, responseContentType: "application/json",
				responseContentDisposition: "inline", responseCacheControl: "max-age=60", responseContentLanguage: "en",
				responseExpires: "Fri, 01 Jan 2038 00:00:00 GMT");
			Assert.Equal("application/json", overridden.Headers.ContentType);
			Assert.Equal("inline", overridden.Headers.ContentDisposition);
			Assert.Equal("max-age=60", overridden.Headers.CacheControl);
			Assert.Equal("en", overridden.ContentLanguage);
			Assert.Equal("Fri, 01 Jan 2038 00:00:00 GMT", overridden.ExpiresString);
			Assert.Equal("/redirect", overridden.WebsiteRedirectLocation);
			Assert.Equal(Digits, GetBody(overridden));
		}

		private static string HeaderValue(System.Net.Http.HttpResponseMessage response, string name)
			=> response.Headers.TryGetValues(name, out var values) || response.Content.Headers.TryGetValues(name, out values)
				? string.Join(",", values) : null;

		private static string ErrorCode(string body)
		{
			var match = System.Text.RegularExpressions.Regex.Match(body, "<Code>(.*?)</Code>");
			return match.Success ? match.Groups[1].Value : null;
		}

		private static string ReadString(System.Net.Http.HttpResponseMessage response)
			=> response.Content.ReadAsStringAsync().GetAwaiter().GetResult();

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Presigned")]
		[Trait(MainData.Explanation, "presigned GET URL 에는 response-* 를 쓸 수 있고, versionId 를 넣어 서명하면 그 버전을 받는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectPresignedResponseHeaders()
		{
			TestId = 63;
			var key = "TestGetObjectPresignedResponseHeaders";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var oldVersionId = client.PutObject(bucketName, key, body: "old").VersionId;
			client.PutObject(bucketName, key, body: Digits);
			var expires = DateTime.UtcNow.AddMinutes(10);

			// 서명한 URL 에는 response-* 를 쓸 수 있다(익명 요청은 400)
			var url = client.GeneratePresignedURL(bucketName, key, expires, HttpVerb.GET,
				responseHeaders: new ResponseHeaderOverrides() { ContentType = "text/html", ContentDisposition = "inline" });
			using (var response = GetObject(url))
			{
				var body = ReadString(response);
				Assert.True(HttpStatusCode.OK == response.StatusCode, body);
				Assert.Equal("text/html", HeaderValue(response, "Content-Type"));
				Assert.Equal("inline", HeaderValue(response, "Content-Disposition"));
				Assert.Equal(Digits, body);
			}

			// versionId 를 넣어 서명하면 그 버전을 받는다
			url = client.GeneratePresignedURL(bucketName, key, expires, HttpVerb.GET, versionId: oldVersionId,
				responseHeaders: new ResponseHeaderOverrides() { ContentType = "text/html" });
			using (var response = GetObject(url))
			{
				var body = ReadString(response);
				Assert.True(HttpStatusCode.OK == response.StatusCode, body);
				Assert.Equal(oldVersionId, HeaderValue(response, "x-amz-version-id"));
				Assert.Equal("text/html", HeaderValue(response, "Content-Type"));
				Assert.Equal("old", body);
			}
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Presigned")]
		[Trait(MainData.Explanation, "presigned GET URL 의 서명을 바꾸거나 다른 키에 쓰면 403 SignatureDoesNotMatch, 만료되면 403 AccessDenied인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectPresignedInvalid()
		{
			TestId = 64;
			var key = "TestGetObjectPresignedInvalid";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: Digits);
			client.PutObject(bucketName, "other", body: Digits);
			var url = client.GeneratePresignedURL(bucketName, key, DateTime.UtcNow.AddMinutes(10), HttpVerb.GET);
			using (var response = GetObject(url)) Assert.Equal(Digits, ReadString(response));

			// 서명을 바꾸면 403 SignatureDoesNotMatch, 같은 서명으로 다른 키를 받아도 403 SignatureDoesNotMatch
			var signature = System.Text.RegularExpressions.Regex.Match(url, "X-Amz-Signature=([0-9a-f]+)").Groups[1].Value;
			var tampered = signature[..^1] + (signature.EndsWith('0') ? "1" : "0");
			foreach (var target in new[] { url.Replace(signature, tampered), url.Replace($"/{key}?", "/other?") })
			{
				using var response = GetObject(target);
				var body = ReadString(response);
				Assert.True(HttpStatusCode.Forbidden == response.StatusCode, body);
				Assert.Equal(MainData.SIGNATURE_DOES_NOT_MATCH, ErrorCode(body));
			}

			// 만료된 URL 은 403 AccessDenied
			var expired = client.GeneratePresignedURL(bucketName, key, DateTime.UtcNow.AddSeconds(1), HttpVerb.GET);
			Delay(3000);
			using (var response = GetObject(expired))
			{
				var body = ReadString(response);
				Assert.True(HttpStatusCode.Forbidden == response.StatusCode, body);
				Assert.Equal(MainData.ACCESS_DENIED, ErrorCode(body));
			}
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Versioning")]
		[Trait(MainData.Explanation, "versionId 와 If-Match/If-None-Match 를 함께 주면 최신 버전이 아니라 그 버전의 ETag 와 비교하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectConditionalVersionId()
		{
			TestId = 65;
			var key = "TestGetObjectConditionalVersionId";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var old = client.PutObject(bucketName, key, body: "old");
			var latestETag = client.PutObject(bucketName, key, body: Digits).ETag;

			// versionId 를 주면 그 버전의 ETag 와 비교한다
			Assert.Equal("old", GetBody(client.GetObject(bucketName, key, versionId: old.VersionId, ifMatch: old.ETag)));
			AssertS3Error(HttpStatusCode.PreconditionFailed, MainData.PRECONDITION_FAILED,
				() => client.GetObject(bucketName, key, versionId: old.VersionId, ifMatch: latestETag));
			AssertS3Error(HttpStatusCode.NotModified, null,
				() => client.GetObject(bucketName, key, versionId: old.VersionId, ifNoneMatch: old.ETag));
			Assert.Equal("old", GetBody(client.GetObject(bucketName, key, versionId: old.VersionId, ifNoneMatch: latestETag)));

			// versionId 가 없으면 최신 버전의 ETag 와 비교한다
			AssertS3Error(HttpStatusCode.PreconditionFailed, MainData.PRECONDITION_FAILED,
				() => client.GetObject(bucketName, key, ifMatch: old.ETag));
			Assert.Equal(Digits, GetBody(client.GetObject(bucketName, key, ifMatch: latestETag)));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Multipart")]
		[Trait(MainData.Explanation, "같은 키의 멀티파트 업로드가 끝나지 않았으면 기존 오브젝트를 받고, 업로드만 있는 키는 404, 완료한 뒤에야 새 내용을 받는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectMultipartInProgress()
		{
			TestId = 66;
			var key = "TestGetObjectMultipartInProgress";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: Digits);
			var eTag = client.HeadObject(bucketName, key).ETag;
			var part = S3Utils.RandomTextToLong(5 * MainData.MB);

			// 같은 키의 멀티파트 업로드가 끝나지 않았으면 기존 오브젝트를 그대로 받는다
			var uploadId = client.InitiateMultipartUpload(bucketName, key).UploadId;
			client.UploadPart(bucketName, key, uploadId, part, 1);
			var response = client.GetObject(bucketName, key);
			Assert.Equal(eTag, response.ETag);
			Assert.Equal(Digits, GetBody(response));

			// 업로드만 있고 오브젝트가 없는 키는 404 다
			var pendingId = client.InitiateMultipartUpload(bucketName, "pending").UploadId;
			var pendingPart = client.UploadPart(bucketName, "pending", pendingId, part, 1);
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_KEY, () => client.GetObject(bucketName, "pending"));
			AssertS3Error(HttpStatusCode.NotFound, null, () => client.HeadObject(bucketName, "pending"));

			// 중단하면 기존 오브젝트가 그대로이고, 완료하면 그때부터 새 내용을 받는다
			client.AbortMultipartUpload(bucketName, key, uploadId);
			Assert.Equal(Digits, GetBody(client.GetObject(bucketName, key)));
			client.CompleteMultipartUpload(bucketName, "pending", pendingId, [new PartETag(1, pendingPart.ETag)]);
			Assert.Equal(part, GetBody(client.GetObject(bucketName, "pending")));
		}

		private static byte[] ReadBytes(GetObjectResponse response)
		{
			using var buffer = new System.IO.MemoryStream();
			response.ResponseStream.CopyTo(buffer);
			response.Dispose();
			return buffer.ToArray();
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Header")]
		[Trait(MainData.Explanation, "Content-Encoding: gzip 으로 올린 오브젝트는 GET·HEAD 에 헤더가 그대로 오고 본문도 압축된 그대로이며, response-content-encoding 이 헤더만 덮어쓰는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectStoredContentEncoding()
		{
			TestId = 67;
			var key = "TestGetObjectStoredContentEncoding";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			byte[] body;
			using (var buffer = new System.IO.MemoryStream())
			{
				using (var gzip = new System.IO.Compression.GZipStream(buffer, System.IO.Compression.CompressionMode.Compress, true))
					gzip.Write(System.Text.Encoding.UTF8.GetBytes(Digits));
				body = buffer.ToArray();
			}
			client.PutObject(bucketName, key, byteBody: body, contentEncoding: "gzip", contentType: "text/plain");

			// 저장한 Content-Encoding 이 GET·HEAD 에 그대로 오고, 본문은 압축된 바이트 그대로다
			var response = client.GetObject(bucketName, key);
			Assert.Equal("gzip", response.Headers.ContentEncoding);
			Assert.Equal(body.Length, response.ContentLength);
			Assert.Equal(body, ReadBytes(response));
			Assert.Equal("gzip", client.HeadObject(bucketName, key).Headers.ContentEncoding);

			// response-content-encoding 은 헤더만 덮어쓰고 본문은 바꾸지 않는다
			var overridden = client.GetObject(bucketName, key, responseContentEncoding: "identity");
			Assert.Equal("identity", overridden.Headers.ContentEncoding);
			Assert.Equal(body, ReadBytes(overridden));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "metadata")]
		[Trait(MainData.Explanation, "사용자 메타데이터가 GET·HEAD 에 오고 키가 소문자로 바뀌며, 없으면 비어 있는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectUserMetadata()
		{
			TestId = 68;
			var key = "TestGetObjectUserMetadata";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: Digits,
				metadataList: [new("x-amz-meta-meta1", "my"), new("x-amz-meta-Mixed-Case", "Value Two")]);
			client.PutObject(bucketName, "plain", body: Digits);

			// 사용자 메타데이터가 GET·HEAD 에 오고, 키는 소문자로 바뀐다
			var expected = new List<string> { "x-amz-meta-meta1=my", "x-amz-meta-mixed-case=Value Two" };
			var response = client.GetObject(bucketName, key);
			Assert.Equal(expected, response.Metadata.Keys.Order().Select(k => $"{k}={response.Metadata[k]}").ToList());
			Assert.Equal(Digits, GetBody(response));
			var head = client.HeadObject(bucketName, key);
			Assert.Equal(expected, head.Metadata.Keys.Order().Select(k => $"{k}={head.Metadata[k]}").ToList());

			// 메타데이터 없이 올린 오브젝트는 비어 있다
			var plain = client.GetObject(bucketName, "plain");
			Assert.Equal(0, plain.Metadata.Count);
			GetBody(plain);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Tagging")]
		[Trait(MainData.Explanation, "GET·HEAD 에 x-amz-tagging-count 가 오고 태그를 바꾸면 따라 바뀌며, 태그가 없으면 헤더가 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectTagCount()
		{
			TestId = 69;
			var key = "TestGetObjectTagCount";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: Digits, tagSet: [new() { Key = "a", Value = "1" }, new() { Key = "b", Value = "2" }]);
			client.PutObject(bucketName, "plain", body: Digits);

			// 태그 수가 GET·HEAD 에 x-amz-tagging-count 로 온다
			var response = client.GetObject(bucketName, key);
			Assert.Equal(2, response.TagCount);
			GetBody(response);
			// (.NET SDK 의 HeadObject 응답에는 TagCount 가 없어 HEAD 는 확인하지 않는다)

			// 태그를 바꾸면 수가 따라 바뀌고, 지우면 헤더가 없다
			client.PutObjectTagging(bucketName, key, new Tagging()
			{
				TagSet = [new() { Key = "a", Value = "1" }, new() { Key = "b", Value = "2" }, new() { Key = "c", Value = "3" }]
			});
			response = client.GetObject(bucketName, key);
			Assert.Equal(3, response.TagCount);
			GetBody(response);
			client.DeleteObjectTagging(bucketName, key);
			response = client.GetObject(bucketName, key);
			// (.NET SDK 는 헤더가 없으면 TagCount 를 0 으로 준다)
			Assert.Equal(0, response.TagCount ?? 0);
			GetBody(response);

			// 태그 없이 올린 오브젝트도 헤더가 없다
			var plain = client.GetObject(bucketName, "plain");
			Assert.Equal(0, plain.TagCount ?? 0);
			GetBody(plain);
		}

		/// <summary>파트 ETag 들로 멀티파트 오브젝트의 ETag("파트 MD5 를 이은 값의 MD5-파트수")를 만든다.</summary>
		private static string MultipartETag(IList<string> partETags)
		{
			var joined = partETags.SelectMany(eTag => Convert.FromHexString(eTag.Trim('"'))).ToArray();
			return $"\"{Convert.ToHexStringLower(System.Security.Cryptography.MD5.HashData(joined))}-{partETags.Count}\"";
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Multipart")]
		[Trait(MainData.Explanation, "멀티파트 오브젝트를 partNumber 없이 받으면 ETag 가 파트 MD5 로 만든 \"MD5-3\" 이고 x-amz-mp-parts-count 가 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectMultipartPartsCount()
		{
			TestId = 70;
			var key = "TestGetObjectMultipartPartsCount";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var uploadData = MultipartUpload(client, bucketName, key, PartTotal, 5 * MainData.MB);
			var eTag = MultipartETag(uploadData.Parts.Select(part => part.ETag).ToList());

			// partNumber 없이 받으면 전체가 200 으로 오고, ETag 는 "MD5-3" 이며 파트 수 헤더는 없다
			var response = client.GetObject(bucketName, key);
			Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);
			Assert.Equal(eTag, response.ETag);
			Assert.Equal(PartTotal, response.ContentLength);
			Assert.Null(response.PartsCount);
			Assert.Equal(uploadData.Body, GetBody(response));

			var head = client.HeadObject(bucketName, key);
			Assert.Equal(eTag, head.ETag);
			Assert.Equal(PartTotal, head.ContentLength);
			Assert.Null(head.PartsCount);
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "IfMatch")]
		[Trait(MainData.Explanation, "If-Match/If-None-Match 에 ETag 를 쉼표로 여러 개 주면 하나라도 같을 때 통과(If-Match)·304(If-None-Match)인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectIfMatchETagList()
		{
			TestId = 71;
			var key = "TestGetObjectIfMatchETagList";
			var client = GetClient();
			var bucketName = PutDigits(client, key);
			var eTag = client.HeadObject(bucketName, key).ETag;
			var hit = "\"wrong\", " + eTag;
			var miss = "\"wrong1\", \"wrong2\"";

			// If-Match 는 쉼표로 이은 ETag 중 하나라도 같으면(* 포함) 200, 모두 다르면 412 다
			foreach (var value in new[] { hit, "\"wrong\", *" })
				Assert.Equal(Digits, GetBody(client.GetObject(bucketName, key, ifMatch: value)));
			AssertS3Error(HttpStatusCode.PreconditionFailed, MainData.PRECONDITION_FAILED,
				() => client.GetObject(bucketName, key, ifMatch: miss));

			// If-None-Match 는 하나라도 같으면 304, 모두 다르면 200 이다
			AssertS3Error(HttpStatusCode.NotModified, null, () => client.GetObject(bucketName, key, ifNoneMatch: hit));
			Assert.Equal(Digits, GetBody(client.GetObject(bucketName, key, ifNoneMatch: miss)));
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "IfMatch")]
		[Trait(MainData.Explanation, "If-Match/If-None-Match 에 따옴표 없는 ETag 나 W/ 를 붙인 weak ETag 를 줘도 같은 ETag 로 보는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectIfMatchETagFormat()
		{
			TestId = 72;
			var key = "TestGetObjectIfMatchETagFormat";
			var client = GetClient();
			var bucketName = PutDigits(client, key);
			var eTag = client.HeadObject(bucketName, key).ETag;

			// 따옴표 없는 ETag 와 W/ 를 붙인 weak ETag 도 같은 ETag 로 본다
			foreach (var value in new[] { eTag.Trim('"'), "W/" + eTag })
			{
				Assert.Equal(Digits, GetBody(client.GetObject(bucketName, key, ifMatch: value)));
				AssertS3Error(HttpStatusCode.NotModified, null, () => client.GetObject(bucketName, key, ifNoneMatch: value));
			}
		}

		[Fact]
		[Trait(MainData.Major, "GetObject")]
		[Trait(MainData.Minor, "Range")]
		[Trait(MainData.Explanation, "Range 와 If-Range 를 함께 주면 ETag·Last-Modified 가 같을 때만 206, 다르면 전체 200 인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectIfRange()
		{
			TestId = 73;
			var key = "TestGetObjectIfRange";
			var client = GetClient();
			var bucketName = PutDigits(client, key);
			var head = client.HeadObject(bucketName, key);
			var eTag = head.ETag;
			var lastModified = head.LastModified.Value.ToUniversalTime();
			var range = new ByteRange(0, 4);
			static string HttpDate(DateTime value) => value.ToUniversalTime().ToString("r");

			// If-Range 가 ETag(W/ 포함)·Last-Modified 와 같으면 Range 대로 206 이다
			foreach (var value in new[] { eTag, "W/" + eTag, HttpDate(lastModified) })
			{
				var response = client.GetObject(bucketName, key, range: range, headerList: [new("If-Range", value)]);
				Assert.Equal(HttpStatusCode.PartialContent, response.HttpStatusCode);
				Assert.Equal("bytes 0-4/10", response.ContentRange);
				Assert.Equal("01234", GetBody(response));
			}

			// 다르면 Range 를 무시하고 전체를 200 으로 준다(Last-Modified 보다 늦은 날짜여도 같지 않으면 전체다)
			foreach (var value in new[] { "\"wrong\"", HttpDate(lastModified.AddDays(-1)), HttpDate(lastModified.AddDays(1)) })
			{
				var response = client.GetObject(bucketName, key, range: range, headerList: [new("If-Range", value)]);
				Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);
				Assert.Null(response.ContentRange);
				Assert.Equal(Digits, GetBody(response));
			}

			// Range 가 없으면 If-Range 와 상관없이 전체다
			var full = client.GetObject(bucketName, key, headerList: [new("If-Range", eTag)]);
			Assert.Equal(HttpStatusCode.OK, full.HttpStatusCode);
			Assert.Equal(Digits, GetBody(full));
		}
	}
}
