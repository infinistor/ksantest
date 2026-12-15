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
using Amazon.S3.Model;
using s3tests.Utils;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Net;
using System.Text.RegularExpressions;
using Xunit;

namespace s3tests.Test
{
	/// <summary>
	/// RFC 7231(RFC 9110 5.6.7) HTTP-date 세 형식(IMF-fixdate, RFC 850, asctime) 처리 확인.
	/// SDK 의 날짜 속성은 항상 IMF-fixdate 로만 보내므로 조건 헤더는 문자열 그대로 BeforeRequestEvent 로 넣는다.
	/// </summary>
	public class HttpDate : TestBase
	{
		public HttpDate(Xunit.Abstractions.ITestOutputHelper Output) => this.Output = Output;

		/// <summary>과거 시각. 일(6)이 한 자리라 asctime 의 공백 채움도 확인된다</summary>
		private static readonly DateTime Past = new(1994, 11, 6, 8, 49, 37, DateTimeKind.Utc);

		private const string ImfFixdatePattern = @"^(Mon|Tue|Wed|Thu|Fri|Sat|Sun), [0-9]{2} (Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) [0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} GMT$";

		private static readonly CultureInfo En = CultureInfo.InvariantCulture;

		/// <summary>Sun, 06 Nov 1994 08:49:37 GMT</summary>
		private static string ImfFixdate(DateTime t) => t.ToUniversalTime().ToString("ddd, dd MMM yyyy HH:mm:ss 'GMT'", En);

		/// <summary>Sunday, 06-Nov-94 08:49:37 GMT</summary>
		private static string Rfc850(DateTime t) => t.ToUniversalTime().ToString("dddd, dd-MMM-yy HH:mm:ss 'GMT'", En);

		/// <summary>Sun Nov  6 08:49:37 1994 (일은 폭 2 로 공백 채움)</summary>
		private static string Asctime(DateTime t)
		{
			t = t.ToUniversalTime();
			return t.ToString("ddd MMM ", En) + t.Day.ToString(En).PadLeft(2) + t.ToString(" HH:mm:ss yyyy", En);
		}

		private static readonly (string Name, Func<DateTime, string> Format)[] Formats =
		[
			("IMF-fixdate", ImfFixdate),
			("RFC 850", Rfc850),
			("asctime", Asctime),
		];

		private static List<KeyValuePair<string, string>> Header(string name, string value) => [new(name, value)];

		/// <summary>서버가 보낸 Last-Modified 문자열을 시각으로 읽는다. IMF-fixdate 가 아니면 실패한다</summary>
		private static DateTime ParseLastModified(string raw)
		{
			Assert.Matches(ImfFixdatePattern, raw);
			return DateTime.ParseExact(raw, "ddd, dd MMM yyyy HH:mm:ss 'GMT'", En, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);
		}

		/// <summary>HEAD 응답의 Last-Modified 원문 (HttpClient 가 다시 쓰기 전 문자열)</summary>
		private static DateTime GetLastModified(S3Client client, string bucketName, string key)
		{
			client.HeadObject(bucketName, key);
			return ParseLastModified(client.GetWireResponseHeader("Last-Modified"));
		}

		[Fact]
		[Trait(MainData.Major, "HttpDate")]
		[Trait(MainData.Minor, "RFC7231")]
		[Trait(MainData.Explanation, "GetObject·HeadObject 응답의 Last-Modified 와 Date 헤더 원문이 IMF-fixdate(일 두 자리, GMT)인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestLastModifiedImfFixdate()
		{
			TestId = 1;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "testLastModifiedImfFixdate";

			client.PutObject(bucketName, key, body: key);

			using (client.GetObject(bucketName, key))
			{
				Assert.Matches(ImfFixdatePattern, client.GetWireResponseHeader("Last-Modified"));
				Assert.Matches(ImfFixdatePattern, client.GetWireResponseHeader("Date"));
			}

			client.HeadObject(bucketName, key);
			Assert.Matches(ImfFixdatePattern, client.GetWireResponseHeader("Last-Modified"));
			Assert.Matches(ImfFixdatePattern, client.GetWireResponseHeader("Date"));
		}

		[Fact]
		[Trait(MainData.Major, "HttpDate")]
		[Trait(MainData.Minor, "RFC7231")]
		[Trait(MainData.Explanation, "If-Modified-Since 를 세 가지 날짜 형식으로 보내 과거 시각은 200, Last-Modified 와 같으면 304 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectIfModifiedSinceFormats()
		{
			TestId = 2;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "testGetObjectIfModifiedSinceFormats";

			client.PutObject(bucketName, key, body: key);
			var lastModified = GetLastModified(client, bucketName, key);

			foreach (var (name, format) in Formats)
			{
				var response = client.GetObject(bucketName, key, headerList: Header("If-Modified-Since", format(Past)));
				Assert.True(HttpStatusCode.OK == response.HttpStatusCode, name);
				Assert.Equal(key, GetBody(response));

				// 헤더를 무시하면 200 이 되므로 304 는 서버가 날짜를 읽었다는 증거다
				var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key, headerList: Header("If-Modified-Since", format(lastModified))));
				Assert.True(HttpStatusCode.NotModified == GetStatus(e), name);
			}
		}

		[Fact]
		[Trait(MainData.Major, "HttpDate")]
		[Trait(MainData.Minor, "RFC7231")]
		[Trait(MainData.Explanation, "If-Unmodified-Since 를 세 가지 날짜 형식으로 보내 과거 시각은 412, Last-Modified 와 같으면 200 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetObjectIfUnmodifiedSinceFormats()
		{
			TestId = 3;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "testGetObjectIfUnmodifiedSinceFormats";

			client.PutObject(bucketName, key, body: key);
			var lastModified = GetLastModified(client, bucketName, key);

			foreach (var (name, format) in Formats)
			{
				var e = Assert.Throws<AggregateException>(() => client.GetObject(bucketName, key, headerList: Header("If-Unmodified-Since", format(Past))));
				Assert.True(HttpStatusCode.PreconditionFailed == GetStatus(e), name);
				Assert.Equal(MainData.PRECONDITION_FAILED, GetErrorCode(e));

				var response = client.GetObject(bucketName, key, headerList: Header("If-Unmodified-Since", format(lastModified)));
				Assert.True(HttpStatusCode.OK == response.HttpStatusCode, name);
				Assert.Equal(key, GetBody(response));
			}
		}

		[Fact]
		[Trait(MainData.Major, "HttpDate")]
		[Trait(MainData.Minor, "RFC7231")]
		[Trait(MainData.Explanation, "HeadObject 의 If-Modified-Since 를 세 가지 날짜 형식으로 보내 200/304, If-Unmodified-Since 과거 시각은 412 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestHeadObjectIfModifiedSinceFormats()
		{
			TestId = 4;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "testHeadObjectIfModifiedSinceFormats";

			client.PutObject(bucketName, key, body: key);
			var lastModified = GetLastModified(client, bucketName, key);

			foreach (var (name, format) in Formats)
			{
				var response = client.HeadObject(bucketName, key, headerList: Header("If-Modified-Since", format(Past)));
				Assert.True(HttpStatusCode.OK == response.HttpStatusCode, name);

				var e = Assert.Throws<AggregateException>(() => client.HeadObject(bucketName, key, headerList: Header("If-Modified-Since", format(lastModified))));
				Assert.True(HttpStatusCode.NotModified == GetStatus(e), name);

				e = Assert.Throws<AggregateException>(() => client.HeadObject(bucketName, key, headerList: Header("If-Unmodified-Since", format(Past))));
				Assert.True(HttpStatusCode.PreconditionFailed == GetStatus(e), name);
			}
		}

		[Fact]
		[Trait(MainData.Major, "HttpDate")]
		[Trait(MainData.Minor, "RFC7231")]
		[Trait(MainData.Explanation, "CopyObject 의 x-amz-copy-source-if-(un)modified-since 를 세 가지 날짜 형식으로 보내 412/200 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestCopyObjectIfSourceDateFormats()
		{
			TestId = 5;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var source = "testCopyObjectIfSourceDateFormatsSource";

			client.PutObject(bucketName, source, body: source);
			var lastModified = GetLastModified(client, bucketName, source);

			var index = 0;
			foreach (var (name, format) in Formats)
			{
				index++;
				var e = Assert.Throws<AggregateException>(() => client.CopyObject(bucketName, source, bucketName, $"target-unmodified-{index}",
					headerList: Header("x-amz-copy-source-if-unmodified-since", format(Past))));
				Assert.True(HttpStatusCode.PreconditionFailed == GetStatus(e), name);
				Assert.Equal(MainData.PRECONDITION_FAILED, GetErrorCode(e));

				e = Assert.Throws<AggregateException>(() => client.CopyObject(bucketName, source, bucketName, $"target-modified-same-{index}",
					headerList: Header("x-amz-copy-source-if-modified-since", format(lastModified))));
				Assert.True(HttpStatusCode.PreconditionFailed == GetStatus(e), name);
				Assert.Equal(MainData.PRECONDITION_FAILED, GetErrorCode(e));

				var target = $"target-modified-past-{index}";
				var response = client.CopyObject(bucketName, source, bucketName, target,
					headerList: Header("x-amz-copy-source-if-modified-since", format(Past)));
				Assert.True(HttpStatusCode.OK == response.HttpStatusCode, name);
				Assert.Equal(source, GetBody(client.GetObject(bucketName, target)));
			}
		}

		[Fact]
		[Trait(MainData.Major, "HttpDate")]
		[Trait(MainData.Minor, "RFC7231")]
		[Trait(MainData.Explanation, "날짜가 아닌 If-Modified-Since·If-Unmodified-Since 값은 무시하고 200 으로 응답하는지 확인(RFC 9110 13.1.3, 13.1.4)")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestConditionalInvalidDateIgnored()
		{
			TestId = 6;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "testConditionalInvalidDateIgnored";

			client.PutObject(bucketName, key, body: key);

			var response = client.GetObject(bucketName, key, headerList: Header("If-Modified-Since", "not-a-date"));
			Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);
			Assert.Equal(key, GetBody(response));

			response = client.GetObject(bucketName, key, headerList: Header("If-Unmodified-Since", "not-a-date"));
			Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);
			Assert.Equal(key, GetBody(response));
		}
	}
}
