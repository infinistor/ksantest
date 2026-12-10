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
using Amazon;
using Amazon.Runtime;
using System;
using System.Collections.Generic;
using System.Net;
using System.Reflection;
using System.Threading;
using Xunit;

namespace s3tests.Test
{
	/// <summary>
	/// 시계 보정 테스트는 SDK 전역 상태(시각 소스, 엔드포인트별 보정값, CorrectForClockSkew)를 바꾼다.
	/// 다른 테스트와 동시에 돌면 그 테스트들도 틀린 시각으로 서명하므로,
	/// 병렬 테스트가 모두 끝난 뒤 이 묶음만 혼자 실행되게 한다.
	/// </summary>
	[CollectionDefinition(Name, DisableParallelization = true)]
	public class ClockSkewCollection
	{
		public const string Name = "ClockSkew";
	}

	/// <summary>
	/// .NET SDK 의 시계 보정(AWSConfigs.CorrectForClockSkew, 기본 켜짐) 동작 확인.
	/// 서버가 시각 오류로 요청을 거부하면 SDK 는 응답의 서버 시각(Date 헤더)으로 차이를 계산해
	/// 엔드포인트별 보정값으로 기억하고, 다시 서명해 재요청한다.
	/// 시스템 시각을 바꾸지 않고 SDK 가 쓰는 시각 소스만 어긋나게 만들어 확인한다.
	/// </summary>
	[Collection(ClockSkewCollection.Name)]
	public class ClockSkew : TestBase
	{
		public ClockSkew(Xunit.Abstractions.ITestOutputHelper Output) => this.Output = Output;

		/// <summary>
		/// 로컬 시계를 어긋나게 할 크기. 서버 허용 오차를 확실히 넘겨야 한다.
		/// AWS 는 15분, KSAN 은 설정(MaxTimeSkew)에 따르며 기본값이 9000초(2.5시간)라 1일로 둔다.
		/// </summary>
		private static readonly TimeSpan SKEW = TimeSpan.FromDays(1);
		/// <summary>보정값 비교 오차. 응답 Date 헤더가 초 단위이고 왕복 시간이 있으므로 넉넉히 둔다.</summary>
		private static readonly TimeSpan TOLERANCE = TimeSpan.FromMinutes(1);

		[Fact]
		[Trait(MainData.Major, "ClockSkew")]
		[Trait(MainData.Minor, "Correction")]
		[Trait(MainData.Explanation, "로컬 시계가 1일 빠를 때 SDK 가 서버 시각으로 보정해 재요청에 성공하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestClockSkewCorrected()
		{
			TestId = 1;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "obj";

			using (new SkewedClock(SKEW, correctForClockSkew: true))
			{
				// 첫 요청은 1일 빠른 시각으로 서명돼 거부되고, SDK 가 보정해 재요청한다.
				var response = client.PutObject(bucketName, key, body: key);
				Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);

				// 서버 시각 - 어긋난 로컬 시각 = -1일이 보정값으로 기억돼야 한다.
				// 보정 없이 성공했다면(서버가 시각을 검사하지 않음) 보정값이 남지 않는다.
				var correction = Assert.Single(SkewedClock.GetCorrections()).Value;
				Assert.InRange(correction, -SKEW - TOLERANCE, -SKEW + TOLERANCE);

				// 기억한 보정값으로 다음 요청은 바로 성공한다.
				var getResponse = client.GetObject(bucketName, key);
				Assert.Equal(key, GetBody(getResponse));
			}
		}

		[Fact]
		[Trait(MainData.Major, "ClockSkew")]
		[Trait(MainData.Minor, "Correction")]
		[Trait(MainData.Explanation, "CorrectForClockSkew 를 끄면 로컬 시계가 1일 빠를 때 RequestTimeTooSkewed 로 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestClockSkewNotCorrected()
		{
			TestId = 2;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var key = "obj";

			using (new SkewedClock(SKEW, correctForClockSkew: false))
			{
				AssertS3Error(HttpStatusCode.Forbidden, "RequestTimeTooSkewed",
					() => client.PutObject(bucketName, key, body: key));
			}
		}

		/// <summary>
		/// SDK 가 서명에 쓰는 현재 시각을 어긋나게 만든다. 시스템 시각은 바꾸지 않는다.
		/// AWSConfigs.utcNowSource(internal) 를 바꾸고, 시작과 끝에 엔드포인트별 보정값을 비운다.
		/// 끝나면 시각 소스와 CorrectForClockSkew 를 원래대로 되돌린다.
		/// </summary>
		private sealed class SkewedClock : IDisposable
		{
			private const BindingFlags STATIC = BindingFlags.NonPublic | BindingFlags.Static;

			private static readonly FieldInfo UtcNowSourceField = GetField(typeof(AWSConfigs), "utcNowSource");
			private static readonly FieldInfo CorrectionsField = GetField(typeof(CorrectClockSkew), "clockCorrectionDictionary");
			private static readonly FieldInfo CorrectionsLockField = GetField(typeof(CorrectClockSkew), "clockCorrectionDictionaryLock");

			private readonly object OriginalSource;
			private readonly bool OriginalCorrectForClockSkew;

			public SkewedClock(TimeSpan skew, bool correctForClockSkew)
			{
				OriginalSource = UtcNowSourceField.GetValue(null);
				OriginalCorrectForClockSkew = AWSConfigs.CorrectForClockSkew;

				ClearCorrections();
				AWSConfigs.CorrectForClockSkew = correctForClockSkew;
				UtcNowSourceField.SetValue(null, new Func<DateTime>(() => DateTime.UtcNow + skew));
			}

			public void Dispose()
			{
				UtcNowSourceField.SetValue(null, OriginalSource);
				AWSConfigs.CorrectForClockSkew = OriginalCorrectForClockSkew;
				ClearCorrections();
			}

			/// <summary>SDK 가 기억한 엔드포인트별 보정값 목록</summary>
			public static List<KeyValuePair<string, TimeSpan>> GetCorrections()
			{
				var rwLock = (ReaderWriterLockSlim)CorrectionsLockField.GetValue(null);
				rwLock.EnterReadLock();
				try { return [.. (IDictionary<string, TimeSpan>)CorrectionsField.GetValue(null)]; }
				finally { rwLock.ExitReadLock(); }
			}

			private static void ClearCorrections()
			{
				var rwLock = (ReaderWriterLockSlim)CorrectionsLockField.GetValue(null);
				rwLock.EnterWriteLock();
				try { ((IDictionary<string, TimeSpan>)CorrectionsField.GetValue(null)).Clear(); }
				finally { rwLock.ExitWriteLock(); }
			}

			/// <summary>SDK 를 올려 내부 이름이 바뀌면 원인을 바로 알 수 있게 실패시킨다.</summary>
			private static FieldInfo GetField(Type type, string name)
				=> type.GetField(name, STATIC)
				?? throw new InvalidOperationException($"{type.FullName}.{name} 필드를 찾지 못했습니다. SDK 버전이 바뀌어 시계 보정 내부 구현이 달라졌는지 확인하세요.");
		}
	}
}
