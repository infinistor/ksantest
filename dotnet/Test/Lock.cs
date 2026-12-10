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
using System.Net;
using Xunit;

namespace s3tests.Test
{
	public class Lock : TestBase
	{
		public Lock(Xunit.Abstractions.ITestOutputHelper Output) => this.Output = Output;

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Check")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 오브젝트의 잠금 설정이 가능한지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockPutObjLock()
		{
			TestId = 2;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Conf = new ObjectLockConfiguration()
			{
				ObjectLockEnabled = ObjectLockEnabled.Enabled,
				Rule = new ObjectLockRule()
				{
					DefaultRetention = new DefaultRetention()
					{
						Mode = ObjectLockRetentionMode.Compliance,
						Years = 1,
					}
				}
			};
			var Response = Client.PutObjectLockConfiguration(bucketName, Conf);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			var VersionResponse = Client.GetBucketVersioning(bucketName);
			Assert.Equal(VersionStatus.Enabled, VersionResponse.VersioningConfig.Status);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "버저닝을 활성화하지 않은 버킷에 오브젝트 잠금을 설정할 경우 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutObjLockInvalidBucket()
		{
			TestId = 3;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName);

			var Conf = new ObjectLockConfiguration()
			{
				ObjectLockEnabled = ObjectLockEnabled.Enabled,
				Rule = new ObjectLockRule()
				{
					DefaultRetention = new DefaultRetention()
					{
						Mode = ObjectLockRetentionMode.Governance,
						Years = 1,
					}
				}
			};
			var e = Assert.Throws<AggregateException>(() => Client.PutObjectLockConfiguration(bucketName, Conf));
			Assert.Equal(HttpStatusCode.Conflict, GetStatus(e));
			Assert.Equal(MainData.INVALID_BUCKET_STATE, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] Days, Years값 모두 입력하여 Lock 설정할경우 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutObjLockWithDaysAndYears()
		{
			TestId = 4;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Conf = new ObjectLockConfiguration()
			{
				ObjectLockEnabled = ObjectLockEnabled.Enabled,
				Rule = new ObjectLockRule()
				{
					DefaultRetention = new DefaultRetention()
					{
						Mode = ObjectLockRetentionMode.Governance,
						Years = 1,
						Days = 1
					}
				}
			};
			var e = Assert.Throws<AggregateException>(() => Client.PutObjectLockConfiguration(bucketName, Conf));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.MALFORMED_XML, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] Days값을 0이하로 입력하여 Lock 설정할경우 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutObjLockInvalidDays()
		{
			TestId = 5;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Conf = new ObjectLockConfiguration()
			{
				ObjectLockEnabled = ObjectLockEnabled.Enabled,
				Rule = new ObjectLockRule()
				{
					DefaultRetention = new DefaultRetention()
					{
						Mode = ObjectLockRetentionMode.Governance,
						Days = 0,
					}
				}
			};
			var e = Assert.Throws<AggregateException>(() => Client.PutObjectLockConfiguration(bucketName, Conf));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.INVALID_ARGUMENT, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] Years값을 0이하로 입력하여 Lock 설정할경우 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutObjLockInvalidYears()
		{
			TestId = 6;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Conf = new ObjectLockConfiguration()
			{
				ObjectLockEnabled = ObjectLockEnabled.Enabled,
				Rule = new ObjectLockRule()
				{
					DefaultRetention = new DefaultRetention()
					{
						Mode = ObjectLockRetentionMode.Governance,
						Years = -1,
					}
				}
			};
			var e = Assert.Throws<AggregateException>(() => Client.PutObjectLockConfiguration(bucketName, Conf));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.INVALID_ARGUMENT, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] mode값이 올바르지 않은상태에서 Lock 설정할 경우 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutObjLockInvalidMode()
		{
			TestId = 7;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Conf = new ObjectLockConfiguration()
			{
				ObjectLockEnabled = ObjectLockEnabled.Enabled,
				Rule = new ObjectLockRule()
				{
					DefaultRetention = new DefaultRetention()
					{
						Mode = new ObjectLockRetentionMode("abc"),
						Years = 1,
					}
				}
			};
			var e = Assert.Throws<AggregateException>(() => Client.PutObjectLockConfiguration(bucketName, Conf));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.MALFORMED_XML, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] status값이 올바르지 않은상태에서 Lock 설정할 경우 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutObjLockInvalidStatus()
		{
			TestId = 8;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Conf = new ObjectLockConfiguration()
			{
				ObjectLockEnabled = new ObjectLockEnabled("Disabled"),
				Rule = new ObjectLockRule()
				{
					DefaultRetention = new DefaultRetention()
					{
						Mode = ObjectLockRetentionMode.Governance,
						Years = 1,
					}
				}
			};
			var e = Assert.Throws<AggregateException>(() => Client.PutObjectLockConfiguration(bucketName, Conf));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.MALFORMED_XML, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Version")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 버킷의 버저닝을 일시중단하려고 할경우 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockSuspendVersioning()
		{
			TestId = 9;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var e = Assert.Throws<AggregateException>(() => Client.PutBucketVersioning(bucketName, status: VersionStatus.Suspended));
			Assert.Equal(HttpStatusCode.Conflict, GetStatus(e));
			Assert.Equal(MainData.INVALID_BUCKET_STATE, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Check")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 버킷의 lock설정이 올바르게 되었는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockGetObjLock()
		{
			TestId = 10;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Conf = new ObjectLockConfiguration()
			{
				ObjectLockEnabled = ObjectLockEnabled.Enabled,
				Rule = new ObjectLockRule()
				{
					DefaultRetention = new DefaultRetention()
					{
						Mode = ObjectLockRetentionMode.Governance,
						Days = 1,
					}
				}
			};
			Client.PutObjectLockConfiguration(bucketName, Conf);

			var Response = Client.GetObjectLockConfiguration(bucketName);
			LockCompare(Conf, Response.ObjectLockConfiguration);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "버킷을 Lock옵션을 활성화 하지않을 경우 lock 설정 조회 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockGetObjLockInvalidBucket()
		{
			TestId = 15;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName);

			var e = Assert.Throws<AggregateException>(() => Client.GetObjectLockConfiguration(bucketName));
			Assert.Equal(HttpStatusCode.NotFound, GetStatus(e));
			Assert.Equal(MainData.OBJECT_LOCK_CONFIGURATION_NOT_FOUND_ERROR, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Retention")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 오브젝트에 Lock 유지기한 설정이 가능한지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockPutObjRetention()
		{
			TestId = 16;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var Key = "TestObjectLockPutObjRetention";

			var PutResponse = Client.PutObject(bucketName, Key, body: Key);
			var VersionId = PutResponse.VersionId;

			var Retention = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
			};

			var Response = Client.PutObjectRetention(bucketName, Key, Retention);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);
			Client.DeleteObject(bucketName, Key, versionId: VersionId, bypassGovernanceRetention: true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Retention")]
		[Trait(MainData.Explanation, "버킷을 Lock옵션을 활성화 하지않을 경우 오브젝트에 Lock 유지기한 설정 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutObjRetentionInvalidBucket()
		{
			TestId = 17;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName);
			var Key = "TestObjectLockPutObjRetentionInvalidBucket";

			var PutResponse = Client.PutObject(bucketName, Key, body: Key);

			var Retention = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
			};

			var e = Assert.Throws<AggregateException>(() => Client.PutObjectRetention(bucketName, Key, Retention));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.INVALID_REQUEST, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Retention")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 오브젝트에 Lock 유지기한 설정할때 Mode값이 올바르지 않을 경우 설정 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutObjRetentionInvalidMode()
		{
			TestId = 18;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var Key = "TestObjectLockPutObjRetentionInvalidMode";

			var PutResponse = Client.PutObject(bucketName, Key, body: Key);

			var Retention = new ObjectLockRetention()
			{
				Mode = new ObjectLockRetentionMode("abc"),
				RetainUntilDate = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
			};

			var e = Assert.Throws<AggregateException>(() => Client.PutObjectRetention(bucketName, Key, Retention));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.MALFORMED_XML, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Retention")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 오브젝트에 Lock 유지기한 설정이 올바른지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockGetObjRetention()
		{
			TestId = 19;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var Key = "TestObjectLockGetObjRetention";

			var PutResponse = Client.PutObject(bucketName, Key, body: Key);
			var VersionId = PutResponse.VersionId;

			var Retention = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
			};

			Client.PutObjectRetention(bucketName, Key, Retention);
			var Response = Client.GetObjectRetention(bucketName, Key);
			RetentionCompare(Retention, Response.Retention);
			Client.DeleteObject(bucketName, Key, versionId: VersionId, bypassGovernanceRetention: true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Retention")]
		[Trait(MainData.Explanation, "버킷을 Lock옵션을 활성화 하지않을 경우 오브젝트에 Lock 유지기한 조회 실패")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockGetObjRetentionInvalidBucket()
		{
			TestId = 20;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName);
			var Key = "TestObjectLockGetObjRetentionInvalidBucket";

			var PutResponse = Client.PutObject(bucketName, Key, body: Key);

			var e = Assert.Throws<AggregateException>(() => Client.GetObjectRetention(bucketName, Key));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.INVALID_REQUEST, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Retention")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] " +
									 "오브젝트의 특정 버전에 Lock 유지기한을 설정할 경우 올바르게 적용되었는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockPutObjRetentionVersionid()
		{
			TestId = 21;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var Key = "TestObjectLockPutObjRetentionVersionid";

			Client.PutObject(bucketName, Key, body: Key);
			var PutResponse = Client.PutObject(bucketName, Key, body: Key);
			var VersionId = PutResponse.VersionId;

			var Retention = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
			};

			Client.PutObjectRetention(bucketName, Key, Retention);
			var Response = Client.GetObjectRetention(bucketName, Key);
			RetentionCompare(Retention, Response.Retention);
			Client.DeleteObject(bucketName, Key, versionId: VersionId, bypassGovernanceRetention: true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Priority")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 버킷에 설정한 Lock설정보다 오브젝트에 Lock설정한 값이 우선 적용됨을 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockPutObjRetentionOverrideDefaultRetention()
		{
			TestId = 22;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Conf = new ObjectLockConfiguration()
			{
				ObjectLockEnabled = ObjectLockEnabled.Enabled,
				Rule = new ObjectLockRule()
				{
					DefaultRetention = new DefaultRetention()
					{
						Mode = ObjectLockRetentionMode.Governance,
						Days = 1,
					}
				}
			};
			Client.PutObjectLockConfiguration(bucketName, Conf);

			var Key = "TestObjectLockPutObjRetentionOverrideDefaultRetention";
			var body = "abc";
			var MD5 = S3Utils.GetMD5(body);
			var PutResponse = Client.PutObject(bucketName, Key, body: body, md5Digest: MD5);
			var VersionId = PutResponse.VersionId;

			var Retention = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
			};

			Client.PutObjectRetention(bucketName, Key, Retention);
			var Response = Client.GetObjectRetention(bucketName, Key);
			RetentionCompare(Retention, Response.Retention);

			Client.DeleteObject(bucketName, Key, versionId: VersionId, bypassGovernanceRetention: true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Overwrite")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 오브젝트의 lock 유지기한을 늘렸을때 적용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockPutObjRetentionIncreasePeriod()
		{
			TestId = 23;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var Key = "TestObjectLockPutObjRetentionIncreasePeriod";

			Client.PutObject(bucketName, Key, body: Key);
			var PutResponse = Client.PutObject(bucketName, Key, body: Key);
			var VersionId = PutResponse.VersionId;

			var Retention1 = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
			};
			Client.PutObjectRetention(bucketName, Key, Retention1);

			var Retention2 = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 3, 0, 0, 0, DateTimeKind.Utc),
			};
			Client.PutObjectRetention(bucketName, Key, Retention2);

			var Response = Client.GetObjectRetention(bucketName, Key);
			RetentionCompare(Retention2, Response.Retention);
			Client.DeleteObject(bucketName, Key, versionId: VersionId, bypassGovernanceRetention: true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Overwrite")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 오브젝트의 lock 유지기한을 줄였을때 실패 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutObjRetentionShortenPeriod()
		{
			TestId = 24;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var Key = "TestObjectLockPutObjRetentionShortenPeriod";

			Client.PutObject(bucketName, Key, body: Key);
			var PutResponse = Client.PutObject(bucketName, Key, body: Key);
			var VersionId = PutResponse.VersionId;

			var Retention1 = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 3, 0, 0, 0, DateTimeKind.Utc),
			};
			Client.PutObjectRetention(bucketName, Key, Retention1);

			var Retention2 = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
			};
			var e = Assert.Throws<AggregateException>(() => Client.PutObjectRetention(bucketName, Key, Retention2));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
			Assert.Equal(MainData.ACCESS_DENIED, GetErrorCode(e));

			Client.DeleteObject(bucketName, Key, versionId: VersionId, bypassGovernanceRetention: true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Overwrite")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] " +
									 "바이패스를 True로 설정하고 오브젝트의 lock 유지기한을 줄였을때 적용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockPutObjRetentionShortenPeriodBypass()
		{
			TestId = 25;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var Key = "TestObjectLockPutObjRetentionShortenPeriodBypass";

			Client.PutObject(bucketName, Key, body: Key);
			var PutResponse = Client.PutObject(bucketName, Key, body: Key);
			var VersionId = PutResponse.VersionId;

			var Retention1 = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 3, 0, 0, 0, DateTimeKind.Utc),
			};
			Client.PutObjectRetention(bucketName, Key, Retention1);

			var Retention2 = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
			};
			Client.PutObjectRetention(bucketName, Key, Retention2, bypassGovernanceRetention: true);

			var Response = Client.GetObjectRetention(bucketName, Key);
			RetentionCompare(Retention2, Response.Retention);
			Client.DeleteObject(bucketName, Key, versionId: VersionId, bypassGovernanceRetention: true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 오브젝트의 lock 유지기한내에 삭제를 시도할 경우 실패 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockDeleteObjectWithRetention()
		{
			TestId = 26;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var Key = "TestObjectLockDeleteObjectWithRetention";

			var PutResponse = Client.PutObject(bucketName, Key, body: Key);
			var VersionId = PutResponse.VersionId;

			var Retention = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
			};
			Client.PutObjectRetention(bucketName, Key, Retention);

			var e = Assert.Throws<AggregateException>(() => Client.DeleteObject(bucketName, Key, versionId: VersionId));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
			Assert.Equal(MainData.ACCESS_DENIED, GetErrorCode(e));

			Client.DeleteObject(bucketName, Key, versionId: VersionId, bypassGovernanceRetention: true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "LegalHold")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 오브젝트의 LegalHold를 활성화 가능한지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockPutLegalHold()
		{
			TestId = 29;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Key = "TestObjectLockPutLegalHold";
			Client.PutObject(bucketName, Key, body: Key);

			var LegalHold = new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.On };
			var Response = Client.PutObjectLegalHold(bucketName, Key, LegalHold);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			LegalHold = new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.Off };
			Response = Client.PutObjectLegalHold(bucketName, Key, LegalHold);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "LegalHold")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 비활성화] 오브젝트의 LegalHold를 활성화 실패 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutLegalHoldInvalidBucket()
		{
			TestId = 30;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName);

			var Key = "TestObjectLockPutLegalHoldInvalidBucket";
			Client.PutObject(bucketName, Key, body: Key);

			var LegalHold = new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.On };
			var e = Assert.Throws<AggregateException>(() => Client.PutObjectLegalHold(bucketName, Key, LegalHold));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.INVALID_REQUEST, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "LegalHold")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 비활성화] 오브젝트의 LegalHold를 활성화 실패 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutLegalHoldInvalidStatus()
		{
			TestId = 31;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Key = "TestObjectLockPutLegalHoldInvalidStatus";
			Client.PutObject(bucketName, Key, body: Key);

			var LegalHold = new ObjectLockLegalHold() { Status = new ObjectLockLegalHoldStatus("abc") };
			var e = Assert.Throws<AggregateException>(() => Client.PutObjectLegalHold(bucketName, Key, LegalHold));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.MALFORMED_XML, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "LegalHold")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 오브젝트의 LegalHold가 올바르게 적용되었는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockGetLegalHold()
		{
			TestId = 32;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Key = "TestObjectLockGetLegalHold";
			Client.PutObject(bucketName, Key, body: Key);

			var LegalHold = new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.On };
			Client.PutObjectLegalHold(bucketName, Key, LegalHold);
			var Response = Client.GetObjectLegalHold(bucketName, Key);
			Assert.Equal(LegalHold.Status, Response.LegalHold.Status);

			LegalHold = new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.Off };
			Client.PutObjectLegalHold(bucketName, Key, LegalHold);
			Response = Client.GetObjectLegalHold(bucketName, Key);
			Assert.Equal(LegalHold.Status, Response.LegalHold.Status);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "LegalHold")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 오브젝트의 LegalHold설정 조회 실패 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockGetLegalHoldInvalidBucket()
		{
			TestId = 33;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName);

			var Key = "TestObjectLockGetLegalHoldInvalidBucket";
			Client.PutObject(bucketName, Key, body: Key);

			var e = Assert.Throws<AggregateException>(() => Client.GetObjectLegalHold(bucketName, Key));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.INVALID_REQUEST, GetErrorCode(e));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "LegalHold")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 오브젝트의 LegalHold가 활성화되어 있을 경우 오브젝트 삭제 실패 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockDeleteObjectWithLegalHoldOn()
		{
			TestId = 34;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Key = "TestObjectLockDeleteObjectWithLegalHoldOn";
			var PutResponse = Client.PutObject(bucketName, Key, body: Key);

			var LegalHold = new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.On };
			Client.PutObjectLegalHold(bucketName, Key, LegalHold);

			var e = Assert.Throws<AggregateException>(() => Client.DeleteObject(bucketName, Key, versionId: PutResponse.VersionId));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
			Assert.Equal(MainData.ACCESS_DENIED, GetErrorCode(e));

			LegalHold = new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.Off };
			Client.PutObjectLegalHold(bucketName, Key, LegalHold);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "LegalHold")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 오브젝트의 LegalHold가 비활성화되어 있을 경우 오브젝트 삭제 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockDeleteObjectWithLegalHoldOff()
		{
			TestId = 35;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Key = "TestObjectLockDeleteObjectWithLegalHoldOff";
			var PutResponse = Client.PutObject(bucketName, Key, body: Key);

			var LegalHold = new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.Off };
			Client.PutObjectLegalHold(bucketName, Key, LegalHold);

			var Response = Client.DeleteObject(bucketName, Key, versionId: PutResponse.VersionId);
			Assert.Equal(HttpStatusCode.NoContent, Response.HttpStatusCode);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "LegalHold")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] " +
									 "오브젝트의 LegalHold와 Lock유지기한 설정이 모두 적용되는지 메타데이터를 통해 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockGetObjMetadata()
		{
			TestId = 36;
			var bucketName = GetNewBucketName();
			var Client = GetClient();
			Client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var Key = "TestObjectLockGetObjMetadata";
			var PutResponse = Client.PutObject(bucketName, Key, body: Key);

			var LegalHold = new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.On };
			Client.PutObjectLegalHold(bucketName, Key, LegalHold);


			var Retention = new ObjectLockRetention()
			{
				Mode = ObjectLockRetentionMode.Governance,
				RetainUntilDate = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
			};
			Client.PutObjectRetention(bucketName, Key, Retention);

			var Response = Client.GetObjectMetadata(bucketName, Key);
			Assert.Equal(Retention.Mode, Response.ObjectLockMode);
			Assert.Equal(Retention.RetainUntilDate, Response.ObjectLockRetainUntilDate.Value);
			Assert.Equal(LegalHold.Status, Response.ObjectLockLegalHoldStatus);

			LegalHold = new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.Off };
			Client.PutObjectLegalHold(bucketName, Key, LegalHold);
			Client.DeleteObject(bucketName, Key, versionId: PutResponse.VersionId, bypassGovernanceRetention: true);
		}

		private static ObjectLockConfiguration GovernanceLockConfig(int days = 1) => new()
		{
			ObjectLockEnabled = ObjectLockEnabled.Enabled,
			Rule = new ObjectLockRule() { DefaultRetention = new DefaultRetention() { Mode = ObjectLockRetentionMode.Governance, Days = days } }
		};

		private static ObjectLockRetention GovernanceRetention(DateTime date) => new()
		{
			Mode = ObjectLockRetentionMode.Governance,
			RetainUntilDate = date,
		};

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Put")]
		[Trait(MainData.Explanation, "Object Lock 없이 생성한 버킷에 버저닝을 활성화한 뒤 오브젝트 잠금을 활성화할 수 있는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestCreatedBucketEnableObjectLock()
		{
			TestId = 1;
			var client = GetClient();
			var bucketName = GetNewBucket(client);

			client.PutBucketVersioning(bucketName, status: VersionStatus.Enabled);
			var response = client.PutObjectLockConfiguration(bucketName,
				new ObjectLockConfiguration() { ObjectLockEnabled = ObjectLockEnabled.Enabled });
			Assert.Equal(HttpStatusCode.OK, response.HttpStatusCode);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Check")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 잠금이 설정된 오브젝트가 유지기한 내에 삭제되지 않는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockPutObject()
		{
			TestId = 11;
			var client = GetClient();
			var bucketName = GetNewBucketName();
			var key = "TestObjectLockPutObject";
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			client.PutObjectLockConfiguration(bucketName, GovernanceLockConfig());

			client.PutObject(bucketName, key, body: key, md5Digest: S3Utils.GetMD5(key));

			var response = client.GetObjectMetadata(bucketName, key);
			Assert.Equal(ObjectLockMode.Governance, response.ObjectLockMode);
			Assert.NotNull(response.ObjectLockRetainUntilDate);

			var e = Assert.Throws<AggregateException>(() => client.DeleteObject(bucketName, key, versionId: response.VersionId));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
			Assert.Equal(MainData.ACCESS_DENIED, GetErrorCode(e));

			client.DeleteObject(bucketName, key, versionId: response.VersionId, bypassGovernanceRetention: true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Check")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 잠금이 설정된 오브젝트를 복사할 때 잠금 정보가 올바르게 처리되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockCopyObject()
		{
			TestId = 12;
			var client = GetClient();
			var bucketName = GetNewBucketName();
			var bucketName2 = GetNewBucketName();
			var key = "TestObjectLockCopyObject";
			var keyCopy = key + "-copy";
			var key2 = "TestObjectLockCopyObject-001";
			var key2Copy = key2 + "-copy";

			client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			client.PutBucket(bucketName2, objectLockEnabledForBucket: true);

			client.PutObjectLockConfiguration(bucketName, GovernanceLockConfig());

			client.PutObject(bucketName, key, body: key, md5Digest: S3Utils.GetMD5(key));
			client.PutObject(bucketName2, key2, body: key2);

			client.CopyObject(bucketName, key, bucketName2, keyCopy);
			client.CopyObject(bucketName2, key2, bucketName, key2Copy);

			var response = client.GetObjectMetadata(bucketName, key);
			Assert.Equal(ObjectLockMode.Governance, response.ObjectLockMode);
			Assert.NotNull(response.ObjectLockRetainUntilDate);

			var response2 = client.GetObjectMetadata(bucketName2, keyCopy);
			Assert.Null(response2.ObjectLockMode);
			Assert.Null(response2.ObjectLockRetainUntilDate);

			var response3 = client.GetObjectMetadata(bucketName2, key2);
			Assert.Null(response3.ObjectLockMode);
			Assert.Null(response3.ObjectLockRetainUntilDate);

			var response4 = client.GetObjectMetadata(bucketName, key2Copy);
			Assert.Equal(ObjectLockMode.Governance, response4.ObjectLockMode);
			Assert.NotNull(response4.ObjectLockRetainUntilDate);

			var e = Assert.Throws<AggregateException>(() => client.DeleteObject(bucketName, key, versionId: response.VersionId));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
			Assert.Equal(MainData.ACCESS_DENIED, GetErrorCode(e));

			var e2 = Assert.Throws<AggregateException>(() => client.DeleteObject(bucketName, key2Copy, versionId: response4.VersionId));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e2));
			Assert.Equal(MainData.ACCESS_DENIED, GetErrorCode(e2));

			client.DeleteObject(bucketName, key, versionId: response.VersionId, bypassGovernanceRetention: true);
			client.DeleteObject(bucketName2, keyCopy, versionId: response2.VersionId, bypassGovernanceRetention: true);
			client.DeleteObject(bucketName2, key2, versionId: response3.VersionId, bypassGovernanceRetention: true);
			client.DeleteObject(bucketName, key2Copy, versionId: response4.VersionId, bypassGovernanceRetention: true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Check")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 멀티파트로 업로드한 오브젝트에 잠금이 적용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockMultipart()
		{
			TestId = 13;
			// Object Lock 버킷의 UploadPart는 Content-MD5 또는 x-amz-checksum-* 헤더가 필수다.
			// 기본 클라이언트(WHEN_REQUIRED)는 이를 붙이지 않으므로 SDK가 체크섬을 넣도록 WHEN_SUPPORTED를 쓴다.
			var client = GetClient(RequestChecksumCalculation.WHEN_SUPPORTED, ResponseChecksumValidation.WHEN_REQUIRED);
			var bucketName = GetNewBucketName();
			var key = "TestObjectLockMultipart";
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			client.PutObjectLockConfiguration(bucketName, GovernanceLockConfig());

			var uploadData = S3Utils.SetupMultipartUpload(client, bucketName, key, 1 * MainData.MB);
			client.CompleteMultipartUpload(bucketName, key, uploadData.UploadId, uploadData.Parts);

			var response = client.GetObjectMetadata(bucketName, key);
			Assert.Equal(ObjectLockMode.Governance, response.ObjectLockMode);
			Assert.NotNull(response.ObjectLockRetainUntilDate);

			var e = Assert.Throws<AggregateException>(() => client.DeleteObject(bucketName, key, versionId: response.VersionId));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
			Assert.Equal(MainData.ACCESS_DENIED, GetErrorCode(e));

			client.DeleteObject(bucketName, key, versionId: response.VersionId, bypassGovernanceRetention: true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] Content-MD5 없이 오브젝트/파트 업로드 시 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockMD5()
		{
			TestId = 14;
			var client = GetClient();
			var bucketName = GetNewBucketName();
			var key = "TestObjectLockMD5";
			var content = S3Utils.RandomTextToLong(1 * MainData.MB);
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			client.PutObjectLockConfiguration(bucketName, GovernanceLockConfig());

			var e = Assert.Throws<AggregateException>(() => client.PutObject(bucketName, key, body: content));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e));
			Assert.Equal(MainData.INVALID_REQUEST, GetErrorCode(e));

			var initResponse = client.InitiateMultipartUpload(bucketName, key);
			var uploadId = initResponse.UploadId;

			var e2 = Assert.Throws<AggregateException>(() => client.UploadPart(bucketName, key, uploadId, content, 1));
			Assert.Equal(HttpStatusCode.BadRequest, GetStatus(e2));
			Assert.Equal(MainData.INVALID_REQUEST, GetErrorCode(e2));

			client.AbortMultipartUpload(bucketName, key, uploadId);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Retention")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 유지기한이 설정된 오브젝트를 bypass 옵션으로 삭제 가능한지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockDeleteObjectWithRetentionBypass()
		{
			TestId = 27;
			var key = "TestObjectLockDeleteObjectWithRetentionBypass";
			var client = GetClient();
			var bucketName = GetNewBucketName();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var putResponse = client.PutObject(bucketName, key, body: key);
			var versionId = putResponse.VersionId;

			client.PutObjectRetention(bucketName, key, GovernanceRetention(new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc)));

			client.DeleteObject(bucketName, key, versionId: versionId, bypassGovernanceRetention: true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Retention")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 유지기한이 설정된 여러 오브젝트를 bypass 옵션으로 일괄 삭제 가능한지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockDeleteObjectsWithRetentionBypass()
		{
			TestId = 28;
			var client = GetClient();
			var bucketName = GetNewBucketName();
			var keyVersions = new System.Collections.Generic.List<KeyVersion>();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			for (int i = 0; i < 10; i++)
			{
				var key = string.Format("testObjectLockDeleteObjectsWithRetentionBypass-{0:D3}", i);
				var putResponse = client.PutObject(bucketName, key, body: key);
				var versionId = putResponse.VersionId;

				client.PutObjectRetention(bucketName, key, GovernanceRetention(new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc)), versionId: versionId);

				keyVersions.Add(new KeyVersion() { Key = key, VersionId = versionId });
			}

			client.DeleteObjects(bucketName, keyVersions, bypassGovernanceRetention: true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] GOVERNANCE 보존을 bypass 없이 COMPLIANCE 같은 기한으로 바꾸면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockChangeModeGovernanceToCompliance()
		{
			TestId = 37;
			RetentionChangeTest("TestObjectLockChangeModeGovernanceToCompliance", ObjectLockRetentionMode.Governance, ObjectLockRetentionMode.Compliance, 0, false, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] GOVERNANCE 보존을 bypass 로 COMPLIANCE 같은 기한으로 바꾸면 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockChangeModeGovernanceToComplianceBypass()
		{
			TestId = 38;
			RetentionChangeTest("TestObjectLockChangeModeGovernanceToComplianceBypass", ObjectLockRetentionMode.Governance, ObjectLockRetentionMode.Compliance, 0, true, true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] GOVERNANCE 보존을 bypass 없이 COMPLIANCE 연장한 기한으로 바꾸면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockChangeModeGovernanceToComplianceExtend()
		{
			TestId = 39;
			RetentionChangeTest("TestObjectLockChangeModeGovernanceToComplianceExtend", ObjectLockRetentionMode.Governance, ObjectLockRetentionMode.Compliance, RetentionDeltaSeconds, false, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] GOVERNANCE 보존을 bypass 로 COMPLIANCE 연장한 기한으로 바꾸면 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockChangeModeGovernanceToComplianceExtendBypass()
		{
			TestId = 40;
			RetentionChangeTest("TestObjectLockChangeModeGovernanceToComplianceExtendBypass", ObjectLockRetentionMode.Governance, ObjectLockRetentionMode.Compliance, RetentionDeltaSeconds, true, true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] GOVERNANCE 보존을 bypass 없이 COMPLIANCE 단축한 기한으로 바꾸면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockChangeModeGovernanceToComplianceShorten()
		{
			TestId = 41;
			RetentionChangeTest("TestObjectLockChangeModeGovernanceToComplianceShorten", ObjectLockRetentionMode.Governance, ObjectLockRetentionMode.Compliance, -RetentionDeltaSeconds, false, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] GOVERNANCE 보존을 bypass 로 COMPLIANCE 단축한 기한으로 바꾸면 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockChangeModeGovernanceToComplianceShortenBypass()
		{
			TestId = 42;
			RetentionChangeTest("TestObjectLockChangeModeGovernanceToComplianceShortenBypass", ObjectLockRetentionMode.Governance, ObjectLockRetentionMode.Compliance, -RetentionDeltaSeconds, true, true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] GOVERNANCE 보존을 bypass 로 GOVERNANCE 연장한 기한으로 바꾸면 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockPutObjRetentionIncreasePeriodBypass()
		{
			TestId = 43;
			RetentionChangeTest("TestObjectLockPutObjRetentionIncreasePeriodBypass", ObjectLockRetentionMode.Governance, ObjectLockRetentionMode.Governance, RetentionDeltaSeconds, true, true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 없이 GOVERNANCE 같은 기한으로 바꾸면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockChangeModeComplianceToGovernance()
		{
			TestId = 44;
			RetentionChangeTest("TestObjectLockChangeModeComplianceToGovernance", ObjectLockRetentionMode.Compliance, ObjectLockRetentionMode.Governance, 0, false, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 로 GOVERNANCE 같은 기한으로 바꾸면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockChangeModeComplianceToGovernanceBypass()
		{
			TestId = 45;
			RetentionChangeTest("TestObjectLockChangeModeComplianceToGovernanceBypass", ObjectLockRetentionMode.Compliance, ObjectLockRetentionMode.Governance, 0, true, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 없이 GOVERNANCE 연장한 기한으로 바꾸면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockChangeModeComplianceToGovernanceExtend()
		{
			TestId = 46;
			RetentionChangeTest("TestObjectLockChangeModeComplianceToGovernanceExtend", ObjectLockRetentionMode.Compliance, ObjectLockRetentionMode.Governance, RetentionDeltaSeconds, false, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 로 GOVERNANCE 연장한 기한으로 바꾸면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockChangeModeComplianceToGovernanceExtendBypass()
		{
			TestId = 47;
			RetentionChangeTest("TestObjectLockChangeModeComplianceToGovernanceExtendBypass", ObjectLockRetentionMode.Compliance, ObjectLockRetentionMode.Governance, RetentionDeltaSeconds, true, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 없이 GOVERNANCE 단축한 기한으로 바꾸면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockChangeModeComplianceToGovernanceShorten()
		{
			TestId = 48;
			RetentionChangeTest("TestObjectLockChangeModeComplianceToGovernanceShorten", ObjectLockRetentionMode.Compliance, ObjectLockRetentionMode.Governance, -RetentionDeltaSeconds, false, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 로 GOVERNANCE 단축한 기한으로 바꾸면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockChangeModeComplianceToGovernanceShortenBypass()
		{
			TestId = 49;
			RetentionChangeTest("TestObjectLockChangeModeComplianceToGovernanceShortenBypass", ObjectLockRetentionMode.Compliance, ObjectLockRetentionMode.Governance, -RetentionDeltaSeconds, true, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 없이 COMPLIANCE 같은 기한으로 바꾸면 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockComplianceSamePeriod()
		{
			TestId = 50;
			RetentionChangeTest("TestObjectLockComplianceSamePeriod", ObjectLockRetentionMode.Compliance, ObjectLockRetentionMode.Compliance, 0, false, true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 로 COMPLIANCE 같은 기한으로 바꾸면 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockComplianceSamePeriodBypass()
		{
			TestId = 51;
			RetentionChangeTest("TestObjectLockComplianceSamePeriodBypass", ObjectLockRetentionMode.Compliance, ObjectLockRetentionMode.Compliance, 0, true, true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 없이 COMPLIANCE 연장한 기한으로 바꾸면 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockComplianceIncreasePeriod()
		{
			TestId = 52;
			RetentionChangeTest("TestObjectLockComplianceIncreasePeriod", ObjectLockRetentionMode.Compliance, ObjectLockRetentionMode.Compliance, RetentionDeltaSeconds, false, true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 로 COMPLIANCE 연장한 기한으로 바꾸면 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockComplianceIncreasePeriodBypass()
		{
			TestId = 53;
			RetentionChangeTest("TestObjectLockComplianceIncreasePeriodBypass", ObjectLockRetentionMode.Compliance, ObjectLockRetentionMode.Compliance, RetentionDeltaSeconds, true, true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 없이 COMPLIANCE 단축한 기한으로 바꾸면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockComplianceShortenPeriod()
		{
			TestId = 54;
			RetentionChangeTest("TestObjectLockComplianceShortenPeriod", ObjectLockRetentionMode.Compliance, ObjectLockRetentionMode.Compliance, -RetentionDeltaSeconds, false, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 로 COMPLIANCE 단축한 기한으로 바꾸면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockComplianceShortenPeriodBypass()
		{
			TestId = 55;
			RetentionChangeTest("TestObjectLockComplianceShortenPeriodBypass", ObjectLockRetentionMode.Compliance, ObjectLockRetentionMode.Compliance, -RetentionDeltaSeconds, true, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] GOVERNANCE 보존을 bypass 없이 빈 Retention 으로 제거하면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockRemoveRetentionGovernance()
		{
			TestId = 56;
			RetentionRemoveTest("TestObjectLockRemoveRetentionGovernance", ObjectLockRetentionMode.Governance, false, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] GOVERNANCE 보존을 bypass 로 빈 Retention 으로 제거하면 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockRemoveRetentionGovernanceBypass()
		{
			TestId = 57;
			RetentionRemoveTest("TestObjectLockRemoveRetentionGovernanceBypass", ObjectLockRetentionMode.Governance, true, true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 없이 빈 Retention 으로 제거하면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockRemoveRetentionCompliance()
		{
			TestId = 58;
			RetentionRemoveTest("TestObjectLockRemoveRetentionCompliance", ObjectLockRetentionMode.Compliance, false, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존을 bypass 로 빈 Retention 으로 제거하면 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockRemoveRetentionComplianceBypass()
		{
			TestId = 59;
			RetentionRemoveTest("TestObjectLockRemoveRetentionComplianceBypass", ObjectLockRetentionMode.Compliance, true, false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존 중인 버전을 DeleteObject 로 지우면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockDeleteObjectCompliance()
		{
			TestId = 60;
			ComplianceDeleteTest("TestObjectLockDeleteObjectCompliance", false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존 중인 버전은 bypass 를 줘도 DeleteObject 로 지울 수 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockDeleteObjectComplianceBypass()
		{
			TestId = 61;
			ComplianceDeleteTest("TestObjectLockDeleteObjectComplianceBypass", true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존 중인 버전을 DeleteObjects 로 지우면 키별 AccessDenied 가 돌아오는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockDeleteObjectsCompliance()
		{
			TestId = 62;
			ComplianceDeleteObjectsTest("TestObjectLockDeleteObjectsCompliance", false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] COMPLIANCE 보존 중인 버전은 bypass 를 줘도 DeleteObjects 로 지울 수 없고 키별 AccessDenied 가 돌아오는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockDeleteObjectsComplianceBypass()
		{
			TestId = 63;
			ComplianceDeleteObjectsTest("TestObjectLockDeleteObjectsComplianceBypass", true);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] PutObject 헤더로 지정한 COMPLIANCE 를 GOVERNANCE 로 바꾸면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockChangeModeHeaderComplianceToGovernance()
		{
			TestId = 64;
			ComplianceHeaderToGovernanceTest("TestObjectLockChangeModeHeaderComplianceToGovernance", false);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Mode")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] PutObject 헤더로 지정한 COMPLIANCE 는 bypass 를 줘도 GOVERNANCE 로 바꿀 수 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockChangeModeHeaderComplianceToGovernanceBypass()
		{
			TestId = 65;
			ComplianceHeaderToGovernanceTest("TestObjectLockChangeModeHeaderComplianceToGovernanceBypass", true);
		}

		#region 보존 모드/기한 변경 (AWS 실측 기준)

		/// <summary>보존 기간(초). COMPLIANCE 는 만료 전에는 지울 수 없으므로 짧게 잡는다.</summary>
		private const int RetentionSeconds = 15;
		/// <summary>기한 연장/단축 폭(초). 단축해도 미래여야 한다.</summary>
		private const int RetentionDeltaSeconds = 5;

		/// <summary>지금부터 보존 기간 뒤(초 단위로 자름)</summary>
		private static DateTime RetentionBase()
		{
			var until = DateTime.UtcNow.AddSeconds(RetentionSeconds);
			return new DateTime(until.Ticks - until.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);
		}

		private static ObjectLockRetention RetentionOf(ObjectLockRetentionMode mode, DateTime until)
			=> new() { Mode = mode, RetainUntilDate = until };

		/// <summary>false 일 때는 헤더 자체를 보내지 않는다.</summary>
		private static bool? BypassHeader(bool bypass) => bypass ? true : null;

		private static void AssertAccessDenied(AggregateException e)
		{
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
			Assert.Equal(MainData.ACCESS_DENIED, GetErrorCode(e));
		}

		/// <summary>COMPLIANCE 버전은 bypass 를 줘도 지워지면 안 된다(WORM).</summary>
		private static void AssertComplianceProtected(S3Client client, string bucketName, string key, string versionId)
		{
			var e = Assert.Throws<AggregateException>(() =>
				client.DeleteObject(bucketName, key, versionId: versionId, bypassGovernanceRetention: true));
			AssertAccessDenied(e);
		}

		/// <summary>
		/// 보존 설정 후 다른 모드/기한으로 PutObjectRetention 을 보낸다. 허용이면 바뀐 값, 거부면 403 과 원래 값을 확인한다.
		/// 마지막 모드가 COMPLIANCE 면 bypass 삭제가 막히는지도 확인한다.
		/// </summary>
		private void RetentionChangeTest(string key, ObjectLockRetentionMode from, ObjectLockRetentionMode to,
			int deltaSeconds, bool bypass, bool allowed)
		{
			var client = GetClient();
			var bucketName = GetNewBucketName();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var versionId = client.PutObject(bucketName, key, body: key).VersionId;

			var retainUntil = RetentionBase();
			var initial = RetentionOf(from, retainUntil);
			var changed = RetentionOf(to, retainUntil.AddSeconds(deltaSeconds));
			try
			{
				client.PutObjectRetention(bucketName, key, initial, versionId: versionId);

				if (allowed)
					client.PutObjectRetention(bucketName, key, changed, versionId: versionId,
						bypassGovernanceRetention: BypassHeader(bypass));
				else
				{
					var e = Assert.Throws<AggregateException>(() => client.PutObjectRetention(bucketName, key, changed,
						versionId: versionId, bypassGovernanceRetention: BypassHeader(bypass)));
					AssertAccessDenied(e);
				}

				var expected = allowed ? changed : initial;
				var response = client.GetObjectRetention(bucketName, key, versionId: versionId);
				RetentionCompare(expected, response.Retention);

				if (expected.Mode == ObjectLockRetentionMode.Compliance)
					AssertComplianceProtected(client, bucketName, key, versionId);
			}
			finally
			{
				DeleteAfterRetentionExpires(client, bucketName, key, versionId,
					retainUntil.AddSeconds(Math.Abs(deltaSeconds)));
			}
		}

		/// <summary>빈 Retention 으로 보존 제거를 시도한다.</summary>
		private void RetentionRemoveTest(string key, ObjectLockRetentionMode mode, bool bypass, bool allowed)
		{
			var client = GetClient();
			var bucketName = GetNewBucketName();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var versionId = client.PutObject(bucketName, key, body: key).VersionId;

			var retainUntil = RetentionBase();
			var initial = RetentionOf(mode, retainUntil);
			var empty = new ObjectLockRetention();
			try
			{
				client.PutObjectRetention(bucketName, key, initial, versionId: versionId);

				if (allowed)
				{
					client.PutObjectRetention(bucketName, key, empty, versionId: versionId,
						bypassGovernanceRetention: BypassHeader(bypass));
					var e = Assert.Throws<AggregateException>(() => client.GetObjectRetention(bucketName, key, versionId: versionId));
					Assert.Equal(MainData.NO_SUCH_OBJECT_LOCK_CONFIGURATION, GetErrorCode(e));
				}
				else
				{
					var e = Assert.Throws<AggregateException>(() => client.PutObjectRetention(bucketName, key, empty,
						versionId: versionId, bypassGovernanceRetention: BypassHeader(bypass)));
					AssertAccessDenied(e);
					var response = client.GetObjectRetention(bucketName, key, versionId: versionId);
					RetentionCompare(initial, response.Retention);
				}
			}
			finally
			{
				DeleteAfterRetentionExpires(client, bucketName, key, versionId, retainUntil);
			}
		}

		/// <summary>COMPLIANCE 버전을 DeleteObject 로 지우면 bypass 여부와 상관없이 거부된다.</summary>
		private void ComplianceDeleteTest(string key, bool bypass)
		{
			var client = GetClient();
			var bucketName = GetNewBucketName();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var versionId = client.PutObject(bucketName, key, body: key).VersionId;

			var retainUntil = RetentionBase();
			var retention = RetentionOf(ObjectLockRetentionMode.Compliance, retainUntil);
			try
			{
				client.PutObjectRetention(bucketName, key, retention, versionId: versionId);

				var e = Assert.Throws<AggregateException>(() => client.DeleteObject(bucketName, key, versionId: versionId,
					bypassGovernanceRetention: BypassHeader(bypass)));
				AssertAccessDenied(e);

				var response = client.GetObjectRetention(bucketName, key, versionId: versionId);
				RetentionCompare(retention, response.Retention);
			}
			finally
			{
				DeleteAfterRetentionExpires(client, bucketName, key, versionId, retainUntil);
			}
		}

		/// <summary>COMPLIANCE 버전을 DeleteObjects 로 지우면 요청은 200 이고 키별로 AccessDenied 가 돌아온다.</summary>
		private void ComplianceDeleteObjectsTest(string key, bool bypass)
		{
			var client = GetClient();
			var bucketName = GetNewBucketName();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			var versionId = client.PutObject(bucketName, key, body: key).VersionId;

			var retainUntil = RetentionBase();
			var retention = RetentionOf(ObjectLockRetentionMode.Compliance, retainUntil);
			try
			{
				client.PutObjectRetention(bucketName, key, retention, versionId: versionId);

				// .NET SDK는 키별 오류가 있으면 DeleteObjectsException을 던지므로 예외에서 응답을 꺼낸다(요청 자체는 200).
				DeleteObjectsResponse response;
				var keyVersions = new System.Collections.Generic.List<KeyVersion>() { new() { Key = key, VersionId = versionId } };
				try { response = client.DeleteObjects(bucketName, keyVersions, bypassGovernanceRetention: BypassHeader(bypass)); }
				catch (AggregateException e) when (e.InnerException is DeleteObjectsException de) { response = de.Response; }
				Assert.Empty(response.DeletedObjects ?? []);
				Assert.Single(response.DeleteErrors);
				Assert.Equal(key, response.DeleteErrors[0].Key);
				Assert.Equal(MainData.ACCESS_DENIED, response.DeleteErrors[0].Code);

				var get = client.GetObjectRetention(bucketName, key, versionId: versionId);
				RetentionCompare(retention, get.Retention);
			}
			finally
			{
				DeleteAfterRetentionExpires(client, bucketName, key, versionId, retainUntil);
			}
		}

		/// <summary>PutObject 헤더로 지정한 COMPLIANCE 도 PutObjectRetention 으로 건 것과 똑같이 GOVERNANCE 로 바꿀 수 없다.</summary>
		private void ComplianceHeaderToGovernanceTest(string key, bool bypass)
		{
			var client = GetClient();
			var bucketName = GetNewBucketName();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);

			var retainUntil = RetentionBase();
			var compliance = RetentionOf(ObjectLockRetentionMode.Compliance, retainUntil);
			var governance = RetentionOf(ObjectLockRetentionMode.Governance, retainUntil);
			var versionId = client.PutObject(bucketName, key, body: key, md5Digest: S3Utils.GetMD5(key),
				objectLockMode: ObjectLockMode.Compliance, objectLockRetainUntilDate: retainUntil).VersionId;
			try
			{
				var head = client.HeadObject(bucketName, key, versionId: versionId);
				Assert.Equal(ObjectLockMode.Compliance, head.ObjectLockMode);
				Assert.Equal(retainUntil, head.ObjectLockRetainUntilDate?.ToUniversalTime());

				var e = Assert.Throws<AggregateException>(() => client.PutObjectRetention(bucketName, key, governance,
					versionId: versionId, bypassGovernanceRetention: BypassHeader(bypass)));
				AssertAccessDenied(e);

				var response = client.GetObjectRetention(bucketName, key, versionId: versionId);
				RetentionCompare(compliance, response.Retention);
				AssertComplianceProtected(client, bucketName, key, versionId);
			}
			finally
			{
				DeleteAfterRetentionExpires(client, bucketName, key, versionId, retainUntil);
			}
		}

		/// <summary>
		/// COMPLIANCE 로 잠긴 버전은 만료 전에는 삭제할 수 없어 버킷 정리가 실패한다. 만료될 때까지 재시도하며 삭제한다.
		/// GOVERNANCE 는 bypass 로 바로 지워진다. 서버와 클라이언트의 시계 차이를 고려해 넉넉히 기다린다.
		/// </summary>
		private static void DeleteAfterRetentionExpires(S3Client client, string bucketName, string key, string versionId,
			DateTime retainUntil)
		{
			var deadline = retainUntil.AddSeconds(60);
			while (true)
			{
				try
				{
					client.DeleteObject(bucketName, key, versionId: versionId, bypassGovernanceRetention: true);
					return;
				}
				catch (AggregateException e)
				{
					if (GetStatus(e) != HttpStatusCode.Forbidden || DateTime.UtcNow > deadline)
						throw;
					Delay(1000);
				}
			}
		}

		#endregion

		private static readonly DateTime RetentionDate = new(2030, 2, 1, 0, 0, 0, DateTimeKind.Utc);
		private static readonly DateTime PastDate = new(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc);

		/// <summary>Object Lock 을 켠 버킷을 만든다. (python create_bucket_object_lock)</summary>
		private string CreateBucketObjectLock(S3Client client)
		{
			var bucketName = GetNewBucketName();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			return bucketName;
		}

		private static ObjectLockConfiguration DefaultRetentionConfig(ObjectLockRetentionMode mode = null, int? days = null, int? years = null)
		{
			var retention = new DefaultRetention();
			if (mode != null) retention.Mode = mode;
			if (days.HasValue) retention.Days = days.Value;
			if (years.HasValue) retention.Years = years.Value;
			return new ObjectLockConfiguration() { ObjectLockEnabled = ObjectLockEnabled.Enabled, Rule = new ObjectLockRule() { DefaultRetention = retention } };
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "retention")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 보존 기한·법적 보존을 설정한 적이 없는 오브젝트의 잠금 정보를 조회하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockGetNotConfigured()
		{
			TestId = 37;
			var key = "TestObjectLockGetNotConfigured";
			var client = GetClient();
			var bucketName = CreateBucketObjectLock(client);
			client.PutObject(bucketName, key, body: "content");
			// 보존 기한·법적 보존을 설정한 적이 없는 오브젝트
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_OBJECT_LOCK_CONFIGURATION, () => client.GetObjectRetention(bucketName, key));
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_OBJECT_LOCK_CONFIGURATION, () => client.GetObjectLegalHold(bucketName, key));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "retention")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 지난 날짜로 보존 기한을 설정하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutObjRetentionPastDate()
		{
			TestId = 38;
			var key = "TestObjectLockPutObjRetentionPastDate";
			var client = GetClient();
			var bucketName = CreateBucketObjectLock(client);
			client.PutObject(bucketName, key, body: "content");
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_ARGUMENT,
				() => client.PutObjectRetention(bucketName, key, GovernanceRetention(PastDate)));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 존재하지 않는 오브젝트의 보존 기한·법적 보존을 설정, 조회하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockKeyNotExist()
		{
			TestId = 39;
			var key = "TestObjectLockKeyNotExist";
			var client = GetClient();
			var bucketName = CreateBucketObjectLock(client);
			var requests = new Action[]
			{
				() => client.PutObjectRetention(bucketName, key, GovernanceRetention(RetentionDate)),
				() => client.GetObjectRetention(bucketName, key),
				() => client.PutObjectLegalHold(bucketName, key, new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.On }),
				() => client.GetObjectLegalHold(bucketName, key),
			};
			foreach (var request in requests)
				AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_KEY, request);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 잘못된 잠금 헤더로 오브젝트를 업로드하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutObjectInvalidHeaders()
		{
			TestId = 40;
			var key = "TestObjectLockPutObjectInvalidHeaders";
			var client = GetClient();
			var bucketName = CreateBucketObjectLock(client);
			// 잠금 헤더가 있는 PutObject 는 Content-MD5 나 체크섬이 있어야 한다
			var md5 = S3Utils.GetMD5("content");
			var requests = new Action[]
			{
				// 모드만
				() => client.PutObject(bucketName, key, body: "content", md5Digest: md5, objectLockMode: ObjectLockMode.Governance),
				// 기한만
				() => client.PutObject(bucketName, key, body: "content", md5Digest: md5, objectLockRetainUntilDate: RetentionDate),
				// 지난 기한
				() => client.PutObject(bucketName, key, body: "content", md5Digest: md5, objectLockMode: ObjectLockMode.Governance, objectLockRetainUntilDate: PastDate),
				() => client.PutObject(bucketName, key, body: "content", md5Digest: md5, objectLockMode: new ObjectLockMode("INVALID"), objectLockRetainUntilDate: RetentionDate),
				() => client.PutObject(bucketName, key, body: "content", md5Digest: md5, objectLockLegalHoldStatus: new ObjectLockLegalHoldStatus("INVALID")),
			};
			foreach (var request in requests)
				AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_ARGUMENT, request);
			// HEAD 오류는 본문이 없어 상태 코드만 확인한다
			AssertS3Error(HttpStatusCode.NotFound, null, () => client.HeadObject(bucketName, key));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 비활성화] 잠금 헤더로 오브젝트를 업로드하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutObjectInvalidBucket()
		{
			TestId = 41;
			var key = "TestObjectLockPutObjectInvalidBucket";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var md5 = S3Utils.GetMD5("content");
			// Object Lock 을 켜지 않은 버킷에는 잠금 헤더를 쓸 수 없다
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_REQUEST,
				() => client.PutObject(bucketName, key, body: "content", md5Digest: md5, objectLockMode: ObjectLockMode.Governance, objectLockRetainUntilDate: RetentionDate));
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_REQUEST,
				() => client.PutObject(bucketName, key, body: "content", md5Digest: md5, objectLockLegalHoldStatus: ObjectLockLegalHoldStatus.On));
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "legalhold")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 법적 보존을 켜서 업로드한 버전은 bypass로도 삭제할 수 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockLegalHoldOnPutObject()
		{
			TestId = 42;
			var key = "TestObjectLockLegalHoldOnPutObject";
			var client = GetClient();
			var bucketName = CreateBucketObjectLock(client);
			// 잠금 헤더가 있는 PutObject 는 Content-MD5 나 체크섬이 있어야 한다
			var versionId = client.PutObject(bucketName, key, body: "content", md5Digest: S3Utils.GetMD5("content"),
				objectLockLegalHoldStatus: ObjectLockLegalHoldStatus.On).VersionId;
			try
			{
				var response = client.HeadObject(bucketName, key);
				Assert.Equal(ObjectLockLegalHoldStatus.On, response.ObjectLockLegalHoldStatus);
				Assert.Null(response.ObjectLockMode);

				// 버전을 지정하지 않은 삭제(삭제 마커)와 덮어쓰기는 막지 않는다
				Assert.Equal("true", client.DeleteObject(bucketName, key).DeleteMarker, ignoreCase: true);
				Assert.NotEqual(versionId, client.PutObject(bucketName, key, body: "new").VersionId);

				// 법적 보존 중인 버전은 bypass 를 줘도 지울 수 없다
				AssertS3Error(HttpStatusCode.Forbidden, MainData.ACCESS_DENIED,
					() => client.DeleteObject(bucketName, key, versionId: versionId, bypassGovernanceRetention: true));

				// .NET SDK는 키별 오류가 있으면 DeleteObjectsException을 던지므로 예외에서 응답을 꺼낸다.
				DeleteObjectsResponse deleteResponse;
				var keyVersions = new System.Collections.Generic.List<KeyVersion>() { new() { Key = key, VersionId = versionId } };
				try { deleteResponse = client.DeleteObjects(bucketName, keyVersions); }
				catch (AggregateException e) when (e.InnerException is DeleteObjectsException de) { deleteResponse = de.Response; }
				Assert.True(deleteResponse.DeletedObjects == null || deleteResponse.DeletedObjects.Count == 0);
				Assert.Equal(MainData.ACCESS_DENIED, deleteResponse.DeleteErrors[0].Code);
				Assert.Equal("content", GetBody(client.GetObject(bucketName, key, versionId: versionId)));
			}
			finally
			{
				client.PutObjectLegalHold(bucketName, key, new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.Off }, versionId: versionId);
			}
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 삭제 마커에 보존 기한·법적 보존을 설정, 조회하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockDeleteMarker()
		{
			TestId = 43;
			var key = "TestObjectLockDeleteMarker";
			var client = GetClient();
			var bucketName = CreateBucketObjectLock(client);
			client.PutObject(bucketName, key, body: "content");
			var markerId = client.DeleteObject(bucketName, key).VersionId;
			var retention = GovernanceRetention(RetentionDate);
			// 삭제 마커에는 보존 기한·법적 보존을 걸 수 없다(버전을 지정하든 않든)
			foreach (var versionId in new[] { markerId, null })
			{
				var requests = new Action[]
				{
					() => client.PutObjectRetention(bucketName, key, retention, versionId: versionId),
					() => client.GetObjectRetention(bucketName, key, versionId: versionId),
					() => client.PutObjectLegalHold(bucketName, key, new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.On }, versionId: versionId),
				};
				foreach (var request in requests)
					AssertS3Error(HttpStatusCode.MethodNotAllowed, MainData.METHOD_NOT_ALLOWED, request);
			}
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] 잘못된 기본 보존 규칙을 설정하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockPutObjLockInvalidRule()
		{
			TestId = 44;
			var client = GetClient();
			var bucketName = CreateBucketObjectLock(client);
			var governance = ObjectLockRetentionMode.Governance;

			// ObjectLockEnabled 누락, 모드 누락
			var noEnabled = DefaultRetentionConfig(governance, days: 1);
			noEnabled.ObjectLockEnabled = null;
			AssertS3Error(HttpStatusCode.BadRequest, MainData.MALFORMED_XML, () => client.PutObjectLockConfiguration(bucketName, noEnabled));
			AssertS3Error(HttpStatusCode.BadRequest, MainData.MALFORMED_XML,
				() => client.PutObjectLockConfiguration(bucketName, DefaultRetentionConfig(days: 1)));
			// 기간 누락
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_REQUEST,
				() => client.PutObjectLockConfiguration(bucketName, DefaultRetentionConfig(governance)));
			// 기본 보존 기간은 36500일(100년)까지
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_ARGUMENT,
				() => client.PutObjectLockConfiguration(bucketName, DefaultRetentionConfig(governance, days: 36501)));
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_ARGUMENT,
				() => client.PutObjectLockConfiguration(bucketName, DefaultRetentionConfig(governance, years: 101)));
			client.PutObjectLockConfiguration(bucketName, DefaultRetentionConfig(governance, days: 36500));
			var retention = client.GetObjectLockConfiguration(bucketName).ObjectLockConfiguration.Rule.DefaultRetention;
			Assert.Equal(governance, retention.Mode);
			Assert.Equal(36500, retention.Days);
			Assert.Null(retention.Years);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Check")]
		[Trait(MainData.Explanation, "[버킷의 Lock옵션을 활성화] Rule 없이 잠금 설정을 다시 넣으면 기본 보존 규칙이 지워지는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestObjectLockPutObjLockRemoveRule()
		{
			TestId = 45;
			var client = GetClient();
			var bucketName = CreateBucketObjectLock(client);
			client.PutObjectLockConfiguration(bucketName, GovernanceLockConfig());
			// Rule 없이 다시 넣으면 기본 보존 규칙이 지워진다
			client.PutObjectLockConfiguration(bucketName, new ObjectLockConfiguration() { ObjectLockEnabled = ObjectLockEnabled.Enabled });
			var conf = client.GetObjectLockConfiguration(bucketName).ObjectLockConfiguration;
			Assert.Equal(ObjectLockEnabled.Enabled, conf.ObjectLockEnabled);
			Assert.Null(conf.Rule);

			var key = "TestObjectLockPutObjLockRemoveRule";
			client.PutObject(bucketName, key, body: "content");
			Assert.Null(client.HeadObject(bucketName, key).ObjectLockMode);
		}

		[Fact]
		[Trait(MainData.Major, "Lock")]
		[Trait(MainData.Minor, "Access")]
		[Trait(MainData.Explanation, "다른 계정이 조회하거나 존재하지 않는 버킷의 잠금 설정을 조회하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestObjectLockGetObjLockAccessDenied()
		{
			TestId = 46;
			var client = GetClient();
			var bucketName = CreateBucketObjectLock(client);
			AssertS3Error(HttpStatusCode.Forbidden, MainData.ACCESS_DENIED, () => GetAltClient().GetObjectLockConfiguration(bucketName));
			var notExist = GetNewBucketName(false);
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_BUCKET, () => client.GetObjectLockConfiguration(notExist));
		}
	}
}
