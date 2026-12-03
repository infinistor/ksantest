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
using Newtonsoft.Json.Linq;
using s3tests.Utils;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Security.Cryptography;
using System.Text;
using Xunit;

namespace s3tests.Test
{
	public class Policy : TestBase
	{
		public Policy(Xunit.Abstractions.ITestOutputHelper Output) => this.Output = Output;

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Check")]
		[Trait(MainData.Explanation, "버킷에 정책 설정이 올바르게 적용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicy()
		{
			TestId = 1;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);
			var Key = "TestBucketPolicy";
			client.PutObject(bucketName, Key, body: Key);

			var Resource1 = "arn:aws:s3:::" + bucketName;
			var Resource2 = "arn:aws:s3:::" + bucketName + "/*";

			var PolicyDocument = new JObject()
			{
				{ MainData.PolicyVersion, MainData.PolicyVersionDate },
				{ MainData.PolicyStatement, new JArray()
				{
					 new JObject(){ { MainData.PolicyEffect, "Allow" },
									{ MainData.PolicyPrincipal, new JObject() { { "AWS", "*" } } },
									{ MainData.PolicyAction, "s3:ListBucket" },
									{ MainData.PolicyResource, new JArray() { Resource1, Resource2 } },
					 },
					}
				},
			};

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());

			var AltClient = GetAltClient();
			var Response = AltClient.ListObjects(bucketName);
			Assert.Single(Response.S3Objects);

			var GetResponse = client.GetBucketPolicy(bucketName);
			AssertSamePolicy(PolicyDocument.ToString(), GetResponse.Policy);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Check")]
		[Trait(MainData.Explanation, "버킷에 정책 설정이 올바르게 적용되는지 확인(ListObjectsV2)")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketV2Policy()
		{
			TestId = 2;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);
			var Key = "TestBucketV2Policy";
			client.PutObject(bucketName, Key, body: Key);

			var Resource1 = "arn:aws:s3:::" + bucketName;
			var Resource2 = "arn:aws:s3:::" + bucketName + "/*";

			var PolicyDocument = new JObject()
			{
				{MainData.PolicyVersion, MainData.PolicyVersionDate },
				{ MainData.PolicyStatement, new JArray()
				{
					 new JObject(){ { MainData.PolicyEffect, "Allow" },
									{ MainData.PolicyPrincipal, new JObject() { { "AWS", "*" } } },
									{ MainData.PolicyAction, "s3:ListBucket" },
									{ MainData.PolicyResource, new JArray() { Resource1, Resource2 } },
					 },
					}
				},
			};

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());

			var AltClient = GetAltClient();
			var Response = AltClient.ListObjectsV2(bucketName);
			Assert.Single(Response.S3Objects);

			var GetResponse = client.GetBucketPolicy(bucketName);
			AssertSamePolicy(PolicyDocument.ToString(), GetResponse.Policy);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Priority")]
		[Trait(MainData.Explanation, "버킷에 정책과 acl설정을 할 경우 정책 설정이 우선시됨을 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyAcl()
		{
			TestId = 3;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);
			var Key = "TestBucketPolicyAcl";
			// 오브젝트 ACL 로 인증 사용자에게 읽기를 준다
			client.PutObject(bucketName, Key, body: Key, acl: S3CannedACL.AuthenticatedRead);
			Assert.Equal(Key, GetBody(GetAltClient().GetObject(bucketName, Key)));

			PutPolicy(client, bucketName, Statement(MainData.PolicyEffectDeny, "s3:GetObject", ObjectArn(bucketName),
				principal: new JObject() { { "AWS", "*" } }));

			// ACL 이 허용해도 정책의 Deny 가 이긴다
			var AltClient = GetAltClient();
			AssertDenied(() => AltClient.GetObject(bucketName, Key));
			// 정책을 지우면 ACL 대로 다시 읽을 수 있다
			client.DeleteBucketPolicy(bucketName);
			Assert.Equal(Key, GetBody(GetAltClient().GetObject(bucketName, Key)));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Priority")]
		[Trait(MainData.Explanation, "버킷에 정책과 acl설정을 할 경우 정책 설정이 우선시됨을 확인(ListObjectsV2)")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketV2PolicyAcl()
		{
			TestId = 4;

			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);
			var Key = "TestBucketV2PolicyAcl";
			client.PutObject(bucketName, Key, body: Key);

			var Resource1 = "arn:aws:s3:::" + bucketName;
			var Resource2 = "arn:aws:s3:::" + bucketName + "/*";

			var PolicyDocument = new JObject()
			{
				{MainData.PolicyVersion, MainData.PolicyVersionDate },
				{ MainData.PolicyStatement, new JArray()
				{
					 new JObject(){ { MainData.PolicyEffect, MainData.PolicyEffectDeny },
									{ MainData.PolicyPrincipal, new JObject() { { "AWS", "*" } } },
									{ MainData.PolicyAction, "s3:ListBucket" },
									{ MainData.PolicyResource, new JArray() { Resource1, Resource2 } },
					 },
					}
				},
			};
			client.PutBucketACL(bucketName, acl: S3CannedACL.AuthenticatedRead);
			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());

			var AltClient = GetAltClient();
			var e = Assert.Throws<AggregateException>(() => AltClient.ListObjectsV2(bucketName));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
			Assert.Equal(MainData.ACCESS_DENIED, GetErrorCode(e));

			client.DeleteBucketPolicy(bucketName);
			client.PutBucketACL(bucketName, acl: S3CannedACL.PublicRead);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Taggings")]
		[Trait(MainData.Explanation, "정책설정으로 오브젝트의 태그목록 읽기를 public-read로 설정했을때 올바르게 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestGetTagsAclPublic()
		{
			TestId = 5;
			var Key = "TestGetTagsAclPublic";
			var client = GetClient();
			var bucketName = SetupKeyWithRandomContent(Key, bucketName: GetNewBucketCannedAcl(client), client: client);

			var Resource = S3Utils.MakeArnResource(string.Format("{0}/{1}", bucketName, Key));
			var PolicyDocument = S3Utils.MakeJsonPolicy("s3:GetObjectTagging", Resource);

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());

			var InputTagset = S3Utils.MakeSimpleTagset(10);
			var PutResponse = client.PutObjectTagging(bucketName, Key, InputTagset);
			Assert.Equal(HttpStatusCode.OK, PutResponse.HttpStatusCode);

			var AltClient = GetAltClient();

			var GetResponse = AltClient.GetObjectTagging(bucketName, Key);
			TaggingCompare(InputTagset.TagSet, GetResponse.Tagging);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Tagging")]
		[Trait(MainData.Explanation, "정책설정으로 오브젝트의 태그 입력을 public-read로 설정했을때 올바르게 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestPutTagsAclPublic()
		{
			TestId = 6;
			var Key = "TestPutTagsAclPublic";
			var client = GetClient();
			var bucketName = SetupKeyWithRandomContent(Key, bucketName: GetNewBucketCannedAcl(client), client: client);

			var Resource = S3Utils.MakeArnResource(string.Format("{0}/{1}", bucketName, Key));
			var PolicyDocument = S3Utils.MakeJsonPolicy("s3:PutObjectTagging", Resource);

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());

			var InputTagset = S3Utils.MakeSimpleTagset(10);
			var AltClient = GetAltClient();
			var PutResponse = AltClient.PutObjectTagging(bucketName, Key, InputTagset);
			Assert.Equal(HttpStatusCode.OK, PutResponse.HttpStatusCode);

			var GetResponse = client.GetObjectTagging(bucketName, Key);
			TaggingCompare(InputTagset.TagSet, GetResponse.Tagging);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Tagging")]
		[Trait(MainData.Explanation, "정책설정으로 오브젝트의 태그 삭제를 public-read로 설정했을때 올바르게 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestDeleteTagsObjPublic()
		{
			TestId = 7;
			var Key = "TestDeleteTagsObjPublic";
			var client = GetClient();
			var bucketName = SetupKeyWithRandomContent(Key, bucketName: GetNewBucketCannedAcl(client), client: client);

			var Resource = S3Utils.MakeArnResource(string.Format("{0}/{1}", bucketName, Key));
			var PolicyDocument = S3Utils.MakeJsonPolicy("s3:DeleteObjectTagging", Resource);

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());

			var InputTagset = S3Utils.MakeSimpleTagset(10);
			var PutResponse = client.PutObjectTagging(bucketName, Key, InputTagset);
			Assert.Equal(HttpStatusCode.OK, PutResponse.HttpStatusCode);

			var AltClient = GetAltClient();
			var DelResponse = AltClient.DeleteObjectTagging(bucketName, Key);
			Assert.Equal(HttpStatusCode.NoContent, DelResponse.HttpStatusCode);

			var GetResponse = client.GetObjectTagging(bucketName, Key);
			Assert.Empty(GetResponse.Tagging);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Tag Options")]
		[Trait(MainData.Explanation, "[오브젝트의 태그에 'security'키 이름이 존재하며 키값이 public 일때만 모든유저에게 GetObject허용]" +
									 "조건부 정책설정시 올바르게 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyGetObjExistingTag()
		{
			TestId = 8;
			var publictag = "publictag";
			var privatetag = "privatetag";
			var invalidtag = "invalidtag";
			var client = GetClient();
			var bucketName = SetupObjects([publictag, privatetag, invalidtag], GetNewBucketCannedAcl(client));

			var TagConditional = new JObject() {
				{ "StringEquals",
					new JObject() {
						{ "s3:ExistingObjectTag/security", "public" }
					}
				}
			};

			var Resource = S3Utils.MakeArnResource(string.Format("{0}/{1}", bucketName, "*"));
			var PolicyDocument = S3Utils.MakeJsonPolicy("s3:GetObject", Resource, conditions: TagConditional);

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());

			var InputTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security", Value="public" },
					new() { Key= "foo", Value="bar" },
				],
			};
			var Response = client.PutObjectTagging(bucketName, publictag, InputTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			InputTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security", Value="private" },
				],
			};
			Response = client.PutObjectTagging(bucketName, privatetag, InputTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			InputTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security1", Value="public" },
				],
			};
			Response = client.PutObjectTagging(bucketName, invalidtag, InputTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			var AltClient = GetAltClient();
			var GetResponse = AltClient.GetObject(bucketName, publictag);
			Assert.Equal(HttpStatusCode.OK, GetResponse.HttpStatusCode);

			var e = Assert.Throws<AggregateException>(() => AltClient.GetObject(bucketName, privatetag));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));

			e = Assert.Throws<AggregateException>(() => AltClient.GetObject(bucketName, invalidtag));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Tag Options")]
		[Trait(MainData.Explanation, "[오브젝트의 태그에 'security'키 이름이 존재하며 키값이 public 일때만 " +
									 "모든유저에게 GetObjectTagging허용] 조건부 정책설정시 올바르게 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyGetObjTaggingExistingTag()
		{
			TestId = 9;
			var publictag = "publictag";
			var privatetag = "privatetag";
			var invalidtag = "invalidtag";
			var client = GetClient();
			var bucketName = SetupObjects([publictag, privatetag, invalidtag], GetNewBucketCannedAcl(client));

			var TagConditional = new JObject() {
				{ "StringEquals",
					new JObject() {
						{ "s3:ExistingObjectTag/security", "public" }
					}
				}
			};

			var Resource = S3Utils.MakeArnResource(string.Format("{0}/{1}", bucketName, "*"));
			var PolicyDocument = S3Utils.MakeJsonPolicy("s3:GetObjectTagging", Resource, conditions: TagConditional);

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());

			var InputTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security", Value="public" },
					new() { Key= "foo", Value="bar" },
				],
			};
			var Response = client.PutObjectTagging(bucketName, publictag, InputTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			InputTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security", Value="private" },
				],
			};
			Response = client.PutObjectTagging(bucketName, privatetag, InputTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			InputTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security1", Value="public" },
				],
			};
			Response = client.PutObjectTagging(bucketName, invalidtag, InputTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			var AltClient = GetAltClient();
			var GetResponse = AltClient.GetObjectTagging(bucketName, publictag);
			Assert.Equal(HttpStatusCode.OK, GetResponse.HttpStatusCode);

			var e = Assert.Throws<AggregateException>(() => AltClient.GetObject(bucketName, publictag));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));

			e = Assert.Throws<AggregateException>(() => AltClient.GetObjectTagging(bucketName, privatetag));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));

			e = Assert.Throws<AggregateException>(() => AltClient.GetObjectTagging(bucketName, invalidtag));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Tag Options")]
		[Trait(MainData.Explanation, "[오브젝트의 태그에 'security'키 이름이 존재하며 키값이 public 일때만 " +
									 "모든유저에게 PutObjectTagging허용] 조건부 정책설정시 올바르게 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyPutObjTaggingExistingTag()
		{
			TestId = 10;
			var publictag = "publictag";
			var privatetag = "privatetag";
			var invalidtag = "invalidtag";
			var client = GetClient();
			var bucketName = SetupObjects([publictag, privatetag, invalidtag], GetNewBucketCannedAcl(client));

			var TagConditional = new JObject() {
				{ "StringEquals",
					new JObject() {
						{ "s3:ExistingObjectTag/security", "public" }
					}
				}
			};

			var Resource = S3Utils.MakeArnResource(string.Format("{0}/{1}", bucketName, "*"));
			var PolicyDocument = S3Utils.MakeJsonPolicy("s3:PutObjectTagging", Resource, conditions: TagConditional);

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());

			var InputTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security", Value="public" },
					new() { Key= "foo", Value="bar" },
				],
			};
			var Response = client.PutObjectTagging(bucketName, publictag, InputTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			InputTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security", Value="private" },
				],
			};
			Response = client.PutObjectTagging(bucketName, privatetag, InputTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			InputTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security1", Value="public" },
				],
			};
			Response = client.PutObjectTagging(bucketName, invalidtag, InputTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);


			var TestTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security", Value="public" },
					new() { Key= "foo", Value="bar" },
				],
			};

			var AltClient = GetAltClient();
			Response = AltClient.PutObjectTagging(bucketName, publictag, TestTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			var e = Assert.Throws<AggregateException>(() => AltClient.PutObjectTagging(bucketName, privatetag, TestTagset));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));

			TestTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security", Value="private" },
				],
			};
			Response = AltClient.PutObjectTagging(bucketName, publictag, TestTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);


			TestTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security", Value="public" },
					new() { Key= "foo", Value="bar" },
				],
			};

			e = Assert.Throws<AggregateException>(() => AltClient.PutObjectTagging(bucketName, publictag, TestTagset));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Path Options")]
		[Trait(MainData.Explanation, "[복사하려는 경로명이 'bucketName/public/*'에 해당할 경우에만 모든유저에게 PutObject허용]" +
									 "조건부 정책설정시 올바르게 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyPutObjCopySource()
		{
			TestId = 11;
			var public_foo = "public/foo";
			var public_bar = "public/bar";
			var private_foo = "private/foo";
			var client = GetClient();
			var SrcbucketName = SetupObjects([public_foo, public_bar, private_foo], GetNewBucketCannedAcl(client));

			var SrcResource = S3Utils.MakeArnResource(string.Format("{0}/{1}", SrcbucketName, "*"));
			var SrcPolicyDocument = S3Utils.MakeJsonPolicy("s3:GetObject", SrcResource);
			client.PutBucketPolicy(SrcbucketName, SrcPolicyDocument.ToString());

			var DestbucketName = GetNewBucketCannedAcl(client);

			var TagConditional = new JObject() {
				{ "StringLike",
					new JObject() {
						{ "s3:x-amz-copy-source", string.Format("{0}/public/*", SrcbucketName) }
					}
				}
			};
			var Resource = S3Utils.MakeArnResource(string.Format("{0}/{1}", DestbucketName, "*"));
			var DestPolicyDocument = S3Utils.MakeJsonPolicy("s3:PutObject", Resource, conditions: TagConditional);
			client.PutBucketPolicy(DestbucketName, DestPolicyDocument.ToString());

			var AltClient = GetAltClient();
			var new_foo = "new_foo";
			AltClient.CopyObject(SrcbucketName, public_foo, DestbucketName, new_foo);

			var Response = AltClient.GetObject(DestbucketName, new_foo);
			var body = S3Utils.GetBody(Response);
			Assert.Equal(public_foo, body);

			var new_foo2 = "new_foo2";
			AltClient.CopyObject(SrcbucketName, public_bar, DestbucketName, new_foo2);

			var Response2 = AltClient.GetObject(DestbucketName, new_foo2);
			var Body2 = S3Utils.GetBody(Response2);
			Assert.Equal(public_bar, Body2);

			AssertDenied(() => AltClient.CopyObject(SrcbucketName, private_foo, DestbucketName, new_foo2));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Metadata Options")]
		[Trait(MainData.Explanation, "[오브젝트의 메타데이터값이'x-amz-metadata-directive=COPY'일 경우에만 모든유저에게 PutObject허용] " +
									 "조건부 정책설정시 올바르게 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyPutObjCopySourceMeta()
		{
			TestId = 12;
			var public_foo = "public/foo";
			var public_bar = "public/bar";
			var client = GetClient();
			var SrcbucketName = SetupObjects([public_foo, public_bar], GetNewBucketCannedAcl(client));

			var SrcResource = S3Utils.MakeArnResource(string.Format("{0}/{1}", SrcbucketName, "*"));
			var PolicyDocument = S3Utils.MakeJsonPolicy("s3:GetObject", SrcResource);
			client.PutBucketPolicy(SrcbucketName, PolicyDocument.ToString());

			var DestbucketName = GetNewBucketCannedAcl(client);

			var S3Conditional = new JObject() {
				{ "StringEquals",
					new JObject() {
						{ "s3:x-amz-metadata-directive", "COPY" }
					}
				}
			};
			var Resource = S3Utils.MakeArnResource(string.Format("{0}/{1}", DestbucketName, "*"));
			PolicyDocument = S3Utils.MakeJsonPolicy("s3:PutObject", Resource, conditions: S3Conditional);
			client.PutBucketPolicy(DestbucketName, PolicyDocument.ToString());

			var AltClient = GetAltClient();
			var new_foo = "new_foo";
			AltClient.CopyObject(SrcbucketName, public_foo, DestbucketName, new_foo, metadataDirective: S3MetadataDirective.COPY);

			var Response = AltClient.GetObject(DestbucketName, new_foo);
			var body = S3Utils.GetBody(Response);
			Assert.Equal(public_foo, body);

			var new_foo2 = "new_foo2";
			AltClient.CopyObject(SrcbucketName, public_bar, DestbucketName, new_foo2);

			Response = AltClient.GetObject(DestbucketName, new_foo2);
			body = S3Utils.GetBody(Response);
			Assert.Equal(public_bar, body);

			AssertDenied(() => AltClient.CopyObject(SrcbucketName, public_bar, DestbucketName, new_foo2, metadataDirective: S3MetadataDirective.REPLACE));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "acl Options")]
		[Trait(MainData.Explanation, "[PutObject는 모든유저에게 허용하지만 권한설정에 'public*'이 포함되면 업로드허용하지 않음] " +
									 "조건부 정책설정시 올바르게 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyPutObjAcl()
		{
			TestId = 13;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);

			var Conditional = new JObject() {
				{ "StringLike",
					new JObject() {
						{ "s3:x-amz-acl", "public*" }
					}
				}
			};
			var Resource = S3Utils.MakeArnResource(string.Format("{0}/{1}", bucketName, "*"));
			var s1 = S3Utils.MakeJsonStatement("s3:PutObject", Resource);
			var s2 = S3Utils.MakeJsonStatement("s3:PutObject", Resource, effect: MainData.PolicyEffectDeny, conditions: Conditional);
			var PolicyDocument = S3Utils.MakeJsonPolicy([s1, s2]);

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());

			var AltClient = GetAltClient();
			var Key1 = "TestBucketPolicyPutObjAcl-000";

			var Response = AltClient.PutObject(bucketName, Key1, body: Key1);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			var Key2 = "TestBucketPolicyPutObjAcl-001";
			var Headers = new List<KeyValuePair<string, string>>() { new("x-amz-acl", "public-read") };

			var e = Assert.Throws<AggregateException>(() => AltClient.PutObject(bucketName, Key2, body: Key2, headerList: Headers));
			Assert.Equal(HttpStatusCode.Forbidden, GetStatus(e));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Grant Options")]
		[Trait(MainData.Explanation, "[오브젝트의 grant-full-control이 메인유저일 경우에만 모든유저에게 PutObject허용] " +
									 "조건부 정책설정시 올바르게 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyPutObjGrant()
		{
			TestId = 14;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);
			var bucketName2 = GetNewBucketCannedAcl(client);

			var MainUserId = Config.MainUser.UserId;
			var AltUserId = Config.AltUser.UserId;

			var OwnerId_str = "id=" + MainUserId;

			var S3Conditional = new JObject() {
				{ "StringEquals",
					new JObject() {
						{ "s3:x-amz-grant-full-control", OwnerId_str}
					}
				}
			};

			var Resource = S3Utils.MakeArnResource(string.Format("{0}/{1}", bucketName, "*"));
			var PolicyDocument = S3Utils.MakeJsonPolicy("s3:PutObject", Resource, conditions: S3Conditional);

			var Resource2 = S3Utils.MakeArnResource(string.Format("{0}/{1}", bucketName2, "*"));
			var PolicyDocument2 = S3Utils.MakeJsonPolicy("s3:PutObject", Resource2);

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());
			client.PutBucketPolicy(bucketName2, PolicyDocument2.ToString());

			var AltClient = GetAltClient();
			var Key1 = "TestBucketPolicyPutObjGrant-000";

			var Headers = new List<KeyValuePair<string, string>>() { new("x-amz-grant-full-control", OwnerId_str) };

			var Response = AltClient.PutObject(bucketName, Key1, body: Key1, headerList: Headers);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			var Key2 = "TestBucketPolicyPutObjGrant-001";
			Response = AltClient.PutObject(bucketName2, Key2, body: Key2);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			var Acl1Response = client.GetObjectACL(bucketName, Key1);

			// 권한을 주지 않고 올린 오브젝트는 올린 사용자의 것이라 버킷 소유자도 ACL 을 읽을 수 없다
			AssertDenied(() => client.GetObjectACL(bucketName2, Key2));

			var Acl2Response = AltClient.GetObjectACL(bucketName2, Key2);

			Assert.Equal(MainUserId, Acl1Response.AccessControlList.Grants[0].Grantee.CanonicalUser);
			Assert.Equal(AltUserId, Acl2Response.AccessControlList.Grants[0].Grantee.CanonicalUser);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Tag Options")]
		[Trait(MainData.Explanation, "[오브젝트의 태그에 'security'키 이름이 존재하며 키값이 public 일때만 모든유저에게 GetObjectACL허용]" +
									 "조건부 정책설정시 올바르게 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyGetObjAclExistingTag()
		{
			TestId = 15;
			var publictag = "publictag";
			var privatetag = "privatetag";
			var invalidtag = "invalidtag";
			var client = GetClient();
			var bucketName = SetupObjects([publictag, privatetag, invalidtag], GetNewBucketCannedAcl(client));

			var TagConditional = new JObject() {
				{ "StringEquals",
					new JObject() {
						{ "s3:ExistingObjectTag/security", "public" }
					}
				}
			};

			var Resource = S3Utils.MakeArnResource(string.Format("{0}/{1}", bucketName, "*"));
			var PolicyDocument = S3Utils.MakeJsonPolicy("s3:GetObjectAcl", Resource, conditions: TagConditional);

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());

			var InputTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security", Value="public" },
					new() { Key= "foo", Value="bar" },
				],
			};
			var Response = client.PutObjectTagging(bucketName, publictag, InputTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			InputTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security", Value="private" },
				],
			};
			Response = client.PutObjectTagging(bucketName, privatetag, InputTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);

			InputTagset = new Tagging()
			{
				TagSet =
				[
					new() { Key= "security1", Value="public" },
				],
			};
			Response = client.PutObjectTagging(bucketName, invalidtag, InputTagset);
			Assert.Equal(HttpStatusCode.OK, Response.HttpStatusCode);


			var AltClient = GetAltClient();
			var ACLResponse = AltClient.GetObjectACL(bucketName, publictag);
			Assert.NotNull(ACLResponse);

			AssertDenied(() => AltClient.GetObject(bucketName, publictag));
			// 태그 값이 다르거나 태그 키가 없으면 ACL 도 읽을 수 없다
			AssertDenied(() => AltClient.GetObjectACL(bucketName, privatetag));
			AssertDenied(() => AltClient.GetObjectACL(bucketName, invalidtag));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Status")]
		[Trait(MainData.Explanation, "[모든 사용자가 버킷에 public-read권한을 가지는 정책] 버킷의 정책상태가 올바르게 변경되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyStatusWithAllUser()
		{
			TestId = 16;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);

			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_BUCKET_POLICY, () => client.GetBucketPolicyStatus(bucketName));

			var Resource1 = MainData.PolicyResourcePrefix + bucketName;
			var Resource2 = MainData.PolicyResourcePrefix + bucketName + "/*";

			var PolicyDocument = new JObject()
			{
				{MainData.PolicyVersion, MainData.PolicyVersionDate },
				{ MainData.PolicyStatement, new JArray()
				{
					 new JObject(){ { MainData.PolicyEffect, MainData.PolicyEffectAllow },
									{ MainData.PolicyPrincipal, new JObject() { { "AWS", "*" } } },
									{ MainData.PolicyAction, "s3:ListBucket" },
									{ MainData.PolicyResource, new JArray() { Resource1, Resource2 } },
					 },
					}
				},
			};

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());
			var Response = client.GetBucketPolicyStatus(bucketName);
			Assert.True(Response.PolicyStatus.IsPublic);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Status")]
		[Trait(MainData.Explanation, "[특정 사용자(CanonicalUser)에게만 접근을 허용하는 정책] 버킷의 정책상태가 public이 아님을 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyStatusWithSpecificUserAccess()
		{
			TestId = 17;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);

			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_BUCKET_POLICY, () => client.GetBucketPolicyStatus(bucketName));

			var Resource1 = MainData.PolicyResourcePrefix + bucketName;
			var Resource2 = MainData.PolicyResourcePrefix + bucketName + "/*";

			var PolicyDocument = new JObject()
			{
				{ MainData.PolicyVersion, MainData.PolicyVersionDate },
				{ MainData.PolicyStatement, new JArray()
				{
					 new JObject(){ { MainData.PolicyEffect, MainData.PolicyEffectAllow },
									{ MainData.PolicyPrincipal, new JObject() { { "CanonicalUser", Config.MainUser.UserId } } },
									{ MainData.PolicyAction, "s3:ListBucket" },
									{ MainData.PolicyResource, new JArray() { Resource1, Resource2 } },
					 },
					}
				},
			};

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());
			var Response = client.GetBucketPolicyStatus(bucketName);
			Assert.False(Response.PolicyStatus.IsPublic);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Status")]
		[Trait(MainData.Explanation, "[매우 넓은 IP 범위(0.0.0.0/1)를 허용하는 정책] 버킷의 정책상태가 public임을 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyStatusWithWideIPRange()
		{
			TestId = 18;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);

			var PolicyDocument = new JObject()
			{
				{ MainData.PolicyVersion, MainData.PolicyVersionDate },
				{ MainData.PolicyStatement, new JArray()
				{
					 new JObject(){ { MainData.PolicyEffect, MainData.PolicyEffectAllow },
									{ MainData.PolicyPrincipal, new JObject() { { "AWS", "*" } } },
									{ MainData.PolicyAction, "s3:GetObject" },
									{ MainData.PolicyResource, S3Utils.MakeArnResource(string.Format("{0}/*", bucketName)) },
									{ MainData.PolicyCondition, new JObject() { { "IpAddress", new JObject() { { "aws:SourceIp", "0.0.0.0/1" } } } } },
					 },
					}
				},
			};

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());
			var Response = client.GetBucketPolicyStatus(bucketName);
			Assert.True(Response.PolicyStatus.IsPublic);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Status")]
		[Trait(MainData.Explanation, "[특정 IP 범위(192.168.1.0/24)만 허용하는 정책] 버킷의 정책상태가 public이 아님을 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyStatusWithIPRange()
		{
			TestId = 19;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);

			var PolicyDocument = new JObject()
			{
				{ MainData.PolicyVersion, MainData.PolicyVersionDate },
				{ MainData.PolicyStatement, new JArray()
				{
					 new JObject(){ { MainData.PolicyEffect, MainData.PolicyEffectAllow },
									{ MainData.PolicyPrincipal, new JObject() { { "AWS", "*" } } },
									{ MainData.PolicyAction, "s3:GetObject" },
									{ MainData.PolicyResource, new JArray() { S3Utils.MakeArnResource(string.Format("{0}/*", bucketName)) } },
									{ MainData.PolicyCondition, new JObject() { { "IpAddress", new JObject() { { "aws:SourceIp", "192.168.1.0/24" } } } } },
					 },
					}
				},
			};

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());
			var Response = client.GetBucketPolicyStatus(bucketName);
			Assert.False(Response.PolicyStatus.IsPublic);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Status")]
		[Trait(MainData.Explanation, "[특정 시간대에만 접근을 허용하는 정책] 버킷의 정책상태가 public임을 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyStatusWithTimeCondition()
		{
			TestId = 20;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);

			var Resource = S3Utils.MakeArnResource(string.Format("{0}/*", bucketName));

			var StartTime = DateTime.UtcNow.AddMinutes(10).ToString("yyyy-MM-ddTHH:mm:ssZ");
			var EndTime = DateTime.UtcNow.AddMinutes(10).AddSeconds(1).ToString("yyyy-MM-ddTHH:mm:ssZ");

			var PolicyDocument = new JObject()
			{
				{ MainData.PolicyVersion, MainData.PolicyVersionDate },
				{ MainData.PolicyStatement, new JArray()
				{
					 new JObject(){ { MainData.PolicyEffect, MainData.PolicyEffectAllow },
									{ MainData.PolicyPrincipal, new JObject() { { "AWS", "*" } } },
									{ MainData.PolicyAction, "s3:GetObject" },
									{ MainData.PolicyResource, Resource },
									{ MainData.PolicyCondition, new JObject() {
										{ "DateGreaterThan", new JObject() { { "aws:CurrentTime", StartTime } } },
										{ "DateLessThan", new JObject() { { "aws:CurrentTime", EndTime } } },
									} },
					 },
					}
				},
			};

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());
			var Response = client.GetBucketPolicyStatus(bucketName);
			Assert.True(Response.PolicyStatus.IsPublic);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Status")]
		[Trait(MainData.Explanation, "[오브젝트 태그 조건이 있는 정책] 버킷의 정책상태가 public임을 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyStatusWithTagCondition()
		{
			TestId = 21;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);

			var Resource = S3Utils.MakeArnResource(string.Format("{0}/*", bucketName));

			var PolicyDocument = new JObject()
			{
				{ MainData.PolicyVersion, MainData.PolicyVersionDate },
				{ MainData.PolicyStatement, new JArray()
				{
					 new JObject(){ { MainData.PolicyEffect, MainData.PolicyEffectAllow },
									{ MainData.PolicyPrincipal, new JObject() { { "AWS", "*" } } },
									{ MainData.PolicyAction, "s3:GetObject" },
									{ MainData.PolicyResource, Resource },
									{ MainData.PolicyCondition, new JObject() { { "StringEquals", new JObject() { { "s3:ExistingObjectTag/access", "restricted" } } } } },
					 },
					}
				},
			};

			client.PutBucketPolicy(bucketName, PolicyDocument.ToString());
			var Response = client.GetBucketPolicyStatus(bucketName);
			Assert.True(Response.PolicyStatus.IsPublic);
		}

		/// <summary>모든 주체의 GetObject 를 거부하는 문장. (python _deny_statement)</summary>
		private static JObject DenyStatement(string bucketName) => new()
		{
			{ MainData.PolicyEffect, MainData.PolicyEffectDeny },
			{ MainData.PolicyPrincipal, "*" },
			{ MainData.PolicyAction, "s3:GetObject" },
			{ MainData.PolicyResource, $"{MainData.PolicyResourcePrefix}{bucketName}/*" },
		};

		/// <summary>거부 문장의 한 항목을 덮어쓴다.</summary>
		private static JObject DenyStatement(string bucketName, string name, JToken value)
		{
			var statement = DenyStatement(bucketName);
			statement[name] = value;
			return statement;
		}

		private static string MakePolicyDocument(string version, params JObject[] statements) => new JObject()
		{
			{ MainData.PolicyVersion, version },
			{ MainData.PolicyStatement, new JArray(statements) },
		}.ToString(Newtonsoft.Json.Formatting.None);

		private static string MakePolicyDocument(params JObject[] statements)
			=> MakePolicyDocument(MainData.PolicyVersionDate, statements);

		private static void AssertMalformedPolicy(S3Client client, string bucketName, string policy)
			=> AssertS3Error(HttpStatusCode.BadRequest, MainData.MALFORMED_POLICY, () => client.PutBucketPolicy(bucketName, policy));

		private static void AssertSamePolicy(string expected, string actual)
			=> Assert.True(JToken.DeepEquals(JObject.Parse(expected), JObject.Parse(actual)), $"expected: {expected}, actual: {actual}");

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Get")]
		[Trait(MainData.Explanation, "정책이 없는 버킷의 정책·정책 상태를 조회하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyGetNotExist()
		{
			TestId = 22;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			CheckErrorResponse(HttpStatusCode.NotFound, () => client.GetBucketPolicy(bucketName), MainData.NO_SUCH_BUCKET_POLICY);
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_BUCKET_POLICY, () => client.GetBucketPolicyStatus(bucketName));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Delete")]
		[Trait(MainData.Explanation, "정책이 없는 버킷의 정책을 삭제해도 성공하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyDeleteNotExist()
		{
			TestId = 23;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			// 정책이 없어도 삭제는 성공한다
			var response = client.DeleteBucketPolicy(bucketName);
			Assert.Equal(HttpStatusCode.NoContent, response.HttpStatusCode);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Check")]
		[Trait(MainData.Explanation, "버킷 정책의 설정, 조회, 삭제가 올바르게 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyPutGetDelete()
		{
			TestId = 24;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var policy = MakePolicyDocument(DenyStatement(bucketName, "Sid", "deny-get"));
			client.PutBucketPolicy(bucketName, policy);

			AssertSamePolicy(policy, client.GetBucketPolicy(bucketName).Policy);
			Assert.False(client.GetBucketPolicyStatus(bucketName).PolicyStatus.IsPublic);

			client.DeleteBucketPolicy(bucketName);
			CheckErrorResponse(HttpStatusCode.NotFound, () => client.GetBucketPolicy(bucketName), MainData.NO_SUCH_BUCKET_POLICY);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "존재하지 않는 버킷의 정책을 조회, 설정, 삭제하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyBucketNotExist()
		{
			TestId = 25;
			var client = GetClient();
			var bucketName = GetNewBucketName(false);
			var policy = MakePolicyDocument(DenyStatement(bucketName));
			CheckErrorResponse(HttpStatusCode.NotFound, () => client.GetBucketPolicy(bucketName), MainData.NO_SUCH_BUCKET);
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_BUCKET, () => client.PutBucketPolicy(bucketName, policy));
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_BUCKET, () => client.DeleteBucketPolicy(bucketName));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Access")]
		[Trait(MainData.Explanation, "다른 계정이 버킷 정책을 조회, 설정, 삭제하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyAccessDenied()
		{
			TestId = 26;
			var client = GetClient();
			var altClient = GetAltClient();
			var bucketName = GetNewBucket(client);
			var policy = MakePolicyDocument(DenyStatement(bucketName));
			client.PutBucketPolicy(bucketName, policy);

			AssertS3Error(HttpStatusCode.Forbidden, MainData.ACCESS_DENIED, () => altClient.GetBucketPolicy(bucketName));
			AssertS3Error(HttpStatusCode.Forbidden, MainData.ACCESS_DENIED, () => altClient.PutBucketPolicy(bucketName, policy));
			AssertS3Error(HttpStatusCode.Forbidden, MainData.ACCESS_DENIED, () => altClient.DeleteBucketPolicy(bucketName));
			// 정책은 그대로 남아 있다
			AssertSamePolicy(policy, client.GetBucketPolicy(bucketName).Policy);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "JSON 형식이 아니거나 문장이 없거나 버전이 잘못된 정책을 설정하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyInvalidJson()
		{
			TestId = 27;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			AssertMalformedPolicy(client, bucketName, "not json");
			// Statement 가 비어 있다
			AssertMalformedPolicy(client, bucketName, MakePolicyDocument());
			AssertMalformedPolicy(client, bucketName, MakePolicyDocument("2020-01-01", DenyStatement(bucketName)));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "정책 문장의 항목 값이 잘못되면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyInvalidElement()
		{
			TestId = 28;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var invalidStatements = new List<JObject>()
			{
				DenyStatement(bucketName, MainData.PolicyEffect, "Maybe"),
				DenyStatement(bucketName, MainData.PolicyAction, "s3:Invalid"),
				DenyStatement(bucketName, MainData.PolicyPrincipal, new JObject() { { "AWS", "arn:aws:iam::000000000000:user/not-exist" } }),
				// 없는 조건 키
				DenyStatement(bucketName, MainData.PolicyCondition, new JObject() { { "StringEquals", new JObject() { { "s3:invalid", "value" } } } }),
				// 없는 조건 연산자
				DenyStatement(bucketName, MainData.PolicyCondition, new JObject() { { "InvalidEquals", new JObject() { { "aws:SourceIp", "1.1.1.1" } } } }),
			};
			foreach (var statement in invalidStatements)
				AssertMalformedPolicy(client, bucketName, MakePolicyDocument(statement));
			CheckErrorResponse(HttpStatusCode.NotFound, () => client.GetBucketPolicy(bucketName), MainData.NO_SUCH_BUCKET_POLICY);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "정책 문장의 리소스가 잘못되거나 필수 항목이 없으면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyInvalidResource()
		{
			TestId = 29;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			// 다른 버킷의 리소스
			AssertMalformedPolicy(client, bucketName,
				MakePolicyDocument(DenyStatement(bucketName, MainData.PolicyResource, "arn:aws:s3:::other-bucket-name/*")));
			// 버킷 대상 액션에 오브젝트 리소스
			AssertMalformedPolicy(client, bucketName,
				MakePolicyDocument(DenyStatement(bucketName, MainData.PolicyAction, "s3:ListBucket")));
			// Resource, Principal 누락
			foreach (var missing in new[] { MainData.PolicyResource, MainData.PolicyPrincipal })
			{
				var statement = DenyStatement(bucketName);
				statement.Remove(missing);
				AssertMalformedPolicy(client, bucketName, MakePolicyDocument(statement));
			}
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Max")]
		[Trait(MainData.Explanation, "20KB를 넘는 정책을 설정하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyTooLarge()
		{
			TestId = 30;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			// 정책 문서는 20KB 까지
			var statements = new JObject[70];
			for (int i = 0; i < statements.Length; i++)
			{
				statements[i] = DenyStatement(bucketName, "Sid", $"statement{i}");
				statements[i][MainData.PolicyCondition] = new JObject() { { "StringEquals", new JObject() { { "aws:Referer", new string('x', 180) } } } };
			}
			var policy = MakePolicyDocument(statements);
			Assert.True(policy.Length > 20480);
			AssertMalformedPolicy(client, bucketName, policy);
		}

		#region 정책 효과 (AWS 실측 기준)
		// 정책을 바꾼 뒤에는 새 클라이언트로 확인한다(같은 연결은 바뀌기 전 권한으로 답할 수 있다).
		// Deny 는 정리에 필요 없는 액션(GetObject, PutObject 등)으로만 건다.

		private JObject AltPrincipal() => new() { { "CanonicalUser", Config.AltUser.UserId } };

		/// <summary>문장을 만든다. action, resource 가 null 이면 그 항목을 뺀다(NotAction 등으로 바꿀 때).</summary>
		private JObject Statement(string effect, JToken action, JToken resource, JToken principal = null, JObject condition = null)
		{
			var statement = new JObject()
			{
				{ MainData.PolicyEffect, effect },
				{ MainData.PolicyPrincipal, principal ?? AltPrincipal() },
			};
			if (action != null) statement[MainData.PolicyAction] = action;
			if (resource != null) statement[MainData.PolicyResource] = resource;
			if (condition != null) statement[MainData.PolicyCondition] = condition;
			return statement;
		}

		/// <summary>문장의 한 항목을 덮어쓴다. 값이 null 이면 그 항목을 뺀다.</summary>
		private static JObject With(JObject statement, string name, JToken value)
		{
			if (value == null) statement.Remove(name);
			else statement[name] = value;
			return statement;
		}

		private static JObject Condition(string op, string name, JToken value) => new() { { op, new JObject() { { name, value } } } };

		private static string ObjectArn(string bucketName, string path = "*") => S3Utils.MakeArnResource($"{bucketName}/{path}");

		private static JArray BucketAndObjectArn(string bucketName) => [S3Utils.MakeArnResource(bucketName), ObjectArn(bucketName)];

		private static void PutPolicy(S3Client client, string bucketName, params JObject[] statements)
			=> client.PutBucketPolicy(bucketName, MakePolicyDocument(statements));

		private static void AssertDenied(Action call) => AssertS3Error(HttpStatusCode.Forbidden, MainData.ACCESS_DENIED, call);

		// SDK v4 는 빈 목록을 null 로 돌려줄 수 있다
		private static void AssertEmptyList<T>(List<T> list) => Assert.True(list == null || list.Count == 0);

		/// <summary>.NET SDK는 키별 오류가 있으면 DeleteObjectsException을 던지므로 예외에서 응답을 꺼낸다.</summary>
		private static DeleteObjectsResponse DeleteObjectsResponseOf(S3Client client, string bucketName, List<KeyVersion> keys)
		{
			try { return client.DeleteObjects(bucketName, keys); }
			catch (AggregateException e) when (e.InnerException is DeleteObjectsException de) { return de.Response; }
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Effect")]
		[Trait(MainData.Explanation, "특정 사용자에게 GetObject 를 허용하면 그 액션만 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyAllowUser()
		{
			TestId = 31;
			var key = "TestBucketPolicyAllowUser";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", ObjectArn(bucketName)));
			Assert.False(client.GetBucketPolicyStatus(bucketName).PolicyStatus.IsPublic);

			var altClient = GetAltClient();
			Assert.Equal("content", GetBody(altClient.GetObject(bucketName, key)));
			Assert.Equal(7, altClient.HeadObject(bucketName, key).ContentLength);
			// 허용한 액션 말고는 그대로 거부된다
			AssertDenied(() => altClient.PutObject(bucketName, "new", body: "x"));
			AssertDenied(() => altClient.ListObjectsV2(bucketName));
			AssertDenied(() => altClient.GetObjectACL(bucketName, key));
			AssertDenied(() => altClient.GetObjectTagging(bucketName, key));
			AssertDenied(() => altClient.DeleteObject(bucketName, key));
			// 목록 권한이 없으면 없는 키도 403 이다
			AssertDenied(() => altClient.GetObject(bucketName, "not-exist"));
			// 정책에 없는 주체
			AssertDenied(() => GetPublicClient().GetObject(bucketName, key));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Effect")]
		[Trait(MainData.Explanation, "Allow 와 Deny 가 겹치면 Deny 가 우선하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyDenyOverridesAllow()
		{
			TestId = 32;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			SetupObjects(["public/a", "private/a"], bucketName);
			PutPolicy(client, bucketName,
				Statement("Allow", "s3:GetObject", ObjectArn(bucketName)),
				Statement("Deny", "s3:GetObject", ObjectArn(bucketName, "private/*")));
			var altClient = GetAltClient();
			Assert.Equal("public/a", GetBody(altClient.GetObject(bucketName, "public/a")));
			AssertDenied(() => altClient.GetObject(bucketName, "private/a"));
			// Deny 의 주체가 아닌 소유자는 읽을 수 있다
			Assert.Equal("private/a", GetBody(GetClient().GetObject(bucketName, "private/a")));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Effect")]
		[Trait(MainData.Explanation, "명시적 Deny 가 버킷 소유자에게도 적용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyDenyOwner()
		{
			TestId = 33;
			var key = "TestBucketPolicyDenyOwner";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, bucketName, Statement("Deny", "s3:GetObject", ObjectArn(bucketName), principal: "*"));
			// 명시적 Deny 는 버킷 소유자에게도 적용된다
			var owner = GetClient();
			AssertDenied(() => owner.GetObject(bucketName, key));
			AssertS3Error(HttpStatusCode.Forbidden, null, () => owner.HeadObject(bucketName, key));
			AssertDenied(() => owner.CopyObject(bucketName, key, bucketName, "copy"));
			// 거부하지 않은 액션은 그대로 된다
			owner.PutObject(bucketName, "new", body: "x");
			AssertEmptyList(owner.GetObjectTagging(bucketName, key).Tagging);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "NotAction")]
		[Trait(MainData.Explanation, "Deny 문장의 NotAction 이 나열하지 않은 액션만 거부하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyNotActionDeny()
		{
			TestId = 34;
			var key = "TestBucketPolicyNotActionDeny";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, bucketName,
				Statement("Allow", "s3:*", BucketAndObjectArn(bucketName)),
				// GetObject, ListBucket 이 아닌 모든 액션을 거부
				With(Statement("Deny", null, BucketAndObjectArn(bucketName)), "NotAction", new JArray() { "s3:GetObject", "s3:ListBucket" }));
			var altClient = GetAltClient();
			Assert.Equal("content", GetBody(altClient.GetObject(bucketName, key)));
			Assert.Equal(1, altClient.ListObjectsV2(bucketName).KeyCount);
			AssertDenied(() => altClient.PutObject(bucketName, "new", body: "x"));
			AssertDenied(() => altClient.DeleteObject(bucketName, key));
			AssertDenied(() => altClient.GetObjectTagging(bucketName, key));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "NotAction")]
		[Trait(MainData.Explanation, "Allow 문장의 NotAction 이 나열하지 않은 액션만 허용하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyNotActionAllow()
		{
			TestId = 35;
			var key = "TestBucketPolicyNotActionAllow";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			// PutObject, DeleteObject 가 아닌 모든 오브젝트 액션을 허용
			PutPolicy(client, bucketName,
				With(Statement("Allow", null, ObjectArn(bucketName)), "NotAction", new JArray() { "s3:PutObject", "s3:DeleteObject" }));
			var altClient = GetAltClient();
			Assert.Equal("content", GetBody(altClient.GetObject(bucketName, key)));
			AssertEmptyList(altClient.GetObjectTagging(bucketName, key).Tagging);
			AssertDenied(() => altClient.PutObject(bucketName, "new", body: "x"));
			AssertDenied(() => altClient.DeleteObject(bucketName, key));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "NotResource")]
		[Trait(MainData.Explanation, "Allow 문장의 NotResource 가 나열하지 않은 리소스만 허용하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyNotResourceAllow()
		{
			TestId = 36;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			SetupObjects(["public/a", "private/a"], bucketName);
			PutPolicy(client, bucketName,
				With(Statement("Allow", "s3:GetObject", null), "NotResource", ObjectArn(bucketName, "private/*")));
			var altClient = GetAltClient();
			Assert.Equal("public/a", GetBody(altClient.GetObject(bucketName, "public/a")));
			AssertDenied(() => altClient.GetObject(bucketName, "private/a"));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "NotResource")]
		[Trait(MainData.Explanation, "Deny 문장의 NotResource 가 나열하지 않은 리소스만 거부하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyNotResourceDeny()
		{
			TestId = 37;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			SetupObjects(["public/a", "private/a"], bucketName);
			PutPolicy(client, bucketName,
				Statement("Allow", "s3:GetObject", ObjectArn(bucketName)),
				// public/ 아래가 아닌 것은 모두 거부
				With(Statement("Deny", "s3:GetObject", null), "NotResource", ObjectArn(bucketName, "public/*")));
			var altClient = GetAltClient();
			Assert.Equal("public/a", GetBody(altClient.GetObject(bucketName, "public/a")));
			AssertDenied(() => altClient.GetObject(bucketName, "private/a"));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "NotPrincipal")]
		[Trait(MainData.Explanation, "NotPrincipal 은 Deny 에만 쓸 수 있고 나열하지 않은 주체를 거부하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyNotPrincipal()
		{
			TestId = 38;
			var key = "TestBucketPolicyNotPrincipal";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			var resource = ObjectArn(bucketName);
			// Allow 에는 NotPrincipal 을 쓸 수 없다
			AssertMalformedPolicy(client, bucketName, MakePolicyDocument(
				With(With(Statement("Allow", "s3:GetObject", resource), MainData.PolicyPrincipal, null), MainData.PolicyNotPrincipal, AltPrincipal())));
			PutPolicy(client, bucketName,
				Statement("Allow", "s3:GetObject", resource),
				// 서브 사용자가 아닌 모든 주체의 GetObject 를 거부(소유자 포함)
				With(With(Statement("Deny", "s3:GetObject", resource), MainData.PolicyPrincipal, null), MainData.PolicyNotPrincipal, AltPrincipal()));
			Assert.Equal("content", GetBody(GetAltClient().GetObject(bucketName, key)));
			AssertDenied(() => GetClient().GetObject(bucketName, key));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Wildcard")]
		[Trait(MainData.Explanation, "리소스의 와일드카드(*, ?)가 올바르게 맞춰지는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyResourceWildcard()
		{
			TestId = 39;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			SetupObjects(["a1/file1.txt", "a1/file10.txt", "b1/file1.txt", "a1/sub/file2.txt", "a1/file1.TXT"], bucketName);
			// * 는 0자 이상(/ 포함), ? 는 정확히 한 글자, 대소문자를 구분한다
			PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", ObjectArn(bucketName, "a*/file?.txt")));
			var altClient = GetAltClient();
			foreach (var key in new[] { "a1/file1.txt", "a1/sub/file2.txt" })
				Assert.Equal(key, GetBody(altClient.GetObject(bucketName, key)));
			foreach (var key in new[] { "a1/file10.txt", "b1/file1.txt", "a1/file1.TXT" })
				AssertDenied(() => altClient.GetObject(bucketName, key));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Wildcard")]
		[Trait(MainData.Explanation, "액션의 와일드카드(s3:Get*)가 올바르게 맞춰지는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyActionWildcard()
		{
			TestId = 40;
			var key = "TestBucketPolicyActionWildcard";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, bucketName, Statement("Allow", "s3:Get*", BucketAndObjectArn(bucketName)));
			var altClient = GetAltClient();
			Assert.Equal("content", GetBody(altClient.GetObject(bucketName, key)));
			Assert.Single(altClient.GetObjectACL(bucketName, key).AccessControlList.Grants);
			AssertEmptyList(altClient.GetObjectTagging(bucketName, key).Tagging);
			Assert.Equal(VersionStatus.Off, altClient.GetBucketVersioning(bucketName).VersioningConfig.Status);
			altClient.GetBucketLocation(bucketName);
			altClient.GetBucketACL(bucketName);
			// Get 으로 시작하지 않는 액션
			AssertDenied(() => altClient.ListObjectsV2(bucketName));
			AssertDenied(() => altClient.PutObject(bucketName, "new", body: "x"));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Wildcard")]
		[Trait(MainData.Explanation, "액션 이름이 대소문자를 구분하지 않는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyActionCaseInsensitive()
		{
			TestId = 41;
			var key = "TestBucketPolicyActionCaseInsensitive";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			// 액션 이름은 대소문자를 구분하지 않는다
			PutPolicy(client, bucketName, Statement("Allow", "s3:getobject", ObjectArn(bucketName)));
			Assert.Equal("content", GetBody(GetAltClient().GetObject(bucketName, key)));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Resource")]
		[Trait(MainData.Explanation, "ListBucket 을 버킷 리소스에 허용하면 목록 조회만 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyListBucketResource()
		{
			TestId = 42;
			var key = "TestBucketPolicyListBucketResource";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, bucketName, Statement("Allow", "s3:ListBucket", S3Utils.MakeArnResource(bucketName)));
			var altClient = GetAltClient();
			Assert.Equal(1, altClient.ListObjectsV2(bucketName).KeyCount);
			Assert.Single(altClient.ListObjects(bucketName).S3Objects);
			altClient.HeadBucket(bucketName);
			// ListBucket 만으로는 읽을 수 없고, 버전·멀티파트 목록은 다른 액션이다
			AssertDenied(() => altClient.GetObject(bucketName, key));
			AssertDenied(() => altClient.ListVersions(bucketName, useLegacyMaxKeys: false));
			AssertDenied(() => altClient.ListMultipartUploads(bucketName));
			// 목록 권한이 있으면 없는 키는 404 다
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_KEY, () => altClient.GetObject(bucketName, "not-exist"));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:prefix 조건이 요청의 prefix 값과 정확히 맞을 때만 목록 조회를 허용하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyListPrefixCondition()
		{
			TestId = 43;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			SetupObjects(["public/a", "private/a"], bucketName);
			PutPolicy(client, bucketName, Statement("Allow", "s3:ListBucket", S3Utils.MakeArnResource(bucketName),
				condition: Condition("StringEquals", "s3:prefix", "public/")));
			var altClient = GetAltClient();
			Assert.Equal(1, altClient.ListObjectsV2(bucketName, prefix: "public/").KeyCount);
			Assert.Single(altClient.ListObjects(bucketName, prefix: "public/").S3Objects);
			AssertDenied(() => altClient.ListObjectsV2(bucketName));
			AssertDenied(() => altClient.ListObjectsV2(bucketName, prefix: "public/a"));
			AssertDenied(() => altClient.ListObjectsV2(bucketName, prefix: "private/"));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "조건 연산자가 여럿이면 모두 맞아야 목록 조회를 허용하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyListConditionKeys()
		{
			TestId = 44;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			SetupObjects(["public/a", "private/a"], bucketName);
			// 조건 연산자가 여럿이면 모두 맞아야 한다
			PutPolicy(client, bucketName, Statement("Allow", "s3:ListBucket", S3Utils.MakeArnResource(bucketName),
				condition: new JObject()
				{
					{ "StringLike", new JObject() { { "s3:prefix", "public/*" } } },
					{ "StringEquals", new JObject() { { "s3:delimiter", "/" } } },
					{ "NumericLessThanEquals", new JObject() { { "s3:max-keys", "10" } } },
				}));
			var altClient = GetAltClient();
			var response = altClient.ListObjectsV2(bucketName, prefix: "public/", delimiter: "/", maxKeys: 10);
			Assert.Equal(1, response.KeyCount);
			AssertDenied(() => altClient.ListObjectsV2(bucketName, prefix: "public/", maxKeys: 10));
			AssertDenied(() => altClient.ListObjectsV2(bucketName, prefix: "public/", delimiter: "/", maxKeys: 11));
			AssertDenied(() => altClient.ListObjectsV2(bucketName, prefix: "public/", delimiter: "/"));
			AssertDenied(() => altClient.ListObjectsV2(bucketName, prefix: "private/", delimiter: "/", maxKeys: 10));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:prefix 조건의 Deny 가 요청의 prefix 값만 보고 판정하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyListDenyPrefix()
		{
			TestId = 45;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			SetupObjects(["public/a", "private/a"], bucketName);
			var resource = S3Utils.MakeArnResource(bucketName);
			PutPolicy(client, bucketName,
				Statement("Allow", "s3:ListBucket", resource),
				Statement("Deny", "s3:ListBucket", resource, condition: Condition("StringLike", "s3:prefix", "private/*")));
			var altClient = GetAltClient();
			AssertDenied(() => altClient.ListObjectsV2(bucketName, prefix: "private/"));
			// 조건은 요청의 prefix 값만 본다. 응답에 private/ 아래 키가 들어 있어도 막지 않는다
			Assert.Equal(2, altClient.ListObjectsV2(bucketName).KeyCount);
			Assert.Equal(1, altClient.ListObjectsV2(bucketName, prefix: "priv").KeyCount);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:max-keys 조건이 요청의 max-keys 값으로 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyListMaxKeys()
		{
			TestId = 46;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			SetupObjects(["a"], bucketName);
			PutPolicy(client, bucketName, Statement("Allow", "s3:ListBucket", S3Utils.MakeArnResource(bucketName),
				condition: Condition("NumericLessThanEquals", "s3:max-keys", "10")));
			var altClient = GetAltClient();
			Assert.Equal(1, altClient.ListObjectsV2(bucketName, maxKeys: 10).KeyCount);
			Assert.Single(altClient.ListObjects(bucketName, maxKeys: 5).S3Objects);
			AssertDenied(() => altClient.ListObjectsV2(bucketName, maxKeys: 11));
			// max-keys 를 보내지 않으면 조건 키가 없어 맞지 않는다
			AssertDenied(() => altClient.ListObjectsV2(bucketName));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "aws:SecureTransport 조건으로 http 요청만 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicySecureTransport()
		{
			TestId = 47;
			var key = "TestBucketPolicySecureTransport";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, bucketName, Statement("Deny", "s3:GetObject", ObjectArn(bucketName), principal: "*",
				condition: Condition("Bool", "aws:SecureTransport", "false")));
			var httpClient = GetClientHttp();
			var httpsClient = GetClientHttps();
			Assert.Equal("content", GetBody(httpsClient.GetObject(bucketName, key)));
			AssertDenied(() => httpClient.GetObject(bucketName, key));
			// 거부한 액션이 아니면 http 로도 된다
			httpClient.PutObject(bucketName, "new", body: "x");
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "aws:SourceIp 조건(IpAddress, NotIpAddress)이 올바르게 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicySourceIp()
		{
			TestId = 48;
			var key = "TestBucketPolicySourceIp";
			var client = GetClient();
			// (조건, 서브 사용자의 GetObject 가 되는지). 192.0.2.0/24 는 문서용 대역이라 요청 주소가 될 수 없다
			var cases = new (JObject Condition, bool Allowed)[]
			{
				(Condition("IpAddress", "aws:SourceIp", "0.0.0.0/0"), true),
				(Condition("IpAddress", "aws:SourceIp", "192.0.2.0/24"), false),
				(Condition("NotIpAddress", "aws:SourceIp", "192.0.2.0/24"), true),
				(Condition("NotIpAddress", "aws:SourceIp", "0.0.0.0/0"), false),
				(Condition("IpAddress", "aws:SourceIp", new JArray() { "192.0.2.0/24", "0.0.0.0/0" }), true),
			};
			foreach (var (condition, allowed) in cases)
			{
				var caseBucketName = GetNewBucket(client);
				client.PutObject(caseBucketName, key, body: "content");
				PutPolicy(client, caseBucketName, Statement("Allow", "s3:GetObject", ObjectArn(caseBucketName), condition: condition));
				var altClient = GetAltClient();
				if (allowed)
					Assert.Equal("content", GetBody(altClient.GetObject(caseBucketName, key)));
				else
					AssertDenied(() => altClient.GetObject(caseBucketName, key));
			}

			var bucketName = GetNewBucket(client);
			AssertMalformedPolicy(client, bucketName, MakePolicyDocument(
				Statement("Allow", "s3:GetObject", ObjectArn(bucketName), condition: Condition("IpAddress", "aws:SourceIp", "not-an-ip"))));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "암호화 헤더가 AES256 이 아닌 업로드를 거부하는 정책이 올바르게 동작하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyDenyUnencryptedPut()
		{
			TestId = 49;
			var key = "TestBucketPolicyDenyUnencryptedPut";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			PutPolicy(client, bucketName, Statement("Deny", "s3:PutObject", ObjectArn(bucketName), principal: "*",
				condition: Condition("StringNotEquals", "s3:x-amz-server-side-encryption", "AES256")));
			var owner = GetClient();
			// 헤더가 없으면 값이 AES256 이 아닌 것으로 본다
			AssertDenied(() => owner.PutObject(bucketName, key, body: "content"));
			owner.PutObject(bucketName, key, body: "content", sseKey: ServerSideEncryptionMethod.AES256);
			// 멀티파트 시작과 복사도 PutObject 액션이다
			AssertDenied(() => owner.InitiateMultipartUpload(bucketName, "multi"));
			AssertDenied(() => owner.CopyObject(bucketName, key, bucketName, "copy"));
			owner.CopyObject(bucketName, key, bucketName, "copy", sseKey: ServerSideEncryptionMethod.AES256);
			Assert.Equal("content", GetBody(owner.GetObject(bucketName, "copy")));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "Null 조건으로 암호화 헤더가 없는 업로드를 거부하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyNullCondition()
		{
			TestId = 50;
			var key = "TestBucketPolicyNullCondition";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			// 암호화 헤더가 없는(Null) 업로드를 거부
			PutPolicy(client, bucketName, Statement("Deny", "s3:PutObject", ObjectArn(bucketName), principal: "*",
				condition: Condition("Null", "s3:x-amz-server-side-encryption", "true")));
			var owner = GetClient();
			AssertDenied(() => owner.PutObject(bucketName, key, body: "content"));
			owner.PutObject(bucketName, key, body: "content", sseKey: ServerSideEncryptionMethod.AES256);
			Assert.Equal(ServerSideEncryptionMethod.AES256, owner.HeadObject(bucketName, key).ServerSideEncryptionMethod);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Version")]
		[Trait(MainData.Explanation, "버전을 지정한 조회는 GetObject 가 아니라 GetObjectVersion 이 필요한지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyGetObjectVersionAction()
		{
			TestId = 51;
			var key = "TestBucketPolicyGetObjectVersionAction";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var version1 = client.PutObject(bucketName, key, body: "1").VersionId;
			var version2 = client.PutObject(bucketName, key, body: "2").VersionId;
			PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", ObjectArn(bucketName)));
			var altClient = GetAltClient();
			Assert.Equal("2", GetBody(altClient.GetObject(bucketName, key)));
			// 버전을 지정한 조회는 s3:GetObjectVersion 이 필요하다(최신 버전이어도)
			foreach (var versionId in new[] { version1, version2 })
				AssertDenied(() => altClient.GetObject(bucketName, key, versionId: versionId));
			AssertS3Error(HttpStatusCode.Forbidden, null, () => altClient.HeadObject(bucketName, key, versionId: version1));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Version")]
		[Trait(MainData.Explanation, "s3:VersionId 조건으로 특정 버전의 조회만 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyVersionIdCondition()
		{
			TestId = 52;
			var key = "TestBucketPolicyVersionIdCondition";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var version1 = client.PutObject(bucketName, key, body: "1").VersionId;
			var version2 = client.PutObject(bucketName, key, body: "2").VersionId;
			PutPolicy(client, bucketName, Statement("Allow", "s3:GetObjectVersion", ObjectArn(bucketName),
				condition: Condition("StringEquals", "s3:VersionId", version1)));
			var altClient = GetAltClient();
			Assert.Equal("1", GetBody(altClient.GetObject(bucketName, key, versionId: version1)));
			AssertDenied(() => altClient.GetObject(bucketName, key, versionId: version2));
			// 버전을 지정하지 않은 조회는 s3:GetObject 가 필요하다
			AssertDenied(() => altClient.GetObject(bucketName, key));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Version")]
		[Trait(MainData.Explanation, "버전을 지정한 삭제는 DeleteObject 가 아니라 DeleteObjectVersion 이 필요한지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyDeleteObjectVersionAction()
		{
			TestId = 53;
			var key = "TestBucketPolicyDeleteObjectVersionAction";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
			var versionId = client.PutObject(bucketName, key, body: "1").VersionId;
			PutPolicy(client, bucketName, Statement("Allow", "s3:DeleteObject", ObjectArn(bucketName)));
			var altClient = GetAltClient();
			// 버전을 지정한 삭제는 s3:DeleteObjectVersion 이 필요하다
			AssertDenied(() => altClient.DeleteObject(bucketName, key, versionId: versionId));
			var response = DeleteObjectsResponseOf(altClient, bucketName, [new() { Key = key, VersionId = versionId }]);
			AssertEmptyList(response.DeletedObjects);
			Assert.Equal(MainData.ACCESS_DENIED, response.DeleteErrors[0].Code);
			// 버전을 지정하지 않은 삭제(삭제 마커)는 된다
			Assert.Equal("true", altClient.DeleteObject(bucketName, key).DeleteMarker, ignoreCase: true);
			Assert.Equal("1", GetBody(client.GetObject(bucketName, key, versionId: versionId)));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:RequestObjectTagKeys 조건으로 허용한 태그 키만 붙일 수 있는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyRequestObjectTagKeys()
		{
			TestId = 54;
			var client = GetClient();
			var bucketName = GetNewBucket(client, ObjectOwnership.BucketOwnerEnforced);
			// 요청의 태그 키가 모두 project, team 안에 있어야 한다
			PutPolicy(client, bucketName, Statement("Allow", new JArray() { "s3:PutObject", "s3:PutObjectTagging" }, ObjectArn(bucketName),
				condition: Condition("ForAllValues:StringEquals", "s3:RequestObjectTagKeys", new JArray() { "project", "team" })));
			var altClient = GetAltClient();
			altClient.PutObject(bucketName, "allowed", body: "x", tagSet: [new() { Key = "project", Value = "a" }]);
			// 태그가 없으면 ForAllValues 는 참이다
			altClient.PutObject(bucketName, "no-tag", body: "x");
			AssertDenied(() => altClient.PutObject(bucketName, "denied", body: "x",
				tagSet: [new() { Key = "project", Value = "a" }, new() { Key = "owner", Value = "b" }]));
			var tagSet = client.GetObjectTagging(bucketName, "allowed").Tagging;
			Assert.Single(tagSet);
			Assert.Equal("project", tagSet[0].Key);
			Assert.Equal("a", tagSet[0].Value);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "PutObject 액션이 허용하는 범위(업로드, 멀티파트)를 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyPutObjectAction()
		{
			TestId = 55;
			var key = "TestBucketPolicyPutObjectAction";
			var client = GetClient();
			var bucketName = GetNewBucket(client, ObjectOwnership.BucketOwnerEnforced);
			client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, bucketName, Statement("Allow", "s3:PutObject", ObjectArn(bucketName)));
			var altClient = GetAltClient();
			altClient.PutObject(bucketName, "new", body: "x");
			// 멀티파트 시작·파트 업로드는 PutObject 로, 시작한 사용자는 파트 목록·중단도 할 수 있다
			var uploadId = altClient.InitiateMultipartUpload(bucketName, "multi").UploadId;
			altClient.UploadPart(bucketName, "multi", uploadId, "x", 1);
			Assert.Single(altClient.ListParts(bucketName, "multi", uploadId).Parts);
			altClient.AbortMultipartUpload(bucketName, "multi", uploadId);

			// 태그를 붙이려면 PutObjectTagging, 복사하려면 원본의 GetObject 가 필요하다
			AssertDenied(() => altClient.PutObject(bucketName, "tagged", body: "x", tagSet: [new() { Key = "a", Value = "b" }]));
			AssertDenied(() => altClient.CopyObject(bucketName, key, bucketName, "copy"));
			AssertDenied(() => altClient.ListMultipartUploads(bucketName));
			AssertDenied(() => altClient.GetObject(bucketName, "new"));
			AssertDenied(() => altClient.DeleteObject(bucketName, "new"));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "멀티파트 목록 액션(ListMultipartUploadParts, ListBucketMultipartUploads)만 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyMultipartListActions()
		{
			TestId = 56;
			var key = "TestBucketPolicyMultipartListActions";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var uploadId = client.InitiateMultipartUpload(bucketName, key).UploadId;
			client.UploadPart(bucketName, key, uploadId, "x", 1);
			PutPolicy(client, bucketName, Statement("Allow",
				new JArray() { "s3:ListMultipartUploadParts", "s3:ListBucketMultipartUploads" }, BucketAndObjectArn(bucketName)));
			var altClient = GetAltClient();
			Assert.Single(altClient.ListParts(bucketName, key, uploadId).Parts);
			Assert.Single(altClient.ListMultipartUploads(bucketName).MultipartUploads);
			AssertDenied(() => altClient.AbortMultipartUpload(bucketName, key, uploadId));
			AssertDenied(() => altClient.UploadPart(bucketName, key, uploadId, "x", 2));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "버킷 설정 액션을 허용하면 그 설정의 조회, 변경, 삭제만 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyBucketConfigActions()
		{
			TestId = 57;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var actions = new JArray()
			{
				"s3:GetBucketVersioning",
				"s3:GetBucketTagging",
				"s3:PutBucketTagging",
				"s3:GetBucketCORS",
				"s3:PutBucketCORS",
				"s3:GetBucketAcl",
				"s3:GetBucketLocation",
				"s3:ListBucketVersions",
			};
			PutPolicy(client, bucketName, Statement("Allow", actions, S3Utils.MakeArnResource(bucketName)));
			var altClient = GetAltClient();
			Assert.Equal(VersionStatus.Off, altClient.GetBucketVersioning(bucketName).VersioningConfig.Status);
			altClient.GetBucketACL(bucketName);
			altClient.GetBucketLocation(bucketName);
			AssertEmptyList(altClient.ListVersions(bucketName, useLegacyMaxKeys: false).Versions);
			// 권한은 있고 설정이 없으면 403 이 아니라 404 다
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_TAG_SET, () => altClient.GetBucketTagging(bucketName));
			CheckErrorResponse(HttpStatusCode.NotFound, () => altClient.GetCORSConfiguration(bucketName), MainData.NO_SUCH_CORS_CONFIGURATION);
			// 설정 삭제는 Put 액션으로 판정한다
			altClient.PutBucketTagging(bucketName, [new() { Key = "a", Value = "b" }]);
			var tagSet = client.GetBucketTagging(bucketName).TagSet;
			Assert.Single(tagSet);
			Assert.Equal("a", tagSet[0].Key);
			Assert.Equal("b", tagSet[0].Value);
			altClient.DeleteBucketTagging(bucketName);
			altClient.PutCORSConfiguration(bucketName, new CORSConfiguration()
			{
				Rules = [new() { AllowedMethods = ["GET"], AllowedOrigins = ["*"] }],
			});
			altClient.DeleteCORSConfiguration(bucketName);

			// 허용하지 않은 액션
			AssertDenied(() => altClient.ListObjectsV2(bucketName));
			AssertDenied(() => altClient.PutBucketVersioning(bucketName, status: VersionStatus.Enabled));
			AssertDenied(() => altClient.GetLifecycleConfiguration(bucketName));
			AssertDenied(() => altClient.DeleteBucket(bucketName));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Form")]
		[Trait(MainData.Explanation, "정책 문서의 여러 표기(단일 문장, Version 생략, Id·Sid, 주체 목록)를 받아들이는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyStatementForms()
		{
			TestId = 58;
			var key = "TestBucketPolicyStatementForms";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			var resource = ObjectArn(bucketName);
			var statement = Statement("Allow", "s3:GetObject", resource);

			// Statement 는 배열이 아니라 객체 하나여도 된다
			client.PutBucketPolicy(bucketName, new JObject()
			{
				{ MainData.PolicyVersion, MainData.PolicyVersionDate },
				{ MainData.PolicyStatement, statement },
			}.ToString(Newtonsoft.Json.Formatting.None));
			Assert.Equal("content", GetBody(GetAltClient().GetObject(bucketName, key)));

			// Version 을 빼면 2008-10-17 로 저장된다
			client.PutBucketPolicy(bucketName, new JObject()
			{
				{ MainData.PolicyStatement, new JArray() { statement } },
			}.ToString(Newtonsoft.Json.Formatting.None));
			Assert.Equal("2008-10-17", (string)JObject.Parse(client.GetBucketPolicy(bucketName).Policy)[MainData.PolicyVersion]);
			client.PutBucketPolicy(bucketName, MakePolicyDocument("2008-10-17", statement));

			// Id 와 Sid 는 그대로 돌려준다. Sid 가 겹쳐도 받는다
			var policy = new JObject()
			{
				{ MainData.PolicyVersion, MainData.PolicyVersionDate },
				{ "Id", "policy-id" },
				{ MainData.PolicyStatement, new JArray()
					{
						With(Statement("Allow", "s3:GetObject", resource), "Sid", "same"),
						With(Statement("Allow", "s3:GetObjectTagging", resource), "Sid", "same"),
					}
				},
			};
			client.PutBucketPolicy(bucketName, policy.ToString(Newtonsoft.Json.Formatting.None));
			var actual = JObject.Parse(client.GetBucketPolicy(bucketName).Policy);
			Assert.Equal("policy-id", (string)actual["Id"]);
			var statements = (JArray)actual[MainData.PolicyStatement];
			Assert.Equal(2, statements.Count);
			Assert.Equal("same", (string)statements[0]["Sid"]);
			Assert.Equal("same", (string)statements[1]["Sid"]);
			Assert.Equal("s3:GetObject", (string)statements[0][MainData.PolicyAction]);
			Assert.Equal("s3:GetObjectTagging", (string)statements[1][MainData.PolicyAction]);

			// 주체를 여럿 적을 수 있다
			var principal = new JObject() { { "CanonicalUser", new JArray() { Config.AltUser.UserId, Config.MainUser.UserId } } };
			PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", resource, principal: principal));
			Assert.Equal("content", GetBody(GetAltClient().GetObject(bucketName, key)));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "ERROR")]
		[Trait(MainData.Explanation, "문장의 항목이 겹치거나 빠지거나 값이 잘못된 정책을 설정하면 실패하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyInvalidStatement()
		{
			TestId = 59;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var resource = ObjectArn(bucketName);
			var invalidStatements = new List<JObject>()
			{
				// 같은 뜻의 항목을 함께 쓴다
				With(Statement("Allow", "s3:GetObject", resource), "NotAction", "s3:PutObject"),
				With(Statement("Allow", "s3:GetObject", resource), "NotResource", ObjectArn(bucketName, "a/*")),
				With(Statement("Deny", "s3:GetObject", resource), MainData.PolicyNotPrincipal, AltPrincipal()),
				// 필수 항목 누락
				Statement("Allow", null, resource),
				With(Statement("Allow", "s3:GetObject", resource), MainData.PolicyEffect, null),
				new JObject(),
				// 값이 잘못됐다
				With(Statement("Allow", "s3:GetObject", resource), "Unknown", "value"),
				Statement("Allow", new JArray(), resource),
				Statement("Allow", "ec2:RunInstances", resource),
				Statement("Allow", "s3:GetObject", "*"),
				Statement("Allow", "s3:GetObject", resource, principal: new JObject() { { "CanonicalUser", new string('0', 64) } }),
			};
			foreach (var statement in invalidStatements)
				AssertMalformedPolicy(client, bucketName, MakePolicyDocument(statement));
			// 최상위가 객체가 아니다
			AssertMalformedPolicy(client, bucketName, "[]");
			CheckErrorResponse(HttpStatusCode.NotFound, () => client.GetBucketPolicy(bucketName), MainData.NO_SUCH_BUCKET_POLICY);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Delete")]
		[Trait(MainData.Explanation, "정책을 삭제하면 허용했던 권한이 사라지는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyDeleteRevokes()
		{
			TestId = 60;
			var key = "TestBucketPolicyDeleteRevokes";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", ObjectArn(bucketName)));
			Assert.Equal("content", GetBody(GetAltClient().GetObject(bucketName, key)));

			client.DeleteBucketPolicy(bucketName);
			AssertDenied(() => GetAltClient().GetObject(bucketName, key));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Effect")]
		[Trait(MainData.Explanation, "다른 사용자가 정책으로 올린 오브젝트를 버킷 소유자와 그 사용자가 읽고 지울 수 있는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyOtherUserWrite()
		{
			TestId = 61;
			var key = "TestBucketPolicyOtherUserWrite";
			var client = GetClient();
			var bucketName = GetNewBucket(client, ObjectOwnership.BucketOwnerEnforced);
			PutPolicy(client, bucketName, Statement("Allow",
				new JArray() { "s3:PutObject", "s3:GetObject", "s3:DeleteObject" }, ObjectArn(bucketName)));
			var altClient = GetAltClient();
			altClient.PutObject(bucketName, key, body: "content");
			// 다른 사용자가 올린 오브젝트도 버킷 소유자의 것이다
			Assert.Equal("content", GetBody(client.GetObject(bucketName, key)));
			Assert.Equal("content", GetBody(altClient.GetObject(bucketName, key)));
			var response = DeleteObjectsResponseOf(altClient, bucketName, [new() { Key = key }, new() { Key = "not-exist" }]);
			var deleted = response.DeletedObjects.ConvertAll(d => d.Key);
			deleted.Sort(string.CompareOrdinal);
			var expected = new List<string>() { key, "not-exist" };
			expected.Sort(string.CompareOrdinal);
			Assert.Equal(expected, deleted);
			AssertEmptyList(response.DeleteErrors);
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_KEY, () => client.GetObject(bucketName, key));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Effect")]
		[Trait(MainData.Explanation, "모든 주체에게 특정 prefix 의 GetObject 만 허용하면 익명 사용자가 그 범위만 읽을 수 있는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyAnonymousPrefix()
		{
			TestId = 62;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);
			SetupObjects(["public/a", "private/a"], bucketName);
			PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", ObjectArn(bucketName, "public/*"), principal: "*"));
			Assert.True(client.GetBucketPolicyStatus(bucketName).PolicyStatus.IsPublic);

			var publicClient = GetPublicClient();
			Assert.Equal("public/a", GetBody(publicClient.GetObject(bucketName, "public/a")));
			AssertDenied(() => publicClient.GetObject(bucketName, "private/a"));
			AssertDenied(() => publicClient.PutObject(bucketName, "public/b", body: "x"));
			AssertDenied(() => publicClient.ListObjectsV2(bucketName));
		}

		#endregion

		#region 주체 형식 (AWS 실측 기준)
		// AWS 의 계정 ID 자리에 KSAN 은 사용자 ID 를 쓴다(Owner, WrongOwner).

		private static string RootArnOf(string accountId) => $"arn:aws:iam::{accountId}:root";

		/// <summary>서브 사용자를 계정 ID 로 적은 주체</summary>
		private JObject AltAccountPrincipal() => new() { { "AWS", WrongOwner } };

		/// <summary>저장된 정책에서 index 번째 문장의 주체</summary>
		private static JToken StoredPrincipal(S3Client client, string bucketName, int index)
			=> JObject.Parse(client.GetBucketPolicy(bucketName).Policy)[MainData.PolicyStatement][index][MainData.PolicyPrincipal];

		private static void AssertSameJson(JToken expected, JToken actual)
			=> Assert.True(JToken.DeepEquals(expected, actual),
				$"expected: {expected?.ToString(Newtonsoft.Json.Formatting.None)}, actual: {actual?.ToString(Newtonsoft.Json.Formatting.None)}");

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Principal")]
		[Trait(MainData.Explanation, "주체를 계정 ID 로 적으면 그 계정에 허용되고 root ARN 으로 바뀌어 저장되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyPrincipalAccountId()
		{
			TestId = 63;
			var key = "TestBucketPolicyPrincipalAccountId";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", ObjectArn(bucketName), principal: AltAccountPrincipal()));

			Assert.Equal("content", GetBody(GetAltClient().GetObject(bucketName, key)));
			AssertDenied(() => GetPublicClient().GetObject(bucketName, key));
			// 계정 ID 는 root ARN 으로 바뀌어 저장된다
			AssertSameJson(new JObject() { { "AWS", RootArnOf(WrongOwner) } }, StoredPrincipal(client, bucketName, 0));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Principal")]
		[Trait(MainData.Explanation, "주체를 root ARN 으로 적으면 그 계정에 적용되고 그대로 저장되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyPrincipalRootArn()
		{
			TestId = 64;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			SetupObjects(["public/a", "private/a"], bucketName);
			PutPolicy(client, bucketName,
				Statement("Allow", "s3:GetObject", ObjectArn(bucketName), principal: new JObject() { { "AWS", RootArnOf(WrongOwner) } }),
				// 소유자 계정도 root ARN 으로 거부할 수 있다
				Statement("Deny", "s3:GetObject", ObjectArn(bucketName, "private/*"), principal: new JObject() { { "AWS", RootArnOf(Owner) } }));

			var altClient = GetAltClient();
			Assert.Equal("public/a", GetBody(altClient.GetObject(bucketName, "public/a")));
			Assert.Equal("private/a", GetBody(altClient.GetObject(bucketName, "private/a")));
			var owner = GetClient();
			Assert.Equal("public/a", GetBody(owner.GetObject(bucketName, "public/a")));
			AssertDenied(() => owner.GetObject(bucketName, "private/a"));
			// root ARN 은 그대로 저장된다
			AssertSameJson(new JObject() { { "AWS", RootArnOf(WrongOwner) } }, StoredPrincipal(client, bucketName, 0));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Principal")]
		[Trait(MainData.Explanation, "CanonicalUser 주체가 계정의 root ARN 으로 바뀌어 저장되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyPrincipalCanonicalStored()
		{
			TestId = 65;
			var key = "TestBucketPolicyPrincipalCanonicalStored";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", ObjectArn(bucketName)));

			Assert.Equal("content", GetBody(GetAltClient().GetObject(bucketName, key)));
			// CanonicalUser 는 계정의 root ARN 으로 바뀌어 저장된다
			AssertSameJson(new JObject() { { "AWS", RootArnOf(WrongOwner) } }, StoredPrincipal(client, bucketName, 0));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Principal")]
		[Trait(MainData.Explanation, "주체 \"*\" 와 {\"AWS\": \"*\"} 가 같은 뜻으로 모두에게 허용되고 그대로 저장되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyPrincipalAnyForms()
		{
			TestId = 66;
			var key = "TestBucketPolicyPrincipalAnyForms";
			var client = GetClient();
			// "*" 와 {"AWS": "*"} 는 같은 뜻이다
			foreach (var principal in new List<JToken>() { "*", new JObject() { { "AWS", "*" } } })
			{
				var bucketName = GetNewBucketCannedAcl(client);
				client.PutObject(bucketName, key, body: "content");
				PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", ObjectArn(bucketName), principal: principal));

				Assert.Equal("content", GetBody(GetPublicClient().GetObject(bucketName, key)));
				Assert.Equal("content", GetBody(GetAltClient().GetObject(bucketName, key)));
				Assert.True(client.GetBucketPolicyStatus(bucketName).PolicyStatus.IsPublic);
				AssertSameJson(principal, StoredPrincipal(client, bucketName, 0));
			}
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Principal")]
		[Trait(MainData.Explanation, "한 주체에 AWS 와 CanonicalUser 를 함께 적으면 어느 쪽이든 맞는 주체에 적용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyPrincipalMixed()
		{
			TestId = 67;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			SetupObjects(["public/a", "private/a"], bucketName);
			// 한 주체에 AWS 와 CanonicalUser 를 함께 적으면 어느 쪽이든 맞으면 된다
			var mixed = new JObject()
			{
				{ "AWS", new JArray() { Owner } },
				{ "CanonicalUser", new JArray() { Config.AltUser.UserId } },
			};
			PutPolicy(client, bucketName,
				Statement("Allow", "s3:GetObject", ObjectArn(bucketName), principal: AltAccountPrincipal()),
				Statement("Deny", "s3:GetObject", ObjectArn(bucketName, "private/*"), principal: mixed));

			var altClient = GetAltClient();
			var owner = GetClient();
			foreach (var reader in new List<S3Client>() { altClient, owner })
			{
				Assert.Equal("public/a", GetBody(reader.GetObject(bucketName, "public/a")));
				AssertDenied(() => reader.GetObject(bucketName, "private/a"));
			}
			AssertDenied(() => GetPublicClient().GetObject(bucketName, "public/a"));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Principal")]
		[Trait(MainData.Explanation, "없는 계정, 형식이 틀린 ARN, 없는 IAM 사용자, 잘못된 주체 종류, 빈 주체를 적은 정책은 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyPrincipalInvalid()
		{
			TestId = 68;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var resource = ObjectArn(bucketName);
			var principals = new List<JToken>()
			{
				// 없는 계정
				new JObject() { { "AWS", "000000000000" } },
				new JObject() { { "AWS", RootArnOf("000000000000") } },
				// 형식이 틀린 ARN
				new JObject() { { "AWS", "arn:aws:iam::not-an-account:root" } },
				new JObject() { { "AWS", "arn:aws:s3:::" + bucketName } },
				// 없는 IAM 사용자
				new JObject() { { "AWS", $"arn:aws:iam::{WrongOwner}:user/not-exist-user" } },
				// 주체 종류 이름은 대소문자를 구분한다
				new JObject() { { "aws", WrongOwner } },
				new JObject() { { "Unknown", WrongOwner } },
				// 빈 값
				"",
				new JObject() { { "AWS", new JArray() } },
				new JObject(),
			};
			// 모두 400 MalformedPolicy 여야 한다. 다르게 답한 주체를 모아 한 번에 보인다
			var unexpected = new List<string>();
			foreach (var principal in principals)
			{
				var policy = MakePolicyDocument(Statement("Allow", "s3:GetObject", resource, principal: principal));
				var text = principal.ToString(Newtonsoft.Json.Formatting.None);
				try
				{
					client.PutBucketPolicy(bucketName, policy);
					unexpected.Add($"{text} => 200");
					client.DeleteBucketPolicy(bucketName);
				}
				catch (AggregateException e)
				{
					if (GetStatus(e) != HttpStatusCode.BadRequest || GetErrorCode(e) != MainData.MALFORMED_POLICY)
						unexpected.Add($"{text} => {(int)GetStatus(e)} {GetErrorCode(e)}");
				}
			}
			Assert.Empty(unexpected);
			// SDK 는 정책이 없는 404 를 예외 대신 응답으로 돌려줄 수 있다
			CheckErrorResponse(HttpStatusCode.NotFound, () => client.GetBucketPolicy(bucketName), MainData.NO_SUCH_BUCKET_POLICY);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Principal")]
		[Trait(MainData.Explanation, "NotPrincipal 에 root ARN 으로 적은 계정만 Deny 에서 빠지는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyNotPrincipalAccountId()
		{
			TestId = 69;
			var key = "TestBucketPolicyNotPrincipalAccountId";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			var resource = ObjectArn(bucketName);
			PutPolicy(client, bucketName,
				Statement("Allow", "s3:GetObject", resource, principal: AltAccountPrincipal()),
				// 서브 사용자 계정이 아닌 모든 주체의 GetObject 를 거부(소유자 포함)
				With(With(Statement("Deny", "s3:GetObject", resource), MainData.PolicyPrincipal, null),
					MainData.PolicyNotPrincipal, new JObject() { { "AWS", RootArnOf(WrongOwner) } }));

			Assert.Equal("content", GetBody(GetAltClient().GetObject(bucketName, key)));
			AssertDenied(() => GetClient().GetObject(bucketName, key));
		}
		#endregion

		#region 정책 공개 판정 (AWS 실측 기준)

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Status")]
		[Trait(MainData.Explanation, "Deny 문장만 있는 정책은 공개가 아닌지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyStatusDenyOnly()
		{
			TestId = 70;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);
			PutPolicy(client, bucketName, DenyStatement(bucketName));
			Assert.False(client.GetBucketPolicyStatus(bucketName).PolicyStatus.IsPublic);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Status")]
		[Trait(MainData.Explanation, "특정 계정(계정 ID, root ARN, CanonicalUser)에만 허용하는 정책은 공개가 아닌지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyStatusAccountPrincipal()
		{
			TestId = 71;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);
			var resource = ObjectArn(bucketName);
			var principals = new List<JToken>() { AltAccountPrincipal(), new JObject() { { "AWS", RootArnOf(WrongOwner) } }, AltPrincipal() };
			foreach (var principal in principals)
			{
				PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", resource, principal: principal));
				Assert.False(client.GetBucketPolicyStatus(bucketName).PolicyStatus.IsPublic);
			}
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Status")]
		[Trait(MainData.Explanation, "주체가 * 여도 접근 주체를 좁히는 조건이 있으면 공개가 아니고, 요청 내용만 보는 조건은 공개인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyStatusRestrictingCondition()
		{
			TestId = 72;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);
			var resource = ObjectArn(bucketName);
			// 주체가 * 여도 접근 주체를 좁히는 조건이 있으면 공개가 아니다
			var conditions = new List<(JObject Condition, bool IsPublic)>()
			{
				(Condition("StringEquals", "aws:SourceVpc", "vpc-12345678"), false),
				(Condition("StringEquals", "aws:SourceVpce", "vpce-12345678"), false),
				(Condition("StringEquals", "aws:PrincipalAccount", WrongOwner), false),
				(Condition("StringEquals", "aws:SourceAccount", WrongOwner), false),
				// 요청 내용만 보는 조건은 누구나 맞출 수 있어 공개다
				(Condition("StringEquals", "aws:Referer", "http://example.com"), true),
				(Condition("StringEquals", "aws:UserAgent", "agent"), true),
				(Condition("Bool", "aws:SecureTransport", "true"), true),
			};
			// 판정이 다른 조건을 모아 한 번에 보인다
			var unexpected = new List<string>();
			foreach (var (condition, expected) in conditions)
			{
				PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", resource, principal: "*", condition: condition));
				var isPublic = client.GetBucketPolicyStatus(bucketName).PolicyStatus.IsPublic;
				if (isPublic != expected)
					unexpected.Add($"{condition.ToString(Newtonsoft.Json.Formatting.None)} => {isPublic}");
			}
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Status")]
		[Trait(MainData.Explanation, "공개 Allow 가 하나라도 있으면 공개이고, 특정 주체 Allow 와 공개 Deny 만 있으면 공개가 아닌지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyStatusMixed()
		{
			TestId = 73;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);
			var resource = ObjectArn(bucketName);
			// 공개 Allow 가 하나라도 있으면 Deny 가 함께 있어도 공개다
			PutPolicy(client, bucketName,
				Statement("Allow", "s3:GetObject", resource, principal: "*"),
				Statement("Deny", "s3:GetObject", ObjectArn(bucketName, "private/*"), principal: "*"));
			Assert.True(client.GetBucketPolicyStatus(bucketName).PolicyStatus.IsPublic);

			// 특정 주체 Allow 와 공개 Deny 만 있으면 공개가 아니다
			PutPolicy(client, bucketName,
				Statement("Allow", "s3:GetObject", resource),
				Statement("Deny", "s3:GetObject", resource, principal: "*"));
			Assert.False(client.GetBucketPolicyStatus(bucketName).PolicyStatus.IsPublic);
		}
		#endregion

		#region 조건 연산자 (AWS 실측 기준)
		// 여러 경우를 한 테스트에서 확인할 때는 기대와 다른 결과를 모아 한 번에 보인다.

		// 허용을 기대한 요청이 403 AccessDenied 이면 다시 보내는 횟수와 간격(AWS 는 넣은 정책이 늦게 반영될 수 있다)
		private const int AccessRetryCount = 5;
		private const int AccessRetryDelayMs = 2000;

		// 정책이 반영되기 전에 거부된 연결은 AWS 가 한동안 거부 판정을 유지해 재시도로 풀리지 않으므로 먼저 기다린다
		private void WaitPolicyPropagation()
		{
			if (Config.S3.IsAWS) System.Threading.Thread.Sleep(5000);
		}

		/// <summary>allowed 면 성공해야 하고, 아니면 403 AccessDenied 여야 한다. 다르면 unexpected 에 남긴다</summary>
		private static void CheckAccess(List<string> unexpected, string label, bool allowed, Action call)
		{
			for (int attempt = 0; ; attempt++)
			{
				try
				{
					call();
					if (!allowed) unexpected.Add($"{label} => 200");
					return;
				}
				catch (AggregateException e) when (e.InnerException is AmazonS3Exception)
				{
					var denied = GetStatus(e) == HttpStatusCode.Forbidden && GetErrorCode(e) == MainData.ACCESS_DENIED;
					if (allowed && denied && attempt < AccessRetryCount)
					{
						System.Threading.Thread.Sleep(AccessRetryDelayMs);
						continue;
					}
					if (allowed || !denied)
						unexpected.Add($"{label} => {(int)GetStatus(e)} {GetErrorCode(e)}");
					return;
				}
				catch (Exception e)
				{
					unexpected.Add($"{label} => {e.GetType().Name}: {e.Message}");
					return;
				}
			}
		}

		private static string JsonText(JToken token) => token.ToString(Newtonsoft.Json.Formatting.None);

		/// <summary>서브 사용자에게 condition 을 붙여 ListBucket 을 허용한 새 버킷</summary>
		private string NewListBucketWith(S3Client client, JObject condition)
		{
			var bucketName = GetNewBucket(client);
			PutPolicy(client, bucketName, Statement("Allow", "s3:ListBucket", S3Utils.MakeArnResource(bucketName), condition: condition));
			return bucketName;
		}

		/// <summary>서브 사용자가 prefix(null 이면 보내지 않는다)로 목록을 볼 수 있는지 확인한다</summary>
		private void CheckListPrefix(List<string> unexpected, string bucketName, string label, string prefix, bool allowed)
		{
			var altClient = GetAltClient();
			CheckAccess(unexpected, $"{label} prefix={prefix ?? "null"}", allowed, () => altClient.ListObjectsV2(bucketName, prefix: prefix));
		}

		/// <summary>서브 사용자가 max-keys 로 목록을 볼 수 있는지 확인한다</summary>
		private void CheckListMaxKeys(List<string> unexpected, string bucketName, string label, int maxKeys, bool allowed)
		{
			var altClient = GetAltClient();
			CheckAccess(unexpected, $"{label} max-keys={maxKeys}", allowed, () => altClient.ListObjectsV2(bucketName, maxKeys: maxKeys));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "문자열 조건 연산자(StringEquals, IgnoreCase, NotLike, NotEqualsIgnoreCase, Like)가 올바르게 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyStringOperators()
		{
			TestId = 74;
			var client = GetClient();
			var unexpected = new List<string>();

			// StringEquals 는 대소문자를 구분한다
			var bucketName = NewListBucketWith(client, Condition("StringEquals", "s3:prefix", "Public/"));
			CheckListPrefix(unexpected, bucketName, "StringEquals", "Public/", true);
			CheckListPrefix(unexpected, bucketName, "StringEquals", "public/", false);

			var ignoreCase = NewListBucketWith(client, Condition("StringEqualsIgnoreCase", "s3:prefix", "Public/"));
			foreach (var prefix in new[] { "Public/", "public/", "PUBLIC/" })
				CheckListPrefix(unexpected, ignoreCase, "StringEqualsIgnoreCase", prefix, true);
			CheckListPrefix(unexpected, ignoreCase, "StringEqualsIgnoreCase", "private/", false);

			// 부정 연산자는 키가 없으면 참이다
			var notLike = NewListBucketWith(client, Condition("StringNotLike", "s3:prefix", "private*"));
			CheckListPrefix(unexpected, notLike, "StringNotLike", "public/", true);
			CheckListPrefix(unexpected, notLike, "StringNotLike", null, true);
			CheckListPrefix(unexpected, notLike, "StringNotLike", "private/", false);
			CheckListPrefix(unexpected, notLike, "StringNotLike", "private", false);

			var notEqualsIgnoreCase = NewListBucketWith(client, Condition("StringNotEqualsIgnoreCase", "s3:prefix", "PRIVATE/"));
			CheckListPrefix(unexpected, notEqualsIgnoreCase, "StringNotEqualsIgnoreCase", "public/", true);
			CheckListPrefix(unexpected, notEqualsIgnoreCase, "StringNotEqualsIgnoreCase", "private/", false);
			CheckListPrefix(unexpected, notEqualsIgnoreCase, "StringNotEqualsIgnoreCase", "Private/", false);

			// StringLike 의 ? 는 정확히 한 글자다
			var like = NewListBucketWith(client, Condition("StringLike", "s3:prefix", "a?/*"));
			CheckListPrefix(unexpected, like, "StringLike", "a1/", true);
			CheckListPrefix(unexpected, like, "StringLike", "a1/b/", true);
			CheckListPrefix(unexpected, like, "StringLike", "a12/", false);
			CheckListPrefix(unexpected, like, "StringLike", "a/", false);
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "숫자 조건 연산자가 올바르게 판정되고, 숫자가 아닌 값은 어떤 요청과도 맞지 않는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyNumericOperators()
		{
			TestId = 75;
			var client = GetClient();
			var unexpected = new List<string>();
			// 연산자, 허용되는 값, 거부되는 값
			var cases = new List<(string Operator, int Allowed, int Denied)>()
			{
				("NumericEquals", 10, 9),
				("NumericNotEquals", 9, 10),
				("NumericLessThan", 9, 10),
				("NumericGreaterThan", 11, 10),
				("NumericGreaterThanEquals", 10, 9),
			};
			foreach (var (op, allowedValue, deniedValue) in cases)
			{
				var bucketName = NewListBucketWith(client, Condition(op, "s3:max-keys", "10"));
				CheckListMaxKeys(unexpected, bucketName, op, allowedValue, true);
				CheckListMaxKeys(unexpected, bucketName, op, deniedValue, false);
			}
			// 숫자가 아닌 값도 저장은 되지만, 어떤 요청과도 맞지 않는다
			var invalid = NewListBucketWith(client, Condition("NumericEquals", "s3:max-keys", "ten"));
			CheckListMaxKeys(unexpected, invalid, "NumericEquals ten", 10, false);
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "날짜 조건(aws:CurrentTime, aws:EpochTime)이 올바르게 판정되고, 날짜가 아닌 값은 어떤 요청과도 맞지 않는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyDateCondition()
		{
			TestId = 76;
			var key = "TestBucketPolicyDateCondition";
			var client = GetClient();
			var unexpected = new List<string>();
			var now = DateTimeOffset.UtcNow;
			var past = now.AddHours(-1);
			var future = now.AddHours(1);
			static string Iso(DateTimeOffset time) => time.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
			// 조건, 서브 사용자의 GetObject 가 되는지
			var conditions = new List<(JObject Condition, bool Allowed)>()
			{
				(Condition("DateLessThan", "aws:CurrentTime", Iso(future)), true),
				(Condition("DateGreaterThan", "aws:CurrentTime", Iso(past)), true),
				(Condition("DateGreaterThan", "aws:CurrentTime", Iso(future)), false),
				(Condition("DateLessThan", "aws:CurrentTime", Iso(past)), false),
				// 날짜는 epoch 초로도 적을 수 있다
				(Condition("DateGreaterThan", "aws:CurrentTime", past.ToUnixTimeSeconds().ToString()), true),
				(Condition("NumericLessThan", "aws:EpochTime", future.ToUnixTimeSeconds().ToString()), true),
				(Condition("NumericGreaterThan", "aws:EpochTime", future.ToUnixTimeSeconds().ToString()), false),
				// 날짜가 아닌 값도 저장은 되지만, 어떤 요청과도 맞지 않는다
				(Condition("DateLessThan", "aws:CurrentTime", "not-a-date"), false),
			};
			foreach (var (condition, allowed) in conditions)
			{
				var bucketName = GetNewBucket(client);
				client.PutObject(bucketName, key, body: "content");
				PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", ObjectArn(bucketName), condition: condition));
				var altClient = GetAltClient();
				CheckAccess(unexpected, JsonText(condition), allowed, () => altClient.GetObject(bucketName, key).Dispose());
			}
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "...IfExists 조건은 키가 없으면 참이고, 있으면 원래 연산자대로 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyIfExists()
		{
			TestId = 77;
			var client = GetClient();
			var unexpected = new List<string>();
			// ...IfExists 는 키가 없으면 참이고, 있으면 원래 연산자대로 본다
			var bucketName = NewListBucketWith(client, Condition("StringEqualsIfExists", "s3:prefix", "public/"));
			CheckListPrefix(unexpected, bucketName, "StringEqualsIfExists", null, true);
			CheckListPrefix(unexpected, bucketName, "StringEqualsIfExists", "public/", true);
			CheckListPrefix(unexpected, bucketName, "StringEqualsIfExists", "private/", false);

			var numeric = NewListBucketWith(client, Condition("NumericLessThanEqualsIfExists", "s3:max-keys", "10"));
			var altClient = GetAltClient();
			CheckAccess(unexpected, "NumericLessThanEqualsIfExists no max-keys", true, () => altClient.ListObjectsV2(numeric));
			CheckListMaxKeys(unexpected, numeric, "NumericLessThanEqualsIfExists", 10, true);
			CheckListMaxKeys(unexpected, numeric, "NumericLessThanEqualsIfExists", 11, false);
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "ForAnyValue 는 요청 값 가운데 하나라도 맞으면 참이고, 값이 없으면 거짓인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyForAnyValue()
		{
			TestId = 78;
			var client = GetClient();
			var bucketName = GetNewBucket(client, ObjectOwnership.BucketOwnerEnforced);
			// 요청의 태그 키 가운데 하나라도 project 면 된다
			PutPolicy(client, bucketName, Statement("Allow", new JArray() { "s3:PutObject", "s3:PutObjectTagging" }, ObjectArn(bucketName),
				condition: Condition("ForAnyValue:StringEquals", "s3:RequestObjectTagKeys", new JArray() { "project" })));

			var altClient = GetAltClient();
			var unexpected = new List<string>();
			CheckAccess(unexpected, "project", true, () => altClient.PutObject(bucketName, "one", body: "x",
				tagSet: [new() { Key = "project", Value = "a" }]));
			CheckAccess(unexpected, "project&owner", true, () => altClient.PutObject(bucketName, "two", body: "x",
				tagSet: [new() { Key = "project", Value = "a" }, new() { Key = "owner", Value = "b" }]));
			CheckAccess(unexpected, "owner", false, () => altClient.PutObject(bucketName, "other", body: "x",
				tagSet: [new() { Key = "owner", Value = "b" }]));
			// 태그가 없으면 ForAnyValue 는 거짓이다
			CheckAccess(unexpected, "no tag", false, () => altClient.PutObject(bucketName, "no-tag", body: "x"));
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "한 키의 여러 값은 하나만 맞으면 되고, 한 연산자의 여러 키는 모두 맞아야 하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyConditionValuesOr()
		{
			TestId = 79;
			var client = GetClient();
			var unexpected = new List<string>();
			// 한 키에 값이 여럿이면 어느 하나만 맞으면 된다
			var bucketName = NewListBucketWith(client, Condition("StringEquals", "s3:prefix", new JArray() { "a/", "b/" }));
			CheckListPrefix(unexpected, bucketName, "a/,b/", "a/", true);
			CheckListPrefix(unexpected, bucketName, "a/,b/", "b/", true);
			CheckListPrefix(unexpected, bucketName, "a/,b/", "c/", false);

			// 한 연산자에 키가 여럿이면 모두 맞아야 한다
			var condition = new JObject() { { "StringEquals", new JObject() { { "s3:prefix", "a/" }, { "s3:delimiter", "/" } } } };
			var both = NewListBucketWith(client, condition);
			var altClient = GetAltClient();
			CheckAccess(unexpected, "prefix&delimiter", true, () => altClient.ListObjectsV2(both, prefix: "a/", delimiter: "/"));
			CheckAccess(unexpected, "prefix only", false, () => altClient.ListObjectsV2(both, prefix: "a/"));
			CheckAccess(unexpected, "delimiter only", false, () => altClient.ListObjectsV2(both, delimiter: "/"));
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "조건 키 이름은 대소문자를 구분하지 않고, 조건 연산자 이름은 구분하는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyConditionKeyCase()
		{
			TestId = 80;
			var client = GetClient();
			var unexpected = new List<string>();
			// 조건 키 이름은 대소문자를 구분하지 않는다
			var bucketName = NewListBucketWith(client, Condition("StringEquals", "S3:Prefix", "public/"));
			CheckListPrefix(unexpected, bucketName, "S3:Prefix", "public/", true);
			CheckListPrefix(unexpected, bucketName, "S3:Prefix", "private/", false);
			Assert.Empty(unexpected);

			// 조건 연산자 이름은 대소문자를 구분한다
			var other = GetNewBucket(client);
			AssertMalformedPolicy(client, other, MakePolicyDocument(Statement("Allow", "s3:ListBucket", S3Utils.MakeArnResource(other),
				condition: Condition("stringequals", "s3:prefix", "public/"))));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "액션에 쓸 수 없는 조건 키를 적은 정책은 거부되고, 전역 조건 키와 여러 액션에 쓸 수 있는 키는 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyConditionKeyAction()
		{
			TestId = 81;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var objectResource = ObjectArn(bucketName);
			var bucketResource = S3Utils.MakeArnResource(bucketName);
			// 액션에 쓸 수 없는 조건 키는 정책을 거부한다
			var invalid = new List<JObject>()
			{
				Statement("Allow", "s3:GetObject", objectResource, condition: Condition("StringEquals", "s3:x-amz-server-side-encryption", "AES256")),
				Statement("Allow", "s3:GetObject", objectResource, condition: Condition("StringEquals", "s3:prefix", "public/")),
				Statement("Allow", "s3:ListBucket", bucketResource, condition: Condition("StringEquals", "s3:x-amz-acl", "private")),
			};
			var unexpected = new List<string>();
			foreach (var statement in invalid)
			{
				try
				{
					PutPolicy(client, bucketName, statement);
					unexpected.Add($"{JsonText(statement)} => 200");
					client.DeleteBucketPolicy(bucketName);
				}
				catch (AggregateException e)
				{
					if (GetStatus(e) != HttpStatusCode.BadRequest || GetErrorCode(e) != MainData.MALFORMED_POLICY)
						unexpected.Add($"{JsonText(statement)} => {(int)GetStatus(e)} {GetErrorCode(e)}");
				}
			}
			Assert.Empty(unexpected);

			// 전역 조건 키와 여러 액션에 쓸 수 있는 키는 된다
			PutPolicy(client, bucketName,
				Statement("Allow", new JArray() { "s3:GetObject", "s3:PutObject" }, objectResource,
					condition: Condition("IpAddress", "aws:SourceIp", "0.0.0.0/0")),
				Statement("Allow", "s3:PutObject", objectResource,
					condition: Condition("StringEquals", "s3:x-amz-server-side-encryption", "AES256")));
		}
		#endregion

		#region 요청 조건 키 (AWS 실측 기준)
		// SDK 전역 시계를 건드리지 않도록 서명 시각을 정해야 하는 요청은 HMAC 으로 직접 서명한다.

		private const string UnsignedPayload = "UNSIGNED-PAYLOAD";

		private string RegionName => string.IsNullOrWhiteSpace(Config.S3.RegionName) ? "us-east-1" : Config.S3.RegionName;

		private static string Sha256Hex(string text) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text))).ToLowerInvariant();

		private static byte[] HmacSha256(byte[] key, string data) => HMACSHA256.HashData(key, Encoding.UTF8.GetBytes(data));

		/// <summary>SigV4 서명 값을 만든다. headers 는 소문자 이름으로 서명할 헤더만 넣는다.</summary>
		private string SignV4(UserData user, string method, Uri uri, SortedDictionary<string, string> query,
			SortedDictionary<string, string> headers, string payloadHash, DateTime signedAt)
		{
			var amzDate = signedAt.ToString("yyyyMMdd'T'HHmmss'Z'", CultureInfo.InvariantCulture);
			var dateStamp = amzDate[..8];
			var scope = $"{dateStamp}/{RegionName}/s3/aws4_request";
			var canonicalQuery = string.Join("&", query.Select(p => $"{Uri.EscapeDataString(p.Key)}={Uri.EscapeDataString(p.Value)}"));
			var canonicalHeaders = string.Concat(headers.Select(h => $"{h.Key}:{h.Value.Trim()}\n"));
			var signedHeaders = string.Join(";", headers.Keys);
			var canonicalRequest = $"{method}\n{uri.AbsolutePath}\n{canonicalQuery}\n{canonicalHeaders}\n{signedHeaders}\n{payloadHash}";
			var stringToSign = $"AWS4-HMAC-SHA256\n{amzDate}\n{scope}\n{Sha256Hex(canonicalRequest)}";

			var key = HmacSha256(Encoding.UTF8.GetBytes("AWS4" + user.SecretKey), dateStamp);
			key = HmacSha256(key, RegionName);
			key = HmacSha256(key, "s3");
			key = HmacSha256(key, "aws4_request");
			return Convert.ToHexString(HmacSha256(key, stringToSign)).ToLowerInvariant();
		}

		/// <summary>요청을 보내고 상태 코드와 오류 코드를 돌려준다</summary>
		private static MyResult SendRaw(HttpMethod method, string url, Dictionary<string, string> headers = null, string body = null)
		{
			using var client = new HttpClient();
			using var request = new HttpRequestMessage(method, url);
			if (headers != null)
				foreach (var header in headers)
					request.Headers.TryAddWithoutValidation(header.Key, header.Value);
			if (body != null) request.Content = new ByteArrayContent(Encoding.UTF8.GetBytes(body));
			using var response = client.SendAsync(request).GetAwaiter().GetResult();
			var text = response.Content.ReadAsStringAsync().GetAwaiter().GetResult();
			return new MyResult()
			{
				URL = url,
				StatusCode = response.StatusCode,
				ErrorCode = S3Utils.GetXmlValue(text, "Code"),
				Message = text,
			};
		}

		/// <summary>allowed 면 successCode 여야 하고, 아니면 403 AccessDenied 여야 한다. 다르면 unexpected 에 남긴다</summary>
		private static void CheckResult(List<string> unexpected, string label, bool allowed, HttpStatusCode successCode, MyResult result)
		{
			var ok = allowed ? result.StatusCode == successCode
				: result.StatusCode == HttpStatusCode.Forbidden && result.ErrorCode == MainData.ACCESS_DENIED;
			if (!ok) unexpected.Add($"{label} => {(int)result.StatusCode} {result.ErrorCode}");
		}

		/// <summary>user 가 signedAt 시각에 서명한 presigned URL 로 GetObject 를 보낸다(유효 시간 1시간)</summary>
		private MyResult PresignedGet(UserData user, string bucketName, string key, DateTime signedAt)
		{
			var uri = new Uri(GetURL(bucketName, key));
			var amzDate = signedAt.ToString("yyyyMMdd'T'HHmmss'Z'", CultureInfo.InvariantCulture);
			var query = new SortedDictionary<string, string>(StringComparer.Ordinal)
			{
				["X-Amz-Algorithm"] = "AWS4-HMAC-SHA256",
				["X-Amz-Credential"] = $"{user.AccessKey}/{amzDate[..8]}/{RegionName}/s3/aws4_request",
				["X-Amz-Date"] = amzDate,
				["X-Amz-Expires"] = "3600",
				["X-Amz-SignedHeaders"] = "host",
			};
			var headers = new SortedDictionary<string, string>(StringComparer.Ordinal) { ["host"] = uri.Authority };
			query["X-Amz-Signature"] = SignV4(user, "GET", uri, query, headers, UnsignedPayload, signedAt);
			var url = $"{uri.GetLeftPart(UriPartial.Path)}?{string.Join("&", query.Select(p => $"{p.Key}={Uri.EscapeDataString(p.Value)}"))}";
			return SendRaw(HttpMethod.Get, url);
		}

		/// <summary>헤더 인증으로 PUT 을 보낸다. x-amz-content-sha256 에 bodyHash 를 넣어 서명한다</summary>
		private MyResult HeaderSignedPut(UserData user, string bucketName, string key, string body, string bodyHash)
		{
			var uri = new Uri(GetURL(bucketName, key));
			var now = DateTime.UtcNow;
			var headers = new SortedDictionary<string, string>(StringComparer.Ordinal)
			{
				["host"] = uri.Authority,
				["x-amz-content-sha256"] = bodyHash,
				["x-amz-date"] = now.ToString("yyyyMMdd'T'HHmmss'Z'", CultureInfo.InvariantCulture),
			};
			var signature = SignV4(user, "PUT", uri, [], headers, bodyHash, now);
			var credential = $"{user.AccessKey}/{headers["x-amz-date"][..8]}/{RegionName}/s3/aws4_request";
			var send = new Dictionary<string, string>()
			{
				["x-amz-content-sha256"] = bodyHash,
				["x-amz-date"] = headers["x-amz-date"],
				["Authorization"] = $"AWS4-HMAC-SHA256 Credential={credential}, SignedHeaders={string.Join(";", headers.Keys)}, Signature={signature}",
			};
			return SendRaw(HttpMethod.Put, uri.AbsoluteUri, send, body);
		}

		/// <summary>user 의 SigV4 POST 폼으로 key 를 올린다</summary>
		private MyResult PostAs(UserData user, string bucketName, string key)
		{
			var amzDate = DateTime.UtcNow.ToString("yyyyMMdd'T'HHmmss'Z'", CultureInfo.InvariantCulture);
			var dateStamp = amzDate[..8];
			var credential = $"{user.AccessKey}/{dateStamp}/{RegionName}/s3/aws4_request";
			var conditions = new JArray()
			{
				new JObject() { { "bucket", bucketName } },
				new JArray() { "starts-with", "$key", "" },
				new JObject() { { "x-amz-algorithm", PostPolicyV4.Algorithm } },
				new JObject() { { "x-amz-credential", credential } },
				new JObject() { { "x-amz-date", amzDate } },
			};
			var expiration = DateTime.UtcNow.AddMinutes(100).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
			var document = new JObject() { { "expiration", expiration }, { "conditions", conditions } };
			var encoded = Convert.ToBase64String(Encoding.UTF8.GetBytes(document.ToString()));
			var payload = new Dictionary<string, object>()
			{
				["key"] = key,
				["policy"] = encoded,
				["x-amz-algorithm"] = PostPolicyV4.Algorithm,
				["x-amz-credential"] = credential,
				["x-amz-date"] = amzDate,
				["x-amz-signature"] = S3Utils.GetPostPolicySignature(user.SecretKey, dateStamp, RegionName, encoded),
				["file"] = new FormFile() { Name = key, ContentType = "text/plain", Body = "x" },
			};
			return PostUpload(bucketName, payload);
		}

		/// <summary>서브 사용자에게 condition 을 붙여 action 을 허용한 새 버킷. key 오브젝트를 하나 넣어 둔다</summary>
		private string NewObjectBucketWith(S3Client client, string key, JToken action, JObject condition)
		{
			var bucketName = GetNewBucket(client, ObjectOwnership.BucketOwnerEnforced);
			client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, bucketName, Statement("Allow", action, ObjectArn(bucketName), condition: condition));
			return bucketName;
		}

		/// <summary>모든 요청에 header 를 넣는 서브 사용자 클라이언트. SDK v4 는 요청 객체의 이벤트가 없어 클라이언트 이벤트로 넣는다</summary>
		private S3Client AltClientWithHeader(string name, string value)
		{
			var client = GetAltClient();
			client.Client.BeforeRequestEvent += (_, e) =>
			{
				if (e is Amazon.Runtime.WebServiceRequestEventArgs args) args.Headers[name] = value;
			};
			return client;
		}

		/// <summary>
		/// User-Agent 를 바꾼 서브 사용자 SDK 클라이언트. SDK v4 는 BeforeRequestEvent 로 넣은 User-Agent 를
		/// 보낼 때 자기 값으로 바꾸므로 HTTP 단계에서 바꾼다(User-Agent 는 서명하지 않는다).
		/// </summary>
		private AmazonS3Client AltClientWithUserAgent(string userAgent)
		{
			var config = Config.S3.IsAWS ? new AmazonS3Config() { RegionEndpoint = Config.S3.GetRegion() }
				: new AmazonS3Config() { ServiceURL = Config.S3.GetURL(false) };
			config.ForcePathStyle = true;
			config.UseHttp = true;
			config.RequestChecksumCalculation = Amazon.Runtime.RequestChecksumCalculation.WHEN_REQUIRED;
			config.ResponseChecksumValidation = Amazon.Runtime.ResponseChecksumValidation.WHEN_REQUIRED;
			config.HttpClientFactory = new UserAgentHttpClientFactory(userAgent);
			return new AmazonS3Client(new Amazon.Runtime.BasicAWSCredentials(Config.AltUser.AccessKey, Config.AltUser.SecretKey), config);
		}

		private sealed class UserAgentHttpClientFactory(string userAgent) : Amazon.Runtime.HttpClientFactory
		{
			public override HttpClient CreateHttpClient(Amazon.Runtime.IClientConfig clientConfig) => new(new UserAgentHandler(userAgent));
		}

		private sealed class UserAgentHandler(string userAgent) : DelegatingHandler(new HttpClientHandler())
		{
			protected override System.Threading.Tasks.Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
				System.Threading.CancellationToken cancellationToken)
			{
				request.Headers.Remove("User-Agent");
				request.Headers.TryAddWithoutValidation("User-Agent", userAgent);
				return base.SendAsync(request, cancellationToken);
			}
		}

		/// <summary>"a=1&amp;b=2" 형식의 태그 문자열을 태그 목록으로 바꾼다</summary>
		private static List<Tag> TagsOf(string tagging)
			=> [.. tagging.Split('&').Select(p => p.Split('=')).Select(p => new Tag() { Key = p[0], Value = p[1] })];

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "aws:Referer 조건이 Referer 헤더로 판정되고, 헤더가 없으면 맞지 않는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyReferer()
		{
			TestId = 82;
			var key = "TestBucketPolicyReferer";
			var client = GetClient();
			var bucketName = NewObjectBucketWith(client, key, "s3:GetObject",
				Condition("StringLike", "aws:Referer", "https://www.example.com/*"));
			var unexpected = new List<string>();
			foreach (var referer in new[] { "https://www.example.com/", "https://www.example.com/page.html",
				"https://example.com/", "http://www.example.com/" })
			{
				var refererClient = AltClientWithHeader("Referer", referer);
				CheckAccess(unexpected, "Referer=" + referer, referer.StartsWith("https://www.example.com/"),
					() => refererClient.GetObject(bucketName, key).Dispose());
			}
			var altClient = GetAltClient();
			CheckAccess(unexpected, "Referer 없음", false, () => altClient.GetObject(bucketName, key).Dispose());
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "aws:UserAgent 조건이 User-Agent 헤더로 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyUserAgent()
		{
			TestId = 83;
			var key = "TestBucketPolicyUserAgent";
			var client = GetClient();
			var bucketName = NewObjectBucketWith(client, key, "s3:GetObject",
				Condition("StringLike", "aws:UserAgent", "*policy-test-agent*"));
			var unexpected = new List<string>();
			using var agentClient = AltClientWithUserAgent("policy-test-agent/1.0");
			CheckAccess(unexpected, "UserAgent=policy-test-agent/1.0", true, () => agentClient.GetObjectAsync(bucketName, key).Result.Dispose());
			using var otherClient = AltClientWithUserAgent("other-agent/1.0");
			CheckAccess(unexpected, "UserAgent=other-agent/1.0", false, () => otherClient.GetObjectAsync(bucketName, key).Result.Dispose());
			var altClient = GetAltClient();
			CheckAccess(unexpected, "UserAgent 기본값", false, () => altClient.GetObject(bucketName, key).Dispose());
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:authType 이 presigned 는 REST-QUERY-STRING, 헤더 서명은 REST-HEADER, 폼 업로드는 POST 로 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyAuthType()
		{
			TestId = 84;
			var key = "TestBucketPolicyAuthType";
			var client = GetClient();
			var unexpected = new List<string>();
			var now = DateTime.UtcNow;

			// presigned URL 은 REST-QUERY-STRING, SDK 요청은 REST-HEADER 다
			var query = NewObjectBucketWith(client, key, "s3:GetObject", Condition("StringEquals", "s3:authType", "REST-QUERY-STRING"));
			CheckResult(unexpected, "REST-QUERY-STRING presigned", true, HttpStatusCode.OK, PresignedGet(Config.AltUser, query, key, now));
			CheckAccess(unexpected, "REST-QUERY-STRING header", false, () => GetAltClient().GetObject(query, key).Dispose());

			var header = NewObjectBucketWith(client, key, "s3:GetObject", Condition("StringEquals", "s3:authType", "REST-HEADER"));
			CheckResult(unexpected, "REST-HEADER presigned", false, HttpStatusCode.OK, PresignedGet(Config.AltUser, header, key, now));
			CheckAccess(unexpected, "REST-HEADER header", true, () => GetAltClient().GetObject(header, key).Dispose());

			// 브라우저 POST 업로드는 POST 다
			var post = NewObjectBucketWith(client, key, "s3:PutObject", Condition("StringEquals", "s3:authType", "POST"));
			CheckResult(unexpected, "POST post", true, HttpStatusCode.NoContent, PostAs(Config.AltUser, post, "post"));
			CheckAccess(unexpected, "POST header", false, () => GetAltClient().PutObject(post, "header", body: "x"));
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:signatureversion 이 SigV4 요청을 AWS4-HMAC-SHA256 으로 판정하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicySignatureVersion()
		{
			TestId = 85;
			var key = "TestBucketPolicySignatureVersion";
			var client = GetClient();
			var unexpected = new List<string>();

			var v4 = NewObjectBucketWith(client, key, "s3:GetObject", Condition("StringEquals", "s3:signatureversion", "AWS4-HMAC-SHA256"));
			CheckAccess(unexpected, "AWS4-HMAC-SHA256 header", true, () => GetAltClient().GetObject(v4, key).Dispose());
			CheckResult(unexpected, "AWS4-HMAC-SHA256 presigned", true, HttpStatusCode.OK, PresignedGet(Config.AltUser, v4, key, DateTime.UtcNow));

			// SigV2 만 허용하면 SigV4 요청은 거부된다
			var v2 = NewObjectBucketWith(client, key, "s3:GetObject", Condition("StringEquals", "s3:signatureversion", "AWS"));
			CheckAccess(unexpected, "AWS header", false, () => GetAltClient().GetObject(v2, key).Dispose());
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:signatureAge 가 presigned 서명 시각부터 잰 밀리초로 판정되고, 헤더 서명 요청에는 키가 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicySignatureAge()
		{
			TestId = 86;
			var key = "TestBucketPolicySignatureAge";
			var client = GetClient();
			var unexpected = new List<string>();
			// 서명한 지 10분(밀리초)이 안 된 요청만 허용한다
			var bucketName = NewObjectBucketWith(client, key, "s3:GetObject", Condition("NumericLessThan", "s3:signatureAge", "600000"));
			var now = DateTime.UtcNow;
			CheckResult(unexpected, "presigned 방금", true, HttpStatusCode.OK, PresignedGet(Config.AltUser, bucketName, key, now));
			// 유효 시간(1시간) 안이지만 서명한 지 20분이 지났다
			CheckResult(unexpected, "presigned 20분 전", false, HttpStatusCode.OK,
				PresignedGet(Config.AltUser, bucketName, key, now.AddMinutes(-20)));
			// 헤더 서명 요청에는 s3:signatureAge 키가 없어 조건이 맞지 않는다
			CheckAccess(unexpected, "header", false, () => GetAltClient().GetObject(bucketName, key).Dispose());
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:x-amz-content-sha256 조건으로 본문 해시를 서명하지 않은 업로드를 거부할 수 있는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyContentSha256()
		{
			TestId = 87;
			var key = "TestBucketPolicyContentSha256";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			// 본문 해시를 서명하지 않은 업로드를 거부한다
			PutPolicy(client, bucketName, Statement("Deny", "s3:PutObject", ObjectArn(bucketName), principal: "*",
				condition: Condition("StringEquals", "s3:x-amz-content-sha256", UnsignedPayload)));

			var unexpected = new List<string>();
			var content = "content";
			foreach (var bodyHash in new[] { UnsignedPayload, Sha256Hex(content) })
			{
				CheckResult(unexpected, "x-amz-content-sha256=" + bodyHash, bodyHash != UnsignedPayload, HttpStatusCode.OK,
					HeaderSignedPut(Config.MainUser, bucketName, key, content, bodyHash));
			}
			Assert.Empty(unexpected);
			using var response = client.GetObject(bucketName, key);
			Assert.Equal(content, GetBody(response));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:TlsVersion 조건이 https 요청은 TLS 버전으로 판정하고, http 요청은 1.2 미만으로 보는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyTlsVersion()
		{
			TestId = 88;
			var key = "TestBucketPolicyTlsVersion";
			var client = GetClient();
			var unexpected = new List<string>();

			// TLS 1.2 이상만 허용하면 http 요청은 맞지 않는다
			var allow = NewObjectBucketWith(client, key, "s3:GetObject", Condition("NumericGreaterThanEquals", "s3:TlsVersion", "1.2"));
			var altHttps = new S3Client(Config.S3, true, Config.AltUser, Output);
			var altHttp = new S3Client(Config.S3, false, Config.AltUser, Output);
			CheckAccess(unexpected, "Allow >= 1.2 https", true, () => altHttps.GetObject(allow, key).Dispose());
			CheckAccess(unexpected, "Allow >= 1.2 http", false, () => altHttp.GetObject(allow, key).Dispose());

			// TLS 1.2 미만을 거부하면 https(1.2 이상)는 되고, http 는 1.2 미만으로 보아 막힌다
			var deny = GetNewBucket(client);
			client.PutObject(deny, key, body: "content");
			PutPolicy(client, deny, Statement("Deny", "s3:GetObject", ObjectArn(deny), principal: "*",
				condition: Condition("NumericLessThan", "s3:TlsVersion", "1.2")));
			var https = GetClientHttps();
			var http = new S3Client(Config.S3, false, Config.MainUser, Output);
			CheckAccess(unexpected, "Deny < 1.2 https", true, () => https.GetObject(deny, key).Dispose());
			CheckAccess(unexpected, "Deny < 1.2 http", false, () => http.GetObject(deny, key).Dispose());
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:RequestObjectTag 조건이 PutObject 의 태그와 PutObjectTagging 의 태그로 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyRequestObjectTag()
		{
			TestId = 89;
			var client = GetClient();
			var bucketName = NewObjectBucketWith(client, "existing", new JArray() { "s3:PutObject", "s3:PutObjectTagging" },
				Condition("StringEquals", "s3:RequestObjectTag/project", "a"));
			var unexpected = new List<string>();
			var altClient = GetAltClient();
			foreach (var tagging in new[] { "project=a", "project=a&team=x", "project=b", "team=a" })
			{
				CheckAccess(unexpected, "PutObject " + tagging, tagging.StartsWith("project=a"),
					() => altClient.PutObject(bucketName, tagging, body: "x", tagSet: TagsOf(tagging)));
			}
			CheckAccess(unexpected, "PutObject 태그 없음", false, () => altClient.PutObject(bucketName, "no-tag", body: "x"));
			CheckAccess(unexpected, "PutObjectTagging project=a", true,
				() => altClient.PutObjectTagging(bucketName, "existing", new Tagging() { TagSet = TagsOf("project=a") }));
			CheckAccess(unexpected, "PutObjectTagging project=b", false,
				() => altClient.PutObjectTagging(bucketName, "existing", new Tagging() { TagSet = TagsOf("project=b") }));
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:x-amz-storage-class 조건이 요청의 스토리지 클래스로 판정되고, 헤더가 없으면 맞지 않는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyStorageClass()
		{
			TestId = 90;
			var client = GetClient();
			var bucketName = NewObjectBucketWith(client, "existing", "s3:PutObject", Condition("StringEquals", "s3:x-amz-storage-class", "STANDARD"));
			var unexpected = new List<string>();
			var altClient = GetAltClient();
			CheckAccess(unexpected, "STANDARD", true,
				() => altClient.PutObject(bucketName, "standard", body: "x", storageClass: S3StorageClass.Standard));
			CheckAccess(unexpected, "STANDARD_IA", false,
				() => altClient.PutObject(bucketName, "ia", body: "x", storageClass: S3StorageClass.StandardInfrequentAccess));
			CheckAccess(unexpected, "헤더 없음", false, () => altClient.PutObject(bucketName, "none", body: "x"));
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:ExistingObjectTag 조건을 GetObjectAcl, GetObjectTagging, DeleteObjectTagging 에 쓸 수 있고, DeleteObject 에는 쓸 수 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyExistingTagOtherActions()
		{
			TestId = 91;
			var client = GetClient();
			var bucketName = GetNewBucket(client, ObjectOwnership.BucketOwnerEnforced);
			foreach (var key in new[] { "public", "private" })
				client.PutObject(bucketName, key, body: "x", tagSet: TagsOf("security=" + key));
			PutPolicy(client, bucketName,
				Statement("Allow", new JArray() { "s3:GetObjectAcl", "s3:GetObjectTagging", "s3:DeleteObjectTagging" }, ObjectArn(bucketName),
					condition: Condition("StringEquals", "s3:ExistingObjectTag/security", "public")));

			var unexpected = new List<string>();
			var altClient = GetAltClient();
			foreach (var key in new[] { "public", "private" })
			{
				var allowed = key == "public";
				CheckAccess(unexpected, "GetObjectAcl " + key, allowed, () => altClient.GetObjectACL(bucketName, key));
				CheckAccess(unexpected, "GetObjectTagging " + key, allowed, () => altClient.GetObjectTagging(bucketName, key));
			}
			CheckAccess(unexpected, "DeleteObjectTagging private", false, () => altClient.DeleteObjectTagging(bucketName, "private"));
			CheckAccess(unexpected, "DeleteObjectTagging public", true, () => altClient.DeleteObjectTagging(bucketName, "public"));
			Assert.Empty(unexpected);
			AssertEmptyList(client.GetObjectTagging(bucketName, "public").Tagging);

			// DeleteObject 에는 기존 태그 조건을 쓸 수 없다
			AssertMalformedPolicy(client, bucketName, MakePolicyDocument(Statement("Allow", "s3:DeleteObject", ObjectArn(bucketName),
				condition: Condition("StringEquals", "s3:ExistingObjectTag/security", "public"))));
		}
		#endregion

		#region 액션 매핑 (AWS 실측 기준)

		/// <summary>서명 없이 POST 폼으로 key 를 올린다</summary>
		private MyResult PostAnonymous(string bucketName, string key)
			=> PostUpload(bucketName, new Dictionary<string, object>()
			{
				["key"] = key,
				["file"] = new FormFile() { Name = key, ContentType = "text/plain", Body = "x" },
			});

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "버전을 지정한 태그·ACL 요청은 GetObjectVersionTagging 등 버전 액션으로 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyVersionTaggingActions()
		{
			TestId = 92;
			var key = "TestBucketPolicyVersionTaggingActions";
			var client = GetClient();
			var unexpected = new List<string>();
			var newTagging = new Tagging() { TagSet = TagsOf("a=x") };
			// 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다.
			// 버킷마다 버전이 둘인 오브젝트를 넣고 예전 버전 ID 를 모은다
			var buckets = new List<string>();
			var versionIds = new List<string>();
			foreach (var actions in new[]
			{
				new JArray() { "s3:GetObjectTagging", "s3:PutObjectTagging", "s3:GetObjectAcl" },
				new JArray() { "s3:GetObjectVersionTagging", "s3:PutObjectVersionTagging", "s3:GetObjectVersionAcl" },
			})
			{
				var bucketName = GetNewBucket(client);
				CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
				versionIds.Add(client.PutObject(bucketName, key, body: "1", tagSet: TagsOf("a=1")).VersionId);
				client.PutObject(bucketName, key, body: "2", tagSet: TagsOf("a=2"));
				PutPolicy(client, bucketName, Statement("Allow", actions, ObjectArn(bucketName)));
				buckets.Add(bucketName);
			}

			WaitPolicyPropagation();
			// 버전을 지정하지 않은 태그 액션만 허용하면 버전 지정 요청은 거부된다
			var plain = buckets[0];
			var plainVersion = versionIds[0];
			var altClient = GetAltClient();
			CheckAccess(unexpected, "GetObjectTagging", true, () => altClient.GetObjectTagging(plain, key));
			CheckAccess(unexpected, "GetObjectAcl", true, () => altClient.GetObjectACL(plain, key));
			CheckAccess(unexpected, "GetObjectTagging version", false, () => altClient.GetObjectTagging(plain, key, plainVersion));
			CheckAccess(unexpected, "PutObjectTagging version", false, () => altClient.PutObjectTagging(plain, key, newTagging, plainVersion));
			CheckAccess(unexpected, "GetObjectAcl version", false, () => altClient.GetObjectACL(plain, key, plainVersion));

			// 버전 액션만 허용하면 반대가 된다. AWS 는 같은 연결에서 앞 버킷의 판정을 이어 쓸 수 있어 새 클라이언트로 본다
			var version = buckets[1];
			var versionId = versionIds[1];
			var versionClient = GetAltClient();
			CheckAccess(unexpected, "GetObjectVersionTagging", true, () => versionClient.GetObjectTagging(version, key, versionId));
			CheckAccess(unexpected, "PutObjectVersionTagging", true, () => versionClient.PutObjectTagging(version, key, newTagging, versionId));
			CheckAccess(unexpected, "GetObjectVersionAcl", true, () => versionClient.GetObjectACL(version, key, versionId));
			CheckAccess(unexpected, "GetObjectTagging (버전 액션만)", false, () => versionClient.GetObjectTagging(version, key));
			CheckAccess(unexpected, "GetObjectAcl (버전 액션만)", false, () => versionClient.GetObjectACL(version, key));
			Assert.Empty(unexpected);

			var tagSet = client.GetObjectTagging(version, key, versionId).Tagging;
			Assert.Single(tagSet);
			Assert.Equal("x", tagSet[0].Value);
			Assert.Equal("2", client.GetObjectTagging(version, key).Tagging[0].Value);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "PutObject 만으로는 ACL 액션이 거부되고, ACL 액션만 허용하면 canned ACL 의 FULL_CONTROL 이 요청한 사용자에게 주어지는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyObjectAclActions()
		{
			TestId = 93;
			var key = "TestBucketPolicyObjectAclActions";
			var client = GetClient();
			var unexpected = new List<string>();
			// 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다
			var buckets = new List<string>();
			foreach (var actions in new[] { new JArray() { "s3:PutObject" }, new JArray() { "s3:GetObjectAcl", "s3:PutObjectAcl" } })
			{
				var bucketName = GetNewBucket(client, ObjectOwnership.BucketOwnerPreferred);
				client.PutObject(bucketName, key, body: "content");
				PutPolicy(client, bucketName, Statement("Allow", actions, ObjectArn(bucketName)));
				buckets.Add(bucketName);
			}

			WaitPolicyPropagation();
			// PutObject 만 있어도 bucket-owner-full-control ACL 헤더를 붙인 업로드는 되고, ACL 액션은 거부된다
			var put = buckets[0];
			var altClient = GetAltClient();
			CheckAccess(unexpected, "PutObject", true, () => altClient.PutObject(put, "plain", body: "x"));
			CheckAccess(unexpected, "PutObject x-amz-acl", true,
				() => altClient.PutObject(put, "acl", body: "x", acl: S3CannedACL.BucketOwnerFullControl));
			CheckAccess(unexpected, "PutObjectAcl", false, () => altClient.PutObjectACL(put, key, acl: S3CannedACL.Private));
			CheckAccess(unexpected, "GetObjectAcl", false, () => altClient.GetObjectACL(put, key));

			// ACL 액션만 허용. 앞 버킷과 연결을 나누려고 새 클라이언트로 본다
			var aclBucket = buckets[1];
			var aclClient = GetAltClient();
			CheckAccess(unexpected, "GetObject (ACL 액션만)", false, () => aclClient.GetObject(aclBucket, key).Dispose());
			CheckAccess(unexpected, "GetObjectAcl (ACL 액션만)", true, () => aclClient.GetObjectACL(aclBucket, key));
			CheckAccess(unexpected, "PutObjectAcl (ACL 액션만)", true,
				() => aclClient.PutObjectACL(aclBucket, key, acl: S3CannedACL.Private));
			Assert.Empty(unexpected);

			// canned ACL 의 FULL_CONTROL 은 요청한 사용자에게 주어지므로, 이제 ACL 로 읽을 수 있다
			var grants = client.GetObjectACL(aclBucket, key).AccessControlList.Grants;
			Assert.Single(grants);
			Assert.Equal(Config.AltUser.UserId, grants[0].Grantee.CanonicalUser);
			Assert.Equal(S3Permission.FULL_CONTROL, grants[0].Permission);
			using var response = GetAltClient().GetObject(aclBucket, key);
			Assert.Equal("content", GetBody(response));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "UploadPartCopy 는 원본의 GetObject 와 대상의 PutObject 가 모두 있어야 하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyUploadPartCopy()
		{
			TestId = 94;
			var key = "TestBucketPolicyUploadPartCopy";
			var client = GetClient();
			var source = GetNewBucket(client);
			var noPolicySource = GetNewBucket(client);
			var target = GetNewBucket(client, ObjectOwnership.BucketOwnerEnforced);
			foreach (var bucketName in new[] { source, noPolicySource })
				client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, source, Statement("Allow", "s3:GetObject", ObjectArn(source)));
			PutPolicy(client, target, Statement("Allow", "s3:PutObject", ObjectArn(target)));

			var altClient = GetAltClient();
			var uploadId = altClient.InitiateMultipartUpload(target, key).UploadId;
			// 원본은 GetObject, 대상은 PutObject 가 있어야 한다
			AssertDenied(() => altClient.CopyPart(noPolicySource, key, target, key, uploadId, 1, 0, 6));
			var eTag = altClient.CopyPart(source, key, target, key, uploadId, 1, 0, 6).ETag;
			altClient.CompleteMultipartUpload(target, key, uploadId, [new PartETag(1, eTag)]);
			using (var response = client.GetObject(target, key))
				Assert.Equal("content", GetBody(response));

			// 원본에 GetObject 가 있어도 대상에 PutObject 가 없으면 거부된다
			var otherUploadId = client.InitiateMultipartUpload(source, "target").UploadId;
			AssertDenied(() => altClient.CopyPart(source, key, source, "target", otherUploadId, 1, 0, 6));
			client.AbortMultipartUpload(source, "target", otherUploadId);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "다른 사용자가 시작한 멀티파트도 PutObject 로 파트 업로드와 완료를 할 수 있고, 중단은 AbortMultipartUpload 가 필요한지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyCompleteMultipart()
		{
			TestId = 95;
			var client = GetClient();
			// 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다.
			// 업로드는 모두 소유자가 시작한다
			var put = GetNewBucket(client, ObjectOwnership.BucketOwnerEnforced);
			var uploadId = client.InitiateMultipartUpload(put, "owner").UploadId;
			PutPolicy(client, put, Statement("Allow", "s3:PutObject", ObjectArn(put)));
			var abort = GetNewBucket(client, ObjectOwnership.BucketOwnerEnforced);
			var abortId = client.InitiateMultipartUpload(abort, "abort").UploadId;
			PutPolicy(client, abort, Statement("Allow", "s3:AbortMultipartUpload", ObjectArn(abort)));

			WaitPolicyPropagation();
			var unexpected = new List<string>();
			var altClient = GetAltClient();
			// 다른 사용자가 시작한 업로드도 PutObject 로 파트 업로드와 완료를 할 수 있다
			var eTag = altClient.UploadPart(put, "owner", uploadId, "x", 1).ETag;
			// 중단은 s3:AbortMultipartUpload 가 필요하다
			CheckAccess(unexpected, "AbortMultipartUpload (PutObject 만)", false,
				() => altClient.AbortMultipartUpload(put, "owner", uploadId));
			CheckAccess(unexpected, "CompleteMultipartUpload", true,
				() => altClient.CompleteMultipartUpload(put, "owner", uploadId, [new PartETag(1, eTag)]));

			// 앞 버킷과 연결을 나누려고 새 클라이언트로 본다
			var abortClient = GetAltClient();
			CheckAccess(unexpected, "UploadPart (Abort 만)", false, () => abortClient.UploadPart(abort, "abort", abortId, "x", 1));
			CheckAccess(unexpected, "AbortMultipartUpload", true, () => abortClient.AbortMultipartUpload(abort, "abort", abortId));
			Assert.Empty(unexpected);
			using var response = client.GetObject(put, "owner");
			Assert.Equal("x", GetBody(response));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "GetObjectAttributes 는 s3:GetObject 와 s3:GetObjectAttributes 가 모두 있어야 하는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyGetObjectAttributes()
		{
			TestId = 96;
			var key = "TestBucketPolicyGetObjectAttributes";
			var client = GetClient();
			var unexpected = new List<string>();
			var cases = new (string[] Actions, bool Allowed)[]
			{
				(["s3:GetObject"], false),
				(["s3:GetObjectAttributes"], false),
				(["s3:GetObject", "s3:GetObjectAttributes"], true),
			};
			foreach (var (actions, allowed) in cases)
			{
				var bucketName = NewObjectBucketWith(client, key, new JArray(actions), null);
				var altClient = GetAltClient();
				CheckAccess(unexpected, $"GetObjectAttributes [{string.Join(", ", actions)}]", allowed,
					() => altClient.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag, ObjectAttributes.ObjectSize]));
			}
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Version")]
		[Trait(MainData.Explanation, "버전을 지정한 GetObjectAttributes 는 s3:GetObjectVersion 과 s3:GetObjectVersionAttributes 로 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyGetObjectVersionAttributes()
		{
			TestId = 129;
			var key = "TestBucketPolicyGetObjectVersionAttributes";
			var client = GetClient();
			var unexpected = new List<string>();
			// 버전을 지정하면 s3:GetObjectVersion 과 s3:GetObjectVersionAttributes 가 모두 있어야 하고,
			// 지정하지 않으면 s3:GetObject 와 s3:GetObjectAttributes 가 모두 있어야 한다
			var cases = new (string[] Actions, bool Plain, bool Version)[]
			{
				(["s3:GetObject", "s3:GetObjectAttributes"], true, false),
				(["s3:GetObjectVersion", "s3:GetObjectVersionAttributes"], false, true),
				(["s3:GetObject", "s3:GetObjectAttributes", "s3:GetObjectVersion"], true, false),
				(["s3:GetObject", "s3:GetObjectAttributes", "s3:GetObjectVersionAttributes"], true, false),
			};
			// 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다
			var buckets = new List<string>();
			var versionIds = new List<string>();
			foreach (var (actions, _, _) in cases)
			{
				var bucketName = GetNewBucket(client);
				CheckConfigureVersioningRetry(bucketName, VersionStatus.Enabled);
				versionIds.Add(client.PutObject(bucketName, key, body: "content").VersionId);
				PutPolicy(client, bucketName, Statement("Allow", new JArray(actions), ObjectArn(bucketName)));
				buckets.Add(bucketName);
			}
			WaitPolicyPropagation();
			for (var i = 0; i < cases.Length; i++)
			{
				var (actions, plain, version) = cases[i];
				var bucketName = buckets[i];
				var versionId = versionIds[i];
				var label = $"[{string.Join(", ", actions)}]";
				// AWS 는 같은 연결에서 앞 버킷의 판정을 이어 쓸 수 있어 버킷마다 새 클라이언트로 본다
				var altClient = GetAltClient();
				CheckAccess(unexpected, $"{label} 버전 없음", plain,
					() => altClient.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag]));
				CheckAccess(unexpected, $"{label} 버전 지정", version,
					() => altClient.GetObjectAttributes(bucketName, key, [ObjectAttributes.ETag], versionId: versionId));
			}
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "없는 키의 GetObjectAttributes 가 s3:ListBucket 이 없으면 403, 있으면 404 인지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyGetObjectAttributesMissingKey()
		{
			TestId = 130;
			var key = "TestBucketPolicyGetObjectAttributesMissingKey";
			var client = GetClient();
			var actions = new JArray("s3:GetObject", "s3:GetObjectAttributes");
			// 없는 키는 s3:ListBucket 이 없으면 403, 있으면 404 다
			var withoutList = NewObjectBucketWith(client, key, actions, null);
			var withList = GetNewBucket(client, ObjectOwnership.BucketOwnerEnforced);
			PutPolicy(client, withList, Statement("Allow", actions, ObjectArn(withList)),
				Statement("Allow", "s3:ListBucket", S3Utils.MakeArnResource(withList)));
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			var altClient = GetAltClient();
			CheckAccess(unexpected, "ListBucket 없음", false,
				() => altClient.GetObjectAttributes(withoutList, "not-exist", [ObjectAttributes.ETag]));
			Assert.Empty(unexpected);
			var listClient = GetAltClient();
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_KEY,
				() => listClient.GetObjectAttributes(withList, "not-exist", [ObjectAttributes.ETag]));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "수명주기, 암호화, Object Lock, 버킷 ACL 설정 액션이 그 설정의 조회·변경·삭제에만 적용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyBucketConfigActionsMore()
		{
			TestId = 97;
			var client = GetClient();
			var bucketName = GetNewBucket(client, ObjectOwnership.BucketOwnerPreferred);
			var actions = new JArray()
			{
				"s3:GetLifecycleConfiguration", "s3:PutLifecycleConfiguration",
				"s3:GetEncryptionConfiguration", "s3:PutEncryptionConfiguration",
				"s3:GetBucketObjectLockConfiguration", "s3:PutBucketAcl",
			};
			PutPolicy(client, bucketName, Statement("Allow", actions, S3Utils.MakeArnResource(bucketName)));

			var altClient = GetAltClient();
			// SDK v4 는 이 조회의 404 를 예외로 던지지 않고 상태 코드만 채운 응답을 돌려준다
			CheckErrorResponse(HttpStatusCode.NotFound, () => altClient.GetLifecycleConfiguration(bucketName),
				MainData.NO_SUCH_LIFECYCLE_CONFIGURATION);
			altClient.PutLifecycleConfiguration(bucketName, new LifecycleConfiguration()
			{
				Rules =
				[
					new()
					{
						Id = "expire",
						Filter = new LifecycleFilter() { LifecycleFilterPredicate = new LifecyclePrefixPredicate() { Prefix = "tmp/" } },
						Status = LifecycleRuleStatus.Enabled,
						Expiration = new LifecycleRuleExpiration() { Days = 1 },
					},
				],
			});
			// 수명주기 삭제는 PutLifecycleConfiguration 으로 판정한다
			altClient.DeleteLifecycleConfiguration(bucketName);

			altClient.PutBucketEncryption(bucketName, new ServerSideEncryptionConfiguration()
			{
				ServerSideEncryptionRules =
				[
					new()
					{
						ServerSideEncryptionByDefault = new ServerSideEncryptionByDefault()
						{
							ServerSideEncryptionAlgorithm = ServerSideEncryptionMethod.AES256,
						},
					},
				],
			});
			Assert.Equal(ServerSideEncryptionMethod.AES256, altClient.GetBucketEncryption(bucketName)
				.ServerSideEncryptionConfiguration.ServerSideEncryptionRules[0].ServerSideEncryptionByDefault.ServerSideEncryptionAlgorithm);
			altClient.DeleteBucketEncryption(bucketName);

			AssertS3Error(HttpStatusCode.NotFound, MainData.OBJECT_LOCK_CONFIGURATION_NOT_FOUND_ERROR,
				() => altClient.GetObjectLockConfiguration(bucketName));

			// 허용하지 않은 액션
			AssertDenied(() => altClient.GetBucketACL(bucketName));
			AssertDenied(() => altClient.PutObjectLockConfiguration(bucketName,
				new ObjectLockConfiguration() { ObjectLockEnabled = ObjectLockEnabled.Enabled }));
			AssertDenied(() => altClient.GetBucketWebsite(bucketName));

			// canned ACL 의 FULL_CONTROL 은 요청한 사용자에게 주어진다
			altClient.PutBucketACL(bucketName, acl: S3CannedACL.Private);
			var grants = client.GetBucketACL(bucketName).AccessControlList.Grants;
			Assert.Single(grants);
			Assert.Equal(Config.AltUser.UserId, grants[0].Grantee.CanonicalUser);
			Assert.Equal(S3Permission.FULL_CONTROL, grants[0].Permission);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "버킷 소유자가 아닌 사용자는 정책 액션을 허용받아도 정책을 조회·변경·삭제할 수 없는지(405) 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyManagePolicyByOther()
		{
			TestId = 98;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var policy = MakePolicyDocument(Statement("Allow",
				new JArray() { "s3:GetBucketPolicy", "s3:PutBucketPolicy", "s3:DeleteBucketPolicy" }, S3Utils.MakeArnResource(bucketName)));
			client.PutBucketPolicy(bucketName, policy);
			var stored = client.GetBucketPolicy(bucketName).Policy;

			// 버킷 소유자가 아닌 사용자는 정책 권한을 받아도 405 MethodNotAllowed 다
			var altClient = GetAltClient();
			AssertS3Error(HttpStatusCode.MethodNotAllowed, MainData.METHOD_NOT_ALLOWED, () => altClient.GetBucketPolicy(bucketName));
			AssertS3Error(HttpStatusCode.MethodNotAllowed, MainData.METHOD_NOT_ALLOWED, () => altClient.PutBucketPolicy(bucketName, policy));
			AssertS3Error(HttpStatusCode.MethodNotAllowed, MainData.METHOD_NOT_ALLOWED, () => altClient.DeleteBucketPolicy(bucketName));
			AssertSameJson(JToken.Parse(stored), JToken.Parse(client.GetBucketPolicy(bucketName).Policy));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "presigned URL 에도 서명한 사용자 기준으로 정책이 적용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyPresigned()
		{
			TestId = 99;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			foreach (var key in new[] { "allow/a", "deny/a" })
				client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", ObjectArn(bucketName)),
				Statement("Deny", "s3:GetObject", ObjectArn(bucketName, "deny/*"), principal: "*"));

			// presigned URL 에도 서명한 사용자 기준으로 정책이 적용된다
			var unexpected = new List<string>();
			var now = DateTime.UtcNow;
			CheckResult(unexpected, "alt allow/a", true, HttpStatusCode.OK, PresignedGet(Config.AltUser, bucketName, "allow/a", now));
			CheckResult(unexpected, "alt deny/a", false, HttpStatusCode.OK, PresignedGet(Config.AltUser, bucketName, "deny/a", now));
			CheckResult(unexpected, "owner deny/a", false, HttpStatusCode.OK, PresignedGet(Config.MainUser, bucketName, "deny/a", now));
			CheckResult(unexpected, "owner allow/a", true, HttpStatusCode.OK, PresignedGet(Config.MainUser, bucketName, "allow/a", now));
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "POST 폼 업로드에도 서명한 사용자(익명 포함) 기준으로 정책이 적용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyPostObject()
		{
			TestId = 100;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);
			PutPolicy(client, bucketName,
				Statement("Allow", "s3:PutObject", ObjectArn(bucketName, "public/*"), principal: "*"),
				Statement("Deny", "s3:PutObject", ObjectArn(bucketName, "deny/*"), principal: "*"));

			// POST 업로드에도 정책이 적용된다
			var unexpected = new List<string>();
			CheckResult(unexpected, "owner allow/a", true, HttpStatusCode.NoContent, PostAs(Config.MainUser, bucketName, "allow/a"));
			CheckResult(unexpected, "owner deny/a", false, HttpStatusCode.NoContent, PostAs(Config.MainUser, bucketName, "deny/a"));
			CheckResult(unexpected, "anonymous public/a", true, HttpStatusCode.NoContent, PostAnonymous(bucketName, "public/a"));
			CheckResult(unexpected, "anonymous private/a", false, HttpStatusCode.NoContent, PostAnonymous(bucketName, "private/a"));
			CheckResult(unexpected, "alt public/a", true, HttpStatusCode.NoContent, PostAs(Config.AltUser, bucketName, "public/b"));
			Assert.Empty(unexpected);
		}
		#endregion

		#region Object Lock (AWS 실측 기준)
		// 정리 단계는 보존·Legal Hold 를 풀지 않으므로, 테스트가 끝나면 UnlockAll 로 직접 지운다.
		// COMPLIANCE 는 지울 수 없으므로 쓰지 않는다. Object Lock 헤더를 붙인 PutObject 는 체크섬 헤더가 있어야 한다.

		/// <summary>Java getExpiredDate 와 같다. AWS 는 하루를 더하고 자정으로 자른다</summary>
		private DateTime ExpiredDate(int days)
		{
			var date = DateTime.UtcNow.AddDays(days);
			if (Config.S3.IsAWS) date = date.AddDays(1).Date;
			return DateTime.SpecifyKind(date, DateTimeKind.Utc);
		}

		private static string IsoDate(DateTime date) => date.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

		/// <summary>Object Lock 을 켠 새 버킷</summary>
		private string CreateLockBucket(S3Client client)
		{
			var bucketName = GetNewBucketName();
			client.PutBucket(bucketName, objectLockEnabledForBucket: true);
			return bucketName;
		}

		/// <summary>소유자가 GOVERNANCE 보존(하루)을 걸어 올린 오브젝트</summary>
		private PutObjectResponse PutLockedObject(S3Client client, string bucketName, string key)
			=> client.PutObject(bucketName, key, body: "content", objectLockMode: ObjectLockMode.Governance,
				objectLockRetainUntilDate: ExpiredDate(1), checksumAlgorithm: ChecksumAlgorithm.CRC32);

		/// <summary>모든 버전의 Legal Hold 를 풀고 GOVERNANCE 를 우회해 지운다. 실패해도 나머지 버전은 계속 지운다</summary>
		private void UnlockAll(S3Client client, string bucketName)
		{
			List<S3ObjectVersion> versions;
			try
			{
				// SDK v4 는 빈 목록을 null 로 돌려줄 수 있다
				versions = client.ListVersions(bucketName).Versions ?? [];
			}
			catch (Exception e)
			{
				Output?.WriteLine($"UnlockAll {bucketName} ListVersions 실패: {e.Message}");
				return;
			}
			foreach (var version in versions)
			{
				if (version.IsDeleteMarker != true)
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
				}
				try
				{
					client.DeleteObject(bucketName, version.Key, version.VersionId, bypassGovernanceRetention: true);
				}
				catch (Exception e)
				{
					Output?.WriteLine($"UnlockAll {bucketName}/{version.Key}?versionId={version.VersionId} 삭제 실패: {e.Message}");
				}
			}
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "ObjectLock")]
		[Trait(MainData.Explanation, "보존·Legal Hold 조회와 변경이 각각 Get/PutObjectRetention, Get/PutObjectLegalHold 액션으로 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyObjectLockActions()
		{
			TestId = 101;
			var key = "TestBucketPolicyObjectLockActions";
			var client = GetClient();
			// 정책마다 버킷을 따로 만든다
			var read = CreateLockBucket(client);
			var write = CreateLockBucket(client);
			try
			{
				foreach (var bucketName in new[] { read, write })
				{
					PutLockedObject(client, bucketName, key);
					client.PutObjectLegalHold(bucketName, key, new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.Off });
				}
				PutPolicy(client, read, Statement("Allow", new JArray() { "s3:GetObjectRetention", "s3:GetObjectLegalHold" }, ObjectArn(read)));
				PutPolicy(client, write, Statement("Allow", new JArray() { "s3:PutObjectRetention", "s3:PutObjectLegalHold" }, ObjectArn(write)));

				var unexpected = new List<string>();
				var extended = ExpiredDate(2);
				WaitPolicyPropagation();
				foreach (var bucketName in new[] { read, write })
				{
					// 버킷마다 새 클라이언트로 본다(AWS 는 같은 연결에서 앞 판정을 이어 쓸 수 있다)
					var altClient = GetAltClient();
					var canRead = bucketName == read;
					var label = canRead ? "Get 허용 " : "Put 허용 ";
					CheckAccess(unexpected, label + "GetObjectRetention", canRead, () => altClient.GetObjectRetention(bucketName, key));
					CheckAccess(unexpected, label + "GetObjectLegalHold", canRead, () => altClient.GetObjectLegalHold(bucketName, key));
					CheckAccess(unexpected, label + "PutObjectLegalHold ON", !canRead, () => altClient.PutObjectLegalHold(bucketName, key,
						new ObjectLockLegalHold() { Status = ObjectLockLegalHoldStatus.On }));
					// 보존 기한 연장은 우회 권한이 없어도 된다
					CheckAccess(unexpected, label + "PutObjectRetention 연장", !canRead, () => altClient.PutObjectRetention(bucketName, key,
						new ObjectLockRetention() { Mode = ObjectLockRetentionMode.Governance, RetainUntilDate = extended }));
				}
				Assert.Empty(unexpected);
				Assert.Equal(ObjectLockLegalHoldStatus.On, client.GetObjectLegalHold(write, key).LegalHold.Status);
			}
			finally
			{
				UnlockAll(client, read);
				UnlockAll(client, write);
			}
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "ObjectLock")]
		[Trait(MainData.Explanation, "Object Lock 조건 키(object-lock-mode, legal-hold, retain-until-date, remaining-retention-days)가 정책에 적용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyObjectLockConditions()
		{
			TestId = 102;
			var client = GetClient();
			var unexpected = new List<string>();
			var oneDay = ExpiredDate(1);
			var threeDays = ExpiredDate(3);
			var buckets = new List<string>();
			try
			{
				// 보존 모드: GOVERNANCE 만 허용하면 보존 헤더가 없는 업로드는 키가 없어 맞지 않는다
				var mode = CreateLockBucket(client);
				buckets.Add(mode);
				PutPolicy(client, mode, Statement("Allow", new JArray() { "s3:PutObject", "s3:PutObjectRetention" }, ObjectArn(mode),
					condition: Condition("StringEquals", "s3:object-lock-mode", "GOVERNANCE")));

				// Legal Hold: OFF 만 허용
				var legalHold = CreateLockBucket(client);
				buckets.Add(legalHold);
				PutPolicy(client, legalHold, Statement("Allow", new JArray() { "s3:PutObject", "s3:PutObjectLegalHold" }, ObjectArn(legalHold),
					condition: Condition("StringEquals", "s3:object-lock-legal-hold", "OFF")));

				// 보존 기한: 이틀 뒤보다 이른 기한만 허용
				var until = CreateLockBucket(client);
				buckets.Add(until);
				PutPolicy(client, until, Statement("Allow", new JArray() { "s3:PutObject", "s3:PutObjectRetention" }, ObjectArn(until),
					condition: Condition("DateLessThan", "s3:object-lock-retain-until-date", IsoDate(ExpiredDate(2)))));

				// 남은 보존 일수: 5일 이하만 허용
				var remaining = CreateLockBucket(client);
				buckets.Add(remaining);
				PutLockedObject(client, remaining, "locked");
				PutPolicy(client, remaining, Statement("Allow", "s3:PutObjectRetention", ObjectArn(remaining),
					condition: Condition("NumericLessThanEquals", "s3:object-lock-remaining-retention-days", "5")));

				// 버킷마다 새 클라이언트로 본다(AWS 는 같은 연결에서 앞 판정을 이어 쓸 수 있다)
				WaitPolicyPropagation();
				var modeClient = GetAltClient();
				CheckAccess(unexpected, "mode GOVERNANCE", true, () => modeClient.PutObject(mode, "governance", body: "x",
					objectLockMode: ObjectLockMode.Governance, objectLockRetainUntilDate: oneDay, checksumAlgorithm: ChecksumAlgorithm.CRC32));
				CheckAccess(unexpected, "mode 없음", false, () => modeClient.PutObject(mode, "none", body: "x"));

				var legalHoldClient = GetAltClient();
				CheckAccess(unexpected, "legal-hold OFF", true, () => legalHoldClient.PutObject(legalHold, "off", body: "x",
					objectLockLegalHoldStatus: ObjectLockLegalHoldStatus.Off, checksumAlgorithm: ChecksumAlgorithm.CRC32));
				CheckAccess(unexpected, "legal-hold ON", false, () => legalHoldClient.PutObject(legalHold, "on", body: "x",
					objectLockLegalHoldStatus: ObjectLockLegalHoldStatus.On, checksumAlgorithm: ChecksumAlgorithm.CRC32));
				CheckAccess(unexpected, "legal-hold 없음", false, () => legalHoldClient.PutObject(legalHold, "none", body: "x"));

				var untilClient = GetAltClient();
				CheckAccess(unexpected, "retain-until 하루 뒤", true, () => untilClient.PutObject(until, "one", body: "x",
					objectLockMode: ObjectLockMode.Governance, objectLockRetainUntilDate: oneDay, checksumAlgorithm: ChecksumAlgorithm.CRC32));
				CheckAccess(unexpected, "retain-until 사흘 뒤", false, () => untilClient.PutObject(until, "three", body: "x",
					objectLockMode: ObjectLockMode.Governance, objectLockRetainUntilDate: threeDays, checksumAlgorithm: ChecksumAlgorithm.CRC32));

				var remainingClient = GetAltClient();
				CheckAccess(unexpected, "remaining-retention-days 3", true, () => remainingClient.PutObjectRetention(remaining, "locked",
					new ObjectLockRetention() { Mode = ObjectLockRetentionMode.Governance, RetainUntilDate = threeDays }));
				CheckAccess(unexpected, "remaining-retention-days 10", false, () => remainingClient.PutObjectRetention(remaining, "locked",
					new ObjectLockRetention() { Mode = ObjectLockRetentionMode.Governance, RetainUntilDate = ExpiredDate(10) }));
				Assert.Empty(unexpected);
			}
			finally
			{
				foreach (var bucketName in buckets)
					UnlockAll(client, bucketName);
			}
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "ObjectLock")]
		[Trait(MainData.Explanation, "s3:BypassGovernanceRetention 이 있어야 GOVERNANCE 보존을 우회해 기한 단축·버전 삭제를 할 수 있는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyBypassGovernance()
		{
			TestId = 103;
			var key = "TestBucketPolicyBypassGovernance";
			var client = GetClient();
			// 정책마다 버킷을 따로 만든다. 우회 권한이 없는 버킷과 있는 버킷
			var noBypass = CreateLockBucket(client);
			var bypass = CreateLockBucket(client);
			try
			{
				var versionIds = new List<string>();
				foreach (var bucketName in new[] { noBypass, bypass })
				{
					PutLockedObject(client, bucketName, key);
					versionIds.Add(client.HeadObject(bucketName, key).VersionId);
				}
				PutPolicy(client, noBypass, Statement("Allow", new JArray() { "s3:DeleteObjectVersion", "s3:PutObjectRetention" }, ObjectArn(noBypass)));
				PutPolicy(client, bypass, Statement("Allow",
					new JArray() { "s3:DeleteObjectVersion", "s3:PutObjectRetention", "s3:BypassGovernanceRetention" }, ObjectArn(bypass)));

				var unexpected = new List<string>();
				var oneHour = DateTime.UtcNow.AddHours(1);
				WaitPolicyPropagation();
				for (int i = 0; i < 2; i++)
				{
					// 버킷마다 새 클라이언트로 본다(AWS 는 같은 연결에서 앞 판정을 이어 쓸 수 있다)
					var altClient = GetAltClient();
					var bucketName = i == 0 ? noBypass : bypass;
					var versionId = versionIds[i];
					var canBypass = i == 1;
					var label = canBypass ? "우회 권한 있음 " : "우회 권한 없음 ";
					// 우회 헤더가 없으면 보존 중인 버전은 누구도 지울 수 없다
					CheckAccess(unexpected, label + "DeleteObject version", false, () => altClient.DeleteObject(bucketName, key, versionId));
					CheckAccess(unexpected, label + "PutObjectRetention 단축 + 우회", canBypass, () => altClient.PutObjectRetention(bucketName, key,
						new ObjectLockRetention() { Mode = ObjectLockRetentionMode.Governance, RetainUntilDate = oneHour },
						versionId: versionId, bypassGovernanceRetention: true));
					CheckAccess(unexpected, label + "DeleteObject version + 우회", canBypass,
						() => altClient.DeleteObject(bucketName, key, versionId, bypassGovernanceRetention: true));
				}
				Assert.Empty(unexpected);
				// SDK v4 는 빈 목록을 null 로 돌려줄 수 있다
				AssertEmptyList(client.ListVersions(bypass).Versions);
			}
			finally
			{
				UnlockAll(client, noBypass);
				UnlockAll(client, bypass);
			}
		}
		#endregion

		#region ACL·익명 (AWS 실측 기준)

		/// <summary>AWS 가 익명 요청자에게 쓰는 canonical ID</summary>
		private const string AnonymousCanonicalId = "65a011a29cdf8ec533ec3d1ccaae921c";

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "ACL")]
		[Trait(MainData.Explanation, "정책의 Deny 가 ACL 로 받은 권한보다 앞서고, 거부하지 않은 액션은 ACL 로 되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyDenyOverridesAclGrant()
		{
			TestId = 104;
			var key = "TestBucketPolicyDenyOverridesAclGrant";
			var client = GetClient();
			// ACL 을 쓸 수 있는 버킷에서 서브 사용자에게 버킷 WRITE, 오브젝트 FULL_CONTROL 을 준다
			var bucketName = GetNewBucketCannedAcl(client);
			client.PutBucketACL(bucketName, grantFullControl: "id=" + Config.MainUser.UserId, grantWrite: "id=" + Config.AltUser.UserId);
			client.PutObject(bucketName, key, body: "content",
				headerList: [new("x-amz-grant-full-control", "id=" + Config.AltUser.UserId)]);
			// 정책의 Deny 는 ACL 로 받은 권한보다 앞선다
			PutPolicy(client, bucketName, Statement("Deny", new JArray() { "s3:GetObject", "s3:PutObject" }, ObjectArn(bucketName)));
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			var altClient = GetAltClient();
			CheckAccess(unexpected, "GetObject", false, () => altClient.GetObject(bucketName, key).Dispose());
			CheckAccess(unexpected, "PutObject", false, () => altClient.PutObject(bucketName, "new", body: "x"));
			// 거부하지 않은 액션은 ACL 로 된다
			CheckAccess(unexpected, "GetObjectAcl", true, () => altClient.GetObjectACL(bucketName, key));
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Anonymous")]
		[Trait(MainData.Explanation, "익명 업로드를 허용하면 BucketOwnerEnforced 는 버킷 소유자, ObjectWriter 는 익명 사용자의 오브젝트가 되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyAnonymousWrite()
		{
			TestId = 105;
			var client = GetClient();
			// 소유권 설정별로 익명 업로드를 허용한다
			var enforced = CreateBucketWithAcl(client, ObjectOwnership.BucketOwnerEnforced);
			var writer = GetNewBucketCannedAcl(client);
			foreach (var bucketName in new[] { enforced, writer })
				PutPolicy(client, bucketName, Statement("Allow", "s3:PutObject", ObjectArn(bucketName), principal: "*"));
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			foreach (var bucketName in new[] { enforced, writer })
			{
				var label = bucketName == enforced ? "BucketOwnerEnforced " : "ObjectWriter ";
				var publicClient = GetPublicClient();
				CheckAccess(unexpected, label + "익명 PutObject", true, () => publicClient.PutObject(bucketName, "anonymous", body: "x"));
				// ObjectWriter 면 익명 사용자가 오브젝트 소유자라서 정책 없이도 읽을 수 있다
				CheckAccess(unexpected, label + "익명 GetObject", bucketName == writer,
					() => publicClient.GetObject(bucketName, "anonymous").Dispose());
			}
			Assert.Empty(unexpected);

			// BucketOwnerEnforced 면 버킷 소유자의 오브젝트가 된다
			var owner = client.ListObjectsV2(enforced, fetchOwner: true).S3Objects[0].Owner;
			Assert.Equal(Config.MainUser.UserId, owner.Id);
			using (var response = client.GetObject(enforced, "anonymous"))
				Assert.Equal("x", GetBody(response));
			// ObjectWriter 면 버킷 소유자가 아니라 익명 사용자의 오브젝트가 된다(AWS 는 익명 canonical ID)
			var writerOwner = client.ListObjectsV2(writer, fetchOwner: true).S3Objects[0].Owner;
			Assert.NotEqual(Config.MainUser.UserId, writerOwner?.Id);
			if (Config.S3.IsAWS)
				Assert.Equal(AnonymousCanonicalId, writerOwner?.Id);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Anonymous")]
		[Trait(MainData.Explanation, "익명 사용자에게 s3:prefix 조건으로 ListBucket 을 허용하면 그 prefix 목록만 볼 수 있는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyAnonymousList()
		{
			TestId = 106;
			var client = GetClient();
			var bucketName = GetNewBucketCannedAcl(client);
			foreach (var key in new[] { "public/a", "private/b" })
				client.PutObject(bucketName, key, body: "x");
			PutPolicy(client, bucketName, Statement("Allow", "s3:ListBucket", S3Utils.MakeArnResource(bucketName), principal: "*",
				condition: Condition("StringLike", "s3:prefix", "public/*")));
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			var publicClient = GetPublicClient();
			CheckAccess(unexpected, "prefix=public/", true, () => publicClient.ListObjectsV2(bucketName, prefix: "public/"));
			CheckAccess(unexpected, "prefix=private/", false, () => publicClient.ListObjectsV2(bucketName, prefix: "private/"));
			CheckAccess(unexpected, "prefix 없음", false, () => publicClient.ListObjectsV2(bucketName));
			Assert.Empty(unexpected);
			// SDK v4 는 빈 목록을 null 로 돌려줄 수 있다
			var keys = GetKeys(publicClient.ListObjectsV2(bucketName, prefix: "public/")) ?? [];
			Assert.Equal(["public/a"], keys);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Anonymous")]
		[Trait(MainData.Explanation, "모든 주체에 대한 Deny 가 public-read ACL, 서브 사용자, 소유자의 읽기를 모두 막는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyDenyAnonymousPublicAcl()
		{
			TestId = 107;
			var key = "TestBucketPolicyDenyAnonymousPublicAcl";
			var client = GetClient();
			// public-read 오브젝트를 둔 버킷 두 개. 한쪽에만 Deny * 를 건다
			var open = GetNewBucketCannedAcl(client);
			var denied = GetNewBucketCannedAcl(client);
			foreach (var bucketName in new[] { open, denied })
				client.PutObject(bucketName, key, body: "content", acl: S3CannedACL.PublicRead);
			PutPolicy(client, denied, Statement("Deny", "s3:GetObject", ObjectArn(denied), principal: "*"));
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			var publicClient = GetPublicClient();
			CheckAccess(unexpected, "정책 없음 익명", true, () => publicClient.GetObject(open, key).Dispose());
			// Deny * 는 public-read ACL, 서브 사용자, 소유자 모두를 막는다
			var deniedPublic = GetPublicClient();
			CheckAccess(unexpected, "Deny * 익명", false, () => deniedPublic.GetObject(denied, key).Dispose());
			CheckAccess(unexpected, "Deny * 서브 사용자", false, () => GetAltClient().GetObject(denied, key).Dispose());
			CheckAccess(unexpected, "Deny * 소유자", false, () => GetClient().GetObject(denied, key).Dispose());
			Assert.Empty(unexpected);
		}
		#endregion

		#region API 동작·경계값 (AWS 실측 기준)

		/// <summary>정책 문서 크기 상한(바이트)</summary>
		private const int PolicySizeLimit = 20480;

		/// <summary>aws:Referer 조건 값 길이를 조절해 정확히 length 바이트인 정책 문서를 만든다</summary>
		private static string PolicyOfLength(string bucketName, int length)
		{
			var baseLength = Encoding.UTF8.GetByteCount(PolicyOfReferer(bucketName, ""));
			var policy = PolicyOfReferer(bucketName, new string('x', length - baseLength));
			Assert.Equal(length, Encoding.UTF8.GetByteCount(policy));
			return policy;
		}

		private static string PolicyOfReferer(string bucketName, string referer)
			=> MakePolicyDocument(DenyStatement(bucketName, MainData.PolicyCondition, Condition("StringEquals", "aws:Referer", referer)));

		/// <summary>
		/// 정책이 없으면 404 NoSuchBucketPolicy 인지 확인한다.
		/// SDK v4 는 이 에러를 예외로 던지지 않고 응답의 Policy 에 에러 XML 을 담아 돌려줄 수 있다.
		/// </summary>
		private static void AssertNoBucketPolicy(S3Client client, string bucketName)
		{
			try
			{
				var response = client.GetBucketPolicy(bucketName);
				Assert.Equal(HttpStatusCode.NotFound, response.HttpStatusCode);
				Assert.Contains($"<Code>{MainData.NO_SUCH_BUCKET_POLICY}</Code>", response.Policy);
			}
			catch (AggregateException e)
			{
				Assert.Equal(HttpStatusCode.NotFound, GetStatus(e));
				Assert.Equal(MainData.NO_SUCH_BUCKET_POLICY, GetErrorCode(e));
			}
		}

		/// <summary>요청 객체를 그대로 보낸다(Content-MD5, x-amz-confirm-remove-self-bucket-access 를 넣을 때)</summary>
		private static void PutBucketPolicyRaw(S3Client client, PutBucketPolicyRequest request)
			=> client.Client.PutBucketPolicyAsync(request).Wait();

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Overwrite")]
		[Trait(MainData.Explanation, "정책을 다시 넣으면 문장이 더해지지 않고 정책 전체가 바뀌는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyOverwrite()
		{
			TestId = 108;
			var key = "TestBucketPolicyOverwrite";
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			client.PutObject(bucketName, key, body: "content");
			PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", ObjectArn(bucketName)));
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			var firstClient = GetAltClient();
			CheckAccess(unexpected, "첫 정책 GetObject", true, () => firstClient.GetObject(bucketName, key).Dispose());

			// 다시 넣으면 문장을 더하는 것이 아니라 정책 전체가 바뀐다
			PutPolicy(client, bucketName, Statement("Allow", "s3:PutObject", ObjectArn(bucketName)));
			WaitPolicyPropagation();

			var stored = (JArray)JObject.Parse(client.GetBucketPolicy(bucketName).Policy)[MainData.PolicyStatement];
			Assert.Single(stored);
			Assert.Equal("s3:PutObject", stored[0][MainData.PolicyAction].ToString());

			var secondClient = GetAltClient();
			CheckAccess(unexpected, "두 번째 정책 PutObject", true, () => secondClient.PutObject(bucketName, "new", body: "x"));
			CheckAccess(unexpected, "두 번째 정책 GetObject", false, () => secondClient.GetObject(bucketName, key).Dispose());
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "ContentMD5")]
		[Trait(MainData.Explanation, "PutBucketPolicy 의 Content-MD5 가 본문과 다르면 BadDigest, 형식이 틀리면 InvalidDigest, 맞으면 저장되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyContentMd5()
		{
			TestId = 109;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			var policy = MakePolicyDocument(DenyStatement(bucketName));

			// 본문과 다른 MD5
			AssertS3Error(HttpStatusCode.BadRequest, MainData.BAD_DIGEST, () => PutBucketPolicyRaw(client,
				new PutBucketPolicyRequest() { BucketName = bucketName, Policy = policy, ContentMD5 = S3Utils.GetMD5("other") }));
			// MD5 형식이 아닌 값
			AssertS3Error(HttpStatusCode.BadRequest, MainData.INVALID_DIGEST, () => PutBucketPolicyRaw(client,
				new PutBucketPolicyRequest() { BucketName = bucketName, Policy = policy, ContentMD5 = "YWJj" }));
			AssertNoBucketPolicy(client, bucketName);

			// 맞는 MD5 면 저장된다
			PutBucketPolicyRaw(client,
				new PutBucketPolicyRequest() { BucketName = bucketName, Policy = policy, ContentMD5 = S3Utils.GetMD5(policy) });
			AssertSamePolicy(policy, client.GetBucketPolicy(bucketName).Policy);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Header")]
		[Trait(MainData.Explanation, "x-amz-confirm-remove-self-bucket-access 를 붙여도 버킷 소유자가 정책을 넣고 바꿀 수 있는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyConfirmRemoveSelf()
		{
			TestId = 110;
			var client = GetClient();
			var bucketName = GetNewBucket(client);

			// x-amz-confirm-remove-self-bucket-access 를 붙여도 버킷 소유자는 정책을 넣고 바꿀 수 있다
			foreach (var confirm in new[] { true, false })
			{
				var statement = DenyStatement(bucketName);
				statement["Sid"] = "confirm-" + (confirm ? "true" : "false");
				var policy = MakePolicyDocument(statement);
				PutBucketPolicyRaw(client, new PutBucketPolicyRequest()
				{
					BucketName = bucketName,
					Policy = policy,
					ConfirmRemoveSelfBucketAccess = confirm,
				});
				AssertSamePolicy(policy, client.GetBucketPolicy(bucketName).Policy);
			}
			client.DeleteBucketPolicy(bucketName);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Bucket")]
		[Trait(MainData.Explanation, "버킷을 지우고 같은 이름으로 다시 만들면 정책이 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyRecreateBucket()
		{
			TestId = 111;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			PutPolicy(client, bucketName, DenyStatement(bucketName));
			client.DeleteBucket(bucketName);

			// 같은 이름으로 다시 만든 버킷에는 정책이 없다. AWS 는 지운 직후 잠시 409 를 줄 수 있다
			// 다시 만든 버킷은 이미 정리 목록에 있는 이름이라 테스트가 끝나면 지워진다
			for (int attempt = 0; ; attempt++)
			{
				try
				{
					client.PutBucket(bucketName);
					break;
				}
				catch (AggregateException e) when (GetStatus(e) == HttpStatusCode.Conflict && attempt < 30)
				{
					System.Threading.Thread.Sleep(AccessRetryDelayMs);
				}
			}
			AssertNoBucketPolicy(client, bucketName);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Max")]
		[Trait(MainData.Explanation, "정책 문서는 공백을 뺀 크기로 20480 바이트까지 저장되고, 넘거나 첫 바이트가 { 가 아니면 MalformedPolicy 인지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicySizeBoundary()
		{
			TestId = 112;
			var client = GetClient();
			var bucketName = GetNewBucket(client);

			// 20480 바이트까지 저장된다
			var limit = PolicyOfLength(bucketName, PolicySizeLimit);
			client.PutBucketPolicy(bucketName, limit);
			AssertSamePolicy(limit, client.GetBucketPolicy(bucketName).Policy);

			// 1 바이트 넘으면 거부된다
			AssertMalformedPolicy(client, bucketName, PolicyOfLength(bucketName, PolicySizeLimit + 1));

			// 크기는 공백을 뺀 정규화 문서로 잰다. 안쪽·뒤쪽 공백으로 20480 바이트를 넘겨도 저장된다
			var spaced = "{" + new string(' ', 500) + limit[1..] + new string(' ', 200);
			client.PutBucketPolicy(bucketName, spaced);
			AssertSamePolicy(limit, client.GetBucketPolicy(bucketName).Policy);

			// 첫 바이트가 '{' 가 아니면 크기와 상관없이 거부된다
			AssertMalformedPolicy(client, bucketName, " " + PolicyOfLength(bucketName, 400));
			AssertSamePolicy(limit, client.GetBucketPolicy(bucketName).Policy);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:x-amz-server-side-encryption 조건(StringNotEquals AES256, Null true)으로 암호화 헤더 없는 업로드만 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyServerSideEncryption()
		{
			TestId = 113;
			var client = GetClient();
			// 서브 사용자의 업로드를 허용하고, 암호화 헤더 조건으로 거부하는 문장을 더한다
			var notEquals = GetNewBucket(client);
			var isNull = GetNewBucket(client);
			var conditions = new List<(string BucketName, JObject Condition)>()
			{
				(notEquals, Condition("StringNotEquals", "s3:x-amz-server-side-encryption", "AES256")),
				(isNull, Condition("Null", "s3:x-amz-server-side-encryption", "true")),
			};
			foreach (var (bucketName, condition) in conditions)
				PutPolicy(client, bucketName, Statement("Allow", "s3:PutObject", ObjectArn(bucketName)),
					Statement("Deny", "s3:PutObject", ObjectArn(bucketName), condition: condition));
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			foreach (var (bucketName, _) in conditions)
			{
				var label = bucketName == notEquals ? "StringNotEquals " : "Null ";
				var altClient = GetAltClient();
				CheckAccess(unexpected, label + "AES256", true,
					() => altClient.PutObject(bucketName, "aes256", body: "x", sseKey: ServerSideEncryptionMethod.AES256));
				// 헤더가 없으면 키가 없다. StringNotEquals 는 키가 없어도 참이고, Null true 도 참이다
				CheckAccess(unexpected, label + "헤더 없음", false, () => altClient.PutObject(bucketName, "none", body: "x"));
			}
			Assert.Empty(unexpected);
		}
		#endregion

		#region 추가 규칙 (AWS 실측 기준)

		/// <summary>모든 주체에 GetObject 를 허용하고 condition 으로 좁히는 정책을 넣은, 오브젝트 k 가 있는 버킷</summary>
		private string NewAnyPrincipalBucketWith(S3Client client, JObject condition)
		{
			var bucketName = GetNewBucketCannedAcl(client);
			client.PutObject(bucketName, "k", body: "x");
			PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", ObjectArn(bucketName), principal: "*", condition: condition));
			return bucketName;
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "aws:PrincipalArn(ArnEquals, ArnLike)과 aws:userid 조건이 요청한 주체로 판정되고 익명 요청은 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyPrincipalArnCondition()
		{
			TestId = 114;
			var client = GetClient();
			var altId = WrongOwner;
			// 주체 ARN·사용자 ID 조건별로 버킷을 만든다. AWS 의 서브 사용자는 계정 root 다
			var conditions = new List<(string Label, JObject Condition)>()
			{
				("ArnEquals root", Condition("ArnEquals", "aws:PrincipalArn", RootArnOf(altId))),
				("ArnLike 계정:*", Condition("ArnLike", "aws:PrincipalArn", "arn:aws:iam::" + altId + ":*")),
				("ArnLike user/*", Condition("ArnLike", "aws:PrincipalArn", "arn:aws:iam::" + altId + ":user/*")),
				("ArnEquals 소유자 root", Condition("ArnEquals", "aws:PrincipalArn", RootArnOf(Owner))),
				("StringEquals aws:userid", Condition("StringEquals", "aws:userid", altId)),
			};
			var allowed = new List<string>() { "ArnEquals root", "ArnLike 계정:*", "StringEquals aws:userid" };

			var buckets = new List<(string Label, string BucketName)>();
			foreach (var (label, condition) in conditions)
				buckets.Add((label, NewAnyPrincipalBucketWith(client, condition)));
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			foreach (var (label, bucketName) in buckets)
			{
				var altClient = GetAltClient();
				var publicClient = GetPublicClient();
				CheckAccess(unexpected, label + " 서브 사용자", allowed.Contains(label), () => altClient.GetObject(bucketName, "k"));
				// 익명 요청에는 주체 ARN 이 없다
				CheckAccess(unexpected, label + " 익명", false, () => publicClient.GetObject(bucketName, "k"));
			}
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Variable")]
		[Trait(MainData.Explanation, "Resource 의 정책 변수(aws:userid, aws:PrincipalAccount, aws:username)가 요청한 주체의 값으로 바뀌는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyVariable()
		{
			TestId = 115;
			var client = GetClient();
			var altId = WrongOwner;
			// Resource 의 정책 변수는 요청한 주체의 값으로 바뀐다. root 계정에는 aws:username 이 없다
			var variables = new List<string>() { "${aws:userid}", "${aws:PrincipalAccount}", "${aws:username}" };
			var buckets = new List<(string Variable, string BucketName)>();
			foreach (var variable in variables)
			{
				var bucketName = GetNewBucket(client);
				foreach (var key in new[] { altId + "/a", "other/a" })
					client.PutObject(bucketName, key, body: "x");
				PutPolicy(client, bucketName,
					Statement("Allow", "s3:GetObject", ObjectArn(bucketName, variable + "/*"), principal: AltAccountPrincipal()));
				buckets.Add((variable, bucketName));
			}
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			foreach (var (variable, bucketName) in buckets)
			{
				var altClient = GetAltClient();
				CheckAccess(unexpected, variable + " 자기 경로", variable != "${aws:username}", () => altClient.GetObject(bucketName, altId + "/a"));
				CheckAccess(unexpected, variable + " 다른 경로", false, () => altClient.GetObject(bucketName, "other/a"));
			}
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Principal")]
		[Trait(MainData.Explanation, "서비스 주체(logging.s3.amazonaws.com)가 그대로 저장되고 사용자 요청에는 맞지 않으며, 없는 서비스 이름은 거부되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyServicePrincipal()
		{
			TestId = 116;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			// 서버 접근 로그 버킷 정책에 쓰는 서비스 주체는 그대로 저장된다
			var principal = new JObject() { { "Service", "logging.s3.amazonaws.com" } };
			PutPolicy(client, bucketName, Statement("Allow", "s3:PutObject", ObjectArn(bucketName), principal: principal));
			AssertSameJson(principal, StoredPrincipal(client, bucketName, 0));
			WaitPolicyPropagation();

			// 서비스 주체 허용은 사용자 요청에 맞지 않는다
			var altClient = GetAltClient();
			AssertDenied(() => altClient.PutObject(bucketName, "new", body: "x"));

			// 없는 서비스 이름은 거부된다
			var invalid = Statement("Allow", "s3:PutObject", ObjectArn(bucketName),
				principal: new JObject() { { "Service", "not-a-service" } });
			AssertMalformedPolicy(client, bucketName, MakePolicyDocument(invalid));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Sid")]
		[Trait(MainData.Explanation, "Sid 가 겹치거나 공백·기호가 있어도 순서 그대로 저장되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicySid()
		{
			TestId = 117;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			// Sid 는 겹치거나 공백·기호가 있어도 저장된다
			var sids = new List<string>() { "same", "same", "has space", "has-dash_x" };
			var statements = sids.Select(sid => DenyStatement(bucketName, "Sid", sid)).ToArray();
			PutPolicy(client, bucketName, statements);

			var stored = (JArray)JObject.Parse(client.GetBucketPolicy(bucketName).Policy)[MainData.PolicyStatement];
			Assert.Equal(sids, stored.Select(statement => (string)statement["Sid"]).ToList());
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "형식이 틀린 IPv6 조건은 거부되고, IPv6 범위는 넣은 모양 그대로 저장되며 IPv4 요청과는 맞지 않는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyIpv6()
		{
			TestId = 118;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			// 형식이 틀린 IPv6 는 거부된다
			foreach (var invalid in new[] { "2001:db8::/129", "2001:zz8::/32" })
				AssertMalformedPolicy(client, bucketName,
					MakePolicyDocument(DenyStatement(bucketName, MainData.PolicyCondition, Condition("IpAddress", "aws:SourceIp", invalid))));

			// IPv6 범위는 넣은 모양 그대로 저장된다. 테스트 요청은 IPv4 라 IPv6 범위와 맞지 않는다
			var ranges = new List<(string Label, JToken Range)>()
			{
				("IPv6", "2001:db8::/32"),
				("IPv6 전체", "::/0"),
				("IPv4+IPv6", new JArray("0.0.0.0/0", "2001:db8::/32")),
			};
			var buckets = new List<(string Label, string BucketName)>();
			foreach (var (label, range) in ranges)
			{
				var target = GetNewBucket(client);
				client.PutObject(target, "k", body: "x");
				var condition = Condition("IpAddress", "aws:SourceIp", range);
				PutPolicy(client, target, Statement("Allow", "s3:GetObject", ObjectArn(target), condition: condition));
				var stored = JObject.Parse(client.GetBucketPolicy(target).Policy)[MainData.PolicyStatement][0][MainData.PolicyCondition];
				Assert.True(JToken.DeepEquals(condition, stored), $"{label} expected: {JsonText(condition)}, actual: {stored?.ToString(Newtonsoft.Json.Formatting.None)}");
				buckets.Add((label, target));
			}
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			foreach (var (label, target) in buckets)
			{
				var altClient = GetAltClient();
				CheckAccess(unexpected, label, label == "IPv4+IPv6", () => altClient.GetObject(target, "k"));
			}
			Assert.Empty(unexpected);
		}
		#endregion

		#region 액션·조건 보충 (AWS 실측 기준)

		/// <summary>설정이 없어서 나는 오류(errorCode)는 권한 판정을 통과한 것으로 본다</summary>
		private static Action Ignoring(string errorCode, Action call) => () =>
		{
			try { call(); }
			catch (AggregateException e) when (e.InnerException is AmazonS3Exception s3 && s3.ErrorCode == errorCode) { }
		};

		/// <summary>버킷 설정 액션과 그 액션으로 판정되는 서브 사용자의 요청</summary>
		private static List<(string Action, Action Call)> BucketConfigCalls(S3Client client, string bucketName) =>
		[
			("s3:GetBucketWebsite", Ignoring("NoSuchWebsiteConfiguration", () => client.GetBucketWebsite(bucketName))),
			("s3:PutBucketWebsite", () => client.PutBucketWebsite(bucketName, new WebsiteConfiguration() { IndexDocumentSuffix = "index.html" })),
			("s3:DeleteBucketWebsite", () => client.DeleteBucketWebsite(bucketName)),
			("s3:GetBucketLogging", () => client.GetBucketLogging(bucketName)),
			("s3:PutBucketLogging", () => client.PutBucketLogging(bucketName, new S3BucketLoggingConfig())),
			("s3:GetBucketNotification", () => client.GetBucketNotificationConfiguration(bucketName)),
			("s3:PutBucketNotification", () => client.PutBucketNotificationConfiguration(bucketName)),
			("s3:GetReplicationConfiguration", Ignoring("ReplicationConfigurationNotFoundError", () => client.GetBucketReplication(bucketName))),
			("s3:GetBucketOwnershipControls", () => client.GetBucketOwnershipControls(bucketName)),
			("s3:PutBucketOwnershipControls", () => client.PutBucketOwnershipControls(bucketName, new OwnershipControls()
			{
				Rules = [new OwnershipControlsRule { ObjectOwnership = ObjectOwnership.BucketOwnerEnforced }]
			})),
			("s3:GetBucketPublicAccessBlock", () => client.GetPublicAccessBlock(bucketName)),
			("s3:PutBucketPublicAccessBlock", () => client.PutPublicAccessBlock(bucketName, new PublicAccessBlockConfiguration()
			{
				BlockPublicAcls = false,
				IgnorePublicAcls = false,
				BlockPublicPolicy = false,
				RestrictPublicBuckets = false,
			})),
			("s3:GetBucketPolicyStatus", () => client.GetBucketPolicyStatus(bucketName)),
			("s3:PutBucketVersioning", () => client.PutBucketVersioning(bucketName, status: VersionStatus.Enabled)),
			("s3:GetInventoryConfiguration", () => client.ListBucketInventoryConfigurations(bucketName)),
			("s3:PutInventoryConfiguration", () => client.PutBucketInventoryConfiguration(bucketName, new InventoryConfiguration()
			{
				InventoryId = "inventory",
				IsEnabled = false,
				IncludedObjectVersions = InventoryIncludedObjectVersions.Current,
				Schedule = new InventorySchedule() { Frequency = InventoryFrequency.Daily },
				Destination = new InventoryDestination()
				{
					S3BucketDestination = new InventoryS3BucketDestination()
					{
						BucketName = S3Utils.MakeArnResource(bucketName),
						InventoryFormat = InventoryFormat.CSV,
					},
				},
			})),
			("s3:GetMetricsConfiguration", () => client.ListBucketMetricsConfigurations(bucketName)),
			("s3:PutMetricsConfiguration", () => client.PutBucketMetricsConfiguration(bucketName, "metrics",
				new MetricsConfiguration() { MetricsId = "metrics" })),
		];

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "웹사이트·로깅·알림·복제·소유권·공개 차단·인벤토리·메트릭 등 버킷 설정 액션을 하나씩 허용하면 그 요청만 허용되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyBucketConfigActionsExtra()
		{
			TestId = 119;
			var client = GetClient();
			// 액션마다 그 액션 하나만 허용한 버킷을 만든다. 아무 설정 액션도 허용하지 않은 버킷과 비교한다
			var none = GetNewBucket(client);
			PutPolicy(client, none, Statement("Allow", "s3:GetObject", ObjectArn(none)));
			var buckets = new List<(string Action, string BucketName)>();
			foreach (var (action, _) in BucketConfigCalls(client, none))
			{
				var bucketName = GetNewBucket(client);
				PutPolicy(client, bucketName, Statement("Allow", action, S3Utils.MakeArnResource(bucketName)));
				buckets.Add((action, bucketName));
			}
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			var noneCalls = BucketConfigCalls(GetAltClient(), none);
			foreach (var (action, bucketName) in buckets)
			{
				CheckAccess(unexpected, action, true, BucketConfigCalls(GetAltClient(), bucketName).First(c => c.Action == action).Call);
				CheckAccess(unexpected, action + " 허용 없음", false, noneCalls.First(c => c.Action == action).Call);
			}
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "다른 사용자도 s3:DeleteBucket 을 받으면 빈 버킷을 지울 수 있는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyDeleteBucket()
		{
			TestId = 120;
			var client = GetClient();
			// 다른 사용자도 s3:DeleteBucket 을 받으면 빈 버킷을 지울 수 있다
			var allowed = GetNewBucket(client);
			var denied = GetNewBucket(client);
			PutPolicy(client, allowed, Statement("Allow", "s3:DeleteBucket", S3Utils.MakeArnResource(allowed)));
			PutPolicy(client, denied, Statement("Allow", "s3:GetObject", ObjectArn(denied)));
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			var altClient = GetAltClient();
			CheckAccess(unexpected, "허용 없음", false, () => altClient.DeleteBucket(denied));
			var allowedClient = GetAltClient();
			CheckAccess(unexpected, "DeleteBucket 허용", true, () => allowedClient.DeleteBucket(allowed));
			Assert.Empty(unexpected);
			// .NET SDK 의 GetBucketPolicy 는 404 에도 예외를 던지지 않아 목록 조회로 본다
			AssertS3Error(HttpStatusCode.NotFound, MainData.NO_SUCH_BUCKET, () => client.ListObjectsV2(allowed));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "DeleteObjects 는 키마다 s3:DeleteObject 로 판정해 허용한 키만 지우는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyDeleteObjects()
		{
			TestId = 121;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			foreach (var key in new[] { "a/1", "b/1" })
				client.PutObject(bucketName, key, body: "x");
			// DeleteObjects 는 키마다 s3:DeleteObject 로 판정한다
			PutPolicy(client, bucketName, Statement("Allow", "s3:DeleteObject", ObjectArn(bucketName, "a/*")));
			WaitPolicyPropagation();

			var altClient = GetAltClient();
			DeleteObjectsResponse response = null;
			for (int attempt = 0; attempt <= AccessRetryCount; attempt++)
			{
				response = DeleteObjectsResponseOf(altClient, bucketName, [new() { Key = "a/1" }, new() { Key = "b/1" }]);
				if (response.DeletedObjects != null && response.DeletedObjects.Count > 0) break;
				System.Threading.Thread.Sleep(AccessRetryDelayMs);
			}
			var deleted = (response.DeletedObjects ?? []).ConvertAll(d => d.Key);
			var errors = (response.DeleteErrors ?? []).ConvertAll(e => $"{e.Key} {e.Code}");
			Assert.Equal(["a/1"], deleted);
			Assert.Equal(["b/1 " + MainData.ACCESS_DENIED], errors);
			Assert.Equal(["b/1"], GetKeys(client.ListObjectsV2(bucketName)));
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "버전을 지정한 복사·태그 삭제·ACL 변경은 GetObjectVersion 등 버전 액션으로 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyVersionActionsMore()
		{
			TestId = 122;
			var client = GetClient();
			// 버전을 지정한 요청은 버전 액션으로 판정한다
			var cases = new List<(string Label, string[] Actions)>()
			{
				("copy GetObject", ["s3:GetObject", "s3:PutObject"]),
				("copy GetObjectVersion", ["s3:GetObjectVersion", "s3:PutObject"]),
				("tagging DeleteObjectTagging", ["s3:DeleteObjectTagging"]),
				("tagging DeleteObjectVersionTagging", ["s3:DeleteObjectVersionTagging"]),
				("acl PutObjectAcl", ["s3:PutObjectAcl"]),
				("acl PutObjectVersionAcl", ["s3:PutObjectVersionAcl"]),
			};
			var buckets = new List<(string Label, string BucketName, string VersionId)>();
			foreach (var (label, actions) in cases)
			{
				var bucketName = GetNewBucketCannedAcl(client);
				client.PutBucketVersioning(bucketName, status: VersionStatus.Enabled);
				var tagging = label.StartsWith("tagging") ? TagsOf("a=b") : null;
				var versionId = client.PutObject(bucketName, "k", body: "v1", tagSet: tagging).VersionId;
				client.PutObject(bucketName, "k", body: "v2", tagSet: tagging);
				PutPolicy(client, bucketName, Statement("Allow", new JArray(actions), ObjectArn(bucketName)));
				buckets.Add((label, bucketName, versionId));
			}
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			foreach (var (label, bucketName, versionId) in buckets)
			{
				var versionAction = label.EndsWith("Version") || label.EndsWith("VersionTagging") || label.EndsWith("VersionAcl");
				var altClient = GetAltClient();
				Action byVersion;
				Action current;
				if (label.StartsWith("copy"))
				{
					byVersion = () => altClient.CopyObject(bucketName, "k", bucketName, "copy1", versionId: versionId);
					current = () => altClient.CopyObject(bucketName, "k", bucketName, "copy2");
				}
				else if (label.StartsWith("tagging"))
				{
					byVersion = () => altClient.DeleteObjectTagging(bucketName, "k", versionId);
					current = () => altClient.DeleteObjectTagging(bucketName, "k");
				}
				else
				{
					byVersion = () => altClient.PutObjectACL(bucketName, "k", acl: S3CannedACL.Private, versionId: versionId);
					current = () => altClient.PutObjectACL(bucketName, "k", acl: S3CannedACL.Private);
				}
				CheckAccess(unexpected, label + " 버전 지정", versionAction, byVersion);
				CheckAccess(unexpected, label + " 최신", !versionAction, current);
			}
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Action")]
		[Trait(MainData.Explanation, "태그가 있는 원본을 태그째 복사하려면 s3:GetObjectTagging 과 s3:PutObjectTagging 이 모두 필요하고, 태그를 REPLACE 하면 필요 없는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyCopyTagging()
		{
			TestId = 123;
			var client = GetClient();
			// 태그가 있는 원본을 태그째 복사하려면 s3:GetObjectTagging 과 s3:PutObjectTagging 이 모두 필요하다
			var cases = new List<(string Label, string[] Actions)>()
			{
				("Get·Put", ["s3:GetObject", "s3:PutObject"]),
				("+GetObjectTagging", ["s3:GetObject", "s3:PutObject", "s3:GetObjectTagging"]),
				("+PutObjectTagging", ["s3:GetObject", "s3:PutObject", "s3:PutObjectTagging"]),
				("+둘 다", ["s3:GetObject", "s3:PutObject", "s3:GetObjectTagging", "s3:PutObjectTagging"]),
			};
			var buckets = new List<(string Label, string BucketName)>();
			foreach (var (label, actions) in cases)
			{
				var bucketName = GetNewBucket(client);
				client.PutObject(bucketName, "tagged", body: "x", tagSet: TagsOf("a=b"));
				PutPolicy(client, bucketName, Statement("Allow", new JArray(actions), ObjectArn(bucketName)));
				buckets.Add((label, bucketName));
			}
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			foreach (var (label, bucketName) in buckets)
			{
				var altClient = GetAltClient();
				CheckAccess(unexpected, label + " 태그 복사", label == "+둘 다",
					() => altClient.CopyObject(bucketName, "tagged", bucketName, "copy"));
				// 태그를 바꿔 넣으면(태그 없이) 태그 권한이 필요 없다
				CheckAccess(unexpected, label + " 태그 REPLACE", true,
					() => altClient.CopyObject(bucketName, "tagged", bucketName, "replace", taggingDirective: TaggingDirective.REPLACE));
			}
			Assert.Empty(unexpected);
			var tagged = buckets.First(b => b.Label == "+둘 다").BucketName;
			var tagSet = client.GetObjectTagging(tagged, "copy").Tagging;
			Assert.Single(tagSet);
			Assert.Equal("a", tagSet[0].Key);
			Assert.Equal("b", tagSet[0].Value);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "aws:ResourceAccount, s3:ResourceAccount 조건이 버킷을 가진 계정으로 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyResourceAccount()
		{
			TestId = 124;
			var client = GetClient();
			// 리소스(버킷)를 가진 계정으로 판정한다
			var conditions = new List<(string Label, JObject Condition)>()
			{
				("aws:ResourceAccount 소유자", Condition("StringEquals", "aws:ResourceAccount", Owner)),
				("s3:ResourceAccount 소유자", Condition("StringEquals", "s3:ResourceAccount", Owner)),
				("aws:ResourceAccount 다른 계정", Condition("StringEquals", "aws:ResourceAccount", WrongOwner)),
			};
			var buckets = new List<(string Label, string BucketName)>();
			foreach (var (label, condition) in conditions)
			{
				var bucketName = GetNewBucket(client);
				client.PutObject(bucketName, "k", body: "x");
				PutPolicy(client, bucketName, Statement("Allow", "s3:GetObject", ObjectArn(bucketName), condition: condition));
				buckets.Add((label, bucketName));
			}
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			foreach (var (label, bucketName) in buckets)
			{
				var altClient = GetAltClient();
				CheckAccess(unexpected, label, label.EndsWith("소유자"), () => altClient.GetObject(bucketName, "k"));
			}
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "s3:if-none-match 가 없는 업로드를 거부하는 정책으로 조건부 쓰기(If-None-Match:*)만 받는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyConditionalWriteKey()
		{
			TestId = 125;
			var client = GetClient();
			var bucketName = GetNewBucket(client);
			// s3:if-none-match 가 없는 업로드를 거부해 조건부 쓰기만 받는다
			PutPolicy(client, bucketName, Statement("Allow", "s3:PutObject", ObjectArn(bucketName)),
				Statement("Deny", "s3:PutObject", ObjectArn(bucketName), condition: Condition("Null", "s3:if-none-match", "true")));
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			var altClient = GetAltClient();
			CheckAccess(unexpected, "If-None-Match:*", true, () => altClient.PutObject(bucketName, "conditional", body: "x", ifNoneMatch: "*"));
			CheckAccess(unexpected, "헤더 없음", false, () => altClient.PutObject(bucketName, "plain", body: "x"));
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "ArnNotEquals, ArnNotLike, DateEquals, DateNotEquals, ForAllValues, IfExists 연산자가 맞게 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultSuccess)]
		public void TestBucketPolicyOperatorsMore()
		{
			TestId = 126;
			var client = GetClient();
			var altId = WrongOwner;
			var conditions = new List<(string Label, JObject Condition)>()
			{
				("ArnNotEquals 다른 계정", Condition("ArnNotEquals", "aws:PrincipalArn", "arn:aws:iam::111122223333:root")),
				("ArnNotLike 서브 사용자 계정", Condition("ArnNotLike", "aws:PrincipalArn", "arn:aws:iam::" + altId + ":*")),
				("DateEquals 과거", Condition("DateEquals", "aws:CurrentTime", "2020-01-01T00:00:00Z")),
				("DateNotEquals 과거", Condition("DateNotEquals", "aws:CurrentTime", "2020-01-01T00:00:00Z")),
				// 키가 없으면 ForAllValues 는 참이다. 태그 없는 업로드는 허용된다
				("ForAllValues 태그 없음", Condition("ForAllValues:StringEquals", "s3:RequestObjectTagKeys", new JArray("a"))),
				// IfExists 는 키가 없으면 참이다
				("StringNotEqualsIfExists 헤더 없음", Condition("StringNotEqualsIfExists", "s3:x-amz-storage-class", "GLACIER")),
			};
			var allowed = new List<string>() { "ArnNotEquals 다른 계정", "DateNotEquals 과거", "ForAllValues 태그 없음", "StringNotEqualsIfExists 헤더 없음" };
			var putCases = new List<string>() { "ForAllValues 태그 없음", "StringNotEqualsIfExists 헤더 없음" };

			var buckets = new List<(string Label, string BucketName)>();
			foreach (var (label, condition) in conditions)
			{
				var bucketName = GetNewBucket(client);
				client.PutObject(bucketName, "k", body: "x");
				var action = putCases.Contains(label) ? "s3:PutObject" : "s3:GetObject";
				PutPolicy(client, bucketName, Statement("Allow", action, ObjectArn(bucketName), condition: condition));
				buckets.Add((label, bucketName));
			}
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			foreach (var (label, bucketName) in buckets)
			{
				var altClient = GetAltClient();
				Action call = putCases.Contains(label)
					? () => altClient.PutObject(bucketName, "new", body: "x")
					: () => altClient.GetObject(bucketName, "k");
				CheckAccess(unexpected, label, allowed.Contains(label), call);
			}
			Assert.Empty(unexpected);
		}
		#endregion

		#region 전역 조건 키·정책 변수 문법 (AWS 실측 기준)

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Condition")]
		[Trait(MainData.Explanation, "aws:PrincipalType, aws:MultiFactorAuthPresent, aws:PrincipalOrgID, aws:PrincipalIsAWSService, aws:SourceArn, aws:RequestedRegion 전역 조건 키가 서브 사용자와 익명 요청에서 맞게 판정되는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyGlobalConditionKeys()
		{
			TestId = 127;
			var client = GetClient();
			var region = RegionName;
			var otherRegion = region == "us-west-1" ? "eu-west-1" : "us-west-1";
			// 모든 주체에 GetObject 를 허용하고 전역 조건 키로 좁힌다. 라벨별 기대값: {서브 사용자, 익명}
			var conditions = new List<(string Label, JObject Condition, bool Alt, bool Anonymous)>()
			{
				("PrincipalType Account", Condition("StringEquals", "aws:PrincipalType", "Account"), true, false),
				("PrincipalType Anonymous", Condition("StringEquals", "aws:PrincipalType", "Anonymous"), false, true),
				("PrincipalType User", Condition("StringEquals", "aws:PrincipalType", "User"), false, false),
				// 액세스 키 요청에는 MFA 키가 없다
				("MultiFactorAuthPresent Bool true", Condition("Bool", "aws:MultiFactorAuthPresent", "true"), false, false),
				("MultiFactorAuthPresent BoolIfExists false", Condition("BoolIfExists", "aws:MultiFactorAuthPresent", "false"), true, true),
				("MultiFactorAuthPresent Null true", Condition("Null", "aws:MultiFactorAuthPresent", "true"), true, true),
				("PrincipalOrgID", Condition("StringEquals", "aws:PrincipalOrgID", "o-a1b2c3d4e5"), false, false),
				("PrincipalIsAWSService false", Condition("Bool", "aws:PrincipalIsAWSService", "false"), true, false),
				("SourceArn Null true", Condition("Null", "aws:SourceArn", "true"), true, true),
				("RequestedRegion 요청 리전", Condition("StringEquals", "aws:RequestedRegion", region), true, true),
				("RequestedRegion 다른 리전", Condition("StringEquals", "aws:RequestedRegion", otherRegion), false, false),
			};

			var buckets = new List<(string Label, string BucketName, bool Alt, bool Anonymous)>();
			foreach (var (label, condition, alt, anonymous) in conditions)
				buckets.Add((label, NewAnyPrincipalBucketWith(client, condition), alt, anonymous));
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			foreach (var (label, bucketName, alt, anonymous) in buckets)
			{
				var altClient = GetAltClient();
				var publicClient = GetPublicClient();
				CheckAccess(unexpected, label + " 서브 사용자", alt, () => altClient.GetObject(bucketName, "k"));
				CheckAccess(unexpected, label + " 익명", anonymous, () => publicClient.GetObject(bucketName, "k"));
			}
			Assert.Empty(unexpected);
		}

		[Fact]
		[Trait(MainData.Major, "Policy")]
		[Trait(MainData.Minor, "Variable")]
		[Trait(MainData.Explanation, "${*}, ${?}, ${$} 는 글자 그대로, ${키, '기본값'} 은 키가 없을 때 기본값으로 바뀌고, 조건 값의 ${aws:userid} 도 요청한 주체로 바뀌는지 확인")]
		[Trait(MainData.Result, MainData.ResultFailure)]
		public void TestBucketPolicyVariableSpecialChars()
		{
			TestId = 128;
			var client = GetClient();
			var altId = WrongOwner;
			// ${*}·${?}·${$} 는 글자 그대로, ${키, '기본값'} 은 키가 없을 때 기본값으로 바뀐다
			var cases = new List<(string Variable, string AllowedKey, string DeniedKey)>()
			{
				("${*}", "*/a", "x/a"),
				("${?}", "?/a", "x/a"),
				("${$}", "$/a", "x/a"),
				("${aws:username, 'guest'}", "guest/a", "other/a"),
			};
			var buckets = new List<(string Variable, string BucketName, string AllowedKey, string DeniedKey)>();
			foreach (var (variable, allowedKey, deniedKey) in cases)
			{
				var bucketName = GetNewBucket(client);
				foreach (var key in new[] { allowedKey, deniedKey })
					client.PutObject(bucketName, key, body: "x");
				PutPolicy(client, bucketName,
					Statement("Allow", "s3:GetObject", ObjectArn(bucketName, variable + "/*"), principal: AltAccountPrincipal()));
				buckets.Add((variable, bucketName, allowedKey, deniedKey));
			}

			// 조건 값의 정책 변수: 자기 ID 접두어만 목록을 볼 수 있다
			var listBucket = GetNewBucket(client);
			PutPolicy(client, listBucket, Statement("Allow", "s3:ListBucket", S3Utils.MakeArnResource(listBucket),
				principal: AltAccountPrincipal(), condition: Condition("StringLike", "s3:prefix", "${aws:userid}/*")));
			WaitPolicyPropagation();

			var unexpected = new List<string>();
			foreach (var (variable, bucketName, allowedKey, deniedKey) in buckets)
			{
				var altClient = GetAltClient();
				CheckAccess(unexpected, variable + " " + allowedKey, true, () => altClient.GetObject(bucketName, allowedKey));
				CheckAccess(unexpected, variable + " " + deniedKey, false, () => altClient.GetObject(bucketName, deniedKey));
			}
			var listClient = GetAltClient();
			CheckAccess(unexpected, "s3:prefix 자기 ID", true, () => listClient.ListObjectsV2(listBucket, prefix: altId + "/"));
			CheckAccess(unexpected, "s3:prefix 다른 ID", false, () => listClient.ListObjectsV2(listBucket, prefix: "other/"));
			Assert.Empty(unexpected);
		}
		#endregion
	}
}
