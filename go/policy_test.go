package s3tests

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"ksantest/go-s3tests/internal/testconfig"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// 버킷에 정책 설정이 올바르게 적용되는지 확인
func TestBucketPolicy(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket, key := s.bucket(t, 1), "asdf"
	put(t, s, bucket, key, key, nil)
	policy := allowPolicy("s3:ListBucket", []string{bucketARN(bucket), bucketARN(bucket) + "/*"}, nil)
	putBucketPolicy(t, s, bucket, policy)
	alt := s3Client(s.cfg, s.cfg.Alt)
	listOut, err := alt.ListObjects(context.Background(), &s3.ListObjectsInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if len(listOut.Contents) != 1 {
		t.Fatalf("object count=%d, want 1", len(listOut.Contents))
	}
	policyOut, err := s.client.GetBucketPolicy(context.Background(), &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if !equalJSONPolicy(aws.ToString(policyOut.Policy), policy) {
		t.Fatalf("policy mismatch: %s", aws.ToString(policyOut.Policy))
	}
}

// 버킷에 정책 설정이 올바르게 적용되는지 확인(ListObjectsV2)
func TestBucketV2Policy(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket, key := s.bucket(t, 2), "asdf"
	put(t, s, bucket, key, key, nil)
	policy := allowPolicy("s3:ListBucket", []string{bucketARN(bucket), bucketARN(bucket) + "/*"}, nil)
	putBucketPolicy(t, s, bucket, policy)
	alt := s3Client(s.cfg, s.cfg.Alt)
	listOut, err := alt.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if len(listOut.Contents) != 1 {
		t.Fatalf("object count=%d, want 1", len(listOut.Contents))
	}
	policyOut, err := s.client.GetBucketPolicy(context.Background(), &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if !equalJSONPolicy(aws.ToString(policyOut.Policy), policy) {
		t.Fatalf("policy mismatch: %s", aws.ToString(policyOut.Policy))
	}
}

// 버킷에 정책과 acl설정을 할 경우 정책 설정이 우선시됨을 확인
func TestBucketPolicyAcl(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket, key := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 3), "TestBucketPolicyAcl"
	// 오브젝트 ACL 로 인증 사용자에게 읽기를 준다
	if err := putObjectErr(s.client, bucket, key, key, func(input *s3.PutObjectInput) {
		input.ACL = types.ObjectCannedACLAuthenticatedRead
	}); err != nil {
		t.Fatal(err)
	}
	assertClientObjectBody(t, s3Client(s.cfg, s.cfg.Alt), bucket, key, key)

	statement := map[string]any{"Effect": "Deny", "Principal": map[string]any{"AWS": "*"}, "Action": "s3:GetObject", "Resource": bucketARN(bucket) + "/*"}
	putPolicyStatements(t, s, bucket, statement)

	// ACL 이 허용해도 정책의 Deny 가 이긴다
	assertPolicyDenied(t, getObjectErr(s3Client(s.cfg, s.cfg.Alt), bucket, key, ""))
	// 정책을 지우면 ACL 대로 다시 읽을 수 있다
	if _, err := s.client.DeleteBucketPolicy(context.Background(), &s3.DeleteBucketPolicyInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	assertClientObjectBody(t, s3Client(s.cfg, s.cfg.Alt), bucket, key, key)
}

// 버킷에 정책과 acl설정을 할 경우 정책 설정이 우선시됨을 확인(ListObjectsV2)
func TestBucketV2PolicyAcl(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket, key := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 4), "asdf"
	put(t, s, bucket, key, key, nil)
	setBucketCannedACL(t, s, bucket, types.BucketCannedACLAuthenticatedRead)
	policy := denyPolicy("s3:ListBucket", []string{bucketARN(bucket), bucketARN(bucket) + "/*"})
	putBucketPolicy(t, s, bucket, policy)
	alt := s3Client(s.cfg, s.cfg.Alt)
	_, err := alt.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 403, "AccessDenied")
	if _, err := s.client.DeleteBucketPolicy(context.Background(), &s3.DeleteBucketPolicyInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
}

// 정책설정으로 오브젝트의 태그목록 읽기를 public-read로 설정했을때 올바르게 동작하는지 확인
func TestGetTagsAclPublic(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket, key := s.bucket(t, 5), "acl"
	put(t, s, bucket, key, key, nil)
	putBucketPolicy(t, s, bucket, allowPolicy("s3:GetObjectTagging", []string{bucketARN(bucket) + "/" + key}, nil))
	tagList := []types.Tag{{Key: aws.String("key0"), Value: aws.String("value0")}, {Key: aws.String("key1"), Value: aws.String("value1")}}
	tagging := &types.Tagging{TagSet: tagList}
	alt := s3Client(s.cfg, s.cfg.Alt)
	if _, err := s.client.PutObjectTagging(context.Background(), &s3.PutObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key), Tagging: tagging}); err != nil {
		t.Fatal(err)
	}
	out, err := alt.GetObjectTagging(context.Background(), &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil || len(out.TagSet) != len(tagList) {
		t.Fatalf("GetObjectTagging tags=%v err=%v", out, err)
	}
}

// 정책설정으로 오브젝트의 태그 입력을 public-read로 설정했을때 올바르게 동작하는지 확인
func TestPutTagsAclPublic(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket, key := s.bucket(t, 6), "acl"
	put(t, s, bucket, key, key, nil)
	putBucketPolicy(t, s, bucket, allowPolicy("s3:PutObjectTagging", []string{bucketARN(bucket) + "/" + key}, nil))
	tagList := []types.Tag{{Key: aws.String("key0"), Value: aws.String("value0")}, {Key: aws.String("key1"), Value: aws.String("value1")}}
	tagging := &types.Tagging{TagSet: tagList}
	alt := s3Client(s.cfg, s.cfg.Alt)
	if _, err := alt.PutObjectTagging(context.Background(), &s3.PutObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key), Tagging: tagging}); err != nil {
		t.Fatal(err)
	}
	out, err := s.client.GetObjectTagging(context.Background(), &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil || len(out.TagSet) != len(tagList) {
		t.Fatalf("tags=%v err=%v", out, err)
	}
}

// 정책설정으로 오브젝트의 태그 삭제를 public-read로 설정했을때 올바르게 동작하는지 확인
func TestDeleteTagsObjPublic(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket, key := s.bucket(t, 7), "acl"
	put(t, s, bucket, key, key, nil)
	putBucketPolicy(t, s, bucket, allowPolicy("s3:DeleteObjectTagging", []string{bucketARN(bucket) + "/" + key}, nil))
	tagList := []types.Tag{{Key: aws.String("key0"), Value: aws.String("value0")}, {Key: aws.String("key1"), Value: aws.String("value1")}}
	tagging := &types.Tagging{TagSet: tagList}
	alt := s3Client(s.cfg, s.cfg.Alt)
	if _, err := s.client.PutObjectTagging(context.Background(), &s3.PutObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key), Tagging: tagging}); err != nil {
		t.Fatal(err)
	}
	if _, err := alt.DeleteObjectTagging(context.Background(), &s3.DeleteObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key)}); err != nil {
		t.Fatal(err)
	}
	out, err := s.client.GetObjectTagging(context.Background(), &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil || len(out.TagSet) != 0 {
		t.Fatalf("tags after delete=%v err=%v", out, err)
	}
}

// [오브젝트의 태그에 'security'키 이름이 존재하며 키값이 public 일때만 모든유저에게 GetObject허용] 조건부 정책설정시 올바르게 동작하는지 확인
func TestBucketPolicyGetObjExistingTag(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 8)
	keys := []string{"publicTag", "privateTag", "invalidTag"}
	for _, k := range keys {
		put(t, s, bucket, k, k, nil)
	}
	putObjectTags(t, s, bucket, keys[0], "security", "public")
	putObjectTags(t, s, bucket, keys[1], "security", "private")
	putObjectTags(t, s, bucket, keys[2], "security1", "public")
	condition := map[string]any{"StringEquals": map[string]any{"s3:ExistingObjectTag/security": "public"}}
	putBucketPolicy(t, s, bucket, allowPolicy("s3:GetObject", []string{bucketARN(bucket) + "/*"}, condition))
	alt := s3Client(s.cfg, s.cfg.Alt)
	out, err := alt.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(keys[0])})
	if err != nil {
		t.Fatal(err)
	}
	out.Body.Close()
	for _, k := range keys[1:] {
		_, err := alt.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(k)})
		assertS3Error(t, err, 403, "AccessDenied")
	}
}

// [오브젝트의 태그에 'security'키 이름이 존재하며 키값이 public 일때만 모든유저에게 GetObjectTagging허용] 조건부 정책설정시 올바르게 동작하는지 확인
func TestBucketPolicyGetObjTaggingExistingTag(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 9)
	keys := []string{"publicTag", "privateTag", "invalidTag"}
	for _, k := range keys {
		put(t, s, bucket, k, k, nil)
	}
	putObjectTags(t, s, bucket, keys[0], "security", "public")
	putObjectTags(t, s, bucket, keys[1], "security", "private")
	putObjectTags(t, s, bucket, keys[2], "security1", "public")
	condition := map[string]any{"StringEquals": map[string]any{"s3:ExistingObjectTag/security": "public"}}
	putBucketPolicy(t, s, bucket, allowPolicy("s3:GetObjectTagging", []string{bucketARN(bucket) + "/*"}, condition))
	alt := s3Client(s.cfg, s.cfg.Alt)
	if _, err := alt.GetObjectTagging(context.Background(), &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(keys[0])}); err != nil {
		t.Fatal(err)
	}
	for _, k := range keys[1:] {
		_, err := alt.GetObjectTagging(context.Background(), &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(k)})
		assertS3Error(t, err, 403, "AccessDenied")
	}
}

// [오브젝트의 태그에 'security'키 이름이 존재하며 키값이 public 일때만 모든유저에게 PutObjectTagging허용] 조건부 정책설정시 올바르게 동작하는지 확인
func TestBucketPolicyPutObjTaggingExistingTag(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 10)
	keys := []string{"publicTag", "privateTag", "invalidTag"}
	for _, k := range keys {
		put(t, s, bucket, k, k, nil)
	}
	putObjectTags(t, s, bucket, keys[0], "security", "public")
	putObjectTags(t, s, bucket, keys[1], "security", "private")
	putObjectTags(t, s, bucket, keys[2], "security1", "public")
	condition := map[string]any{"StringEquals": map[string]any{"s3:ExistingObjectTag/security": "public"}}
	putBucketPolicy(t, s, bucket, allowPolicy("s3:PutObjectTagging", []string{bucketARN(bucket) + "/*"}, condition))
	alt := s3Client(s.cfg, s.cfg.Alt)
	newTagging := &types.Tagging{TagSet: []types.Tag{{Key: aws.String("security"), Value: aws.String("public")}}}
	if _, err := alt.PutObjectTagging(context.Background(), &s3.PutObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(keys[0]), Tagging: newTagging}); err != nil {
		t.Fatal(err)
	}
	for _, k := range keys[1:] {
		_, err := alt.PutObjectTagging(context.Background(), &s3.PutObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(k), Tagging: newTagging})
		assertS3Error(t, err, 403, "AccessDenied")
	}
}

// [복사하려는 경로명이 'bucketName/public/*'에 해당할 경우에만 모든유저에게 PutObject허용] 조건부 정책설정시 올바르게 동작하는지 확인
func TestBucketPolicyPutObjCopySource(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	source := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 11)
	target := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 11)
	keys := []string{"public/foo", "public/bar", "private/foo"}
	for _, key := range keys {
		put(t, s, source, key, key, nil)
	}
	putBucketPolicy(t, s, source, allowPolicy("s3:GetObject", []string{bucketARN(source) + "/*"}, nil))
	condition := map[string]any{"StringLike": map[string]any{"s3:x-amz-copy-source": source + "/public/*"}}
	putBucketPolicy(t, s, target, allowPolicy("s3:PutObject", []string{bucketARN(target) + "/*"}, condition))
	alt := s3Client(s.cfg, s.cfg.Alt)
	for index, sourceKey := range keys[:2] {
		targetKey := []string{"newFoo", "newFoo2"}[index]
		_, err := alt.CopyObject(context.Background(), &s3.CopyObjectInput{Bucket: aws.String(target), Key: aws.String(targetKey), CopySource: aws.String(source + "/" + sourceKey)})
		if err != nil {
			t.Fatalf("CopyObject(%s): %v", sourceKey, err)
		}
		assertClientObjectBody(t, alt, target, targetKey, sourceKey)
	}
	_, err := alt.CopyObject(context.Background(), &s3.CopyObjectInput{Bucket: aws.String(target), Key: aws.String("denied"), CopySource: aws.String(source + "/" + keys[2])})
	assertS3Error(t, err, 403, "AccessDenied")
}

// [오브젝트의 메타데이터값이 'x-amz-metadata-directive=COPY'일 경우에만 모든유저에게 PutObject허용] 조건부 정책설정시 올바르게 동작하는지 확인
func TestBucketPolicyPutObjCopySourceMeta(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	source := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 12)
	target := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 12)
	for _, key := range []string{"public/foo", "public/bar"} {
		put(t, s, source, key, key, nil)
	}
	putBucketPolicy(t, s, source, allowPolicy("s3:GetObject", []string{bucketARN(source) + "/*"}, nil))
	condition := map[string]any{"StringEquals": map[string]any{"s3:x-amz-metadata-directive": "COPY"}}
	putBucketPolicy(t, s, target, allowPolicy("s3:PutObject", []string{bucketARN(target) + "/*"}, condition))
	alt := s3Client(s.cfg, s.cfg.Alt)
	_, err := alt.CopyObject(context.Background(), &s3.CopyObjectInput{Bucket: aws.String(target), Key: aws.String("newFoo"), CopySource: aws.String(source + "/public/foo"), MetadataDirective: types.MetadataDirectiveCopy})
	if err != nil {
		t.Fatal(err)
	}
	assertClientObjectBody(t, alt, target, "newFoo", "public/foo")
	for _, directive := range []types.MetadataDirective{"", types.MetadataDirectiveReplace} {
		input := &s3.CopyObjectInput{Bucket: aws.String(target), Key: aws.String("denied"), CopySource: aws.String(source + "/public/bar")}
		if directive != "" {
			input.MetadataDirective = directive
		}
		_, err := alt.CopyObject(context.Background(), input)
		assertS3Error(t, err, 403, "AccessDenied")
	}
}

// [PutObject는 모든유저에게 허용하지만 권한설정에 'public*'이 포함되면 업로드허용하지 않음] 조건부 정책설정시 올바르게 동작하는지 확인
func TestBucketPolicyPutObjAcl(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 13)
	resource := []string{bucketARN(bucket) + "/*"}
	allow := policyStatement("Allow", "s3:PutObject", resource, nil)
	deny := policyStatement("Deny", "s3:PutObject", resource, map[string]any{"StringLike": map[string]any{"s3:x-amz-acl": "public*"}})
	putBucketPolicy(t, s, bucket, marshalPolicy(allow, deny))
	alt := s3Client(s.cfg, s.cfg.Alt)
	if _, err := alt.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("private-key")}); err != nil {
		t.Fatal(err)
	}
	_, err := alt.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("public-key"), ACL: types.ObjectCannedACLPublicRead})
	assertS3Error(t, err, 403, "AccessDenied")
}

// [오브젝트의 grant-full-control이 메인유저일 경우에만 모든유저에게 PutObject허용] 조건부 정책설정시 올바르게 동작하는지 확인
func TestBucketPolicyPutObjGrant(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	first := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 14)
	second := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 14)
	ownerGrant := "id=" + s.cfg.Main.ID
	condition := map[string]any{"StringEquals": map[string]any{"s3:x-amz-grant-full-control": ownerGrant}}
	putBucketPolicy(t, s, first, allowPolicy("s3:PutObject", []string{bucketARN(first) + "/*"}, condition))
	putBucketPolicy(t, s, second, allowPolicy("s3:PutObject", []string{bucketARN(second) + "/*"}, nil))
	alt := s3Client(s.cfg, s.cfg.Alt)
	if _, err := alt.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(first), Key: aws.String("key1"), GrantFullControl: aws.String(ownerGrant)}); err != nil {
		t.Fatal(err)
	}
	if _, err := alt.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(second), Key: aws.String("key2")}); err != nil {
		t.Fatal(err)
	}
	firstACL, err := s.client.GetObjectAcl(context.Background(), &s3.GetObjectAclInput{Bucket: aws.String(first), Key: aws.String("key1")})
	if err != nil {
		t.Fatal(err)
	}
	assertGrantID(t, firstACL.Grants, s.cfg.Main.ID)
	// 권한을 주지 않고 올린 오브젝트는 올린 사용자의 것이라 버킷 소유자도 ACL 을 읽을 수 없다
	_, err = s.client.GetObjectAcl(context.Background(), &s3.GetObjectAclInput{Bucket: aws.String(second), Key: aws.String("key2")})
	assertPolicyDenied(t, err)
	secondACL, err := alt.GetObjectAcl(context.Background(), &s3.GetObjectAclInput{Bucket: aws.String(second), Key: aws.String("key2")})
	if err != nil {
		t.Fatal(err)
	}
	assertGrantID(t, secondACL.Grants, s.cfg.Alt.ID)
}

// [오브젝트의 태그에 'security'키 이름이 존재하며 키값이 public 일때만 모든유저에게 GetObjectACL허용] 조건부 정책설정시 올바르게 동작하는지 확인
func TestBucketPolicyGetObjAclExistingTag(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 15)
	keys := []string{"publicTag", "privateTag", "invalidTag"}
	for _, k := range keys {
		put(t, s, bucket, k, k, nil)
	}
	putObjectTags(t, s, bucket, keys[0], "security", "public")
	putObjectTags(t, s, bucket, keys[1], "security", "private")
	putObjectTags(t, s, bucket, keys[2], "security1", "public")
	condition := map[string]any{"StringEquals": map[string]any{"s3:ExistingObjectTag/security": "public"}}
	putBucketPolicy(t, s, bucket, allowPolicy("s3:GetObjectAcl", []string{bucketARN(bucket) + "/*"}, condition))
	alt := s3Client(s.cfg, s.cfg.Alt)
	if _, err := alt.GetObjectAcl(context.Background(), &s3.GetObjectAclInput{Bucket: aws.String(bucket), Key: aws.String(keys[0])}); err != nil {
		t.Fatal(err)
	}
	assertPolicyDenied(t, getObjectErr(alt, bucket, keys[0], ""))
	// 태그 값이 다르거나 태그 키가 없으면 ACL 도 읽을 수 없다
	for _, k := range keys[1:] {
		_, err := alt.GetObjectAcl(context.Background(), &s3.GetObjectAclInput{Bucket: aws.String(bucket), Key: aws.String(k)})
		assertS3Error(t, err, 403, "AccessDenied")
	}
}

// 모든 사용자가 버킷에 접근 가능(public으으로 간주)
func TestBucketPolicyStatusWithAllUser(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 16)
	_, err := s.client.GetBucketPolicyStatus(context.Background(), &s3.GetBucketPolicyStatusInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucketPolicy")
	statement := map[string]any{"Effect": "Allow", "Principal": map[string]any{"AWS": "*"}, "Action": "s3:GetObject", "Resource": bucketARN(bucket) + "/*"}
	doc := map[string]any{"Version": "2012-10-17", "Statement": []any{statement}}
	data, _ := json.Marshal(doc)
	putBucketPolicy(t, s, bucket, string(data))
	out, err := s.client.GetBucketPolicyStatus(context.Background(), &s3.GetBucketPolicyStatusInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if out.PolicyStatus == nil || !aws.ToBool(out.PolicyStatus.IsPublic) {
		t.Fatalf("policy status=%#v, want public=true", out.PolicyStatus)
	}
}

// 특정 사용자만 버킷에 접근 가능(private)
func TestBucketPolicyStatusWithSpecificUserAccess(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 17)
	_, err := s.client.GetBucketPolicyStatus(context.Background(), &s3.GetBucketPolicyStatusInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucketPolicy")
	statement := map[string]any{"Effect": "Allow", "Principal": map[string]any{"CanonicalUser": s.cfg.Main.ID}, "Action": "s3:GetObject", "Resource": bucketARN(bucket) + "/*"}
	doc := map[string]any{"Version": "2012-10-17", "Statement": []any{statement}}
	data, _ := json.Marshal(doc)
	putBucketPolicy(t, s, bucket, string(data))
	out, err := s.client.GetBucketPolicyStatus(context.Background(), &s3.GetBucketPolicyStatusInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if out.PolicyStatus == nil || aws.ToBool(out.PolicyStatus.IsPublic) {
		t.Fatalf("policy status=%#v, want public=false", out.PolicyStatus)
	}
}

// 너무 넓은 IP 범위를 가진 정책 (public으으로 간주)
func TestBucketPolicyStatusWithWideIPRange(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 18)
	statement := map[string]any{"Effect": "Allow", "Principal": map[string]any{"AWS": "*"}, "Action": "s3:GetObject", "Resource": bucketARN(bucket) + "/*", "Condition": map[string]any{"IpAddress": map[string]any{"aws:SourceIp": "0.0.0.0/1"}}}
	doc := map[string]any{"Version": "2012-10-17", "Statement": []any{statement}}
	data, _ := json.Marshal(doc)
	putBucketPolicy(t, s, bucket, string(data))
	out, err := s.client.GetBucketPolicyStatus(context.Background(), &s3.GetBucketPolicyStatusInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if out.PolicyStatus == nil || !aws.ToBool(out.PolicyStatus.IsPublic) {
		t.Fatalf("policy status=%#v, want public=true", out.PolicyStatus)
	}
}

// 특정 IP 범위를 가진 정책 (private)
func TestBucketPolicyStatusWithIPRange(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 19)
	statement := map[string]any{"Effect": "Allow", "Principal": map[string]any{"AWS": "*"}, "Action": "s3:GetObject", "Resource": bucketARN(bucket) + "/*", "Condition": map[string]any{"IpAddress": map[string]any{"aws:SourceIp": "192.168.1.0/24"}}}
	doc := map[string]any{"Version": "2012-10-17", "Statement": []any{statement}}
	data, _ := json.Marshal(doc)
	putBucketPolicy(t, s, bucket, string(data))
	out, err := s.client.GetBucketPolicyStatus(context.Background(), &s3.GetBucketPolicyStatusInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if out.PolicyStatus == nil || aws.ToBool(out.PolicyStatus.IsPublic) {
		t.Fatalf("policy status=%#v, want public=false", out.PolicyStatus)
	}
}

// 매우 제한적인 시간에 대한 접근 허용 정책 (public으로 간주)
func TestBucketPolicyStatusWithTimeCondition(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	start := time.Now().UTC().Add(10 * time.Minute)
	bucket := s.bucket(t, 20)
	statement := map[string]any{"Effect": "Allow", "Principal": map[string]any{"AWS": "*"}, "Action": "s3:GetObject", "Resource": bucketARN(bucket) + "/*", "Condition": map[string]any{"DateGreaterThan": map[string]any{"aws:CurrentTime": start.Format(time.RFC3339Nano)}, "DateLessThan": map[string]any{"aws:CurrentTime": start.Add(time.Second).Format(time.RFC3339Nano)}}}
	doc := map[string]any{"Version": "2012-10-17", "Statement": []any{statement}}
	data, _ := json.Marshal(doc)
	putBucketPolicy(t, s, bucket, string(data))
	out, err := s.client.GetBucketPolicyStatus(context.Background(), &s3.GetBucketPolicyStatusInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if out.PolicyStatus == nil || !aws.ToBool(out.PolicyStatus.IsPublic) {
		t.Fatalf("policy status=%#v, want public=true", out.PolicyStatus)
	}
}

// 특정 태그를 가진 오브젝트에 대한 접근 허용용 정책 (public으로 간주)
func TestBucketPolicyStatusWithTagCondition(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 21)
	statement := map[string]any{"Effect": "Allow", "Principal": map[string]any{"AWS": "*"}, "Action": "s3:GetObject", "Resource": bucketARN(bucket) + "/*", "Condition": map[string]any{"StringEquals": map[string]any{"s3:ExistingObjectTag/access": "restricted"}}}
	doc := map[string]any{"Version": "2012-10-17", "Statement": []any{statement}}
	data, _ := json.Marshal(doc)
	putBucketPolicy(t, s, bucket, string(data))
	out, err := s.client.GetBucketPolicyStatus(context.Background(), &s3.GetBucketPolicyStatusInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if out.PolicyStatus == nil || !aws.ToBool(out.PolicyStatus.IsPublic) {
		t.Fatalf("policy status=%#v, want public=true", out.PolicyStatus)
	}
}

func assertObjectBody(t *testing.T, s *suite, bucket, key, want string) {
	t.Helper()
	assertClientObjectBody(t, s.client, bucket, key, want)
}

func assertClientObjectBody(t *testing.T, client *s3.Client, bucket, key, want string) {
	t.Helper()
	out, err := client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	data, err := io.ReadAll(out.Body)
	if err != nil || string(data) != want {
		t.Fatalf("body=%q err=%v, want %q", data, err, want)
	}
}

func policyStatement(effect, action string, resources []string, condition map[string]any) map[string]any {
	statement := map[string]any{"Effect": effect, "Principal": "*", "Action": action, "Resource": resources}
	if condition != nil {
		statement["Condition"] = condition
	}
	return statement
}

func marshalPolicy(statements ...map[string]any) string {
	document := map[string]any{"Version": "2012-10-17", "Statement": statements}
	data, _ := json.Marshal(document)
	return string(data)
}

func putObjectTags(t *testing.T, s *suite, bucket, key, tagKey, value string) {
	t.Helper()
	_, err := s.client.PutObjectTagging(context.Background(), &s3.PutObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key), Tagging: &types.Tagging{TagSet: []types.Tag{{Key: aws.String(tagKey), Value: aws.String(value)}}}})
	if err != nil {
		t.Fatal(err)
	}
}

func assertGrantID(t *testing.T, grants []types.Grant, want string) {
	t.Helper()
	for _, grant := range grants {
		if grant.Grantee != nil && aws.ToString(grant.Grantee.ID) == want {
			return
		}
	}
	t.Fatalf("grant for canonical ID %q not found", want)
}

func equalJSONPolicy(left, right string) bool {
	var a, b any
	if json.Unmarshal([]byte(left), &a) != nil || json.Unmarshal([]byte(right), &b) != nil {
		return false
	}
	return reflect.DeepEqual(a, b)
}
func bucketARN(bucket string) string { return "arn:aws:s3:::" + bucket }
func allowPolicy(action string, resources []string, condition map[string]any) string {
	statement := map[string]any{"Effect": "Allow", "Principal": "*", "Action": action, "Resource": resources}
	if condition != nil {
		statement["Condition"] = condition
	}
	document := map[string]any{"Version": "2012-10-17", "Statement": []any{statement}}
	data, _ := json.Marshal(document)
	return string(data)
}
func denyPolicy(action string, resources []string) string {
	document := map[string]any{"Version": "2012-10-17", "Statement": []any{map[string]any{"Effect": "Deny", "Principal": map[string]any{"AWS": "*"}, "Action": action, "Resource": resources}}}
	data, _ := json.Marshal(document)
	return string(data)
}
func putBucketPolicy(t *testing.T, s *suite, bucket, policy string) {
	t.Helper()
	disablePublicAccessBlock(t, s, bucket)
	if _, err := s.client.PutBucketPolicy(context.Background(), &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(policy)}); err != nil {
		t.Fatalf("PutBucketPolicy: %v", err)
	}
}

// 모든 주체의 GetObject 를 거부하는 문장에 주어진 항목을 덮어쓴다. 값이 nil 이면 그 항목을 뺀다.
func denyGetObjectStatement(bucket string, overrides map[string]any) map[string]any {
	statement := map[string]any{"Effect": "Deny", "Principal": "*", "Action": "s3:GetObject", "Resource": bucketARN(bucket) + "/*"}
	for name, value := range overrides {
		if value == nil {
			delete(statement, name)
			continue
		}
		statement[name] = value
	}
	return statement
}

func policyDocumentVersion(version string, statements ...map[string]any) string {
	if statements == nil {
		statements = []map[string]any{}
	}
	data, _ := json.Marshal(map[string]any{"Version": version, "Statement": statements})
	return string(data)
}

func assertMalformedPolicy(t *testing.T, s *suite, bucket, policy string) {
	t.Helper()
	_, err := s.client.PutBucketPolicy(context.Background(), &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(policy)})
	assertS3Error(t, err, 400, "MalformedPolicy")
}

// 정책이 없는 버킷의 정책·정책 상태 조회는 실패한다
func TestBucketPolicyGetNotExist(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 22)
	_, err := s.client.GetBucketPolicy(context.Background(), &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucketPolicy")
	_, err = s.client.GetBucketPolicyStatus(context.Background(), &s3.GetBucketPolicyStatusInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucketPolicy")
}

// 정책이 없어도 삭제는 성공한다
func TestBucketPolicyDeleteNotExist(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 23)
	out, err := s.client.DeleteBucketPolicy(context.Background(), &s3.DeleteBucketPolicyInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if status := responseStatus(t, out.ResultMetadata); status != 204 {
		t.Fatalf("HTTP status = %d, want 204", status)
	}
}

// 정책을 설정·조회·삭제한다
func TestBucketPolicyPutGetDelete(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 24)
	policy := policyDocumentVersion("2012-10-17", denyGetObjectStatement(bucket, map[string]any{"Sid": "deny-get"}))
	if _, err := s.client.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(policy)}); err != nil {
		t.Fatalf("PutBucketPolicy: %v", err)
	}

	got, err := s.client.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if !equalJSONPolicy(aws.ToString(got.Policy), policy) {
		t.Fatalf("policy mismatch: %s", aws.ToString(got.Policy))
	}
	status, err := s.client.GetBucketPolicyStatus(ctx, &s3.GetBucketPolicyStatusInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if status.PolicyStatus == nil || aws.ToBool(status.PolicyStatus.IsPublic) {
		t.Fatalf("policy status=%#v, want public=false", status.PolicyStatus)
	}

	if _, err := s.client.DeleteBucketPolicy(ctx, &s3.DeleteBucketPolicyInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	_, err = s.client.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucketPolicy")
}

// 없는 버킷의 정책 조회·설정·삭제는 실패한다
func TestBucketPolicyBucketNotExist(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucketNameOnly(25)
	policy := policyDocumentVersion("2012-10-17", denyGetObjectStatement(bucket, nil))
	_, err := s.client.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucket")
	_, err = s.client.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(policy)})
	assertS3Error(t, err, 404, "NoSuchBucket")
	_, err = s.client.DeleteBucketPolicy(ctx, &s3.DeleteBucketPolicyInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucket")
}

// 다른 사용자는 정책을 조회·설정·삭제할 수 없다
func TestBucketPolicyAccessDenied(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	alt := altClientOrSkip(t, s)
	ctx := context.Background()
	bucket := s.bucket(t, 26)
	policy := policyDocumentVersion("2012-10-17", denyGetObjectStatement(bucket, nil))
	if _, err := s.client.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(policy)}); err != nil {
		t.Fatalf("PutBucketPolicy: %v", err)
	}

	_, err := alt.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 403, "AccessDenied")
	_, err = alt.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(policy)})
	assertS3Error(t, err, 403, "AccessDenied")
	_, err = alt.DeleteBucketPolicy(ctx, &s3.DeleteBucketPolicyInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 403, "AccessDenied")
	// 정책은 그대로 남아 있다
	got, err := s.client.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if !equalJSONPolicy(aws.ToString(got.Policy), policy) {
		t.Fatalf("policy mismatch: %s", aws.ToString(got.Policy))
	}
}

// JSON 이 아니거나 Statement 가 비었거나 Version 이 잘못된 정책은 거부된다
func TestBucketPolicyInvalidJson(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 27)
	assertMalformedPolicy(t, s, bucket, "not json")
	// Statement 가 비어 있다
	assertMalformedPolicy(t, s, bucket, policyDocumentVersion("2012-10-17"))
	assertMalformedPolicy(t, s, bucket, policyDocumentVersion("2020-01-01", denyGetObjectStatement(bucket, nil)))
}

// 문장의 항목 값이 잘못된 정책은 거부된다
func TestBucketPolicyInvalidElement(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 28)
	invalidOverrides := []map[string]any{
		{"Effect": "Maybe"},
		{"Action": "s3:Invalid"},
		{"Principal": map[string]any{"AWS": "arn:aws:iam::000000000000:user/not-exist"}},
		{"Condition": map[string]any{"StringEquals": map[string]any{"s3:invalid": "value"}}},      // 없는 조건 키
		{"Condition": map[string]any{"InvalidEquals": map[string]any{"aws:SourceIp": "1.1.1.1"}}}, // 없는 조건 연산자
	}
	for _, overrides := range invalidOverrides {
		assertMalformedPolicy(t, s, bucket, policyDocumentVersion("2012-10-17", denyGetObjectStatement(bucket, overrides)))
	}
	_, err := s.client.GetBucketPolicy(context.Background(), &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucketPolicy")
}

// 리소스가 맞지 않거나 필수 항목이 빠진 정책은 거부된다
func TestBucketPolicyInvalidResource(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 29)
	// 다른 버킷의 리소스
	assertMalformedPolicy(t, s, bucket, policyDocumentVersion("2012-10-17", denyGetObjectStatement(bucket, map[string]any{"Resource": "arn:aws:s3:::other-bucket-name/*"})))
	// 버킷 대상 액션에 오브젝트 리소스
	assertMalformedPolicy(t, s, bucket, policyDocumentVersion("2012-10-17", denyGetObjectStatement(bucket, map[string]any{"Action": "s3:ListBucket"})))
	// Resource, Principal 누락
	for _, missing := range []string{"Resource", "Principal"} {
		assertMalformedPolicy(t, s, bucket, policyDocumentVersion("2012-10-17", denyGetObjectStatement(bucket, map[string]any{missing: nil})))
	}
}

// 정책 문서는 20KB 까지
func TestBucketPolicyTooLarge(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 30)
	statements := make([]map[string]any, 0, 70)
	for i := range 70 {
		statements = append(statements, denyGetObjectStatement(bucket, map[string]any{
			"Sid":       fmt.Sprintf("statement%d", i),
			"Condition": map[string]any{"StringEquals": map[string]any{"aws:Referer": strings.Repeat("x", 180)}},
		}))
	}
	policy := policyDocumentVersion("2012-10-17", statements...)
	if len(policy) <= 20480 {
		t.Fatalf("policy size = %d, want > 20480", len(policy))
	}
	assertMalformedPolicy(t, s, bucket, policy)
}

// 정책 효과 (AWS 실측 기준)
// 정책을 바꾼 뒤에는 새 클라이언트로 확인한다(같은 연결은 바뀌기 전 권한으로 답할 수 있다).
// Deny 는 정리에 필요 없는 액션(GetObject, PutObject 등)으로만 건다.

func altPrincipal(s *suite) map[string]any {
	return map[string]any{"CanonicalUser": s.cfg.Alt.ID}
}

// 주체가 서브 사용자인 문장을 만든다. action, resource 가 nil 이면 그 항목을 넣지 않고,
// overrides 값이 nil 이면 그 항목을 뺀다(NotAction 등으로 바꿀 때).
func effectStatement(s *suite, effect string, action, resource any, overrides map[string]any) map[string]any {
	statement := map[string]any{"Effect": effect, "Principal": altPrincipal(s)}
	if action != nil {
		statement["Action"] = action
	}
	if resource != nil {
		statement["Resource"] = resource
	}
	for name, value := range overrides {
		if value == nil {
			delete(statement, name)
			continue
		}
		statement[name] = value
	}
	return statement
}

func putPolicyStatements(t *testing.T, s *suite, bucket string, statements ...map[string]any) {
	t.Helper()
	putPolicyDocument(t, s, bucket, policyDocumentVersion("2012-10-17", statements...))
}

func putPolicyDocument(t *testing.T, s *suite, bucket, policy string) {
	t.Helper()
	if _, err := s.client.PutBucketPolicy(context.Background(), &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(policy)}); err != nil {
		t.Fatalf("PutBucketPolicy: %v", err)
	}
}

func assertPolicyDenied(t *testing.T, err error) {
	t.Helper()
	assertS3Error(t, err, 403, "AccessDenied")
}

// GetObject 의 에러만 돌려준다. versionID 가 비어 있으면 버전을 지정하지 않는다.
func getObjectErr(client *s3.Client, bucket, key, versionID string) error {
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	if versionID != "" {
		input.VersionId = aws.String(versionID)
	}
	out, err := client.GetObject(context.Background(), input)
	if err == nil {
		out.Body.Close()
	}
	return err
}

// 주어진 클라이언트로 오브젝트를 올리고 에러만 돌려준다.
func putObjectErr(client *s3.Client, bucket, key, body string, mutate func(*s3.PutObjectInput)) error {
	input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader(body)}
	if mutate != nil {
		mutate(input)
	}
	_, err := client.PutObject(context.Background(), input)
	return err
}

func listV2Err(client *s3.Client, input *s3.ListObjectsV2Input) error {
	_, err := client.ListObjectsV2(context.Background(), input)
	return err
}

// ListObjectsV2 가 성공하고 KeyCount 가 want 인지 확인한다.
func assertListV2KeyCount(t *testing.T, client *s3.Client, input *s3.ListObjectsV2Input, want int32) {
	t.Helper()
	out, err := client.ListObjectsV2(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if got := aws.ToInt32(out.KeyCount); got != want {
		t.Fatalf("KeyCount = %d, want %d", got, want)
	}
}

func assertEmptyObjectTagging(t *testing.T, client *s3.Client, bucket, key string) {
	t.Helper()
	out, err := client.GetObjectTagging(context.Background(), &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.TagSet) != 0 {
		t.Fatalf("TagSet = %v, want empty", out.TagSet)
	}
}

// policyHTTPSClient는 Main User 로 HTTPS 요청을 보내는 클라이언트를 만든다.
func policyHTTPSClient(s *suite) *s3.Client {
	cfg := s.cfg
	cfg.Secure = true
	options := s3.Options{
		Region:       cfg.Region,
		Credentials:  aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(cfg.Main.AccessKey, cfg.Main.SecretKey, "")),
		UsePathStyle: cfg.Endpoint() != "",
	}
	if endpoint := cfg.Endpoint(); endpoint != "" {
		options.BaseEndpoint = aws.String(endpoint)
		options.HTTPClient = insecureHTTPClient()
	}
	return s3.New(options)
}

// 특정 사용자에게 허용한 액션만 되고 나머지는 거부된다
func TestBucketPolicyAllowUser(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "TestBucketPolicyAllowUser"
	bucket := s.bucket(t, 31)
	put(t, s, bucket, key, "content", nil)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", nil))
	assertPolicyIsPublic(t, s, bucket, false)

	alt := s3Client(s.cfg, s.cfg.Alt)
	assertClientObjectBody(t, alt, bucket, key, "content")
	head, err := alt.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if got := aws.ToInt64(head.ContentLength); got != 7 {
		t.Fatalf("ContentLength = %d, want 7", got)
	}
	// 허용한 액션 말고는 그대로 거부된다
	assertPolicyDenied(t, putObjectErr(alt, bucket, "new", "x", nil))
	assertPolicyDenied(t, listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)}))
	_, err = alt.GetObjectAcl(ctx, &s3.GetObjectAclInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	assertPolicyDenied(t, err)
	_, err = alt.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	assertPolicyDenied(t, err)
	_, err = alt.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	assertPolicyDenied(t, err)
	// 목록 권한이 없으면 없는 키도 403 이다
	assertPolicyDenied(t, getObjectErr(alt, bucket, "not-exist", ""))
	// 정책에 없는 주체
	assertPolicyDenied(t, getObjectErr(freshAnonymousClient(s), bucket, key, ""))
}

// 명시적 Deny 는 Allow 보다 우선한다
func TestBucketPolicyDenyOverridesAllow(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 32)
	for _, key := range []string{"public/a", "private/a"} {
		put(t, s, bucket, key, key, nil)
	}
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", nil),
		effectStatement(s, "Deny", "s3:GetObject", bucketARN(bucket)+"/private/*", nil),
	)
	alt := s3Client(s.cfg, s.cfg.Alt)
	assertClientObjectBody(t, alt, bucket, "public/a", "public/a")
	assertPolicyDenied(t, getObjectErr(alt, bucket, "private/a", ""))
	// Deny 의 주체가 아닌 소유자는 읽을 수 있다
	assertClientObjectBody(t, s3Client(s.cfg, s.cfg.Main), bucket, "private/a", "private/a")
}

// 명시적 Deny 는 버킷 소유자에게도 적용된다
func TestBucketPolicyDenyOwner(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	ctx := context.Background()
	key := "TestBucketPolicyDenyOwner"
	bucket := s.bucket(t, 33)
	put(t, s, bucket, key, "content", nil)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Deny", "s3:GetObject", bucketARN(bucket)+"/*", map[string]any{"Principal": "*"}))
	// 명시적 Deny 는 버킷 소유자에게도 적용된다
	owner := s3Client(s.cfg, s.cfg.Main)
	assertPolicyDenied(t, getObjectErr(owner, bucket, key, ""))
	_, err := owner.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	assertS3Status(t, err, 403)
	_, err = owner.CopyObject(ctx, &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String("copy"), CopySource: copySource(bucket, key, "")})
	assertPolicyDenied(t, err)
	// 거부하지 않은 액션은 그대로 된다
	if err := putObjectErr(owner, bucket, "new", "x", nil); err != nil {
		t.Fatal(err)
	}
	assertEmptyObjectTagging(t, owner, bucket, key)
}

// NotAction 을 쓴 Deny 는 적지 않은 액션을 모두 거부한다
func TestBucketPolicyNotActionDeny(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "TestBucketPolicyNotActionDeny"
	bucket := s.bucket(t, 34)
	put(t, s, bucket, key, "content", nil)
	resources := []string{bucketARN(bucket), bucketARN(bucket) + "/*"}
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:*", resources, nil),
		// GetObject, ListBucket 이 아닌 모든 액션을 거부
		effectStatement(s, "Deny", nil, resources, map[string]any{"NotAction": []string{"s3:GetObject", "s3:ListBucket"}}),
	)
	alt := s3Client(s.cfg, s.cfg.Alt)
	assertClientObjectBody(t, alt, bucket, key, "content")
	assertListV2KeyCount(t, alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)}, 1)
	assertPolicyDenied(t, putObjectErr(alt, bucket, "new", "x", nil))
	_, err := alt.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	assertPolicyDenied(t, err)
	_, err = alt.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	assertPolicyDenied(t, err)
}

// NotAction 을 쓴 Allow 는 적지 않은 액션을 모두 허용한다
func TestBucketPolicyNotActionAllow(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyNotActionAllow"
	bucket := s.bucket(t, 35)
	put(t, s, bucket, key, "content", nil)
	// PutObject, DeleteObject 가 아닌 모든 오브젝트 액션을 허용
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", nil, bucketARN(bucket)+"/*", map[string]any{"NotAction": []string{"s3:PutObject", "s3:DeleteObject"}}),
	)
	alt := s3Client(s.cfg, s.cfg.Alt)
	assertClientObjectBody(t, alt, bucket, key, "content")
	assertEmptyObjectTagging(t, alt, bucket, key)
	assertPolicyDenied(t, putObjectErr(alt, bucket, "new", "x", nil))
	_, err := alt.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	assertPolicyDenied(t, err)
}

// NotResource 를 쓴 Allow 는 적지 않은 리소스만 허용한다
func TestBucketPolicyNotResourceAllow(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 36)
	for _, key := range []string{"public/a", "private/a"} {
		put(t, s, bucket, key, key, nil)
	}
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:GetObject", nil, map[string]any{"NotResource": bucketARN(bucket) + "/private/*"}),
	)
	alt := s3Client(s.cfg, s.cfg.Alt)
	assertClientObjectBody(t, alt, bucket, "public/a", "public/a")
	assertPolicyDenied(t, getObjectErr(alt, bucket, "private/a", ""))
}

// NotResource 를 쓴 Deny 는 적지 않은 리소스를 모두 거부한다
func TestBucketPolicyNotResourceDeny(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 37)
	for _, key := range []string{"public/a", "private/a"} {
		put(t, s, bucket, key, key, nil)
	}
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", nil),
		// public/ 아래가 아닌 것은 모두 거부
		effectStatement(s, "Deny", "s3:GetObject", nil, map[string]any{"NotResource": bucketARN(bucket) + "/public/*"}),
	)
	alt := s3Client(s.cfg, s.cfg.Alt)
	assertClientObjectBody(t, alt, bucket, "public/a", "public/a")
	assertPolicyDenied(t, getObjectErr(alt, bucket, "private/a", ""))
}

// NotPrincipal 은 Deny 에만 쓸 수 있고, 적지 않은 주체를 모두 거부한다
func TestBucketPolicyNotPrincipal(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyNotPrincipal"
	bucket := s.bucket(t, 38)
	put(t, s, bucket, key, "content", nil)
	resource := bucketARN(bucket) + "/*"
	notPrincipal := map[string]any{"Principal": nil, "NotPrincipal": altPrincipal(s)}
	// Allow 에는 NotPrincipal 을 쓸 수 없다
	assertMalformedPolicy(t, s, bucket, policyDocumentVersion("2012-10-17", effectStatement(s, "Allow", "s3:GetObject", resource, notPrincipal)))
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:GetObject", resource, nil),
		// 서브 사용자가 아닌 모든 주체의 GetObject 를 거부(소유자 포함)
		effectStatement(s, "Deny", "s3:GetObject", resource, notPrincipal),
	)
	assertClientObjectBody(t, s3Client(s.cfg, s.cfg.Alt), bucket, key, "content")
	assertPolicyDenied(t, getObjectErr(s3Client(s.cfg, s.cfg.Main), bucket, key, ""))
}

// 리소스의 * 와 ? 와일드카드
func TestBucketPolicyResourceWildcard(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 39)
	for _, key := range []string{"a1/file1.txt", "a1/file10.txt", "b1/file1.txt", "a1/sub/file2.txt", "a1/file1.TXT"} {
		put(t, s, bucket, key, key, nil)
	}
	// * 는 0자 이상(/ 포함), ? 는 정확히 한 글자, 대소문자를 구분한다
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/a*/file?.txt", nil))
	alt := s3Client(s.cfg, s.cfg.Alt)
	for _, key := range []string{"a1/file1.txt", "a1/sub/file2.txt"} {
		assertClientObjectBody(t, alt, bucket, key, key)
	}
	for _, key := range []string{"a1/file10.txt", "b1/file1.txt", "a1/file1.TXT"} {
		assertPolicyDenied(t, getObjectErr(alt, bucket, key, ""))
	}
}

// 액션의 * 와일드카드
func TestBucketPolicyActionWildcard(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "TestBucketPolicyActionWildcard"
	bucket := s.bucket(t, 40)
	put(t, s, bucket, key, "content", nil)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:Get*", []string{bucketARN(bucket), bucketARN(bucket) + "/*"}, nil))
	alt := s3Client(s.cfg, s.cfg.Alt)
	assertClientObjectBody(t, alt, bucket, key, "content")
	acl, err := alt.GetObjectAcl(ctx, &s3.GetObjectAclInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if len(acl.Grants) != 1 {
		t.Fatalf("grants = %d, want 1", len(acl.Grants))
	}
	assertEmptyObjectTagging(t, alt, bucket, key)
	versioning, err := alt.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if versioning.Status != "" {
		t.Fatalf("versioning status = %q, want empty", versioning.Status)
	}
	if _, err := alt.GetBucketLocation(ctx, &s3.GetBucketLocationInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	if _, err := alt.GetBucketAcl(ctx, &s3.GetBucketAclInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	// Get 으로 시작하지 않는 액션
	assertPolicyDenied(t, listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)}))
	assertPolicyDenied(t, putObjectErr(alt, bucket, "new", "x", nil))
}

// 액션 이름은 대소문자를 구분하지 않는다
func TestBucketPolicyActionCaseInsensitive(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyActionCaseInsensitive"
	bucket := s.bucket(t, 41)
	put(t, s, bucket, key, "content", nil)
	// 액션 이름은 대소문자를 구분하지 않는다
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:getobject", bucketARN(bucket)+"/*", nil))
	assertClientObjectBody(t, s3Client(s.cfg, s.cfg.Alt), bucket, key, "content")
}

// ListBucket 은 버킷 리소스에 걸고, 목록 조회만 허용한다
func TestBucketPolicyListBucketResource(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "TestBucketPolicyListBucketResource"
	bucket := s.bucket(t, 42)
	put(t, s, bucket, key, "content", nil)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:ListBucket", bucketARN(bucket), nil))
	alt := s3Client(s.cfg, s.cfg.Alt)
	assertListV2KeyCount(t, alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)}, 1)
	listed, err := alt.ListObjects(ctx, &s3.ListObjectsInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Contents) != 1 {
		t.Fatalf("object count=%d, want 1", len(listed.Contents))
	}
	if _, err := alt.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	// ListBucket 만으로는 읽을 수 없고, 버전·멀티파트 목록은 다른 액션이다
	assertPolicyDenied(t, getObjectErr(alt, bucket, key, ""))
	_, err = alt.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket)})
	assertPolicyDenied(t, err)
	_, err = alt.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: aws.String(bucket)})
	assertPolicyDenied(t, err)
	// 목록 권한이 있으면 없는 키는 404 다
	assertS3Error(t, getObjectErr(alt, bucket, "not-exist", ""), 404, "NoSuchKey")
}

// s3:prefix 조건으로 목록 조회 범위를 제한한다
func TestBucketPolicyListPrefixCondition(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 43)
	for _, key := range []string{"public/a", "private/a"} {
		put(t, s, bucket, key, key, nil)
	}
	condition := map[string]any{"StringEquals": map[string]any{"s3:prefix": "public/"}}
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:ListBucket", bucketARN(bucket), map[string]any{"Condition": condition}))
	alt := s3Client(s.cfg, s.cfg.Alt)
	assertListV2KeyCount(t, alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("public/")}, 1)
	listed, err := alt.ListObjects(context.Background(), &s3.ListObjectsInput{Bucket: aws.String(bucket), Prefix: aws.String("public/")})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Contents) != 1 {
		t.Fatalf("object count=%d, want 1", len(listed.Contents))
	}
	assertPolicyDenied(t, listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)}))
	assertPolicyDenied(t, listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("public/a")}))
	assertPolicyDenied(t, listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("private/")}))
}

// 조건 연산자가 여럿이면 모두 맞아야 한다
func TestBucketPolicyListConditionKeys(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 44)
	for _, key := range []string{"public/a", "private/a"} {
		put(t, s, bucket, key, key, nil)
	}
	// 조건 연산자가 여럿이면 모두 맞아야 한다
	condition := map[string]any{
		"StringLike":            map[string]any{"s3:prefix": "public/*"},
		"StringEquals":          map[string]any{"s3:delimiter": "/"},
		"NumericLessThanEquals": map[string]any{"s3:max-keys": "10"},
	}
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:ListBucket", bucketARN(bucket), map[string]any{"Condition": condition}))
	alt := s3Client(s.cfg, s.cfg.Alt)
	assertListV2KeyCount(t, alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("public/"), Delimiter: aws.String("/"), MaxKeys: aws.Int32(10)}, 1)
	assertPolicyDenied(t, listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("public/"), MaxKeys: aws.Int32(10)}))
	assertPolicyDenied(t, listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("public/"), Delimiter: aws.String("/"), MaxKeys: aws.Int32(11)}))
	assertPolicyDenied(t, listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("public/"), Delimiter: aws.String("/")}))
	assertPolicyDenied(t, listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("private/"), Delimiter: aws.String("/"), MaxKeys: aws.Int32(10)}))
}

// s3:prefix 조건을 건 Deny 는 요청의 prefix 값만 본다
func TestBucketPolicyListDenyPrefix(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 45)
	for _, key := range []string{"public/a", "private/a"} {
		put(t, s, bucket, key, key, nil)
	}
	resource := bucketARN(bucket)
	condition := map[string]any{"StringLike": map[string]any{"s3:prefix": "private/*"}}
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:ListBucket", resource, nil),
		effectStatement(s, "Deny", "s3:ListBucket", resource, map[string]any{"Condition": condition}),
	)
	alt := s3Client(s.cfg, s.cfg.Alt)
	assertPolicyDenied(t, listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("private/")}))
	// 조건은 요청의 prefix 값만 본다. 응답에 private/ 아래 키가 들어 있어도 막지 않는다
	assertListV2KeyCount(t, alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)}, 2)
	assertListV2KeyCount(t, alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("priv")}, 1)
}

// s3:max-keys 조건으로 목록 조회 크기를 제한한다
func TestBucketPolicyListMaxKeys(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 46)
	put(t, s, bucket, "a", "a", nil)
	condition := map[string]any{"NumericLessThanEquals": map[string]any{"s3:max-keys": "10"}}
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:ListBucket", bucketARN(bucket), map[string]any{"Condition": condition}))
	alt := s3Client(s.cfg, s.cfg.Alt)
	assertListV2KeyCount(t, alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), MaxKeys: aws.Int32(10)}, 1)
	listed, err := alt.ListObjects(context.Background(), &s3.ListObjectsInput{Bucket: aws.String(bucket), MaxKeys: aws.Int32(5)})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Contents) != 1 {
		t.Fatalf("object count=%d, want 1", len(listed.Contents))
	}
	assertPolicyDenied(t, listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), MaxKeys: aws.Int32(11)}))
	// max-keys 를 보내지 않으면 조건 키가 없어 맞지 않는다
	assertPolicyDenied(t, listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)}))
}

// aws:SecureTransport 조건으로 http 요청을 거부한다
func TestBucketPolicySecureTransport(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	key := "TestBucketPolicySecureTransport"
	bucket := s.bucket(t, 47)
	put(t, s, bucket, key, "content", nil)
	condition := map[string]any{"Bool": map[string]any{"aws:SecureTransport": "false"}}
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Deny", "s3:GetObject", bucketARN(bucket)+"/*", map[string]any{"Principal": "*", "Condition": condition}),
	)
	httpClient := sseCHTTPClient(s)
	httpsClient := policyHTTPSClient(s)
	assertClientObjectBody(t, httpsClient, bucket, key, "content")
	assertPolicyDenied(t, getObjectErr(httpClient, bucket, key, ""))
	// 거부한 액션이 아니면 http 로도 된다
	if err := putObjectErr(httpClient, bucket, "new", "x", nil); err != nil {
		t.Fatal(err)
	}
}

// aws:SourceIp 조건(IpAddress, NotIpAddress)
func TestBucketPolicySourceIp(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicySourceIp"
	// (조건, 서브 사용자의 GetObject 가 되는지). 192.0.2.0/24 는 문서용 대역이라 요청 주소가 될 수 없다
	cases := []struct {
		condition map[string]any
		allowed   bool
	}{
		{map[string]any{"IpAddress": map[string]any{"aws:SourceIp": "0.0.0.0/0"}}, true},
		{map[string]any{"IpAddress": map[string]any{"aws:SourceIp": "192.0.2.0/24"}}, false},
		{map[string]any{"NotIpAddress": map[string]any{"aws:SourceIp": "192.0.2.0/24"}}, true},
		{map[string]any{"NotIpAddress": map[string]any{"aws:SourceIp": "0.0.0.0/0"}}, false},
		{map[string]any{"IpAddress": map[string]any{"aws:SourceIp": []string{"192.0.2.0/24", "0.0.0.0/0"}}}, true},
	}
	for _, c := range cases {
		bucket := s.bucket(t, 48)
		put(t, s, bucket, key, "content", nil)
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", map[string]any{"Condition": c.condition}))
		alt := s3Client(s.cfg, s.cfg.Alt)
		if c.allowed {
			assertClientObjectBody(t, alt, bucket, key, "content")
		} else {
			assertPolicyDenied(t, getObjectErr(alt, bucket, key, ""))
		}
	}

	bucket := s.bucket(t, 48)
	condition := map[string]any{"IpAddress": map[string]any{"aws:SourceIp": "not-an-ip"}}
	assertMalformedPolicy(t, s, bucket, policyDocumentVersion("2012-10-17", effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", map[string]any{"Condition": condition})))
}

// 암호화 헤더가 AES256 이 아닌 업로드를 거부한다
func TestBucketPolicyDenyUnencryptedPut(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	ctx := context.Background()
	key := "TestBucketPolicyDenyUnencryptedPut"
	bucket := s.bucket(t, 49)
	condition := map[string]any{"StringNotEquals": map[string]any{"s3:x-amz-server-side-encryption": "AES256"}}
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Deny", "s3:PutObject", bucketARN(bucket)+"/*", map[string]any{"Principal": "*", "Condition": condition}),
	)
	owner := s3Client(s.cfg, s.cfg.Main)
	source := copySource(bucket, key, "")
	aes256 := func(input *s3.PutObjectInput) { input.ServerSideEncryption = types.ServerSideEncryptionAes256 }
	// 헤더가 없으면 값이 AES256 이 아닌 것으로 본다
	assertPolicyDenied(t, putObjectErr(owner, bucket, key, "content", nil))
	if err := putObjectErr(owner, bucket, key, "content", aes256); err != nil {
		t.Fatal(err)
	}
	// 멀티파트 시작과 복사도 PutObject 액션이다
	_, err := owner.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String("multi")})
	assertPolicyDenied(t, err)
	_, err = owner.CopyObject(ctx, &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String("copy"), CopySource: source})
	assertPolicyDenied(t, err)
	if _, err := owner.CopyObject(ctx, &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String("copy"), CopySource: source, ServerSideEncryption: types.ServerSideEncryptionAes256}); err != nil {
		t.Fatal(err)
	}
	assertClientObjectBody(t, owner, bucket, "copy", "content")
}

// Null 조건으로 암호화 헤더가 없는 업로드를 거부한다
func TestBucketPolicyNullCondition(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	key := "TestBucketPolicyNullCondition"
	bucket := s.bucket(t, 50)
	// 암호화 헤더가 없는(Null) 업로드를 거부
	condition := map[string]any{"Null": map[string]any{"s3:x-amz-server-side-encryption": "true"}}
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Deny", "s3:PutObject", bucketARN(bucket)+"/*", map[string]any{"Principal": "*", "Condition": condition}),
	)
	owner := s3Client(s.cfg, s.cfg.Main)
	assertPolicyDenied(t, putObjectErr(owner, bucket, key, "content", nil))
	if err := putObjectErr(owner, bucket, key, "content", func(input *s3.PutObjectInput) { input.ServerSideEncryption = types.ServerSideEncryptionAes256 }); err != nil {
		t.Fatal(err)
	}
	head, err := owner.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if head.ServerSideEncryption != types.ServerSideEncryptionAes256 {
		t.Fatalf("ServerSideEncryption = %q, want AES256", head.ServerSideEncryption)
	}
}

// 버전을 지정한 조회는 s3:GetObjectVersion 이 필요하다
func TestBucketPolicyGetObjectVersionAction(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyGetObjectVersionAction"
	bucket := s.bucket(t, 51)
	enableVersioning(t, s, bucket)
	version1 := aws.ToString(put(t, s, bucket, key, "1", nil).VersionId)
	version2 := aws.ToString(put(t, s, bucket, key, "2", nil).VersionId)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", nil))
	alt := s3Client(s.cfg, s.cfg.Alt)
	assertClientObjectBody(t, alt, bucket, key, "2")
	// 버전을 지정한 조회는 s3:GetObjectVersion 이 필요하다(최신 버전이어도)
	for _, versionID := range []string{version1, version2} {
		assertPolicyDenied(t, getObjectErr(alt, bucket, key, versionID))
	}
	_, err := alt.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(version1)})
	assertS3Status(t, err, 403)
}

// s3:VersionId 조건으로 특정 버전만 허용한다
func TestBucketPolicyVersionIdCondition(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyVersionIdCondition"
	bucket := s.bucket(t, 52)
	enableVersioning(t, s, bucket)
	version1 := aws.ToString(put(t, s, bucket, key, "1", nil).VersionId)
	version2 := aws.ToString(put(t, s, bucket, key, "2", nil).VersionId)
	condition := map[string]any{"StringEquals": map[string]any{"s3:VersionId": version1}}
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObjectVersion", bucketARN(bucket)+"/*", map[string]any{"Condition": condition}))
	alt := s3Client(s.cfg, s.cfg.Alt)
	if _, body := getObjectBody(t, alt, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(version1)}); body != "1" {
		t.Fatalf("body = %q, want %q", body, "1")
	}
	assertPolicyDenied(t, getObjectErr(alt, bucket, key, version2))
	// 버전을 지정하지 않은 조회는 s3:GetObject 가 필요하다
	assertPolicyDenied(t, getObjectErr(alt, bucket, key, ""))
}

// 버전을 지정한 삭제는 s3:DeleteObjectVersion 이 필요하다
func TestBucketPolicyDeleteObjectVersionAction(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "TestBucketPolicyDeleteObjectVersionAction"
	bucket := s.bucket(t, 53)
	enableVersioning(t, s, bucket)
	versionID := aws.ToString(put(t, s, bucket, key, "1", nil).VersionId)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:DeleteObject", bucketARN(bucket)+"/*", nil))
	alt := s3Client(s.cfg, s.cfg.Alt)
	// 버전을 지정한 삭제는 s3:DeleteObjectVersion 이 필요하다
	_, err := alt.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID)})
	assertPolicyDenied(t, err)
	response, err := alt.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(bucket), Delete: &types.Delete{Objects: []types.ObjectIdentifier{{Key: aws.String(key), VersionId: aws.String(versionID)}}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Deleted) != 0 || len(response.Errors) == 0 || aws.ToString(response.Errors[0].Code) != "AccessDenied" {
		t.Fatalf("deleted=%v errors=%v, want AccessDenied error only", response.Deleted, response.Errors)
	}
	// 버전을 지정하지 않은 삭제(삭제 마커)는 된다
	deleted, err := alt.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if !aws.ToBool(deleted.DeleteMarker) {
		t.Fatal("DeleteMarker = false, want true")
	}
	if _, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID)}); body != "1" {
		t.Fatalf("body = %q, want %q", body, "1")
	}
}

// s3:RequestObjectTagKeys 조건으로 요청의 태그 키를 제한한다
func TestBucketPolicyRequestObjectTagKeys(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := ownershipBucket(t, s, types.ObjectOwnershipBucketOwnerEnforced, 54)
	// 요청의 태그 키가 모두 project, team 안에 있어야 한다
	condition := map[string]any{"ForAllValues:StringEquals": map[string]any{"s3:RequestObjectTagKeys": []string{"project", "team"}}}
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", []string{"s3:PutObject", "s3:PutObjectTagging"}, bucketARN(bucket)+"/*", map[string]any{"Condition": condition}),
	)
	alt := s3Client(s.cfg, s.cfg.Alt)
	if err := putObjectErr(alt, bucket, "allowed", "x", func(input *s3.PutObjectInput) { input.Tagging = aws.String("project=a") }); err != nil {
		t.Fatal(err)
	}
	// 태그가 없으면 ForAllValues 는 참이다
	if err := putObjectErr(alt, bucket, "no-tag", "x", nil); err != nil {
		t.Fatal(err)
	}
	assertPolicyDenied(t, putObjectErr(alt, bucket, "denied", "x", func(input *s3.PutObjectInput) { input.Tagging = aws.String("project=a&owner=b") }))
	tagging, err := s.client.GetObjectTagging(context.Background(), &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String("allowed")})
	if err != nil {
		t.Fatal(err)
	}
	if len(tagging.TagSet) != 1 || aws.ToString(tagging.TagSet[0].Key) != "project" || aws.ToString(tagging.TagSet[0].Value) != "a" {
		t.Fatalf("TagSet = %v, want [project=a]", tagging.TagSet)
	}
}

// PutObject 액션이 허용하는 범위
func TestBucketPolicyPutObjectAction(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "TestBucketPolicyPutObjectAction"
	bucket := ownershipBucket(t, s, types.ObjectOwnershipBucketOwnerEnforced, 55)
	put(t, s, bucket, key, "content", nil)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:PutObject", bucketARN(bucket)+"/*", nil))
	alt := s3Client(s.cfg, s.cfg.Alt)
	if err := putObjectErr(alt, bucket, "new", "x", nil); err != nil {
		t.Fatal(err)
	}
	// 멀티파트 시작·파트 업로드는 PutObject 로, 시작한 사용자는 파트 목록·중단도 할 수 있다
	upload, err := alt.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String("multi")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := alt.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(bucket), Key: aws.String("multi"), UploadId: upload.UploadId, PartNumber: aws.Int32(1), Body: strings.NewReader("x")}); err != nil {
		t.Fatal(err)
	}
	parts, err := alt.ListParts(ctx, &s3.ListPartsInput{Bucket: aws.String(bucket), Key: aws.String("multi"), UploadId: upload.UploadId})
	if err != nil {
		t.Fatal(err)
	}
	if len(parts.Parts) != 1 {
		t.Fatalf("parts = %d, want 1", len(parts.Parts))
	}
	if _, err := alt.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String("multi"), UploadId: upload.UploadId}); err != nil {
		t.Fatal(err)
	}

	// 태그를 붙이려면 PutObjectTagging, 복사하려면 원본의 GetObject 가 필요하다
	assertPolicyDenied(t, putObjectErr(alt, bucket, "tagged", "x", func(input *s3.PutObjectInput) { input.Tagging = aws.String("a=b") }))
	_, err = alt.CopyObject(ctx, &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String("copy"), CopySource: copySource(bucket, key, "")})
	assertPolicyDenied(t, err)
	_, err = alt.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: aws.String(bucket)})
	assertPolicyDenied(t, err)
	assertPolicyDenied(t, getObjectErr(alt, bucket, "new", ""))
	_, err = alt.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String("new")})
	assertPolicyDenied(t, err)
}

// 멀티파트 목록 액션(ListMultipartUploadParts, ListBucketMultipartUploads)
func TestBucketPolicyMultipartListActions(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "TestBucketPolicyMultipartListActions"
	bucket := s.bucket(t, 56)
	upload, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.client.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: upload.UploadId, PartNumber: aws.Int32(1), Body: strings.NewReader("x")}); err != nil {
		t.Fatal(err)
	}
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", []string{"s3:ListMultipartUploadParts", "s3:ListBucketMultipartUploads"}, []string{bucketARN(bucket), bucketARN(bucket) + "/*"}, nil),
	)
	alt := s3Client(s.cfg, s.cfg.Alt)
	parts, err := alt.ListParts(ctx, &s3.ListPartsInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: upload.UploadId})
	if err != nil {
		t.Fatal(err)
	}
	if len(parts.Parts) != 1 {
		t.Fatalf("parts = %d, want 1", len(parts.Parts))
	}
	uploads, err := alt.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if len(uploads.Uploads) != 1 {
		t.Fatalf("uploads = %d, want 1", len(uploads.Uploads))
	}
	_, err = alt.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: upload.UploadId})
	assertPolicyDenied(t, err)
	_, err = alt.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: upload.UploadId, PartNumber: aws.Int32(2), Body: strings.NewReader("x")})
	assertPolicyDenied(t, err)
}

// 버킷 설정 액션. 설정 삭제는 Put 액션으로 판정한다
func TestBucketPolicyBucketConfigActions(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	bucket := s.bucket(t, 57)
	actions := []string{
		"s3:GetBucketVersioning",
		"s3:GetBucketTagging",
		"s3:PutBucketTagging",
		"s3:GetBucketCORS",
		"s3:PutBucketCORS",
		"s3:GetBucketAcl",
		"s3:GetBucketLocation",
		"s3:ListBucketVersions",
	}
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", actions, bucketARN(bucket), nil))
	alt := s3Client(s.cfg, s.cfg.Alt)
	versioning, err := alt.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if versioning.Status != "" {
		t.Fatalf("versioning status = %q, want empty", versioning.Status)
	}
	if _, err := alt.GetBucketAcl(ctx, &s3.GetBucketAclInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	if _, err := alt.GetBucketLocation(ctx, &s3.GetBucketLocationInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	versions, err := alt.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if len(versions.Versions) != 0 {
		t.Fatalf("versions = %d, want 0", len(versions.Versions))
	}
	// 권한은 있고 설정이 없으면 403 이 아니라 404 다
	_, err = alt.GetBucketTagging(ctx, &s3.GetBucketTaggingInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchTagSet")
	_, err = alt.GetBucketCors(ctx, &s3.GetBucketCorsInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchCORSConfiguration")
	// 설정 삭제는 Put 액션으로 판정한다
	if _, err := alt.PutBucketTagging(ctx, &s3.PutBucketTaggingInput{Bucket: aws.String(bucket), Tagging: &types.Tagging{TagSet: []types.Tag{{Key: aws.String("a"), Value: aws.String("b")}}}}); err != nil {
		t.Fatal(err)
	}
	tagging, err := s.client.GetBucketTagging(ctx, &s3.GetBucketTaggingInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if len(tagging.TagSet) != 1 || aws.ToString(tagging.TagSet[0].Key) != "a" || aws.ToString(tagging.TagSet[0].Value) != "b" {
		t.Fatalf("TagSet = %v, want [a=b]", tagging.TagSet)
	}
	if _, err := alt.DeleteBucketTagging(ctx, &s3.DeleteBucketTaggingInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	cors := &types.CORSConfiguration{CORSRules: []types.CORSRule{{AllowedMethods: []string{"GET"}, AllowedOrigins: []string{"*"}}}}
	if _, err := alt.PutBucketCors(ctx, &s3.PutBucketCorsInput{Bucket: aws.String(bucket), CORSConfiguration: cors}); err != nil {
		t.Fatal(err)
	}
	if _, err := alt.DeleteBucketCors(ctx, &s3.DeleteBucketCorsInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}

	// 허용하지 않은 액션
	assertPolicyDenied(t, listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)}))
	_, err = alt.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: aws.String(bucket), VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}})
	assertPolicyDenied(t, err)
	_, err = alt.GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{Bucket: aws.String(bucket)})
	assertPolicyDenied(t, err)
	_, err = alt.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)})
	assertPolicyDenied(t, err)
}

// 정책 문서의 여러 형식(Statement 객체, Version 생략, Id·Sid, 주체 여럿)
func TestBucketPolicyStatementForms(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "TestBucketPolicyStatementForms"
	bucket := s.bucket(t, 58)
	put(t, s, bucket, key, "content", nil)
	resource := bucketARN(bucket) + "/*"
	statement := effectStatement(s, "Allow", "s3:GetObject", resource, nil)
	marshal := func(document map[string]any) string {
		data, _ := json.Marshal(document)
		return string(data)
	}
	type policyDocument struct {
		Version   string
		Id        string
		Statement []map[string]any
	}
	getPolicy := func() policyDocument {
		t.Helper()
		out, err := s.client.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
		if err != nil {
			t.Fatal(err)
		}
		var document policyDocument
		if err := json.Unmarshal([]byte(aws.ToString(out.Policy)), &document); err != nil {
			t.Fatalf("policy JSON: %v: %s", err, aws.ToString(out.Policy))
		}
		return document
	}

	// Statement 는 배열이 아니라 객체 하나여도 된다
	putPolicyDocument(t, s, bucket, marshal(map[string]any{"Version": "2012-10-17", "Statement": statement}))
	assertClientObjectBody(t, s3Client(s.cfg, s.cfg.Alt), bucket, key, "content")

	// Version 을 빼면 2008-10-17 로 저장된다
	putPolicyDocument(t, s, bucket, marshal(map[string]any{"Statement": []any{statement}}))
	if got := getPolicy().Version; got != "2008-10-17" {
		t.Fatalf("Version = %q, want 2008-10-17", got)
	}
	putPolicyDocument(t, s, bucket, policyDocumentVersion("2008-10-17", statement))

	// Id 와 Sid 는 그대로 돌려준다. Sid 가 겹쳐도 받는다
	putPolicyDocument(t, s, bucket, marshal(map[string]any{
		"Version": "2012-10-17",
		"Id":      "policy-id",
		"Statement": []any{
			effectStatement(s, "Allow", "s3:GetObject", resource, map[string]any{"Sid": "same"}),
			effectStatement(s, "Allow", "s3:GetObjectTagging", resource, map[string]any{"Sid": "same"}),
		},
	}))
	actual := getPolicy()
	if actual.Id != "policy-id" {
		t.Fatalf("Id = %q, want policy-id", actual.Id)
	}
	var sids, actions []any
	for _, item := range actual.Statement {
		sids = append(sids, item["Sid"])
		actions = append(actions, item["Action"])
	}
	if !reflect.DeepEqual(sids, []any{"same", "same"}) {
		t.Fatalf("Sid = %v, want [same same]", sids)
	}
	if !reflect.DeepEqual(actions, []any{"s3:GetObject", "s3:GetObjectTagging"}) {
		t.Fatalf("Action = %v, want [s3:GetObject s3:GetObjectTagging]", actions)
	}

	// 주체를 여럿 적을 수 있다
	principal := map[string]any{"CanonicalUser": []string{s.cfg.Alt.ID, s.cfg.Main.ID}}
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", resource, map[string]any{"Principal": principal}))
	assertClientObjectBody(t, s3Client(s.cfg, s.cfg.Alt), bucket, key, "content")
}

// 항목을 잘못 쓴 문장은 거부된다
func TestBucketPolicyInvalidStatement(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 59)
	resource := bucketARN(bucket) + "/*"
	invalidStatements := []map[string]any{
		// 같은 뜻의 항목을 함께 쓴다
		effectStatement(s, "Allow", "s3:GetObject", resource, map[string]any{"NotAction": "s3:PutObject"}),
		effectStatement(s, "Allow", "s3:GetObject", resource, map[string]any{"NotResource": bucketARN(bucket) + "/a/*"}),
		effectStatement(s, "Deny", "s3:GetObject", resource, map[string]any{"NotPrincipal": altPrincipal(s)}),
		// 필수 항목 누락
		effectStatement(s, "Allow", nil, resource, nil),
		effectStatement(s, "Allow", "s3:GetObject", resource, map[string]any{"Effect": nil}),
		{},
		// 값이 잘못됐다
		effectStatement(s, "Allow", "s3:GetObject", resource, map[string]any{"Unknown": "value"}),
		effectStatement(s, "Allow", []string{}, resource, nil),
		effectStatement(s, "Allow", "ec2:RunInstances", resource, nil),
		effectStatement(s, "Allow", "s3:GetObject", "*", nil),
		effectStatement(s, "Allow", "s3:GetObject", resource, map[string]any{"Principal": map[string]any{"CanonicalUser": strings.Repeat("0", 64)}}),
	}
	for _, statement := range invalidStatements {
		assertMalformedPolicy(t, s, bucket, policyDocumentVersion("2012-10-17", statement))
	}
	// 최상위가 객체가 아니다
	assertMalformedPolicy(t, s, bucket, "[]")
	_, err := s.client.GetBucketPolicy(context.Background(), &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucketPolicy")
}

// 정책을 지우면 허용했던 권한이 사라진다
func TestBucketPolicyDeleteRevokes(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyDeleteRevokes"
	bucket := s.bucket(t, 60)
	put(t, s, bucket, key, "content", nil)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", nil))
	assertClientObjectBody(t, s3Client(s.cfg, s.cfg.Alt), bucket, key, "content")

	if _, err := s.client.DeleteBucketPolicy(context.Background(), &s3.DeleteBucketPolicyInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	assertPolicyDenied(t, getObjectErr(s3Client(s.cfg, s.cfg.Alt), bucket, key, ""))
}

// 다른 사용자가 올린 오브젝트도 버킷 소유자의 것이다
func TestBucketPolicyOtherUserWrite(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyOtherUserWrite"
	bucket := ownershipBucket(t, s, types.ObjectOwnershipBucketOwnerEnforced, 61)
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", []string{"s3:PutObject", "s3:GetObject", "s3:DeleteObject"}, bucketARN(bucket)+"/*", nil),
	)
	alt := s3Client(s.cfg, s.cfg.Alt)
	if err := putObjectErr(alt, bucket, key, "content", nil); err != nil {
		t.Fatal(err)
	}
	// 다른 사용자가 올린 오브젝트도 버킷 소유자의 것이다
	assertObjectBody(t, s, bucket, key, "content")
	assertClientObjectBody(t, alt, bucket, key, "content")
	response, err := alt.DeleteObjects(context.Background(), &s3.DeleteObjectsInput{Bucket: aws.String(bucket), Delete: &types.Delete{Objects: deleteIdentifiers([]string{key, "not-exist"})}})
	if err != nil {
		t.Fatal(err)
	}
	deleted := map[string]bool{}
	for _, item := range response.Deleted {
		deleted[aws.ToString(item.Key)] = true
	}
	if len(response.Deleted) != 2 || !deleted[key] || !deleted["not-exist"] || len(response.Errors) != 0 {
		t.Fatalf("deleted=%v errors=%v", response.Deleted, response.Errors)
	}
	assertS3Error(t, getObjectErr(s.client, bucket, key, ""), 404, "NoSuchKey")
}

// 익명 사용자에게 접두사 아래만 읽기를 허용한다
func TestBucketPolicyAnonymousPrefix(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 62)
	for _, key := range []string{"public/a", "private/a"} {
		put(t, s, bucket, key, key, nil)
	}
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/public/*", map[string]any{"Principal": "*"}))
	assertPolicyIsPublic(t, s, bucket, true)

	public := freshAnonymousClient(s)
	assertClientObjectBody(t, public, bucket, "public/a", "public/a")
	assertPolicyDenied(t, getObjectErr(public, bucket, "private/a", ""))
	assertPolicyDenied(t, putObjectErr(public, bucket, "public/b", "x", nil))
	assertPolicyDenied(t, listV2Err(public, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)}))
}

// 주체 형식 (AWS 실측 기준)
// AWS 의 계정 ID 자리에 KSAN 은 사용자 ID 를 쓴다(s.owner(), s.wrongOwner()).

func rootArnOf(accountID string) string {
	return "arn:aws:iam::" + accountID + ":root"
}

// 서브 사용자를 계정 ID 로 적은 주체
func altAccountPrincipal(s *suite) map[string]any {
	return map[string]any{"AWS": aws.ToString(s.wrongOwner())}
}

// 저장된 정책에서 index 번째 문장의 주체
func storedPrincipal(t *testing.T, s *suite, bucket string, index int) any {
	t.Helper()
	out, err := s.client.GetBucketPolicy(context.Background(), &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	var policy struct {
		Statement []map[string]any
	}
	if err := json.Unmarshal([]byte(aws.ToString(out.Policy)), &policy); err != nil {
		t.Fatalf("policy %s: %v", aws.ToString(out.Policy), err)
	}
	if index >= len(policy.Statement) {
		t.Fatalf("policy %s: statement %d not found", aws.ToString(out.Policy), index)
	}
	return policy.Statement[index]["Principal"]
}

// 저장된 index 번째 문장의 주체가 want 와 같은지 JSON 으로 비교한다.
func assertStoredPrincipal(t *testing.T, s *suite, bucket string, index int, want any) {
	t.Helper()
	gotJSON, _ := json.Marshal(storedPrincipal(t, s, bucket, index))
	wantJSON, _ := json.Marshal(want)
	if !equalJSONPolicy(string(gotJSON), string(wantJSON)) {
		t.Fatalf("stored principal = %s, want %s", gotJSON, wantJSON)
	}
}

// 계정 ID 로 적은 주체는 그 계정에 허용되고, root ARN 으로 바뀌어 저장된다
func TestBucketPolicyPrincipalAccountId(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyPrincipalAccountId"
	bucket := s.bucket(t, 63)
	put(t, s, bucket, key, "content", nil)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", map[string]any{"Principal": altAccountPrincipal(s)}))

	assertClientObjectBody(t, s3Client(s.cfg, s.cfg.Alt), bucket, key, "content")
	assertPolicyDenied(t, getObjectErr(freshAnonymousClient(s), bucket, key, ""))
	// 계정 ID 는 root ARN 으로 바뀌어 저장된다
	assertStoredPrincipal(t, s, bucket, 0, map[string]any{"AWS": rootArnOf(aws.ToString(s.wrongOwner()))})
}

// root ARN 으로 적은 주체는 그 계정에 적용되고, 그대로 저장된다
func TestBucketPolicyPrincipalRootArn(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 64)
	for _, key := range []string{"public/a", "private/a"} {
		put(t, s, bucket, key, key, nil)
	}
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", map[string]any{"Principal": map[string]any{"AWS": rootArnOf(aws.ToString(s.wrongOwner()))}}),
		// 소유자 계정도 root ARN 으로 거부할 수 있다
		effectStatement(s, "Deny", "s3:GetObject", bucketARN(bucket)+"/private/*", map[string]any{"Principal": map[string]any{"AWS": rootArnOf(aws.ToString(s.owner()))}}),
	)

	alt := s3Client(s.cfg, s.cfg.Alt)
	assertClientObjectBody(t, alt, bucket, "public/a", "public/a")
	assertClientObjectBody(t, alt, bucket, "private/a", "private/a")
	owner := s3Client(s.cfg, s.cfg.Main)
	assertClientObjectBody(t, owner, bucket, "public/a", "public/a")
	assertPolicyDenied(t, getObjectErr(owner, bucket, "private/a", ""))
	// root ARN 은 그대로 저장된다
	assertStoredPrincipal(t, s, bucket, 0, map[string]any{"AWS": rootArnOf(aws.ToString(s.wrongOwner()))})
}

// CanonicalUser 로 적은 주체는 계정의 root ARN 으로 바뀌어 저장된다
func TestBucketPolicyPrincipalCanonicalStored(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyPrincipalCanonicalStored"
	bucket := s.bucket(t, 65)
	put(t, s, bucket, key, "content", nil)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", nil))

	assertClientObjectBody(t, s3Client(s.cfg, s.cfg.Alt), bucket, key, "content")
	// CanonicalUser 는 계정의 root ARN 으로 바뀌어 저장된다
	assertStoredPrincipal(t, s, bucket, 0, map[string]any{"AWS": rootArnOf(aws.ToString(s.wrongOwner()))})
}

// 주체 "*" 와 {"AWS": "*"} 는 같은 뜻이다
func TestBucketPolicyPrincipalAnyForms(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyPrincipalAnyForms"
	for _, principal := range []any{"*", map[string]any{"AWS": "*"}} {
		bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 66)
		put(t, s, bucket, key, "content", nil)
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", map[string]any{"Principal": principal}))

		assertClientObjectBody(t, freshAnonymousClient(s), bucket, key, "content")
		assertClientObjectBody(t, s3Client(s.cfg, s.cfg.Alt), bucket, key, "content")
		assertPolicyIsPublic(t, s, bucket, true)
		assertStoredPrincipal(t, s, bucket, 0, principal)
	}
}

// 한 주체에 AWS 와 CanonicalUser 를 함께 적으면 어느 쪽이든 맞으면 된다
func TestBucketPolicyPrincipalMixed(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 67)
	for _, key := range []string{"public/a", "private/a"} {
		put(t, s, bucket, key, key, nil)
	}
	mixed := map[string]any{"AWS": []string{aws.ToString(s.owner())}, "CanonicalUser": []string{s.cfg.Alt.ID}}
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", map[string]any{"Principal": altAccountPrincipal(s)}),
		effectStatement(s, "Deny", "s3:GetObject", bucketARN(bucket)+"/private/*", map[string]any{"Principal": mixed}),
	)

	for _, reader := range []*s3.Client{s3Client(s.cfg, s.cfg.Alt), s3Client(s.cfg, s.cfg.Main)} {
		assertClientObjectBody(t, reader, bucket, "public/a", "public/a")
		assertPolicyDenied(t, getObjectErr(reader, bucket, "private/a", ""))
	}
	assertPolicyDenied(t, getObjectErr(freshAnonymousClient(s), bucket, "public/a", ""))
}

// 없는 계정, 형식이 틀린 ARN, 없는 IAM 사용자, 잘못된 주체 종류, 빈 값은 거부된다
func TestBucketPolicyPrincipalInvalid(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	bucket := s.bucket(t, 68)
	resource := bucketARN(bucket) + "/*"
	wrongOwner := aws.ToString(s.wrongOwner())
	principals := []any{
		// 없는 계정
		map[string]any{"AWS": "000000000000"},
		map[string]any{"AWS": rootArnOf("000000000000")},
		// 형식이 틀린 ARN
		map[string]any{"AWS": "arn:aws:iam::not-an-account:root"},
		map[string]any{"AWS": "arn:aws:s3:::" + bucket},
		// 없는 IAM 사용자
		map[string]any{"AWS": "arn:aws:iam::" + wrongOwner + ":user/not-exist-user"},
		// 주체 종류 이름은 대소문자를 구분한다
		map[string]any{"aws": wrongOwner},
		map[string]any{"Unknown": wrongOwner},
		// 빈 값
		"",
		map[string]any{"AWS": []string{}},
		map[string]any{},
	}
	// 모두 400 MalformedPolicy 여야 한다. 다르게 답한 주체를 모아 한 번에 보인다
	var unexpected []string
	for _, principal := range principals {
		principalJSON, _ := json.Marshal(principal)
		policy := policyDocumentVersion("2012-10-17", effectStatement(s, "Allow", "s3:GetObject", resource, map[string]any{"Principal": principal}))
		_, err := s.client.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(policy)})
		if err == nil {
			unexpected = append(unexpected, string(principalJSON)+" => 200")
			if _, err := s.client.DeleteBucketPolicy(ctx, &s3.DeleteBucketPolicyInput{Bucket: aws.String(bucket)}); err != nil {
				t.Fatal(err)
			}
			continue
		}
		var apiErr smithy.APIError
		var responseErr *smithyhttp.ResponseError
		if !errors.As(err, &apiErr) || !errors.As(err, &responseErr) {
			unexpected = append(unexpected, fmt.Sprintf("%s => %v", principalJSON, err))
			continue
		}
		if responseErr.HTTPStatusCode() != 400 || apiErr.ErrorCode() != "MalformedPolicy" {
			unexpected = append(unexpected, fmt.Sprintf("%s => %d %s", principalJSON, responseErr.HTTPStatusCode(), apiErr.ErrorCode()))
		}
	}
	if len(unexpected) != 0 {
		t.Errorf("want 400 MalformedPolicy for every principal, got:\n%s", strings.Join(unexpected, "\n"))
	}
	_, err := s.client.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucketPolicy")
}

// NotPrincipal 에 root ARN 으로 적은 계정만 Deny 에서 빠진다
func TestBucketPolicyNotPrincipalAccountId(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyNotPrincipalAccountId"
	bucket := s.bucket(t, 69)
	put(t, s, bucket, key, "content", nil)
	resource := bucketARN(bucket) + "/*"
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:GetObject", resource, map[string]any{"Principal": altAccountPrincipal(s)}),
		// 서브 사용자 계정이 아닌 모든 주체의 GetObject 를 거부(소유자 포함)
		effectStatement(s, "Deny", "s3:GetObject", resource, map[string]any{"Principal": nil, "NotPrincipal": map[string]any{"AWS": rootArnOf(aws.ToString(s.wrongOwner()))}}),
	)

	assertClientObjectBody(t, s3Client(s.cfg, s.cfg.Alt), bucket, key, "content")
	assertPolicyDenied(t, getObjectErr(s3Client(s.cfg, s.cfg.Main), bucket, key, ""))
}

// 정책 공개 판정 (AWS 실측 기준)

// Deny 만 있는 정책은 공개가 아니다
func TestBucketPolicyStatusDenyOnly(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 70)
	putPolicyStatements(t, s, bucket, denyGetObjectStatement(bucket, nil))
	assertPolicyIsPublic(t, s, bucket, false)
}

// 특정 계정·사용자에게만 허용한 정책은 공개가 아니다
func TestBucketPolicyStatusAccountPrincipal(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 71)
	resource := bucketARN(bucket) + "/*"
	principals := []any{altAccountPrincipal(s), map[string]any{"AWS": rootArnOf(aws.ToString(s.wrongOwner()))}, altPrincipal(s)}
	for _, principal := range principals {
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", resource, map[string]any{"Principal": principal}))
		assertPolicyIsPublic(t, s, bucket, false)
	}
}

// 주체가 * 여도 접근 주체를 좁히는 조건이 있으면 공개가 아니다
func TestBucketPolicyStatusRestrictingCondition(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 72)
	resource := bucketARN(bucket) + "/*"
	wrongOwner := aws.ToString(s.wrongOwner())
	conditionOf := func(operator, key, value string) map[string]any {
		return map[string]any{operator: map[string]any{key: value}}
	}
	cases := []struct {
		condition map[string]any
		public    bool
	}{
		{conditionOf("StringEquals", "aws:SourceVpc", "vpc-12345678"), false},
		{conditionOf("StringEquals", "aws:SourceVpce", "vpce-12345678"), false},
		{conditionOf("StringEquals", "aws:PrincipalAccount", wrongOwner), false},
		{conditionOf("StringEquals", "aws:SourceAccount", wrongOwner), false},
		// 요청 내용만 보는 조건은 누구나 맞출 수 있어 공개다
		{conditionOf("StringEquals", "aws:Referer", "http://example.com"), true},
		{conditionOf("StringEquals", "aws:UserAgent", "agent"), true},
		{conditionOf("Bool", "aws:SecureTransport", "true"), true},
	}
	// 판정이 다른 조건을 모아 한 번에 보인다
	var unexpected []string
	for _, c := range cases {
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", resource, map[string]any{"Principal": "*", "Condition": c.condition}))
		out, err := s.client.GetBucketPolicyStatus(context.Background(), &s3.GetBucketPolicyStatusInput{Bucket: aws.String(bucket)})
		if err != nil {
			t.Fatalf("GetBucketPolicyStatus: %v", err)
		}
		isPublic := out.PolicyStatus != nil && aws.ToBool(out.PolicyStatus.IsPublic)
		if isPublic != c.public {
			conditionJSON, _ := json.Marshal(c.condition)
			unexpected = append(unexpected, fmt.Sprintf("%s => %v", conditionJSON, isPublic))
		}
	}
	if len(unexpected) != 0 {
		t.Errorf("unexpected policy status:\n%s", strings.Join(unexpected, "\n"))
	}
}

// 공개 Allow 와 Deny 가 섞인 정책의 공개 판정
func TestBucketPolicyStatusMixed(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 73)
	resource := bucketARN(bucket) + "/*"
	// 공개 Allow 가 하나라도 있으면 Deny 가 함께 있어도 공개다
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:GetObject", resource, map[string]any{"Principal": "*"}),
		effectStatement(s, "Deny", "s3:GetObject", bucketARN(bucket)+"/private/*", map[string]any{"Principal": "*"}),
	)
	assertPolicyIsPublic(t, s, bucket, true)

	// 특정 주체 Allow 와 공개 Deny 만 있으면 공개가 아니다
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:GetObject", resource, nil),
		effectStatement(s, "Deny", "s3:GetObject", resource, map[string]any{"Principal": "*"}),
	)
	assertPolicyIsPublic(t, s, bucket, false)
}

// 조건 연산자 (AWS 실측 기준)
// 여러 경우를 한 테스트에서 확인할 때는 기대와 다른 결과를 모아 한 번에 보인다.

func policyConditionOf(operator, key string, value any) map[string]any {
	return map[string]any{operator: map[string]any{key: value}}
}

// 에러의 HTTP 상태 코드, 에러 코드, "403 AccessDenied" 꼴의 문자열을 돌려준다. S3 에러가 아니면 에러 문자열만 돌려준다.
func policyErrorLabel(err error) (int, string, string) {
	var apiErr smithy.APIError
	var responseErr *smithyhttp.ResponseError
	if !errors.As(err, &apiErr) || !errors.As(err, &responseErr) {
		return 0, "", err.Error()
	}
	return responseErr.HTTPStatusCode(), apiErr.ErrorCode(), fmt.Sprintf("%d %s", responseErr.HTTPStatusCode(), apiErr.ErrorCode())
}

// 허용을 기대한 요청이 403 AccessDenied 이면 다시 보내는 횟수와 간격(AWS 는 넣은 정책이 늦게 반영될 수 있다)
const (
	accessRetryCount = 5
	accessRetryDelay = 2 * time.Second
)

// 정책이 반영되기 전에 거부된 연결은 AWS 가 한동안 거부 판정을 유지해 재시도로 풀리지 않으므로 먼저 기다린다
func waitPolicyPropagation(s *suite) {
	if s.cfg.Endpoint() == "" {
		time.Sleep(5 * time.Second)
	}
}

// allowed 면 call 이 오류 없이 끝나야 하고, 아니면 403 AccessDenied 여야 한다. 다르면 unexpected 에 남긴다
func checkAccess(unexpected *[]string, label string, allowed bool, call func() error) {
	for attempt := 0; ; attempt++ {
		err := call()
		if err == nil {
			if !allowed {
				*unexpected = append(*unexpected, label+" => 200")
			}
			return
		}
		status, code, text := policyErrorLabel(err)
		denied := status == 403 && code == "AccessDenied"
		if allowed && denied && attempt < accessRetryCount {
			time.Sleep(accessRetryDelay)
			continue
		}
		if allowed || !denied {
			*unexpected = append(*unexpected, label+" => "+text)
		}
		return
	}
}

// 기대와 다른 결과가 있으면 한 번에 보인다
func assertNoUnexpected(t *testing.T, unexpected []string) {
	t.Helper()
	if len(unexpected) != 0 {
		t.Errorf("unexpected results:\n%s", strings.Join(unexpected, "\n"))
	}
}

// 서브 사용자에게 condition 을 붙여 ListBucket 을 허용한 새 버킷
func createListBucketWith(t *testing.T, s *suite, testID int, condition map[string]any) string {
	t.Helper()
	bucket := s.bucket(t, testID)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:ListBucket", bucketARN(bucket), map[string]any{"Condition": condition}))
	return bucket
}

// 서브 사용자가 prefix(nil 이면 보내지 않는다)로 목록을 볼 수 있는지 확인한다
func checkListPrefix(unexpected *[]string, s *suite, bucket, label string, prefix *string, allowed bool) {
	alt := s3Client(s.cfg, s.cfg.Alt)
	shown := "null"
	if prefix != nil {
		shown = *prefix
	}
	checkAccess(unexpected, label+" prefix="+shown, allowed, func() error {
		return listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: prefix})
	})
}

// 서브 사용자가 max-keys 로 목록을 볼 수 있는지 확인한다
func checkListMaxKeys(unexpected *[]string, s *suite, bucket, label string, maxKeys int32, allowed bool) {
	alt := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(unexpected, fmt.Sprintf("%s max-keys=%d", label, maxKeys), allowed, func() error {
		return listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), MaxKeys: aws.Int32(maxKeys)})
	})
}

// 문자열 조건 연산자의 대소문자 구분, 부정 연산자, 와일드카드
func TestBucketPolicyStringOperators(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	var unexpected []string

	// StringEquals 는 대소문자를 구분한다
	bucket := createListBucketWith(t, s, 74, policyConditionOf("StringEquals", "s3:prefix", "Public/"))
	checkListPrefix(&unexpected, s, bucket, "StringEquals", aws.String("Public/"), true)
	checkListPrefix(&unexpected, s, bucket, "StringEquals", aws.String("public/"), false)

	ignoreCase := createListBucketWith(t, s, 74, policyConditionOf("StringEqualsIgnoreCase", "s3:prefix", "Public/"))
	for _, prefix := range []string{"Public/", "public/", "PUBLIC/"} {
		checkListPrefix(&unexpected, s, ignoreCase, "StringEqualsIgnoreCase", aws.String(prefix), true)
	}
	checkListPrefix(&unexpected, s, ignoreCase, "StringEqualsIgnoreCase", aws.String("private/"), false)

	// 부정 연산자는 키가 없으면 참이다
	notLike := createListBucketWith(t, s, 74, policyConditionOf("StringNotLike", "s3:prefix", "private*"))
	checkListPrefix(&unexpected, s, notLike, "StringNotLike", aws.String("public/"), true)
	checkListPrefix(&unexpected, s, notLike, "StringNotLike", nil, true)
	checkListPrefix(&unexpected, s, notLike, "StringNotLike", aws.String("private/"), false)
	checkListPrefix(&unexpected, s, notLike, "StringNotLike", aws.String("private"), false)

	notEqualsIgnoreCase := createListBucketWith(t, s, 74, policyConditionOf("StringNotEqualsIgnoreCase", "s3:prefix", "PRIVATE/"))
	checkListPrefix(&unexpected, s, notEqualsIgnoreCase, "StringNotEqualsIgnoreCase", aws.String("public/"), true)
	checkListPrefix(&unexpected, s, notEqualsIgnoreCase, "StringNotEqualsIgnoreCase", aws.String("private/"), false)
	checkListPrefix(&unexpected, s, notEqualsIgnoreCase, "StringNotEqualsIgnoreCase", aws.String("Private/"), false)

	// StringLike 의 ? 는 정확히 한 글자다
	like := createListBucketWith(t, s, 74, policyConditionOf("StringLike", "s3:prefix", "a?/*"))
	checkListPrefix(&unexpected, s, like, "StringLike", aws.String("a1/"), true)
	checkListPrefix(&unexpected, s, like, "StringLike", aws.String("a1/b/"), true)
	checkListPrefix(&unexpected, s, like, "StringLike", aws.String("a12/"), false)
	checkListPrefix(&unexpected, s, like, "StringLike", aws.String("a/"), false)
	assertNoUnexpected(t, unexpected)
}

// 숫자 조건 연산자
func TestBucketPolicyNumericOperators(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	var unexpected []string
	// 연산자, 허용되는 값, 거부되는 값
	cases := []struct {
		operator        string
		allowed, denied int32
	}{
		{"NumericEquals", 10, 9},
		{"NumericNotEquals", 9, 10},
		{"NumericLessThan", 9, 10},
		{"NumericGreaterThan", 11, 10},
		{"NumericGreaterThanEquals", 10, 9},
	}
	for _, c := range cases {
		bucket := createListBucketWith(t, s, 75, policyConditionOf(c.operator, "s3:max-keys", "10"))
		checkListMaxKeys(&unexpected, s, bucket, c.operator, c.allowed, true)
		checkListMaxKeys(&unexpected, s, bucket, c.operator, c.denied, false)
	}
	// 숫자가 아닌 값도 저장은 되지만, 어떤 요청과도 맞지 않는다
	invalid := createListBucketWith(t, s, 75, policyConditionOf("NumericEquals", "s3:max-keys", "ten"))
	checkListMaxKeys(&unexpected, s, invalid, "NumericEquals ten", 10, false)
	assertNoUnexpected(t, unexpected)
}

// 날짜 조건 연산자와 aws:CurrentTime, aws:EpochTime
func TestBucketPolicyDateCondition(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyDateCondition"
	var unexpected []string
	now := time.Now().UTC()
	past := now.Add(-time.Hour)
	future := now.Add(time.Hour)
	// 조건, 서브 사용자의 GetObject 가 되는지
	cases := []struct {
		condition map[string]any
		allowed   bool
	}{
		{policyConditionOf("DateLessThan", "aws:CurrentTime", future.Format(time.RFC3339Nano)), true},
		{policyConditionOf("DateGreaterThan", "aws:CurrentTime", past.Format(time.RFC3339Nano)), true},
		{policyConditionOf("DateGreaterThan", "aws:CurrentTime", future.Format(time.RFC3339Nano)), false},
		{policyConditionOf("DateLessThan", "aws:CurrentTime", past.Format(time.RFC3339Nano)), false},
		// 날짜는 epoch 초로도 적을 수 있다
		{policyConditionOf("DateGreaterThan", "aws:CurrentTime", strconv.FormatInt(past.Unix(), 10)), true},
		{policyConditionOf("NumericLessThan", "aws:EpochTime", strconv.FormatInt(future.Unix(), 10)), true},
		{policyConditionOf("NumericGreaterThan", "aws:EpochTime", strconv.FormatInt(future.Unix(), 10)), false},
		// 날짜가 아닌 값도 저장은 되지만, 어떤 요청과도 맞지 않는다
		{policyConditionOf("DateLessThan", "aws:CurrentTime", "not-a-date"), false},
	}
	alt := s3Client(s.cfg, s.cfg.Alt)
	for _, c := range cases {
		bucket := s.bucket(t, 76)
		put(t, s, bucket, key, "content", nil)
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", map[string]any{"Condition": c.condition}))
		conditionJSON, _ := json.Marshal(c.condition)
		checkAccess(&unexpected, string(conditionJSON), c.allowed, func() error { return getObjectErr(alt, bucket, key, "") })
	}
	assertNoUnexpected(t, unexpected)
}

// ...IfExists 연산자는 키가 없으면 참이다
func TestBucketPolicyIfExists(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	var unexpected []string
	// ...IfExists 는 키가 없으면 참이고, 있으면 원래 연산자대로 본다
	bucket := createListBucketWith(t, s, 77, policyConditionOf("StringEqualsIfExists", "s3:prefix", "public/"))
	checkListPrefix(&unexpected, s, bucket, "StringEqualsIfExists", nil, true)
	checkListPrefix(&unexpected, s, bucket, "StringEqualsIfExists", aws.String("public/"), true)
	checkListPrefix(&unexpected, s, bucket, "StringEqualsIfExists", aws.String("private/"), false)

	alt := s3Client(s.cfg, s.cfg.Alt)
	numeric := createListBucketWith(t, s, 77, policyConditionOf("NumericLessThanEqualsIfExists", "s3:max-keys", "10"))
	checkAccess(&unexpected, "NumericLessThanEqualsIfExists no max-keys", true,
		func() error { return listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(numeric)}) })
	checkListMaxKeys(&unexpected, s, numeric, "NumericLessThanEqualsIfExists", 10, true)
	checkListMaxKeys(&unexpected, s, numeric, "NumericLessThanEqualsIfExists", 11, false)
	assertNoUnexpected(t, unexpected)
}

// ForAnyValue 는 요청 값 가운데 하나라도 맞으면 참이다
func TestBucketPolicyForAnyValue(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := ownershipBucket(t, s, types.ObjectOwnershipBucketOwnerEnforced, 78)
	// 요청의 태그 키 가운데 하나라도 project 면 된다
	condition := policyConditionOf("ForAnyValue:StringEquals", "s3:RequestObjectTagKeys", []string{"project"})
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", []string{"s3:PutObject", "s3:PutObjectTagging"}, bucketARN(bucket)+"/*", map[string]any{"Condition": condition}),
	)

	alt := s3Client(s.cfg, s.cfg.Alt)
	withTagging := func(tagging string) func(*s3.PutObjectInput) {
		return func(input *s3.PutObjectInput) { input.Tagging = aws.String(tagging) }
	}
	var unexpected []string
	checkAccess(&unexpected, "project", true, func() error { return putObjectErr(alt, bucket, "one", "x", withTagging("project=a")) })
	checkAccess(&unexpected, "project&owner", true, func() error { return putObjectErr(alt, bucket, "two", "x", withTagging("project=a&owner=b")) })
	checkAccess(&unexpected, "owner", false, func() error { return putObjectErr(alt, bucket, "other", "x", withTagging("owner=b")) })
	// 태그가 없으면 ForAnyValue 는 거짓이다
	checkAccess(&unexpected, "no tag", false, func() error { return putObjectErr(alt, bucket, "no-tag", "x", nil) })
	assertNoUnexpected(t, unexpected)
}

// 한 키의 여러 값은 하나만 맞으면 되고, 한 연산자의 여러 키는 모두 맞아야 한다
func TestBucketPolicyConditionValuesOr(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	var unexpected []string
	// 한 키에 값이 여럿이면 어느 하나만 맞으면 된다
	bucket := createListBucketWith(t, s, 79, policyConditionOf("StringEquals", "s3:prefix", []string{"a/", "b/"}))
	checkListPrefix(&unexpected, s, bucket, "a/,b/", aws.String("a/"), true)
	checkListPrefix(&unexpected, s, bucket, "a/,b/", aws.String("b/"), true)
	checkListPrefix(&unexpected, s, bucket, "a/,b/", aws.String("c/"), false)

	// 한 연산자에 키가 여럿이면 모두 맞아야 한다
	condition := map[string]any{"StringEquals": map[string]any{"s3:prefix": "a/", "s3:delimiter": "/"}}
	both := createListBucketWith(t, s, 79, condition)
	alt := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "prefix&delimiter", true, func() error {
		return listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(both), Prefix: aws.String("a/"), Delimiter: aws.String("/")})
	})
	checkAccess(&unexpected, "prefix only", false, func() error {
		return listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(both), Prefix: aws.String("a/")})
	})
	checkAccess(&unexpected, "delimiter only", false, func() error {
		return listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(both), Delimiter: aws.String("/")})
	})
	assertNoUnexpected(t, unexpected)
}

// 조건 키 이름은 대소문자를 구분하지 않고, 조건 연산자 이름은 구분한다
func TestBucketPolicyConditionKeyCase(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	var unexpected []string
	// 조건 키 이름은 대소문자를 구분하지 않는다
	bucket := createListBucketWith(t, s, 80, policyConditionOf("StringEquals", "S3:Prefix", "public/"))
	checkListPrefix(&unexpected, s, bucket, "S3:Prefix", aws.String("public/"), true)
	checkListPrefix(&unexpected, s, bucket, "S3:Prefix", aws.String("private/"), false)
	assertNoUnexpected(t, unexpected)

	// 조건 연산자 이름은 대소문자를 구분한다
	other := s.bucket(t, 80)
	assertMalformedPolicy(t, s, other, policyDocumentVersion("2012-10-17",
		effectStatement(s, "Allow", "s3:ListBucket", bucketARN(other), map[string]any{"Condition": policyConditionOf("stringequals", "s3:prefix", "public/")})))
}

// 액션에 쓸 수 없는 조건 키는 400 MalformedPolicy 다
func TestBucketPolicyConditionKeyAction(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	bucket := s.bucket(t, 81)
	objectResource := bucketARN(bucket) + "/*"
	bucketResource := bucketARN(bucket)
	// 액션에 쓸 수 없는 조건 키는 정책을 거부한다
	invalid := []map[string]any{
		effectStatement(s, "Allow", "s3:GetObject", objectResource, map[string]any{"Condition": policyConditionOf("StringEquals", "s3:x-amz-server-side-encryption", "AES256")}),
		effectStatement(s, "Allow", "s3:GetObject", objectResource, map[string]any{"Condition": policyConditionOf("StringEquals", "s3:prefix", "public/")}),
		effectStatement(s, "Allow", "s3:ListBucket", bucketResource, map[string]any{"Condition": policyConditionOf("StringEquals", "s3:x-amz-acl", "private")}),
	}
	var unexpected []string
	for _, statement := range invalid {
		statementJSON, _ := json.Marshal(statement)
		policy := policyDocumentVersion("2012-10-17", statement)
		_, err := s.client.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(policy)})
		if err == nil {
			unexpected = append(unexpected, string(statementJSON)+" => 200")
			if _, err := s.client.DeleteBucketPolicy(ctx, &s3.DeleteBucketPolicyInput{Bucket: aws.String(bucket)}); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if status, code, text := policyErrorLabel(err); status != 400 || code != "MalformedPolicy" {
			unexpected = append(unexpected, string(statementJSON)+" => "+text)
		}
	}
	assertNoUnexpected(t, unexpected)

	// 전역 조건 키와 여러 액션에 쓸 수 있는 키는 된다
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", []string{"s3:GetObject", "s3:PutObject"}, objectResource, map[string]any{"Condition": policyConditionOf("IpAddress", "aws:SourceIp", "0.0.0.0/0")}),
		effectStatement(s, "Allow", "s3:PutObject", objectResource, map[string]any{"Condition": policyConditionOf("StringEquals", "s3:x-amz-server-side-encryption", "AES256")}),
	)
}

// 요청 조건 키 (AWS 실측 기준)

// allowed 면 status 가 successCode 여야 하고, 아니면 403 AccessDenied 여야 한다. 다르면 unexpected 에 남긴다
func checkResult(unexpected *[]string, label string, allowed bool, successCode, status int, body []byte) {
	text := string(body)
	ok := status == successCode
	if !allowed {
		ok = status == 403 && strings.Contains(text, "<Code>AccessDenied</Code>")
	}
	if ok {
		return
	}
	code := ""
	if start := strings.Index(text, "<Code>"); start >= 0 {
		if end := strings.Index(text[start:], "</Code>"); end >= 0 {
			code = text[start+len("<Code>") : start+end]
		}
	}
	*unexpected = append(*unexpected, strings.TrimSpace(fmt.Sprintf("%s => %d %s", label, status, code)))
}

func policyRegion(s *suite) string {
	if s.cfg.Region == "" {
		return "us-east-1"
	}
	return s.cfg.Region
}

func policyObjectURL(s *suite, bucket, key string) string {
	return strings.TrimRight(postBucketURL(s, bucket), "/") + "/" + key
}

// 요청을 보내고 상태 코드와 본문을 돌려준다
func sendPolicyRequest(t *testing.T, request *http.Request) (int, []byte) {
	t.Helper()
	response, err := insecureHTTPClient().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, body
}

// user 가 signedAt 시각에 서명한 presigned URL 로 GetObject 를 보낸다(유효 시간 1시간)
func presignedGet(t *testing.T, s *suite, user testconfig.User, bucket, key string, signedAt time.Time) (int, []byte) {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, policyObjectURL(s, bucket, key)+"?X-Amz-Expires=3600", nil)
	if err != nil {
		t.Fatal(err)
	}
	credential := aws.Credentials{AccessKeyID: user.AccessKey, SecretAccessKey: user.SecretKey}
	signed, _, err := v4.NewSigner().PresignHTTP(context.Background(), credential, request, "UNSIGNED-PAYLOAD", "s3", policyRegion(s), signedAt.UTC())
	if err != nil {
		t.Fatal(err)
	}
	presigned, err := http.NewRequest(http.MethodGet, signed, nil)
	if err != nil {
		t.Fatal(err)
	}
	return sendPolicyRequest(t, presigned)
}

// user 의 SigV4 POST 폼으로 key 를 올린다
func postAs(t *testing.T, s *suite, user testconfig.User, bucket, key string) postResult {
	t.Helper()
	now := time.Now().UTC()
	amzDate, date := now.Format("20060102T150405Z"), now.Format("20060102")
	region := policyRegion(s)
	credential := user.AccessKey + "/" + date + "/" + region + "/s3/aws4_request"
	conditions := []any{
		map[string]string{"bucket": bucket},
		[]string{"starts-with", "$key", ""},
		map[string]string{"x-amz-algorithm": "AWS4-HMAC-SHA256"},
		map[string]string{"x-amz-credential": credential},
		map[string]string{"x-amz-date": amzDate},
	}
	policy := encodePostPolicy(map[string]any{"expiration": now.Add(100 * time.Minute).Format(time.RFC3339), "conditions": conditions})
	signingKey := hmacSHA256(hmacSHA256(hmacSHA256(hmacSHA256([]byte("AWS4"+user.SecretKey), date), region), "s3"), "aws4_request")
	fields := postFields{
		{"key", key},
		{"policy", policy},
		{"x-amz-algorithm", "AWS4-HMAC-SHA256"},
		{"x-amz-credential", credential},
		{"x-amz-date", amzDate},
		{"x-amz-signature", hex.EncodeToString(hmacSHA256(signingKey, policy))},
	}
	return sendPostFields(t, postBucketURL(s, bucket), fields, key, "text/plain", []byte("x"))
}

// 서브 사용자에게 condition 을 붙여 action 을 허용한 새 버킷. key 오브젝트를 하나 넣어 둔다
func createObjectBucketWith(t *testing.T, s *suite, testID int, key string, action any, condition map[string]any) string {
	t.Helper()
	bucket := ownershipBucket(t, s, types.ObjectOwnershipBucketOwnerEnforced, testID)
	put(t, s, bucket, key, "content", nil)
	// condition 이 nil 이면 Condition 을 넣지 않는다(nil map 은 any 로 넘기면 nil 이 아니다)
	var overrides map[string]any
	if condition != nil {
		overrides = map[string]any{"Condition": condition}
	}
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", action, bucketARN(bucket)+"/*", overrides))
	return bucket
}

// 요청 하나에만 헤더를 넣는다(서명 뒤에 넣어 SDK 기본값을 덮어쓴다)
func withRequestHeader(name, value string) func(*s3.Options) {
	return func(options *s3.Options) {
		options.APIOptions = append(options.APIOptions, func(stack *middleware.Stack) error {
			return stack.Finalize.Add(middleware.FinalizeMiddlewareFunc("PolicyRequestHeader",
				func(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (middleware.FinalizeOutput, middleware.Metadata, error) {
					if request, ok := in.Request.(*smithyhttp.Request); ok {
						request.Header.Set(name, value)
					}
					return next.HandleFinalize(ctx, in)
				}), middleware.After)
		})
	}
}

// GetObject 의 에러만 돌려준다. optFns 는 이 요청에만 쓴다.
func getObjectWithErr(client *s3.Client, bucket, key string, optFns ...func(*s3.Options)) error {
	out, err := client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}, optFns...)
	if err == nil {
		out.Body.Close()
	}
	return err
}

// user 로 secure 면 https, 아니면 http 요청을 보내는 클라이언트
func policyUserClient(s *suite, user testconfig.User, secure bool) *s3.Client {
	cfg := s.cfg
	cfg.Secure = secure
	options := s3.Options{
		Region:       cfg.Region,
		Credentials:  aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(user.AccessKey, user.SecretKey, "")),
		UsePathStyle: cfg.Endpoint() != "",
	}
	if endpoint := cfg.Endpoint(); endpoint != "" {
		options.BaseEndpoint = aws.String(endpoint)
		options.HTTPClient = insecureHTTPClient()
	} else {
		options.EndpointOptions.DisableHTTPS = !secure
	}
	return s3.New(options)
}

// aws:Referer 조건
func TestBucketPolicyReferer(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyReferer"
	bucket := createObjectBucketWith(t, s, 82, key, "s3:GetObject", policyConditionOf("StringLike", "aws:Referer", "https://www.example.com/*"))
	var unexpected []string
	alt := s3Client(s.cfg, s.cfg.Alt)
	for _, referer := range []string{"https://www.example.com/", "https://www.example.com/page.html", "https://example.com/", "http://www.example.com/"} {
		checkAccess(&unexpected, "Referer="+referer, strings.HasPrefix(referer, "https://www.example.com/"),
			func() error { return getObjectWithErr(alt, bucket, key, withRequestHeader("Referer", referer)) })
	}
	checkAccess(&unexpected, "Referer 없음", false, func() error { return getObjectWithErr(alt, bucket, key) })
	assertNoUnexpected(t, unexpected)
}

// aws:UserAgent 조건
func TestBucketPolicyUserAgent(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyUserAgent"
	bucket := createObjectBucketWith(t, s, 83, key, "s3:GetObject", policyConditionOf("StringLike", "aws:UserAgent", "*policy-test-agent*"))
	var unexpected []string
	alt := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "UserAgent=policy-test-agent/1.0", true, func() error {
		return getObjectWithErr(alt, bucket, key, withRequestHeader("User-Agent", "policy-test-agent/1.0"))
	})
	checkAccess(&unexpected, "UserAgent=other-agent/1.0", false, func() error {
		return getObjectWithErr(alt, bucket, key, withRequestHeader("User-Agent", "other-agent/1.0"))
	})
	checkAccess(&unexpected, "UserAgent 기본값", false, func() error { return getObjectWithErr(alt, bucket, key) })
	assertNoUnexpected(t, unexpected)
}

// s3:authType 조건. presigned URL 은 REST-QUERY-STRING, SDK 요청은 REST-HEADER, 브라우저 업로드는 POST 다
func TestBucketPolicyAuthType(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyAuthType"
	var unexpected []string
	now := time.Now()
	alt := s3Client(s.cfg, s.cfg.Alt)

	query := createObjectBucketWith(t, s, 84, key, "s3:GetObject", policyConditionOf("StringEquals", "s3:authType", "REST-QUERY-STRING"))
	status, body := presignedGet(t, s, s.cfg.Alt, query, key, now)
	checkResult(&unexpected, "REST-QUERY-STRING presigned", true, 200, status, body)
	checkAccess(&unexpected, "REST-QUERY-STRING header", false, func() error { return getObjectWithErr(alt, query, key) })

	header := createObjectBucketWith(t, s, 84, key, "s3:GetObject", policyConditionOf("StringEquals", "s3:authType", "REST-HEADER"))
	status, body = presignedGet(t, s, s.cfg.Alt, header, key, now)
	checkResult(&unexpected, "REST-HEADER presigned", false, 200, status, body)
	checkAccess(&unexpected, "REST-HEADER header", true, func() error { return getObjectWithErr(alt, header, key) })

	// 브라우저 POST 업로드는 POST 다
	post := createObjectBucketWith(t, s, 84, key, "s3:PutObject", policyConditionOf("StringEquals", "s3:authType", "POST"))
	result := postAs(t, s, s.cfg.Alt, post, "post")
	checkResult(&unexpected, "POST post", true, 204, result.status, result.body)
	checkAccess(&unexpected, "POST header", false, func() error { return putObjectErr(alt, post, "header", "x", nil) })
	assertNoUnexpected(t, unexpected)
}

// s3:signatureversion 조건
func TestBucketPolicySignatureVersion(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicySignatureVersion"
	var unexpected []string
	alt := s3Client(s.cfg, s.cfg.Alt)

	v4Bucket := createObjectBucketWith(t, s, 85, key, "s3:GetObject", policyConditionOf("StringEquals", "s3:signatureversion", "AWS4-HMAC-SHA256"))
	checkAccess(&unexpected, "AWS4-HMAC-SHA256 header", true, func() error { return getObjectWithErr(alt, v4Bucket, key) })
	status, body := presignedGet(t, s, s.cfg.Alt, v4Bucket, key, time.Now())
	checkResult(&unexpected, "AWS4-HMAC-SHA256 presigned", true, 200, status, body)

	// SigV2 만 허용하면 SigV4 요청은 거부된다
	v2Bucket := createObjectBucketWith(t, s, 85, key, "s3:GetObject", policyConditionOf("StringEquals", "s3:signatureversion", "AWS"))
	checkAccess(&unexpected, "AWS header", false, func() error { return getObjectWithErr(alt, v2Bucket, key) })
	assertNoUnexpected(t, unexpected)
}

// s3:signatureAge 조건
func TestBucketPolicySignatureAge(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicySignatureAge"
	var unexpected []string
	// 서명한 지 10분(밀리초)이 안 된 요청만 허용한다
	bucket := createObjectBucketWith(t, s, 86, key, "s3:GetObject", policyConditionOf("NumericLessThan", "s3:signatureAge", "600000"))
	now := time.Now()
	status, body := presignedGet(t, s, s.cfg.Alt, bucket, key, now)
	checkResult(&unexpected, "presigned 방금", true, 200, status, body)
	// 유효 시간(1시간) 안이지만 서명한 지 20분이 지났다
	status, body = presignedGet(t, s, s.cfg.Alt, bucket, key, now.Add(-20*time.Minute))
	checkResult(&unexpected, "presigned 20분 전", false, 200, status, body)
	// 헤더 서명 요청에는 s3:signatureAge 키가 없어 조건이 맞지 않는다
	alt := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "header", false, func() error { return getObjectWithErr(alt, bucket, key) })
	assertNoUnexpected(t, unexpected)
}

// s3:x-amz-content-sha256 조건으로 본문 해시를 서명하지 않은 업로드를 거부한다
func TestBucketPolicyContentSha256(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	key := "TestBucketPolicyContentSha256"
	bucket := s.bucket(t, 87)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Deny", "s3:PutObject", bucketARN(bucket)+"/*",
		map[string]any{"Principal": "*", "Condition": policyConditionOf("StringEquals", "s3:x-amz-content-sha256", "UNSIGNED-PAYLOAD")}))

	var unexpected []string
	content := "content"
	credential := aws.Credentials{AccessKeyID: s.cfg.Main.AccessKey, SecretAccessKey: s.cfg.Main.SecretKey}
	for _, bodyHash := range []string{"UNSIGNED-PAYLOAD", hex.EncodeToString(sha256Sum([]byte(content)))} {
		request, err := http.NewRequest(http.MethodPut, policyObjectURL(s, bucket, key), strings.NewReader(content))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("X-Amz-Content-Sha256", bodyHash)
		if err := v4.NewSigner().SignHTTP(context.Background(), credential, request, bodyHash, "s3", policyRegion(s), time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
		status, body := sendPolicyRequest(t, request)
		checkResult(&unexpected, "x-amz-content-sha256="+bodyHash, bodyHash != "UNSIGNED-PAYLOAD", 200, status, body)
	}
	assertNoUnexpected(t, unexpected)
	assertObjectBody(t, s, bucket, key, content)
}

// s3:TlsVersion 조건. http 요청은 TLS 1.2 미만으로 본다
func TestBucketPolicyTlsVersion(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyTlsVersion"
	var unexpected []string
	altHTTPS := policyUserClient(s, s.cfg.Alt, true)
	altHTTP := policyUserClient(s, s.cfg.Alt, false)

	// TLS 1.2 이상만 허용하면 http 요청은 맞지 않는다
	allow := createObjectBucketWith(t, s, 88, key, "s3:GetObject", policyConditionOf("NumericGreaterThanEquals", "s3:TlsVersion", "1.2"))
	checkAccess(&unexpected, "Allow >= 1.2 https", true, func() error { return getObjectWithErr(altHTTPS, allow, key) })
	checkAccess(&unexpected, "Allow >= 1.2 http", false, func() error { return getObjectWithErr(altHTTP, allow, key) })

	// TLS 1.2 미만을 거부하면 https(1.2 이상)는 되고, http 는 1.2 미만으로 보아 막힌다
	deny := s.bucket(t, 88)
	put(t, s, deny, key, "content", nil)
	putPolicyStatements(t, s, deny, effectStatement(s, "Deny", "s3:GetObject", bucketARN(deny)+"/*",
		map[string]any{"Principal": "*", "Condition": policyConditionOf("NumericLessThan", "s3:TlsVersion", "1.2")}))
	mainHTTPS := policyHTTPSClient(s)
	mainHTTP := policyUserClient(s, s.cfg.Main, false)
	checkAccess(&unexpected, "Deny < 1.2 https", true, func() error { return getObjectWithErr(mainHTTPS, deny, key) })
	checkAccess(&unexpected, "Deny < 1.2 http", false, func() error { return getObjectWithErr(mainHTTP, deny, key) })
	assertNoUnexpected(t, unexpected)
}

// s3:RequestObjectTag/<key> 조건은 PutObject 와 PutObjectTagging 의 요청 태그를 본다
func TestBucketPolicyRequestObjectTag(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := createObjectBucketWith(t, s, 89, "existing", []string{"s3:PutObject", "s3:PutObjectTagging"},
		policyConditionOf("StringEquals", "s3:RequestObjectTag/project", "a"))
	var unexpected []string
	alt := s3Client(s.cfg, s.cfg.Alt)
	for _, tagging := range []string{"project=a", "project=a&team=x", "project=b", "team=a"} {
		checkAccess(&unexpected, "PutObject "+tagging, strings.HasPrefix(tagging, "project=a"),
			func() error {
				return putObjectErr(alt, bucket, tagging, "x", func(input *s3.PutObjectInput) { input.Tagging = aws.String(tagging) })
			})
	}
	checkAccess(&unexpected, "PutObject 태그 없음", false, func() error { return putObjectErr(alt, bucket, "no-tag", "x", nil) })
	putTagging := func(value string) error {
		_, err := alt.PutObjectTagging(context.Background(), &s3.PutObjectTaggingInput{
			Bucket: aws.String(bucket), Key: aws.String("existing"),
			Tagging: &types.Tagging{TagSet: []types.Tag{{Key: aws.String("project"), Value: aws.String(value)}}},
		})
		return err
	}
	checkAccess(&unexpected, "PutObjectTagging project=a", true, func() error { return putTagging("a") })
	checkAccess(&unexpected, "PutObjectTagging project=b", false, func() error { return putTagging("b") })
	assertNoUnexpected(t, unexpected)
}

// s3:x-amz-storage-class 조건
func TestBucketPolicyStorageClass(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := createObjectBucketWith(t, s, 90, "existing", "s3:PutObject", policyConditionOf("StringEquals", "s3:x-amz-storage-class", "STANDARD"))
	var unexpected []string
	alt := s3Client(s.cfg, s.cfg.Alt)
	withStorageClass := func(class types.StorageClass) func(*s3.PutObjectInput) {
		return func(input *s3.PutObjectInput) { input.StorageClass = class }
	}
	checkAccess(&unexpected, "STANDARD", true, func() error {
		return putObjectErr(alt, bucket, "standard", "x", withStorageClass(types.StorageClassStandard))
	})
	checkAccess(&unexpected, "STANDARD_IA", false, func() error {
		return putObjectErr(alt, bucket, "ia", "x", withStorageClass(types.StorageClassStandardIa))
	})
	checkAccess(&unexpected, "헤더 없음", false, func() error { return putObjectErr(alt, bucket, "none", "x", nil) })
	assertNoUnexpected(t, unexpected)
}

// s3:ExistingObjectTag/<key> 조건은 GetObjectAcl, GetObjectTagging, DeleteObjectTagging 에도 쓸 수 있다
func TestBucketPolicyExistingTagOtherActions(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	bucket := ownershipBucket(t, s, types.ObjectOwnershipBucketOwnerEnforced, 91)
	for _, key := range []string{"public", "private"} {
		if err := putObjectErr(s.client, bucket, key, "x", func(input *s3.PutObjectInput) { input.Tagging = aws.String("security=" + key) }); err != nil {
			t.Fatal(err)
		}
	}
	condition := policyConditionOf("StringEquals", "s3:ExistingObjectTag/security", "public")
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", []string{"s3:GetObjectAcl", "s3:GetObjectTagging", "s3:DeleteObjectTagging"},
		bucketARN(bucket)+"/*", map[string]any{"Condition": condition}))

	var unexpected []string
	alt := s3Client(s.cfg, s.cfg.Alt)
	for _, key := range []string{"public", "private"} {
		allowed := key == "public"
		checkAccess(&unexpected, "GetObjectAcl "+key, allowed, func() error {
			_, err := alt.GetObjectAcl(ctx, &s3.GetObjectAclInput{Bucket: aws.String(bucket), Key: aws.String(key)})
			return err
		})
		checkAccess(&unexpected, "GetObjectTagging "+key, allowed, func() error {
			_, err := alt.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key)})
			return err
		})
	}
	checkAccess(&unexpected, "DeleteObjectTagging private", false, func() error {
		_, err := alt.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String("private")})
		return err
	})
	checkAccess(&unexpected, "DeleteObjectTagging public", true, func() error {
		_, err := alt.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String("public")})
		return err
	})
	assertNoUnexpected(t, unexpected)
	assertEmptyObjectTagging(t, s.client, bucket, "public")

	// DeleteObject 에는 기존 태그 조건을 쓸 수 없다
	assertMalformedPolicy(t, s, bucket, policyDocumentVersion("2012-10-17",
		effectStatement(s, "Allow", "s3:DeleteObject", bucketARN(bucket)+"/*", map[string]any{"Condition": condition})))
}

// 액션 매핑 (AWS 실측 기준)

// 서명 없이 POST 폼으로 key 를 올린다
func postAnonymous(t *testing.T, s *suite, bucket, key string) postResult {
	t.Helper()
	return sendPostFields(t, postBucketURL(s, bucket), postFields{{"key", key}}, key, "text/plain", []byte("x"))
}

// ACL 이 grantee 하나의 FULL_CONTROL 인지 확인한다
func assertSingleFullControl(t *testing.T, grants []types.Grant, granteeID string) {
	t.Helper()
	if len(grants) == 1 && grants[0].Grantee != nil && aws.ToString(grants[0].Grantee.ID) == granteeID && grants[0].Permission == types.PermissionFullControl {
		return
	}
	var shown []string
	for _, grant := range grants {
		id := ""
		if grant.Grantee != nil {
			id = aws.ToString(grant.Grantee.ID)
		}
		shown = append(shown, id+":"+string(grant.Permission))
	}
	t.Fatalf("grants = %v, want [%s:FULL_CONTROL]", shown, granteeID)
}

// 버전을 지정한 태그·ACL 요청은 s3:GetObjectVersionTagging, s3:PutObjectVersionTagging, s3:GetObjectVersionAcl 로 판정한다
func TestBucketPolicyVersionTaggingActions(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "TestBucketPolicyVersionTaggingActions"
	var unexpected []string
	// 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다.
	// 버킷마다 버전이 둘인 오브젝트를 넣고 예전 버전 ID 를 모은다
	var buckets []string
	var versionIDs []*string
	for _, actions := range [][]string{
		{"s3:GetObjectTagging", "s3:PutObjectTagging", "s3:GetObjectAcl"},
		{"s3:GetObjectVersionTagging", "s3:PutObjectVersionTagging", "s3:GetObjectVersionAcl"},
	} {
		bucket := s.bucket(t, 92)
		enableVersioning(t, s, bucket)
		first, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader("1"), Tagging: aws.String("a=1")})
		if err != nil {
			t.Fatal(err)
		}
		if err := putObjectErr(s.client, bucket, key, "2", func(input *s3.PutObjectInput) { input.Tagging = aws.String("a=2") }); err != nil {
			t.Fatal(err)
		}
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", actions, bucketARN(bucket)+"/*", nil))
		buckets = append(buckets, bucket)
		versionIDs = append(versionIDs, first.VersionId)
	}
	getTagging := func(client *s3.Client, bucket string, version *string) error {
		_, err := client.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: version})
		return err
	}
	putTagging := func(client *s3.Client, bucket string, version *string) error {
		_, err := client.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: version,
			Tagging: &types.Tagging{TagSet: []types.Tag{{Key: aws.String("a"), Value: aws.String("x")}}}})
		return err
	}
	getACL := func(client *s3.Client, bucket string, version *string) error {
		_, err := client.GetObjectAcl(ctx, &s3.GetObjectAclInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: version})
		return err
	}

	waitPolicyPropagation(s)
	// 버전을 지정하지 않은 태그 액션만 허용하면 버전 지정 요청은 거부된다
	plain, plainVersion := buckets[0], versionIDs[0]
	alt := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "GetObjectTagging", true, func() error { return getTagging(alt, plain, nil) })
	checkAccess(&unexpected, "GetObjectAcl", true, func() error { return getACL(alt, plain, nil) })
	checkAccess(&unexpected, "GetObjectTagging version", false, func() error { return getTagging(alt, plain, plainVersion) })
	checkAccess(&unexpected, "PutObjectTagging version", false, func() error { return putTagging(alt, plain, plainVersion) })
	checkAccess(&unexpected, "GetObjectAcl version", false, func() error { return getACL(alt, plain, plainVersion) })

	// 버전 액션만 허용하면 반대가 된다. AWS 는 같은 연결에서 앞 버킷의 판정을 이어 쓸 수 있어 새 클라이언트로 본다
	version, versionID := buckets[1], versionIDs[1]
	versionClient := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "GetObjectVersionTagging", true, func() error { return getTagging(versionClient, version, versionID) })
	checkAccess(&unexpected, "PutObjectVersionTagging", true, func() error { return putTagging(versionClient, version, versionID) })
	checkAccess(&unexpected, "GetObjectVersionAcl", true, func() error { return getACL(versionClient, version, versionID) })
	checkAccess(&unexpected, "GetObjectTagging (버전 액션만)", false, func() error { return getTagging(versionClient, version, nil) })
	checkAccess(&unexpected, "GetObjectAcl (버전 액션만)", false, func() error { return getACL(versionClient, version, nil) })
	assertNoUnexpected(t, unexpected)

	versionTags, err := s.client.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String(version), Key: aws.String(key), VersionId: versionID})
	if err != nil {
		t.Fatal(err)
	}
	if len(versionTags.TagSet) != 1 || aws.ToString(versionTags.TagSet[0].Value) != "x" {
		t.Fatalf("version TagSet = %v, want [a=x]", versionTags.TagSet)
	}
	latestTags, err := s.client.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String(version), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if len(latestTags.TagSet) != 1 || aws.ToString(latestTags.TagSet[0].Value) != "2" {
		t.Fatalf("latest TagSet = %v, want [a=2]", latestTags.TagSet)
	}
}

// 오브젝트 ACL 액션. PutObject 만 있어도 ACL 헤더를 붙인 업로드는 되고, canned ACL 의 FULL_CONTROL 은 요청한 사용자에게 주어진다
func TestBucketPolicyObjectAclActions(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "TestBucketPolicyObjectAclActions"
	var unexpected []string
	// 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다
	var buckets []string
	for _, actions := range [][]string{{"s3:PutObject"}, {"s3:GetObjectAcl", "s3:PutObjectAcl"}} {
		bucket := ownershipBucket(t, s, types.ObjectOwnershipBucketOwnerPreferred, 93)
		put(t, s, bucket, key, "content", nil)
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", actions, bucketARN(bucket)+"/*", nil))
		buckets = append(buckets, bucket)
	}
	putACL := func(client *s3.Client, bucket string) error {
		_, err := client.PutObjectAcl(ctx, &s3.PutObjectAclInput{Bucket: aws.String(bucket), Key: aws.String(key), ACL: types.ObjectCannedACLPrivate})
		return err
	}
	getACL := func(client *s3.Client, bucket string) error {
		_, err := client.GetObjectAcl(ctx, &s3.GetObjectAclInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		return err
	}

	waitPolicyPropagation(s)
	// PutObject 만 있어도 bucket-owner-full-control ACL 헤더를 붙인 업로드는 되고, ACL 액션은 거부된다
	putBucket := buckets[0]
	alt := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "PutObject", true, func() error { return putObjectErr(alt, putBucket, "plain", "x", nil) })
	checkAccess(&unexpected, "PutObject x-amz-acl", true, func() error {
		return putObjectErr(alt, putBucket, "acl", "x", func(input *s3.PutObjectInput) {
			input.ACL = types.ObjectCannedACLBucketOwnerFullControl
		})
	})
	checkAccess(&unexpected, "PutObjectAcl", false, func() error { return putACL(alt, putBucket) })
	checkAccess(&unexpected, "GetObjectAcl", false, func() error { return getACL(alt, putBucket) })

	// ACL 액션만 허용. 앞 버킷과 연결을 나누려고 새 클라이언트로 본다
	aclBucket := buckets[1]
	aclClient := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "GetObject (ACL 액션만)", false, func() error { return getObjectErr(aclClient, aclBucket, key, "") })
	checkAccess(&unexpected, "GetObjectAcl (ACL 액션만)", true, func() error { return getACL(aclClient, aclBucket) })
	checkAccess(&unexpected, "PutObjectAcl (ACL 액션만)", true, func() error { return putACL(aclClient, aclBucket) })
	assertNoUnexpected(t, unexpected)

	// canned ACL 의 FULL_CONTROL 은 요청한 사용자에게 주어지므로, 이제 ACL 로 읽을 수 있다
	acl, err := s.client.GetObjectAcl(ctx, &s3.GetObjectAclInput{Bucket: aws.String(aclBucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	assertSingleFullControl(t, acl.Grants, s.cfg.Alt.ID)
	assertClientObjectBody(t, s3Client(s.cfg, s.cfg.Alt), aclBucket, key, "content")
}

// UploadPartCopy 는 원본의 GetObject 와 대상의 PutObject 가 모두 있어야 한다
func TestBucketPolicyUploadPartCopy(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "TestBucketPolicyUploadPartCopy"
	source := s.bucket(t, 94)
	noPolicySource := s.bucket(t, 94)
	target := ownershipBucket(t, s, types.ObjectOwnershipBucketOwnerEnforced, 94)
	for _, bucket := range []string{source, noPolicySource} {
		put(t, s, bucket, key, "content", nil)
	}
	putPolicyStatements(t, s, source, effectStatement(s, "Allow", "s3:GetObject", bucketARN(source)+"/*", nil))
	putPolicyStatements(t, s, target, effectStatement(s, "Allow", "s3:PutObject", bucketARN(target)+"/*", nil))

	alt := s3Client(s.cfg, s.cfg.Alt)
	upload, err := alt.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(target), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	// 원본은 GetObject, 대상은 PutObject 가 있어야 한다
	_, err = alt.UploadPartCopy(ctx, &s3.UploadPartCopyInput{Bucket: aws.String(target), Key: aws.String(key), CopySource: copySource(noPolicySource, key, ""), UploadId: upload.UploadId, PartNumber: aws.Int32(1)})
	assertPolicyDenied(t, err)
	copied, err := alt.UploadPartCopy(ctx, &s3.UploadPartCopyInput{Bucket: aws.String(target), Key: aws.String(key), CopySource: copySource(source, key, ""), UploadId: upload.UploadId, PartNumber: aws.Int32(1)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := alt.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(target), Key: aws.String(key), UploadId: upload.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: copied.CopyPartResult.ETag}}}}); err != nil {
		t.Fatal(err)
	}
	assertObjectBody(t, s, target, key, "content")

	// 원본에 GetObject 가 있어도 대상에 PutObject 가 없으면 거부된다
	other, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(source), Key: aws.String("target")})
	if err != nil {
		t.Fatal(err)
	}
	_, err = alt.UploadPartCopy(ctx, &s3.UploadPartCopyInput{Bucket: aws.String(source), Key: aws.String("target"), CopySource: copySource(source, key, ""), UploadId: other.UploadId, PartNumber: aws.Int32(1)})
	assertPolicyDenied(t, err)
	if _, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(source), Key: aws.String("target"), UploadId: other.UploadId}); err != nil {
		t.Fatal(err)
	}
}

// 다른 사용자가 시작한 업로드도 PutObject 로 파트 업로드와 완료를 할 수 있고, 중단은 s3:AbortMultipartUpload 가 필요하다
func TestBucketPolicyCompleteMultipart(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	// 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다.
	// 업로드는 모두 소유자가 시작한다
	putBucket := ownershipBucket(t, s, types.ObjectOwnershipBucketOwnerEnforced, 95)
	upload, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(putBucket), Key: aws.String("owner")})
	if err != nil {
		t.Fatal(err)
	}
	putPolicyStatements(t, s, putBucket, effectStatement(s, "Allow", "s3:PutObject", bucketARN(putBucket)+"/*", nil))
	abortBucket := ownershipBucket(t, s, types.ObjectOwnershipBucketOwnerEnforced, 95)
	abort, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(abortBucket), Key: aws.String("abort")})
	if err != nil {
		t.Fatal(err)
	}
	putPolicyStatements(t, s, abortBucket, effectStatement(s, "Allow", "s3:AbortMultipartUpload", bucketARN(abortBucket)+"/*", nil))

	waitPolicyPropagation(s)
	var unexpected []string
	alt := s3Client(s.cfg, s.cfg.Alt)
	// 다른 사용자가 시작한 업로드도 PutObject 로 파트 업로드와 완료를 할 수 있다
	part, err := alt.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(putBucket), Key: aws.String("owner"), UploadId: upload.UploadId, PartNumber: aws.Int32(1), Body: strings.NewReader("x")})
	if err != nil {
		t.Fatal(err)
	}
	// 중단은 s3:AbortMultipartUpload 가 필요하다
	checkAccess(&unexpected, "AbortMultipartUpload (PutObject 만)", false, func() error {
		_, err := alt.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(putBucket), Key: aws.String("owner"), UploadId: upload.UploadId})
		return err
	})
	checkAccess(&unexpected, "CompleteMultipartUpload", true, func() error {
		_, err := alt.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(putBucket), Key: aws.String("owner"), UploadId: upload.UploadId,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: part.ETag}}}})
		return err
	})

	// 앞 버킷과 연결을 나누려고 새 클라이언트로 본다
	abortClient := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "UploadPart (Abort 만)", false, func() error {
		_, err := abortClient.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(abortBucket), Key: aws.String("abort"), UploadId: abort.UploadId, PartNumber: aws.Int32(1), Body: strings.NewReader("x")})
		return err
	})
	checkAccess(&unexpected, "AbortMultipartUpload", true, func() error {
		_, err := abortClient.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(abortBucket), Key: aws.String("abort"), UploadId: abort.UploadId})
		return err
	})
	assertNoUnexpected(t, unexpected)
	assertObjectBody(t, s, putBucket, "owner", "x")
}

// GetObjectAttributes 는 s3:GetObject 와 s3:GetObjectAttributes 가 모두 있어야 한다
func TestBucketPolicyGetObjectAttributes(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyGetObjectAttributes"
	var unexpected []string
	// 허용 액션과 GetObjectAttributes 가 되는지
	cases := []struct {
		actions []string
		allowed bool
	}{
		{[]string{"s3:GetObject"}, false},
		{[]string{"s3:GetObjectAttributes"}, false},
		{[]string{"s3:GetObject", "s3:GetObjectAttributes"}, true},
	}
	alt := s3Client(s.cfg, s.cfg.Alt)
	for _, c := range cases {
		bucket := createObjectBucketWith(t, s, 96, key, c.actions, nil)
		checkAccess(&unexpected, fmt.Sprintf("GetObjectAttributes %v", c.actions), c.allowed, func() error {
			_, err := alt.GetObjectAttributes(context.Background(), &s3.GetObjectAttributesInput{Bucket: aws.String(bucket), Key: aws.String(key),
				ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesEtag, types.ObjectAttributesObjectSize}})
			return err
		})
	}
	assertNoUnexpected(t, unexpected)
}

// 버전을 지정하면 s3:GetObjectVersion 과 s3:GetObjectVersionAttributes 가 모두 있어야 하고,
// 지정하지 않으면 s3:GetObject 와 s3:GetObjectAttributes 가 모두 있어야 한다
func TestBucketPolicyGetObjectVersionAttributes(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyGetObjectVersionAttributes"
	var unexpected []string
	cases := []struct {
		actions        []string
		plain, version bool
	}{
		{[]string{"s3:GetObject", "s3:GetObjectAttributes"}, true, false},
		{[]string{"s3:GetObjectVersion", "s3:GetObjectVersionAttributes"}, false, true},
		{[]string{"s3:GetObject", "s3:GetObjectAttributes", "s3:GetObjectVersion"}, true, false},
		{[]string{"s3:GetObject", "s3:GetObjectAttributes", "s3:GetObjectVersionAttributes"}, true, false},
	}
	// 같은 버킷의 정책을 바꾸면 AWS 는 한동안 예전 정책으로 답하므로 정책마다 버킷을 따로 만든다
	var buckets []string
	var versionIDs []*string
	for _, c := range cases {
		bucket := s.bucket(t, 129)
		enableVersioning(t, s, bucket)
		versionIDs = append(versionIDs, put(t, s, bucket, key, "content", nil).VersionId)
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", c.actions, bucketARN(bucket)+"/*", nil))
		buckets = append(buckets, bucket)
	}
	waitPolicyPropagation(s)
	for i, c := range cases {
		bucket, versionID := buckets[i], versionIDs[i]
		// AWS 는 같은 연결에서 앞 버킷의 판정을 이어 쓸 수 있어 버킷마다 새 클라이언트로 본다
		alt := s3Client(s.cfg, s.cfg.Alt)
		checkAccess(&unexpected, fmt.Sprintf("%v 버전 없음", c.actions), c.plain, func() error {
			_, err := alt.GetObjectAttributes(context.Background(), &s3.GetObjectAttributesInput{Bucket: aws.String(bucket), Key: aws.String(key),
				ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesEtag}})
			return err
		})
		checkAccess(&unexpected, fmt.Sprintf("%v 버전 지정", c.actions), c.version, func() error {
			_, err := alt.GetObjectAttributes(context.Background(), &s3.GetObjectAttributesInput{Bucket: aws.String(bucket), Key: aws.String(key),
				VersionId: versionID, ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesEtag}})
			return err
		})
	}
	assertNoUnexpected(t, unexpected)
}

// 없는 키는 s3:ListBucket 이 없으면 403, 있으면 404 다
func TestBucketPolicyGetObjectAttributesMissingKey(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "TestBucketPolicyGetObjectAttributesMissingKey"
	actions := []string{"s3:GetObject", "s3:GetObjectAttributes"}
	withoutList := createObjectBucketWith(t, s, 130, key, actions, nil)
	withList := ownershipBucket(t, s, types.ObjectOwnershipBucketOwnerEnforced, 130)
	putPolicyStatements(t, s, withList, effectStatement(s, "Allow", actions, bucketARN(withList)+"/*", nil),
		effectStatement(s, "Allow", "s3:ListBucket", bucketARN(withList), nil))
	waitPolicyPropagation(s)

	missing := func(bucket string) *s3.GetObjectAttributesInput {
		return &s3.GetObjectAttributesInput{Bucket: aws.String(bucket), Key: aws.String("not-exist"), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesEtag}}
	}
	var unexpected []string
	alt := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "ListBucket 없음", false, func() error {
		_, err := alt.GetObjectAttributes(context.Background(), missing(withoutList))
		return err
	})
	assertNoUnexpected(t, unexpected)
	_, err := s3Client(s.cfg, s.cfg.Alt).GetObjectAttributes(context.Background(), missing(withList))
	assertS3Error(t, err, 404, "NoSuchKey")
}

// 수명주기, 암호화, Object Lock 설정과 버킷 ACL 액션
func TestBucketPolicyBucketConfigActionsMore(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	bucket := ownershipBucket(t, s, types.ObjectOwnershipBucketOwnerPreferred, 97)
	actions := []string{
		"s3:GetLifecycleConfiguration",
		"s3:PutLifecycleConfiguration",
		"s3:GetEncryptionConfiguration",
		"s3:PutEncryptionConfiguration",
		"s3:GetBucketObjectLockConfiguration",
		"s3:PutBucketAcl",
	}
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", actions, bucketARN(bucket), nil))

	alt := s3Client(s.cfg, s.cfg.Alt)
	_, err := alt.GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchLifecycleConfiguration")
	lifecycle := &types.BucketLifecycleConfiguration{Rules: []types.LifecycleRule{{
		ID: aws.String("expire"), Status: types.ExpirationStatusEnabled,
		Filter:     &types.LifecycleRuleFilter{Prefix: aws.String("tmp/")},
		Expiration: &types.LifecycleExpiration{Days: aws.Int32(1)},
	}}}
	if _, err := alt.PutBucketLifecycleConfiguration(ctx, &s3.PutBucketLifecycleConfigurationInput{Bucket: aws.String(bucket), LifecycleConfiguration: lifecycle}); err != nil {
		t.Fatal(err)
	}
	// 수명주기 삭제는 PutLifecycleConfiguration 으로 판정한다
	if _, err := alt.DeleteBucketLifecycle(ctx, &s3.DeleteBucketLifecycleInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}

	encryption := &types.ServerSideEncryptionConfiguration{Rules: []types.ServerSideEncryptionRule{{
		ApplyServerSideEncryptionByDefault: &types.ServerSideEncryptionByDefault{SSEAlgorithm: types.ServerSideEncryptionAes256},
	}}}
	if _, err := alt.PutBucketEncryption(ctx, &s3.PutBucketEncryptionInput{Bucket: aws.String(bucket), ServerSideEncryptionConfiguration: encryption}); err != nil {
		t.Fatal(err)
	}
	got, err := alt.GetBucketEncryption(ctx, &s3.GetBucketEncryptionInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if got.ServerSideEncryptionConfiguration == nil || len(got.ServerSideEncryptionConfiguration.Rules) == 0 ||
		got.ServerSideEncryptionConfiguration.Rules[0].ApplyServerSideEncryptionByDefault == nil ||
		got.ServerSideEncryptionConfiguration.Rules[0].ApplyServerSideEncryptionByDefault.SSEAlgorithm != types.ServerSideEncryptionAes256 {
		t.Fatalf("encryption = %#v, want AES256", got.ServerSideEncryptionConfiguration)
	}
	if _, err := alt.DeleteBucketEncryption(ctx, &s3.DeleteBucketEncryptionInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}

	_, err = alt.GetObjectLockConfiguration(ctx, &s3.GetObjectLockConfigurationInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "ObjectLockConfigurationNotFoundError")

	// 허용하지 않은 액션
	_, err = alt.GetBucketAcl(ctx, &s3.GetBucketAclInput{Bucket: aws.String(bucket)})
	assertPolicyDenied(t, err)
	_, err = alt.PutObjectLockConfiguration(ctx, &s3.PutObjectLockConfigurationInput{Bucket: aws.String(bucket),
		ObjectLockConfiguration: &types.ObjectLockConfiguration{ObjectLockEnabled: types.ObjectLockEnabledEnabled}})
	assertPolicyDenied(t, err)
	_, err = alt.GetBucketWebsite(ctx, &s3.GetBucketWebsiteInput{Bucket: aws.String(bucket)})
	assertPolicyDenied(t, err)

	// canned ACL 의 FULL_CONTROL 은 요청한 사용자에게 주어진다
	if _, err := alt.PutBucketAcl(ctx, &s3.PutBucketAclInput{Bucket: aws.String(bucket), ACL: types.BucketCannedACLPrivate}); err != nil {
		t.Fatal(err)
	}
	acl, err := s.client.GetBucketAcl(ctx, &s3.GetBucketAclInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	assertSingleFullControl(t, acl.Grants, s.cfg.Alt.ID)
}

// 버킷 소유자가 아닌 사용자는 정책 권한을 받아도 정책을 다룰 수 없다(405 MethodNotAllowed)
func TestBucketPolicyManagePolicyByOther(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	bucket := s.bucket(t, 98)
	policy := policyDocumentVersion("2012-10-17", effectStatement(s, "Allow", []string{"s3:GetBucketPolicy", "s3:PutBucketPolicy", "s3:DeleteBucketPolicy"}, bucketARN(bucket), nil))
	putPolicyDocument(t, s, bucket, policy)
	stored, err := s.client.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}

	alt := s3Client(s.cfg, s.cfg.Alt)
	_, err = alt.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 405, "MethodNotAllowed")
	_, err = alt.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(policy)})
	assertS3Error(t, err, 405, "MethodNotAllowed")
	_, err = alt.DeleteBucketPolicy(ctx, &s3.DeleteBucketPolicyInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 405, "MethodNotAllowed")
	after, err := s.client.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if !equalJSONPolicy(aws.ToString(after.Policy), aws.ToString(stored.Policy)) {
		t.Fatalf("policy = %s, want %s", aws.ToString(after.Policy), aws.ToString(stored.Policy))
	}
}

// presigned URL 에도 서명한 사용자 기준으로 정책이 적용된다
func TestBucketPolicyPresigned(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 99)
	for _, key := range []string{"allow/a", "deny/a"} {
		put(t, s, bucket, key, "content", nil)
	}
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", nil),
		effectStatement(s, "Deny", "s3:GetObject", bucketARN(bucket)+"/deny/*", map[string]any{"Principal": "*"}),
	)

	var unexpected []string
	now := time.Now()
	cases := []struct {
		label   string
		user    testconfig.User
		key     string
		allowed bool
	}{
		{"alt allow/a", s.cfg.Alt, "allow/a", true},
		{"alt deny/a", s.cfg.Alt, "deny/a", false},
		{"owner deny/a", s.cfg.Main, "deny/a", false},
		{"owner allow/a", s.cfg.Main, "allow/a", true},
	}
	for _, c := range cases {
		status, body := presignedGet(t, s, c.user, bucket, c.key, now)
		checkResult(&unexpected, c.label, c.allowed, 200, status, body)
	}
	assertNoUnexpected(t, unexpected)
}

// POST 업로드에도 정책이 적용된다
func TestBucketPolicyPostObject(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 100)
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:PutObject", bucketARN(bucket)+"/public/*", map[string]any{"Principal": "*"}),
		effectStatement(s, "Deny", "s3:PutObject", bucketARN(bucket)+"/deny/*", map[string]any{"Principal": "*"}),
	)

	var unexpected []string
	result := postAs(t, s, s.cfg.Main, bucket, "allow/a")
	checkResult(&unexpected, "owner allow/a", true, 204, result.status, result.body)
	result = postAs(t, s, s.cfg.Main, bucket, "deny/a")
	checkResult(&unexpected, "owner deny/a", false, 204, result.status, result.body)
	result = postAnonymous(t, s, bucket, "public/a")
	checkResult(&unexpected, "anonymous public/a", true, 204, result.status, result.body)
	result = postAnonymous(t, s, bucket, "private/a")
	checkResult(&unexpected, "anonymous private/a", false, 204, result.status, result.body)
	result = postAs(t, s, s.cfg.Alt, bucket, "public/b")
	checkResult(&unexpected, "alt public/a", true, 204, result.status, result.body)
	assertNoUnexpected(t, unexpected)
}

// Object Lock (AWS 실측 기준)
// 정리 단계는 보존·Legal Hold 를 풀지 않으므로, 테스트가 끝나면 unlockAllPolicyLock 으로 직접 지운다.
// COMPLIANCE 는 지울 수 없으므로 쓰지 않는다. Object Lock 헤더를 붙인 PutObject 는 체크섬 헤더가 있어야 한다.

// 지금부터 days 일 뒤. AWS 는 하루를 더하고 자정으로 자른다(java getExpiredDate 와 같다)
func policyExpiredDate(s *suite, days int) time.Time {
	date := time.Now().UTC().Add(time.Duration(days) * 24 * time.Hour)
	if s.cfg.Endpoint() == "" {
		date = date.Add(24 * time.Hour).Truncate(24 * time.Hour)
	}
	return date
}

// Object Lock 을 켠 새 버킷
func createPolicyLockBucket(t *testing.T, s *suite, testID int) string {
	t.Helper()
	name := buildBucketName(s.cfg.BucketPrefix, s.suiteID, testID)
	input := createBucketInput(s.cfg, name)
	input.ObjectLockEnabledForBucket = aws.Bool(true)
	if _, err := s.client.CreateBucket(context.Background(), input); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	t.Cleanup(func() {
		if !s.cfg.NotDelete {
			cleanupBucket(t, s, name)
		}
	})
	return name
}

// Object Lock 헤더를 붙인 업로드. 체크섬(CRC32)을 명시한다
func putLockHeaderObject(client *s3.Client, bucket, key string, mutate func(*s3.PutObjectInput)) error {
	input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader("x"), ChecksumAlgorithm: types.ChecksumAlgorithmCrc32}
	mutate(input)
	_, err := client.PutObject(context.Background(), input)
	return err
}

// 소유자가 GOVERNANCE 보존(하루)을 걸어 올린 오브젝트
func putPolicyLockedObject(t *testing.T, s *suite, bucket, key string) {
	t.Helper()
	until := policyExpiredDate(s, 1)
	_, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader("content"),
		ObjectLockMode: types.ObjectLockModeGovernance, ObjectLockRetainUntilDate: &until, ChecksumAlgorithm: types.ChecksumAlgorithmCrc32})
	if err != nil {
		t.Fatalf("PutObject %s: %v", key, err)
	}
}

// 모든 버전의 Legal Hold 를 풀고 GOVERNANCE 를 우회해 지운다
func unlockAllPolicyLock(t *testing.T, s *suite, bucket string) {
	t.Helper()
	ctx := context.Background()
	listed, err := s.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Errorf("ListObjectVersions cleanup %s: %v", bucket, err)
		return
	}
	for _, version := range listed.Versions {
		// Legal Hold 를 건 적이 없으면 실패해도 무시한다
		_, _ = s.client.PutObjectLegalHold(ctx, &s3.PutObjectLegalHoldInput{Bucket: aws.String(bucket), Key: version.Key, VersionId: version.VersionId,
			LegalHold: &types.ObjectLockLegalHold{Status: types.ObjectLockLegalHoldStatusOff}})
		if _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: version.Key, VersionId: version.VersionId,
			BypassGovernanceRetention: aws.Bool(true)}); err != nil {
			t.Errorf("DeleteObject cleanup %s/%s: %v", bucket, aws.ToString(version.Key), err)
		}
	}
}

// 보존·Legal Hold 조회·설정 액션
func TestBucketPolicyObjectLockActions(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "testBucketPolicyObjectLockActions"
	// 정책마다 버킷을 따로 만든다
	read := createPolicyLockBucket(t, s, 101)
	write := createPolicyLockBucket(t, s, 101)
	defer unlockAllPolicyLock(t, s, write)
	defer unlockAllPolicyLock(t, s, read)
	for _, bucket := range []string{read, write} {
		putPolicyLockedObject(t, s, bucket, key)
		if _, err := s.client.PutObjectLegalHold(ctx, &s3.PutObjectLegalHoldInput{Bucket: aws.String(bucket), Key: aws.String(key),
			LegalHold: &types.ObjectLockLegalHold{Status: types.ObjectLockLegalHoldStatusOff}}); err != nil {
			t.Fatalf("PutObjectLegalHold: %v", err)
		}
	}
	putPolicyStatements(t, s, read, effectStatement(s, "Allow", []string{"s3:GetObjectRetention", "s3:GetObjectLegalHold"}, bucketARN(read)+"/*", nil))
	putPolicyStatements(t, s, write, effectStatement(s, "Allow", []string{"s3:PutObjectRetention", "s3:PutObjectLegalHold"}, bucketARN(write)+"/*", nil))

	var unexpected []string
	extended := policyExpiredDate(s, 2)
	waitPolicyPropagation(s)
	for _, bucket := range []string{read, write} {
		// 버킷마다 새 클라이언트로 본다(AWS 는 같은 연결에서 앞 판정을 이어 쓸 수 있다)
		alt := s3Client(s.cfg, s.cfg.Alt)
		canRead := bucket == read
		label := "Put 허용 "
		if canRead {
			label = "Get 허용 "
		}
		checkAccess(&unexpected, label+"GetObjectRetention", canRead, func() error {
			_, err := alt.GetObjectRetention(ctx, &s3.GetObjectRetentionInput{Bucket: aws.String(bucket), Key: aws.String(key)})
			return err
		})
		checkAccess(&unexpected, label+"GetObjectLegalHold", canRead, func() error {
			_, err := alt.GetObjectLegalHold(ctx, &s3.GetObjectLegalHoldInput{Bucket: aws.String(bucket), Key: aws.String(key)})
			return err
		})
		checkAccess(&unexpected, label+"PutObjectLegalHold ON", !canRead, func() error {
			_, err := alt.PutObjectLegalHold(ctx, &s3.PutObjectLegalHoldInput{Bucket: aws.String(bucket), Key: aws.String(key),
				LegalHold: &types.ObjectLockLegalHold{Status: types.ObjectLockLegalHoldStatusOn}})
			return err
		})
		// 보존 기한 연장은 우회 권한이 없어도 된다
		checkAccess(&unexpected, label+"PutObjectRetention 연장", !canRead, func() error {
			_, err := alt.PutObjectRetention(ctx, &s3.PutObjectRetentionInput{Bucket: aws.String(bucket), Key: aws.String(key),
				Retention: &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeGovernance, RetainUntilDate: &extended}})
			return err
		})
	}
	assertNoUnexpected(t, unexpected)
	hold, err := s.client.GetObjectLegalHold(ctx, &s3.GetObjectLegalHoldInput{Bucket: aws.String(write), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if hold.LegalHold == nil || hold.LegalHold.Status != types.ObjectLockLegalHoldStatusOn {
		t.Fatalf("legal hold = %v, want ON", hold.LegalHold)
	}
}

// Object Lock 조건 키: 모드, Legal Hold, 보존 기한, 남은 보존 일수
func TestBucketPolicyObjectLockConditions(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	var unexpected []string
	oneDay := policyExpiredDate(s, 1)
	threeDays := policyExpiredDate(s, 3)
	var buckets []string
	defer func() {
		for _, bucket := range buckets {
			unlockAllPolicyLock(t, s, bucket)
		}
	}()

	// 보존 모드: GOVERNANCE 만 허용하면 보존 헤더가 없는 업로드는 키가 없어 맞지 않는다
	mode := createPolicyLockBucket(t, s, 102)
	buckets = append(buckets, mode)
	putPolicyStatements(t, s, mode, effectStatement(s, "Allow", []string{"s3:PutObject", "s3:PutObjectRetention"}, bucketARN(mode)+"/*",
		map[string]any{"Condition": policyConditionOf("StringEquals", "s3:object-lock-mode", "GOVERNANCE")}))

	// Legal Hold: OFF 만 허용
	legalHold := createPolicyLockBucket(t, s, 102)
	buckets = append(buckets, legalHold)
	putPolicyStatements(t, s, legalHold, effectStatement(s, "Allow", []string{"s3:PutObject", "s3:PutObjectLegalHold"}, bucketARN(legalHold)+"/*",
		map[string]any{"Condition": policyConditionOf("StringEquals", "s3:object-lock-legal-hold", "OFF")}))

	// 보존 기한: 이틀 뒤보다 이른 기한만 허용
	until := createPolicyLockBucket(t, s, 102)
	buckets = append(buckets, until)
	putPolicyStatements(t, s, until, effectStatement(s, "Allow", []string{"s3:PutObject", "s3:PutObjectRetention"}, bucketARN(until)+"/*",
		map[string]any{"Condition": policyConditionOf("DateLessThan", "s3:object-lock-retain-until-date", policyExpiredDate(s, 2).Format(time.RFC3339))}))

	// 남은 보존 일수: 5일 이하만 허용
	remaining := createPolicyLockBucket(t, s, 102)
	buckets = append(buckets, remaining)
	putPolicyLockedObject(t, s, remaining, "locked")
	putPolicyStatements(t, s, remaining, effectStatement(s, "Allow", "s3:PutObjectRetention", bucketARN(remaining)+"/*",
		map[string]any{"Condition": policyConditionOf("NumericLessThanEquals", "s3:object-lock-remaining-retention-days", "5")}))

	// 버킷마다 새 클라이언트로 본다(AWS 는 같은 연결에서 앞 판정을 이어 쓸 수 있다)
	waitPolicyPropagation(s)
	modeClient := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "mode GOVERNANCE", true, func() error {
		return putLockHeaderObject(modeClient, mode, "governance", func(p *s3.PutObjectInput) {
			p.ObjectLockMode = types.ObjectLockModeGovernance
			p.ObjectLockRetainUntilDate = &oneDay
		})
	})
	checkAccess(&unexpected, "mode 없음", false, func() error { return putObjectErr(modeClient, mode, "none", "x", nil) })

	legalHoldClient := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "legal-hold OFF", true, func() error {
		return putLockHeaderObject(legalHoldClient, legalHold, "off", func(p *s3.PutObjectInput) {
			p.ObjectLockLegalHoldStatus = types.ObjectLockLegalHoldStatusOff
		})
	})
	checkAccess(&unexpected, "legal-hold ON", false, func() error {
		return putLockHeaderObject(legalHoldClient, legalHold, "on", func(p *s3.PutObjectInput) {
			p.ObjectLockLegalHoldStatus = types.ObjectLockLegalHoldStatusOn
		})
	})
	checkAccess(&unexpected, "legal-hold 없음", false, func() error { return putObjectErr(legalHoldClient, legalHold, "none", "x", nil) })

	untilClient := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "retain-until 하루 뒤", true, func() error {
		return putLockHeaderObject(untilClient, until, "one", func(p *s3.PutObjectInput) {
			p.ObjectLockMode = types.ObjectLockModeGovernance
			p.ObjectLockRetainUntilDate = &oneDay
		})
	})
	checkAccess(&unexpected, "retain-until 사흘 뒤", false, func() error {
		return putLockHeaderObject(untilClient, until, "three", func(p *s3.PutObjectInput) {
			p.ObjectLockMode = types.ObjectLockModeGovernance
			p.ObjectLockRetainUntilDate = &threeDays
		})
	})

	remainingClient := s3Client(s.cfg, s.cfg.Alt)
	putRetention := func(date time.Time) error {
		_, err := remainingClient.PutObjectRetention(ctx, &s3.PutObjectRetentionInput{Bucket: aws.String(remaining), Key: aws.String("locked"),
			Retention: &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeGovernance, RetainUntilDate: &date}})
		return err
	}
	checkAccess(&unexpected, "remaining-retention-days 3", true, func() error { return putRetention(threeDays) })
	checkAccess(&unexpected, "remaining-retention-days 10", false, func() error { return putRetention(policyExpiredDate(s, 10)) })
	assertNoUnexpected(t, unexpected)
}

// GOVERNANCE 우회 권한(s3:BypassGovernanceRetention)
func TestBucketPolicyBypassGovernance(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "testBucketPolicyBypassGovernance"
	// 정책마다 버킷을 따로 만든다. 우회 권한이 없는 버킷과 있는 버킷
	noBypass := createPolicyLockBucket(t, s, 103)
	bypass := createPolicyLockBucket(t, s, 103)
	defer unlockAllPolicyLock(t, s, bypass)
	defer unlockAllPolicyLock(t, s, noBypass)
	var versionIDs []*string
	for _, bucket := range []string{noBypass, bypass} {
		putPolicyLockedObject(t, s, bucket, key)
		head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err != nil {
			t.Fatal(err)
		}
		versionIDs = append(versionIDs, head.VersionId)
	}
	actions := []string{"s3:DeleteObjectVersion", "s3:PutObjectRetention"}
	putPolicyStatements(t, s, noBypass, effectStatement(s, "Allow", actions, bucketARN(noBypass)+"/*", nil))
	withBypass := append(append([]string{}, actions...), "s3:BypassGovernanceRetention")
	putPolicyStatements(t, s, bypass, effectStatement(s, "Allow", withBypass, bucketARN(bypass)+"/*", nil))

	var unexpected []string
	oneHour := time.Now().UTC().Add(time.Hour)
	waitPolicyPropagation(s)
	for i, bucket := range []string{noBypass, bypass} {
		// 버킷마다 새 클라이언트로 본다(AWS 는 같은 연결에서 앞 판정을 이어 쓸 수 있다)
		alt := s3Client(s.cfg, s.cfg.Alt)
		versionID := versionIDs[i]
		canBypass := i == 1
		label := "우회 권한 없음 "
		if canBypass {
			label = "우회 권한 있음 "
		}
		// 우회 헤더가 없으면 보존 중인 버전은 누구도 지울 수 없다
		checkAccess(&unexpected, label+"DeleteObject version", false, func() error {
			_, err := alt.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: versionID})
			return err
		})
		checkAccess(&unexpected, label+"PutObjectRetention 단축 + 우회", canBypass, func() error {
			_, err := alt.PutObjectRetention(ctx, &s3.PutObjectRetentionInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: versionID,
				BypassGovernanceRetention: aws.Bool(true),
				Retention:                 &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeGovernance, RetainUntilDate: &oneHour}})
			return err
		})
		checkAccess(&unexpected, label+"DeleteObject version + 우회", canBypass, func() error {
			_, err := alt.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: versionID,
				BypassGovernanceRetention: aws.Bool(true)})
			return err
		})
	}
	assertNoUnexpected(t, unexpected)
	listed, err := s.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bypass)})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Versions) != 0 {
		t.Fatalf("versions = %d, want 0", len(listed.Versions))
	}
}

// ACL·익명 (AWS 실측 기준)

// AWS 가 익명 요청자에게 쓰는 canonical ID
const anonymousCanonicalID = "65a011a29cdf8ec533ec3d1ccaae921c"

// Block Public Access 를 끈 BucketOwnerEnforced 버킷
func publicEnforcedBucket(t *testing.T, s *suite, testID int) string {
	t.Helper()
	bucket := ownershipBucket(t, s, types.ObjectOwnershipBucketOwnerEnforced, testID)
	disablePublicAccessBlock(t, s, bucket)
	return bucket
}

// 버킷에서 처음 나오는 오브젝트의 소유자 ID
func firstObjectOwner(t *testing.T, s *suite, bucket string) string {
	t.Helper()
	listed, err := s.client.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{Bucket: aws.String(bucket), FetchOwner: aws.Bool(true)})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Contents) == 0 || listed.Contents[0].Owner == nil {
		t.Fatalf("no object owner in %s", bucket)
	}
	return aws.ToString(listed.Contents[0].Owner.ID)
}

func TestBucketPolicyDenyOverridesAclGrant(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "testBucketPolicyDenyOverridesAclGrant"
	// ACL 을 쓸 수 있는 버킷에서 서브 사용자에게 버킷 WRITE, 오브젝트 FULL_CONTROL 을 준다
	bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 104)
	if _, err := s.client.PutBucketAcl(ctx, &s3.PutBucketAclInput{Bucket: aws.String(bucket),
		GrantFullControl: aws.String("id=" + s.cfg.Main.ID), GrantWrite: aws.String("id=" + s.cfg.Alt.ID)}); err != nil {
		t.Fatal(err)
	}
	if err := putObjectErr(s.client, bucket, key, "content", func(input *s3.PutObjectInput) {
		input.GrantFullControl = aws.String("id=" + s.cfg.Alt.ID)
	}); err != nil {
		t.Fatal(err)
	}
	// 정책의 Deny 는 ACL 로 받은 권한보다 앞선다
	putPolicyStatements(t, s, bucket, effectStatement(s, "Deny", []string{"s3:GetObject", "s3:PutObject"}, bucketARN(bucket)+"/*", nil))
	waitPolicyPropagation(s)

	var unexpected []string
	alt := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "GetObject", false, func() error { return getObjectErr(alt, bucket, key, "") })
	checkAccess(&unexpected, "PutObject", false, func() error { return putObjectErr(alt, bucket, "new", "x", nil) })
	// 거부하지 않은 액션은 ACL 로 된다
	checkAccess(&unexpected, "GetObjectAcl", true, func() error {
		_, err := alt.GetObjectAcl(ctx, &s3.GetObjectAclInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		return err
	})
	assertNoUnexpected(t, unexpected)
}

func TestBucketPolicyAnonymousWrite(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	// 소유권 설정별로 익명 업로드를 허용한다
	enforced := publicEnforcedBucket(t, s, 105)
	writer := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 105)
	for _, bucket := range []string{enforced, writer} {
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:PutObject", bucketARN(bucket)+"/*", map[string]any{"Principal": "*"}))
	}
	waitPolicyPropagation(s)

	var unexpected []string
	for _, bucket := range []string{enforced, writer} {
		label := "ObjectWriter "
		if bucket == enforced {
			label = "BucketOwnerEnforced "
		}
		public := freshAnonymousClient(s)
		checkAccess(&unexpected, label+"익명 PutObject", true, func() error { return putObjectErr(public, bucket, "anonymous", "x", nil) })
		// ObjectWriter 면 익명 사용자가 오브젝트 소유자라서 정책 없이도 읽을 수 있다
		checkAccess(&unexpected, label+"익명 GetObject", bucket == writer, func() error { return getObjectErr(public, bucket, "anonymous", "") })
	}
	assertNoUnexpected(t, unexpected)

	// BucketOwnerEnforced 면 버킷 소유자의 오브젝트가 된다
	if owner := firstObjectOwner(t, s, enforced); owner != s.cfg.Main.ID {
		t.Fatalf("BucketOwnerEnforced owner = %s, want %s", owner, s.cfg.Main.ID)
	}
	assertClientObjectBody(t, s.client, enforced, "anonymous", "x")
	// ObjectWriter 면 버킷 소유자가 아니라 익명 사용자의 오브젝트가 된다(AWS 는 익명 canonical ID)
	writerOwner := firstObjectOwner(t, s, writer)
	if writerOwner == s.cfg.Main.ID {
		t.Fatalf("ObjectWriter owner = %s, want not bucket owner", writerOwner)
	}
	if s.cfg.Endpoint() == "" && writerOwner != anonymousCanonicalID {
		t.Fatalf("ObjectWriter owner = %s, want %s", writerOwner, anonymousCanonicalID)
	}
}

func TestBucketPolicyAnonymousList(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 106)
	for _, key := range []string{"public/a", "private/b"} {
		put(t, s, bucket, key, "x", nil)
	}
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:ListBucket", bucketARN(bucket), map[string]any{"Principal": "*",
		"Condition": map[string]any{"StringLike": map[string]any{"s3:prefix": "public/*"}}}))
	waitPolicyPropagation(s)

	var unexpected []string
	public := freshAnonymousClient(s)
	checkAccess(&unexpected, "prefix=public/", true, func() error {
		return listV2Err(public, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("public/")})
	})
	checkAccess(&unexpected, "prefix=private/", false, func() error {
		return listV2Err(public, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("private/")})
	})
	checkAccess(&unexpected, "prefix 없음", false, func() error { return listV2Err(public, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)}) })
	assertNoUnexpected(t, unexpected)
	listed, err := public.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("public/")})
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, object := range listed.Contents {
		keys = append(keys, aws.ToString(object.Key))
	}
	if len(keys) != 1 || keys[0] != "public/a" {
		t.Fatalf("keys = %v, want [public/a]", keys)
	}
}

func TestBucketPolicyDenyAnonymousPublicAcl(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	key := "testBucketPolicyDenyAnonymousPublicAcl"
	// public-read 오브젝트를 둔 버킷 두 개. 한쪽에만 Deny * 를 건다
	open := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 107)
	denied := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 107)
	for _, bucket := range []string{open, denied} {
		if err := putObjectErr(s.client, bucket, key, "content", func(input *s3.PutObjectInput) {
			input.ACL = types.ObjectCannedACLPublicRead
		}); err != nil {
			t.Fatal(err)
		}
	}
	putPolicyStatements(t, s, denied, effectStatement(s, "Deny", "s3:GetObject", bucketARN(denied)+"/*", map[string]any{"Principal": "*"}))
	waitPolicyPropagation(s)

	var unexpected []string
	public := freshAnonymousClient(s)
	checkAccess(&unexpected, "정책 없음 익명", true, func() error { return getObjectErr(public, open, key, "") })
	// Deny * 는 public-read ACL, 서브 사용자, 소유자 모두를 막는다
	deniedPublic := freshAnonymousClient(s)
	checkAccess(&unexpected, "Deny * 익명", false, func() error { return getObjectErr(deniedPublic, denied, key, "") })
	alt := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "Deny * 서브 사용자", false, func() error { return getObjectErr(alt, denied, key, "") })
	owner := s3Client(s.cfg, s.cfg.Main)
	checkAccess(&unexpected, "Deny * 소유자", false, func() error { return getObjectErr(owner, denied, key, "") })
	assertNoUnexpected(t, unexpected)
}

// API 동작·경계값 (AWS 실측 기준)

// 정책 문서 크기 상한(바이트)
const policySizeLimit = 20480

// aws:Referer 조건 값 길이를 조절해 정확히 length 바이트인 정책 문서를 만든다
func policyOfLength(t *testing.T, bucket string, length int) string {
	t.Helper()
	base := len(policyOfReferer(bucket, ""))
	policy := policyOfReferer(bucket, strings.Repeat("x", length-base))
	if len(policy) != length {
		t.Fatalf("policy length = %d, want %d", len(policy), length)
	}
	return policy
}

func policyOfReferer(bucket, referer string) string {
	return policyDocumentVersion("2012-10-17", denyGetObjectStatement(bucket, map[string]any{
		"Condition": map[string]any{"StringEquals": map[string]any{"aws:Referer": referer}},
	}))
}

// 저장된 정책이 policy 와 같은지 확인한다
func assertStoredPolicy(t *testing.T, s *suite, bucket, policy string) {
	t.Helper()
	got, err := s.client.GetBucketPolicy(context.Background(), &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if !equalJSONPolicy(aws.ToString(got.Policy), policy) {
		t.Fatalf("policy mismatch: %s", aws.ToString(got.Policy))
	}
}

func TestBucketPolicyOverwrite(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	key := "testBucketPolicyOverwrite"
	bucket := s.bucket(t, 108)
	put(t, s, bucket, key, "content", nil)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", nil))
	waitPolicyPropagation(s)

	var unexpected []string
	first := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "첫 정책 GetObject", true, func() error { return getObjectErr(first, bucket, key, "") })

	// 다시 넣으면 문장을 더하는 것이 아니라 정책 전체가 바뀐다
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:PutObject", bucketARN(bucket)+"/*", nil))
	waitPolicyPropagation(s)

	got, err := s.client.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	var stored struct {
		Statement []struct {
			Action any
		}
	}
	if err := json.Unmarshal([]byte(aws.ToString(got.Policy)), &stored); err != nil {
		t.Fatal(err)
	}
	if len(stored.Statement) != 1 || stored.Statement[0].Action != "s3:PutObject" {
		t.Fatalf("stored policy = %s, want one s3:PutObject statement", aws.ToString(got.Policy))
	}

	second := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "두 번째 정책 PutObject", true, func() error { return putObjectErr(second, bucket, "new", "x", nil) })
	checkAccess(&unexpected, "두 번째 정책 GetObject", false, func() error { return getObjectErr(second, bucket, key, "") })
	assertNoUnexpected(t, unexpected)
}

func TestBucketPolicyContentMd5(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 109)
	policy := policyDocumentVersion("2012-10-17", denyGetObjectStatement(bucket, nil))
	putWithMD5 := func(contentMD5 string) error {
		_, err := s.client.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(policy), ContentMD5: aws.String(contentMD5)})
		return err
	}

	// 본문과 다른 MD5
	assertS3Error(t, putWithMD5(md5Base64("other")), 400, "BadDigest")
	// MD5 형식이 아닌 값
	assertS3Error(t, putWithMD5("YWJj"), 400, "InvalidDigest")
	_, err := s.client.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucketPolicy")

	// 맞는 MD5 면 저장된다
	if err := putWithMD5(md5Base64(policy)); err != nil {
		t.Fatalf("PutBucketPolicy: %v", err)
	}
	assertStoredPolicy(t, s, bucket, policy)
}

func TestBucketPolicyConfirmRemoveSelf(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 110)

	// x-amz-confirm-remove-self-bucket-access 를 붙여도 버킷 소유자는 정책을 넣고 바꿀 수 있다
	for _, confirm := range []bool{true, false} {
		policy := policyDocumentVersion("2012-10-17", denyGetObjectStatement(bucket, map[string]any{"Sid": fmt.Sprintf("confirm-%t", confirm)}))
		if _, err := s.client.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), Policy: aws.String(policy),
			ConfirmRemoveSelfBucketAccess: aws.Bool(confirm)}); err != nil {
			t.Fatalf("PutBucketPolicy(confirm=%t): %v", confirm, err)
		}
		assertStoredPolicy(t, s, bucket, policy)
	}
	if _, err := s.client.DeleteBucketPolicy(ctx, &s3.DeleteBucketPolicyInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
}

func TestBucketPolicyRecreateBucket(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 111)
	putPolicyStatements(t, s, bucket, denyGetObjectStatement(bucket, nil))
	if _, err := s.client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}

	// 같은 이름으로 다시 만든 버킷에는 정책이 없다. AWS 는 지운 직후 잠시 409 를 줄 수 있다
	// 다시 만든 버킷은 s.bucket 이 등록한 정리 단계에서 지운다
	for attempt := 0; ; attempt++ {
		_, err := s.client.CreateBucket(ctx, createBucketInput(s.cfg, bucket))
		if err == nil {
			break
		}
		if status, _, _ := policyErrorLabel(err); status != 409 || attempt >= 30 {
			t.Fatalf("CreateBucket: %v", err)
		}
		time.Sleep(accessRetryDelay)
	}
	_, err := s.client.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucketPolicy")
}

func TestBucketPolicySizeBoundary(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 112)

	// 20480 바이트까지 저장된다
	limit := policyOfLength(t, bucket, policySizeLimit)
	putPolicyDocument(t, s, bucket, limit)
	assertStoredPolicy(t, s, bucket, limit)

	// 1 바이트 넘으면 거부된다
	assertMalformedPolicy(t, s, bucket, policyOfLength(t, bucket, policySizeLimit+1))

	// 크기는 공백을 뺀 정규화 문서로 잰다. 안쪽·뒤쪽 공백으로 20480 바이트를 넘겨도 저장된다
	spaced := "{" + strings.Repeat(" ", 500) + limit[1:] + strings.Repeat(" ", 200)
	putPolicyDocument(t, s, bucket, spaced)
	assertStoredPolicy(t, s, bucket, limit)

	// 첫 바이트가 '{' 가 아니면 크기와 상관없이 거부된다
	assertMalformedPolicy(t, s, bucket, " "+policyOfLength(t, bucket, 400))
	assertStoredPolicy(t, s, bucket, limit)
}

func TestBucketPolicyServerSideEncryption(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	// 서브 사용자의 업로드를 허용하고, 암호화 헤더 조건으로 거부하는 문장을 더한다
	notEquals := s.bucket(t, 113)
	isNull := s.bucket(t, 113)
	cases := []struct {
		bucket, label string
		condition     map[string]any
	}{
		{notEquals, "StringNotEquals ", policyConditionOf("StringNotEquals", "s3:x-amz-server-side-encryption", "AES256")},
		{isNull, "Null ", policyConditionOf("Null", "s3:x-amz-server-side-encryption", "true")},
	}
	for _, c := range cases {
		resource := bucketARN(c.bucket) + "/*"
		putPolicyStatements(t, s, c.bucket, effectStatement(s, "Allow", "s3:PutObject", resource, nil),
			effectStatement(s, "Deny", "s3:PutObject", resource, map[string]any{"Condition": c.condition}))
	}
	waitPolicyPropagation(s)

	var unexpected []string
	for _, c := range cases {
		alt := s3Client(s.cfg, s.cfg.Alt)
		checkAccess(&unexpected, c.label+"AES256", true, func() error {
			return putObjectErr(alt, c.bucket, "aes256", "x", func(input *s3.PutObjectInput) {
				input.ServerSideEncryption = types.ServerSideEncryptionAes256
			})
		})
		// 헤더가 없으면 키가 없다. StringNotEquals 는 키가 없어도 참이고, Null true 도 참이다
		checkAccess(&unexpected, c.label+"헤더 없음", false, func() error { return putObjectErr(alt, c.bucket, "none", "x", nil) })
	}
	assertNoUnexpected(t, unexpected)
}

// 추가 규칙 (AWS 실측 기준)

// 모든 주체에 GetObject 를 허용하고 condition 으로 좁히는 정책을 넣은, 오브젝트 k 가 있는 버킷
func createAnyPrincipalBucketWith(t *testing.T, s *suite, testID int, condition map[string]any) string {
	t.Helper()
	bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, testID)
	put(t, s, bucket, "k", "x", nil)
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*",
		map[string]any{"Principal": "*", "Condition": condition}))
	return bucket
}

// 저장된 정책의 문장 목록
func storedStatements(t *testing.T, s *suite, bucket string) []map[string]any {
	t.Helper()
	out, err := s.client.GetBucketPolicy(context.Background(), &s3.GetBucketPolicyInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	var policy struct {
		Statement []map[string]any
	}
	if err := json.Unmarshal([]byte(aws.ToString(out.Policy)), &policy); err != nil {
		t.Fatalf("policy %s: %v", aws.ToString(out.Policy), err)
	}
	return policy.Statement
}

func TestBucketPolicyPrincipalArnCondition(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	altID := aws.ToString(s.wrongOwner())
	// 주체 ARN·사용자 ID 조건별로 버킷을 만든다. AWS 의 서브 사용자는 계정 root 다
	cases := []struct {
		label     string
		condition map[string]any
		allowed   bool
	}{
		{"ArnEquals root", policyConditionOf("ArnEquals", "aws:PrincipalArn", rootArnOf(altID)), true},
		{"ArnLike 계정:*", policyConditionOf("ArnLike", "aws:PrincipalArn", "arn:aws:iam::"+altID+":*"), true},
		{"ArnLike user/*", policyConditionOf("ArnLike", "aws:PrincipalArn", "arn:aws:iam::"+altID+":user/*"), false},
		{"ArnEquals 소유자 root", policyConditionOf("ArnEquals", "aws:PrincipalArn", rootArnOf(aws.ToString(s.owner()))), false},
		{"StringEquals aws:userid", policyConditionOf("StringEquals", "aws:userid", altID), true},
	}
	buckets := make([]string, len(cases))
	for i, c := range cases {
		buckets[i] = createAnyPrincipalBucketWith(t, s, 114, c.condition)
	}
	waitPolicyPropagation(s)

	var unexpected []string
	for i, c := range cases {
		bucket := buckets[i]
		alt := s3Client(s.cfg, s.cfg.Alt)
		public := freshAnonymousClient(s)
		checkAccess(&unexpected, c.label+" 서브 사용자", c.allowed, func() error { return getObjectErr(alt, bucket, "k", "") })
		// 익명 요청에는 주체 ARN 이 없다
		checkAccess(&unexpected, c.label+" 익명", false, func() error { return getObjectErr(public, bucket, "k", "") })
	}
	assertNoUnexpected(t, unexpected)
}

func TestBucketPolicyVariable(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	altID := aws.ToString(s.wrongOwner())
	// Resource 의 정책 변수는 요청한 주체의 값으로 바뀐다. root 계정에는 aws:username 이 없다
	variables := []string{"${aws:userid}", "${aws:PrincipalAccount}", "${aws:username}"}
	buckets := make([]string, len(variables))
	for i, variable := range variables {
		bucket := s.bucket(t, 115)
		for _, key := range []string{altID + "/a", "other/a"} {
			put(t, s, bucket, key, "x", nil)
		}
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/"+variable+"/*",
			map[string]any{"Principal": altAccountPrincipal(s)}))
		buckets[i] = bucket
	}
	waitPolicyPropagation(s)

	var unexpected []string
	for i, variable := range variables {
		bucket := buckets[i]
		alt := s3Client(s.cfg, s.cfg.Alt)
		checkAccess(&unexpected, variable+" 자기 경로", variable != "${aws:username}", func() error { return getObjectErr(alt, bucket, altID+"/a", "") })
		checkAccess(&unexpected, variable+" 다른 경로", false, func() error { return getObjectErr(alt, bucket, "other/a", "") })
	}
	assertNoUnexpected(t, unexpected)
}

func TestBucketPolicyServicePrincipal(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 116)
	// 서버 접근 로그 버킷 정책에 쓰는 서비스 주체는 그대로 저장된다
	principal := map[string]any{"Service": "logging.s3.amazonaws.com"}
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:PutObject", bucketARN(bucket)+"/*", map[string]any{"Principal": principal}))
	assertStoredPrincipal(t, s, bucket, 0, principal)
	waitPolicyPropagation(s)

	// 서비스 주체 허용은 사용자 요청에 맞지 않는다
	assertPolicyDenied(t, putObjectErr(s3Client(s.cfg, s.cfg.Alt), bucket, "new", "x", nil))

	// 없는 서비스 이름은 거부된다
	invalid := effectStatement(s, "Allow", "s3:PutObject", bucketARN(bucket)+"/*", map[string]any{"Principal": map[string]any{"Service": "not-a-service"}})
	assertMalformedPolicy(t, s, bucket, policyDocumentVersion("2012-10-17", invalid))
}

func TestBucketPolicySid(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 117)
	// Sid 는 겹치거나 공백·기호가 있어도 저장된다
	sids := []string{"same", "same", "has space", "has-dash_x"}
	statements := make([]map[string]any, len(sids))
	for i, sid := range sids {
		statements[i] = denyGetObjectStatement(bucket, map[string]any{"Sid": sid})
	}
	putPolicyStatements(t, s, bucket, statements...)

	var stored []string
	for _, statement := range storedStatements(t, s, bucket) {
		sid, _ := statement["Sid"].(string)
		stored = append(stored, sid)
	}
	if !reflect.DeepEqual(stored, sids) {
		t.Fatalf("stored sids = %q, want %q", stored, sids)
	}
}

func TestBucketPolicyIpv6(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 118)
	// 형식이 틀린 IPv6 는 거부된다
	for _, invalid := range []string{"2001:db8::/129", "2001:zz8::/32"} {
		statement := denyGetObjectStatement(bucket, map[string]any{"Condition": policyConditionOf("IpAddress", "aws:SourceIp", invalid)})
		assertMalformedPolicy(t, s, bucket, policyDocumentVersion("2012-10-17", statement))
	}

	// IPv6 범위는 넣은 모양 그대로 저장된다. 테스트 요청은 IPv4 라 IPv6 범위와 맞지 않는다
	ranges := []struct {
		label string
		value any
	}{
		{"IPv6", "2001:db8::/32"},
		{"IPv6 전체", "::/0"},
		{"IPv4+IPv6", []string{"0.0.0.0/0", "2001:db8::/32"}},
	}
	buckets := make([]string, len(ranges))
	for i, r := range ranges {
		target := s.bucket(t, 118)
		put(t, s, target, "k", "x", nil)
		condition := policyConditionOf("IpAddress", "aws:SourceIp", r.value)
		putPolicyStatements(t, s, target, effectStatement(s, "Allow", "s3:GetObject", bucketARN(target)+"/*", map[string]any{"Condition": condition}))
		gotJSON, _ := json.Marshal(storedStatements(t, s, target)[0]["Condition"])
		wantJSON, _ := json.Marshal(condition)
		if !equalJSONPolicy(string(gotJSON), string(wantJSON)) {
			t.Fatalf("%s stored condition = %s, want %s", r.label, gotJSON, wantJSON)
		}
		buckets[i] = target
	}
	waitPolicyPropagation(s)

	var unexpected []string
	for i, r := range ranges {
		bucket := buckets[i]
		alt := s3Client(s.cfg, s.cfg.Alt)
		checkAccess(&unexpected, r.label, r.label == "IPv4+IPv6", func() error { return getObjectErr(alt, bucket, "k", "") })
	}
	assertNoUnexpected(t, unexpected)
}

// region 액션·조건 보충 (AWS 실측 기준)

// 설정이 없어서 나는 오류(errorCode)는 권한 판정을 통과한 것으로 본다
func ignoringPolicyError(errorCode string, call func(ctx context.Context) error) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		err := call(ctx)
		var apiErr smithy.APIError
		if err != nil && errors.As(err, &apiErr) && apiErr.ErrorCode() == errorCode {
			return nil
		}
		return err
	}
}

// 버킷 설정 액션과 그 액션으로 판정되는 서브 사용자의 요청
const policyCallTimeout = 30 * time.Second

type policyActionCall struct {
	action string
	call   func() error
}

func bucketConfigCalls(client *s3.Client, bucket string) []policyActionCall {
	b := aws.String(bucket)
	calls := []struct {
		action string
		call   func(ctx context.Context) error
	}{
		{"s3:GetBucketWebsite", ignoringPolicyError("NoSuchWebsiteConfiguration", func(ctx context.Context) error {
			_, err := client.GetBucketWebsite(ctx, &s3.GetBucketWebsiteInput{Bucket: b})
			return err
		})},
		{"s3:PutBucketWebsite", func(ctx context.Context) error {
			_, err := client.PutBucketWebsite(ctx, &s3.PutBucketWebsiteInput{Bucket: b,
				WebsiteConfiguration: &types.WebsiteConfiguration{IndexDocument: &types.IndexDocument{Suffix: aws.String("index.html")}}})
			return err
		}},
		{"s3:DeleteBucketWebsite", func(ctx context.Context) error {
			_, err := client.DeleteBucketWebsite(ctx, &s3.DeleteBucketWebsiteInput{Bucket: b})
			return err
		}},
		{"s3:GetBucketLogging", func(ctx context.Context) error {
			_, err := client.GetBucketLogging(ctx, &s3.GetBucketLoggingInput{Bucket: b})
			return err
		}},
		{"s3:PutBucketLogging", func(ctx context.Context) error {
			_, err := client.PutBucketLogging(ctx, &s3.PutBucketLoggingInput{Bucket: b, BucketLoggingStatus: &types.BucketLoggingStatus{}})
			return err
		}},
		{"s3:GetBucketNotification", func(ctx context.Context) error {
			_, err := client.GetBucketNotificationConfiguration(ctx, &s3.GetBucketNotificationConfigurationInput{Bucket: b})
			return err
		}},
		{"s3:PutBucketNotification", func(ctx context.Context) error {
			_, err := client.PutBucketNotificationConfiguration(ctx, &s3.PutBucketNotificationConfigurationInput{Bucket: b,
				NotificationConfiguration: &types.NotificationConfiguration{}})
			return err
		}},
		{"s3:GetReplicationConfiguration", ignoringPolicyError("ReplicationConfigurationNotFoundError", func(ctx context.Context) error {
			_, err := client.GetBucketReplication(ctx, &s3.GetBucketReplicationInput{Bucket: b})
			return err
		})},
		{"s3:GetBucketOwnershipControls", func(ctx context.Context) error {
			_, err := client.GetBucketOwnershipControls(ctx, &s3.GetBucketOwnershipControlsInput{Bucket: b})
			return err
		}},
		{"s3:PutBucketOwnershipControls", func(ctx context.Context) error {
			_, err := client.PutBucketOwnershipControls(ctx, &s3.PutBucketOwnershipControlsInput{Bucket: b,
				OwnershipControls: &types.OwnershipControls{Rules: []types.OwnershipControlsRule{{ObjectOwnership: types.ObjectOwnershipBucketOwnerEnforced}}}})
			return err
		}},
		{"s3:GetBucketPublicAccessBlock", func(ctx context.Context) error {
			_, err := client.GetPublicAccessBlock(ctx, &s3.GetPublicAccessBlockInput{Bucket: b})
			return err
		}},
		{"s3:PutBucketPublicAccessBlock", func(ctx context.Context) error {
			_, err := client.PutPublicAccessBlock(ctx, &s3.PutPublicAccessBlockInput{Bucket: b,
				PublicAccessBlockConfiguration: &types.PublicAccessBlockConfiguration{BlockPublicAcls: aws.Bool(false), IgnorePublicAcls: aws.Bool(false),
					BlockPublicPolicy: aws.Bool(false), RestrictPublicBuckets: aws.Bool(false)}})
			return err
		}},
		{"s3:GetBucketPolicyStatus", func(ctx context.Context) error {
			_, err := client.GetBucketPolicyStatus(ctx, &s3.GetBucketPolicyStatusInput{Bucket: b})
			return err
		}},
		{"s3:PutBucketVersioning", func(ctx context.Context) error {
			_, err := client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: b,
				VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}})
			return err
		}},
		{"s3:GetInventoryConfiguration", func(ctx context.Context) error {
			_, err := client.ListBucketInventoryConfigurations(ctx, &s3.ListBucketInventoryConfigurationsInput{Bucket: b})
			return err
		}},
		{"s3:PutInventoryConfiguration", func(ctx context.Context) error {
			_, err := client.PutBucketInventoryConfiguration(ctx, &s3.PutBucketInventoryConfigurationInput{Bucket: b, Id: aws.String("inventory"),
				InventoryConfiguration: &types.InventoryConfiguration{Id: aws.String("inventory"), IsEnabled: aws.Bool(false),
					IncludedObjectVersions: types.InventoryIncludedObjectVersionsCurrent,
					Schedule:               &types.InventorySchedule{Frequency: types.InventoryFrequencyDaily},
					Destination: &types.InventoryDestination{S3BucketDestination: &types.InventoryS3BucketDestination{
						Bucket: aws.String(bucketARN(bucket)), Format: types.InventoryFormatCsv}}}})
			return err
		}},
		{"s3:GetMetricsConfiguration", func(ctx context.Context) error {
			_, err := client.ListBucketMetricsConfigurations(ctx, &s3.ListBucketMetricsConfigurationsInput{Bucket: b})
			return err
		}},
		{"s3:PutMetricsConfiguration", func(ctx context.Context) error {
			_, err := client.PutBucketMetricsConfiguration(ctx, &s3.PutBucketMetricsConfigurationInput{Bucket: b, Id: aws.String("metrics"),
				MetricsConfiguration: &types.MetricsConfiguration{Id: aws.String("metrics")}})
			return err
		}},
	}
	// 답하지 않는 서버에서 멈추지 않도록 요청마다 제한 시간을 둔다
	result := make([]policyActionCall, len(calls))
	for i, c := range calls {
		call := c.call
		result[i] = policyActionCall{c.action, func() error {
			ctx, cancel := context.WithTimeout(context.Background(), policyCallTimeout)
			defer cancel()
			return call(ctx)
		}}
	}
	return result
}

func TestBucketPolicyBucketConfigActionsExtra(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	// 액션마다 그 액션 하나만 허용한 버킷을 만든다. 아무 설정 액션도 허용하지 않은 버킷과 비교한다
	none := s.bucket(t, 119)
	putPolicyStatements(t, s, none, effectStatement(s, "Allow", "s3:GetObject", bucketARN(none)+"/*", nil))
	var actions []string
	for _, c := range bucketConfigCalls(s.client, none) {
		actions = append(actions, c.action)
	}
	buckets := make([]string, len(actions))
	for i, action := range actions {
		bucket := s.bucket(t, 119)
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", action, bucketARN(bucket), nil))
		buckets[i] = bucket
	}
	waitPolicyPropagation(s)

	var unexpected []string
	noneCalls := bucketConfigCalls(s3Client(s.cfg, s.cfg.Alt), none)
	for i, action := range actions {
		allowedCalls := bucketConfigCalls(s3Client(s.cfg, s.cfg.Alt), buckets[i])
		checkAccess(&unexpected, action, true, allowedCalls[i].call)
		checkAccess(&unexpected, action+" 허용 없음", false, noneCalls[i].call)
	}
	assertNoUnexpected(t, unexpected)
}

func TestBucketPolicyDeleteBucket(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	// 다른 사용자도 s3:DeleteBucket 을 받으면 빈 버킷을 지울 수 있다
	allowed := s.bucket(t, 120)
	denied := s.bucket(t, 120)
	putPolicyStatements(t, s, allowed, effectStatement(s, "Allow", "s3:DeleteBucket", bucketARN(allowed), nil))
	putPolicyStatements(t, s, denied, effectStatement(s, "Allow", "s3:GetObject", bucketARN(denied)+"/*", nil))
	waitPolicyPropagation(s)

	var unexpected []string
	deleteBucket := func(client *s3.Client, bucket string) func() error {
		return func() error {
			_, err := client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)})
			return err
		}
	}
	checkAccess(&unexpected, "허용 없음", false, deleteBucket(s3Client(s.cfg, s.cfg.Alt), denied))
	checkAccess(&unexpected, "DeleteBucket 허용", true, deleteBucket(s3Client(s.cfg, s.cfg.Alt), allowed))
	assertNoUnexpected(t, unexpected)
	_, err := s.client.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(allowed)})
	assertS3Error(t, err, 404, "NoSuchBucket")
}

func TestBucketPolicyDeleteObjects(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	bucket := s.bucket(t, 121)
	for _, key := range []string{"a/1", "b/1"} {
		put(t, s, bucket, key, "x", nil)
	}
	// DeleteObjects 는 키마다 s3:DeleteObject 로 판정한다
	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:DeleteObject", bucketARN(bucket)+"/a/*", nil))
	waitPolicyPropagation(s)

	alt := s3Client(s.cfg, s.cfg.Alt)
	var response *s3.DeleteObjectsOutput
	for attempt := 0; attempt <= accessRetryCount; attempt++ {
		out, err := alt.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(bucket), Delete: &types.Delete{Objects: []types.ObjectIdentifier{
			{Key: aws.String("a/1")}, {Key: aws.String("b/1")}}}})
		if err != nil {
			t.Fatal(err)
		}
		response = out
		if len(response.Deleted) != 0 {
			break
		}
		time.Sleep(accessRetryDelay)
	}
	deleted := []string{}
	for _, object := range response.Deleted {
		deleted = append(deleted, aws.ToString(object.Key))
	}
	errorList := []string{}
	for _, e := range response.Errors {
		errorList = append(errorList, aws.ToString(e.Key)+" "+aws.ToString(e.Code))
	}
	if !reflect.DeepEqual(deleted, []string{"a/1"}) {
		t.Errorf("Deleted = %q, want [a/1]", deleted)
	}
	if !reflect.DeepEqual(errorList, []string{"b/1 AccessDenied"}) {
		t.Errorf("Errors = %q, want [b/1 AccessDenied]", errorList)
	}
	listed, err := s.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{}
	for _, object := range listed.Contents {
		keys = append(keys, aws.ToString(object.Key))
	}
	if !reflect.DeepEqual(keys, []string{"b/1"}) {
		t.Errorf("keys = %q, want [b/1]", keys)
	}
}

func TestBucketPolicyVersionActionsMore(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	// 버전을 지정한 요청은 버전 액션으로 판정한다
	cases := []struct {
		label   string
		actions []string
	}{
		{"copy GetObject", []string{"s3:GetObject", "s3:PutObject"}},
		{"copy GetObjectVersion", []string{"s3:GetObjectVersion", "s3:PutObject"}},
		{"tagging DeleteObjectTagging", []string{"s3:DeleteObjectTagging"}},
		{"tagging DeleteObjectVersionTagging", []string{"s3:DeleteObjectVersionTagging"}},
		{"acl PutObjectAcl", []string{"s3:PutObjectAcl"}},
		{"acl PutObjectVersionAcl", []string{"s3:PutObjectVersionAcl"}},
	}
	buckets := make([]string, len(cases))
	versions := make([]*string, len(cases))
	for i, c := range cases {
		bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 122)
		enableVersioning(t, s, bucket)
		var tagging *string
		if strings.HasPrefix(c.label, "tagging") {
			tagging = aws.String("a=b")
		}
		first, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("k"), Body: strings.NewReader("v1"), Tagging: tagging})
		if err != nil {
			t.Fatal(err)
		}
		if err := putObjectErr(s.client, bucket, "k", "v2", func(input *s3.PutObjectInput) { input.Tagging = tagging }); err != nil {
			t.Fatal(err)
		}
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", c.actions, bucketARN(bucket)+"/*", nil))
		buckets[i] = bucket
		versions[i] = first.VersionId
	}
	waitPolicyPropagation(s)

	var unexpected []string
	for i, c := range cases {
		label, bucket, versionID := c.label, buckets[i], versions[i]
		versionAction := strings.HasSuffix(label, "Version") || strings.HasSuffix(label, "VersionTagging") || strings.HasSuffix(label, "VersionAcl")
		alt := s3Client(s.cfg, s.cfg.Alt)
		var byVersion, current func() error
		switch {
		case strings.HasPrefix(label, "copy"):
			copyTo := func(source *string, key string) func() error {
				return func() error {
					_, err := alt.CopyObject(ctx, &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), CopySource: source})
					return err
				}
			}
			byVersion = copyTo(copySource(bucket, "k", aws.ToString(versionID)), "copy1")
			current = copyTo(copySource(bucket, "k", ""), "copy2")
		case strings.HasPrefix(label, "tagging"):
			deleteTagging := func(version *string) func() error {
				return func() error {
					_, err := alt.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String("k"), VersionId: version})
					return err
				}
			}
			byVersion = deleteTagging(versionID)
			current = deleteTagging(nil)
		default:
			putACL := func(version *string) func() error {
				return func() error {
					_, err := alt.PutObjectAcl(ctx, &s3.PutObjectAclInput{Bucket: aws.String(bucket), Key: aws.String("k"), VersionId: version, ACL: types.ObjectCannedACLPrivate})
					return err
				}
			}
			byVersion = putACL(versionID)
			current = putACL(nil)
		}
		checkAccess(&unexpected, label+" 버전 지정", versionAction, byVersion)
		checkAccess(&unexpected, label+" 최신", !versionAction, current)
	}
	assertNoUnexpected(t, unexpected)
}

func TestBucketPolicyCopyTagging(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	ctx := context.Background()
	// 태그가 있는 원본을 태그째 복사하려면 s3:GetObjectTagging 과 s3:PutObjectTagging 이 모두 필요하다
	cases := []struct {
		label   string
		actions []string
	}{
		{"Get·Put", []string{"s3:GetObject", "s3:PutObject"}},
		{"+GetObjectTagging", []string{"s3:GetObject", "s3:PutObject", "s3:GetObjectTagging"}},
		{"+PutObjectTagging", []string{"s3:GetObject", "s3:PutObject", "s3:PutObjectTagging"}},
		{"+둘 다", []string{"s3:GetObject", "s3:PutObject", "s3:GetObjectTagging", "s3:PutObjectTagging"}},
	}
	buckets := make([]string, len(cases))
	for i, c := range cases {
		bucket := s.bucket(t, 123)
		if err := putObjectErr(s.client, bucket, "tagged", "x", func(input *s3.PutObjectInput) { input.Tagging = aws.String("a=b") }); err != nil {
			t.Fatal(err)
		}
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", c.actions, bucketARN(bucket)+"/*", nil))
		buckets[i] = bucket
	}
	waitPolicyPropagation(s)

	var unexpected []string
	for i, c := range cases {
		bucket := buckets[i]
		alt := s3Client(s.cfg, s.cfg.Alt)
		checkAccess(&unexpected, c.label+" 태그 복사", c.label == "+둘 다", func() error {
			_, err := alt.CopyObject(ctx, &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String("copy"), CopySource: copySource(bucket, "tagged", "")})
			return err
		})
		// 태그를 바꿔 넣으면(태그 없이) 태그 권한이 필요 없다
		checkAccess(&unexpected, c.label+" 태그 REPLACE", true, func() error {
			_, err := alt.CopyObject(ctx, &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String("replace"), CopySource: copySource(bucket, "tagged", ""),
				TaggingDirective: types.TaggingDirectiveReplace})
			return err
		})
	}
	assertNoUnexpected(t, unexpected)
	tags, err := s.client.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String(buckets[len(cases)-1]), Key: aws.String("copy")})
	if err != nil {
		t.Fatal(err)
	}
	if len(tags.TagSet) != 1 || aws.ToString(tags.TagSet[0].Key) != "a" || aws.ToString(tags.TagSet[0].Value) != "b" {
		t.Fatalf("TagSet = %v, want [a=b]", tags.TagSet)
	}
}

func TestBucketPolicyResourceAccount(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	// 리소스(버킷)를 가진 계정으로 판정한다
	owner, other := aws.ToString(s.owner()), aws.ToString(s.wrongOwner())
	cases := []struct {
		label     string
		condition map[string]any
	}{
		{"aws:ResourceAccount 소유자", policyConditionOf("StringEquals", "aws:ResourceAccount", owner)},
		{"s3:ResourceAccount 소유자", policyConditionOf("StringEquals", "s3:ResourceAccount", owner)},
		{"aws:ResourceAccount 다른 계정", policyConditionOf("StringEquals", "aws:ResourceAccount", other)},
	}
	buckets := make([]string, len(cases))
	for i, c := range cases {
		bucket := s.bucket(t, 124)
		put(t, s, bucket, "k", "x", nil)
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/*", map[string]any{"Condition": c.condition}))
		buckets[i] = bucket
	}
	waitPolicyPropagation(s)

	var unexpected []string
	for i, c := range cases {
		bucket := buckets[i]
		alt := s3Client(s.cfg, s.cfg.Alt)
		checkAccess(&unexpected, c.label, strings.HasSuffix(c.label, "소유자"), func() error { return getObjectErr(alt, bucket, "k", "") })
	}
	assertNoUnexpected(t, unexpected)
}

func TestBucketPolicyConditionalWriteKey(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	bucket := s.bucket(t, 125)
	// s3:if-none-match 가 없는 업로드를 거부해 조건부 쓰기만 받는다
	putPolicyStatements(t, s, bucket,
		effectStatement(s, "Allow", "s3:PutObject", bucketARN(bucket)+"/*", nil),
		effectStatement(s, "Deny", "s3:PutObject", bucketARN(bucket)+"/*",
			map[string]any{"Condition": policyConditionOf("Null", "s3:if-none-match", "true")}))
	waitPolicyPropagation(s)

	var unexpected []string
	alt := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "If-None-Match:*", true, func() error {
		return putObjectErr(alt, bucket, "conditional", "x", func(input *s3.PutObjectInput) { input.IfNoneMatch = aws.String("*") })
	})
	checkAccess(&unexpected, "헤더 없음", false, func() error { return putObjectErr(alt, bucket, "plain", "x", nil) })
	assertNoUnexpected(t, unexpected)
}

func TestBucketPolicyOperatorsMore(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	altID := aws.ToString(s.wrongOwner())
	cases := []struct {
		label     string
		condition map[string]any
		allowed   bool
		put       bool
	}{
		{"ArnNotEquals 다른 계정", policyConditionOf("ArnNotEquals", "aws:PrincipalArn", "arn:aws:iam::111122223333:root"), true, false},
		{"ArnNotLike 서브 사용자 계정", policyConditionOf("ArnNotLike", "aws:PrincipalArn", "arn:aws:iam::"+altID+":*"), false, false},
		{"DateEquals 과거", policyConditionOf("DateEquals", "aws:CurrentTime", "2020-01-01T00:00:00Z"), false, false},
		{"DateNotEquals 과거", policyConditionOf("DateNotEquals", "aws:CurrentTime", "2020-01-01T00:00:00Z"), true, false},
		// 키가 없으면 ForAllValues 는 참이다. 태그 없는 업로드는 허용된다
		{"ForAllValues 태그 없음", policyConditionOf("ForAllValues:StringEquals", "s3:RequestObjectTagKeys", []string{"a"}), true, true},
		// IfExists 는 키가 없으면 참이다
		{"StringNotEqualsIfExists 헤더 없음", policyConditionOf("StringNotEqualsIfExists", "s3:x-amz-storage-class", "GLACIER"), true, true},
	}
	buckets := make([]string, len(cases))
	for i, c := range cases {
		bucket := s.bucket(t, 126)
		put(t, s, bucket, "k", "x", nil)
		action := "s3:GetObject"
		if c.put {
			action = "s3:PutObject"
		}
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", action, bucketARN(bucket)+"/*", map[string]any{"Condition": c.condition}))
		buckets[i] = bucket
	}
	waitPolicyPropagation(s)

	var unexpected []string
	for i, c := range cases {
		bucket := buckets[i]
		alt := s3Client(s.cfg, s.cfg.Alt)
		call := func() error { return getObjectErr(alt, bucket, "k", "") }
		if c.put {
			call = func() error { return putObjectErr(alt, bucket, "new", "x", nil) }
		}
		checkAccess(&unexpected, c.label, c.allowed, call)
	}
	assertNoUnexpected(t, unexpected)
}

// endregion

// region 전역 조건 키·정책 변수 문법 (AWS 실측 기준)

func TestBucketPolicyGlobalConditionKeys(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	region := policyRegion(s)
	otherRegion := "us-west-1"
	if region == "us-west-1" {
		otherRegion = "eu-west-1"
	}
	// 모든 주체에 GetObject 를 허용하고 전역 조건 키로 좁힌다. 기대값: {서브 사용자, 익명}
	cases := []struct {
		label     string
		condition map[string]any
		expected  [2]bool
	}{
		{"PrincipalType Account", policyConditionOf("StringEquals", "aws:PrincipalType", "Account"), [2]bool{true, false}},
		{"PrincipalType Anonymous", policyConditionOf("StringEquals", "aws:PrincipalType", "Anonymous"), [2]bool{false, true}},
		{"PrincipalType User", policyConditionOf("StringEquals", "aws:PrincipalType", "User"), [2]bool{false, false}},
		// 액세스 키 요청에는 MFA 키가 없다
		{"MultiFactorAuthPresent Bool true", policyConditionOf("Bool", "aws:MultiFactorAuthPresent", "true"), [2]bool{false, false}},
		{"MultiFactorAuthPresent BoolIfExists false", policyConditionOf("BoolIfExists", "aws:MultiFactorAuthPresent", "false"), [2]bool{true, true}},
		{"MultiFactorAuthPresent Null true", policyConditionOf("Null", "aws:MultiFactorAuthPresent", "true"), [2]bool{true, true}},
		{"PrincipalOrgID", policyConditionOf("StringEquals", "aws:PrincipalOrgID", "o-a1b2c3d4e5"), [2]bool{false, false}},
		{"PrincipalIsAWSService false", policyConditionOf("Bool", "aws:PrincipalIsAWSService", "false"), [2]bool{true, false}},
		{"SourceArn Null true", policyConditionOf("Null", "aws:SourceArn", "true"), [2]bool{true, true}},
		{"RequestedRegion 요청 리전", policyConditionOf("StringEquals", "aws:RequestedRegion", region), [2]bool{true, true}},
		{"RequestedRegion 다른 리전", policyConditionOf("StringEquals", "aws:RequestedRegion", otherRegion), [2]bool{false, false}},
	}
	buckets := make([]string, len(cases))
	for i, c := range cases {
		buckets[i] = createAnyPrincipalBucketWith(t, s, 127, c.condition)
	}
	waitPolicyPropagation(s)

	var unexpected []string
	for i, c := range cases {
		bucket := buckets[i]
		alt := s3Client(s.cfg, s.cfg.Alt)
		public := freshAnonymousClient(s)
		checkAccess(&unexpected, c.label+" 서브 사용자", c.expected[0], func() error { return getObjectErr(alt, bucket, "k", "") })
		checkAccess(&unexpected, c.label+" 익명", c.expected[1], func() error { return getObjectErr(public, bucket, "k", "") })
	}
	assertNoUnexpected(t, unexpected)
}

func TestBucketPolicyVariableSpecialChars(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	requireAltUser(t, s)
	altID := aws.ToString(s.wrongOwner())
	// ${*}·${?}·${$} 는 글자 그대로, ${키, '기본값'} 은 키가 없을 때 기본값으로 바뀐다
	cases := []struct {
		variable string
		keys     [2]string
	}{
		{"${*}", [2]string{"*/a", "x/a"}},
		{"${?}", [2]string{"?/a", "x/a"}},
		{"${$}", [2]string{"$/a", "x/a"}},
		{"${aws:username, 'guest'}", [2]string{"guest/a", "other/a"}},
	}
	buckets := make([]string, len(cases))
	for i, c := range cases {
		bucket := s.bucket(t, 128)
		for _, key := range c.keys {
			put(t, s, bucket, key, "x", nil)
		}
		putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", "s3:GetObject", bucketARN(bucket)+"/"+c.variable+"/*",
			map[string]any{"Principal": altAccountPrincipal(s)}))
		buckets[i] = bucket
	}

	// 조건 값의 정책 변수: 자기 ID 접두어만 목록을 볼 수 있다
	listBucket := s.bucket(t, 128)
	putPolicyStatements(t, s, listBucket, effectStatement(s, "Allow", "s3:ListBucket", bucketARN(listBucket),
		map[string]any{"Principal": altAccountPrincipal(s), "Condition": policyConditionOf("StringLike", "s3:prefix", "${aws:userid}/*")}))
	waitPolicyPropagation(s)

	var unexpected []string
	for i, c := range cases {
		bucket := buckets[i]
		alt := s3Client(s.cfg, s.cfg.Alt)
		checkAccess(&unexpected, c.variable+" "+c.keys[0], true, func() error { return getObjectErr(alt, bucket, c.keys[0], "") })
		checkAccess(&unexpected, c.variable+" "+c.keys[1], false, func() error { return getObjectErr(alt, bucket, c.keys[1], "") })
	}
	alt := s3Client(s.cfg, s.cfg.Alt)
	checkAccess(&unexpected, "s3:prefix 자기 ID", true, func() error {
		return listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(listBucket), Prefix: aws.String(altID + "/")})
	})
	checkAccess(&unexpected, "s3:prefix 다른 ID", false, func() error {
		return listV2Err(alt, &s3.ListObjectsV2Input{Bucket: aws.String(listBucket), Prefix: aws.String("other/")})
	})
	assertNoUnexpected(t, unexpected)
}

// endregion
