package s3tests

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const (
	backendVersionHeader           = "x-ifs-version-id"
	backendKSANVersionHeader       = "x-ksan-version-id"
	backendDeleteMarkerHeader      = "x-ifs-delete-marker-version-id"
	backendKSANDeleteHeader        = "x-ksan-delete-marker-version-id"
	backendReplicationStatusHeader = "x-amz-replication-status"
	backendMB                      = 1024 * 1024
	backendPartSize                = 5 * backendMB
	backendObjectSize              = 10 * backendMB
)

// [Versioning] PutObject가 정상 동작하는지 확인
func TestPutObjectVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket, key, body := s.bucket(t, 11), "TestPutObjectVersioning", "test content"
	enableVersioning(t, s, bucket)
	out := mustBackendPut(t, backend, bucket, key, []byte(body), nil, "")
	versionID := aws.ToString(out.VersionId)
	requireVersionID(t, versionID)
	assertBackendBody(t, s.client, bucket, key, []byte(body), versionID)
}

// [Versioning] PutObject 버전 정보 추가시 정상 동작 확인
func TestPutObjectVersioningWithVersionId(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket := s.bucket(t, 12)
	sourceKey, targetKey := "TestPutObjectVersioningWithVersionIdSource", "TestPutObjectVersioningWithVersionIdTarget"
	enableVersioning(t, s, bucket)
	source := put(t, s, bucket, sourceKey, "test content", nil)
	versionID := aws.ToString(source.VersionId)
	requireVersionID(t, versionID)
	mustBackendPut(t, backend, bucket, targetKey, []byte("test content2"), nil, versionID)
	assertBackendBody(t, s.client, bucket, targetKey, []byte("test content2"), versionID)
}

// [Versioning] GetObject가 정상 동작하는지 확인
func TestGetObjectVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket, key, body := s.bucket(t, 13), "TestGetObjectVersioning", "test content"
	enableVersioning(t, s, bucket)
	source := put(t, s, bucket, key, body, nil)
	versionID := aws.ToString(source.VersionId)
	requireVersionID(t, versionID)
	assertBackendBody(t, backend, bucket, key, []byte(body), versionID)
}

// [Versioning] DeleteObject가 정상 동작하는지 확인
func TestDeleteObjectVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, key, body := s.bucket(t, 14), "TestDeleteObjectVersioning", "test content"
	enableVersioning(t, s, bucket)
	source := put(t, s, bucket, key, body, nil)
	versionID := aws.ToString(source.VersionId)
	requireVersionID(t, versionID)
	marker, err := backend.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	requireVersionID(t, aws.ToString(marker.VersionId))
	listed := listBackendVersions(t, s.client, bucket)
	if len(listed.Versions) != 1 || len(listed.DeleteMarkers) != 1 {
		t.Fatalf("versions=%d deleteMarkers=%d, want 1/1", len(listed.Versions), len(listed.DeleteMarkers))
	}
	if _, err := backend.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID)}); err != nil {
		t.Fatal(err)
	}
	listed = listBackendVersions(t, s.client, bucket)
	if len(listed.Versions) != 0 || len(listed.DeleteMarkers) != 1 {
		t.Fatalf("versions=%d deleteMarkers=%d, want 0/1", len(listed.Versions), len(listed.DeleteMarkers))
	}
}

// [Versioning] DeleteObjects가 정상 동작하는지 확인
func TestDeleteObjectsVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, prefix, body := s.bucket(t, 15), "TestDeleteObjectsVersioning", "test content"
	enableVersioning(t, s, bucket)
	keys := make([]string, 5)
	objects := make([]types.ObjectIdentifier, 5)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s-%d", prefix, i)
		putOut := put(t, s, bucket, keys[i], body, nil)
		requireVersionID(t, aws.ToString(putOut.VersionId))
		objects[i] = types.ObjectIdentifier{Key: aws.String(keys[i])}
	}
	deleted, err := backend.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(bucket), Delete: &types.Delete{Objects: objects}})
	if err != nil {
		t.Fatal(err)
	}
	if len(deleted.Deleted) != 5 {
		t.Fatalf("deleted=%d, want 5", len(deleted.Deleted))
	}
	listed := listBackendVersions(t, s.client, bucket)
	if len(listed.Versions) != 5 || len(listed.DeleteMarkers) != 5 {
		t.Fatalf("versions=%d deleteMarkers=%d, want 5/5", len(listed.Versions), len(listed.DeleteMarkers))
	}
	purge := make([]types.ObjectIdentifier, 0, 10)
	for _, version := range listed.Versions {
		purge = append(purge, types.ObjectIdentifier{Key: version.Key, VersionId: version.VersionId})
	}
	for _, marker := range listed.DeleteMarkers {
		purge = append(purge, types.ObjectIdentifier{Key: marker.Key, VersionId: marker.VersionId})
	}
	finalDelete, err := backend.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(bucket), Delete: &types.Delete{Objects: purge}})
	if err != nil {
		t.Fatal(err)
	}
	if len(finalDelete.Deleted) != 10 {
		t.Fatalf("final deleted=%d, want 10", len(finalDelete.Deleted))
	}
	listed = listBackendVersions(t, s.client, bucket)
	if len(listed.Versions) != 0 || len(listed.DeleteMarkers) != 0 {
		t.Fatalf("versions=%d deleteMarkers=%d, want 0/0", len(listed.Versions), len(listed.DeleteMarkers))
	}
}

// [Versioning] HeadObject가 정상 동작하는지 확인
func TestHeadObjectVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, key, body := s.bucket(t, 16), "TestHeadObjectVersioning", "test content"
	enableVersioning(t, s, bucket)
	source := put(t, s, bucket, key, body, nil)
	versionID := aws.ToString(source.VersionId)
	requireVersionID(t, versionID)
	head, err := backend.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID)})
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToInt64(head.ContentLength) != int64(len(body)) || aws.ToString(head.VersionId) != versionID {
		t.Fatalf("length=%v version=%q", head.ContentLength, aws.ToString(head.VersionId))
	}
}

// [Versioning] CopyObject가 정상 동작하는지 확인
func TestCopyObjectVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	sourceBucket, targetBucket := s.bucket(t, 17), s.bucket(t, 17)
	sourceKey, intermediateKey, targetKey, body := "TestCopyObjectVersioningSource", "TestCopyObjectVersioningIntermediate", "TestCopyObjectVersioningTarget", "test content"
	enableVersioning(t, s, sourceBucket)
	enableVersioning(t, s, targetBucket)
	source := put(t, s, sourceBucket, sourceKey, body, nil)
	sourceVersionID := aws.ToString(source.VersionId)
	requireVersionID(t, sourceVersionID)
	intermediate, err := s.client.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket: aws.String(sourceBucket), Key: aws.String(intermediateKey),
		CopySource: aws.String(backendCopySource(sourceBucket, sourceKey, sourceVersionID)),
	})
	if err != nil {
		t.Fatal(err)
	}
	targetVersionID := aws.ToString(intermediate.VersionId)
	requireVersionID(t, targetVersionID)
	_, err = backend.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket: aws.String(targetBucket), Key: aws.String(targetKey),
		CopySource: aws.String(backendCopySource(sourceBucket, intermediateKey, targetVersionID)),
	}, versionOption(targetVersionID))
	if err != nil {
		t.Fatal(err)
	}
	assertBackendBody(t, s.client, targetBucket, targetKey, []byte(body), targetVersionID)
}

// [Versioning] MultipartUpload가 정상 동작하는지 확인
func TestMultipartUploadVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket, key := s.bucket(t, 18), "TestMultipartUploadVersioning"
	enableVersioning(t, s, bucket)
	body := backendPayload(backendObjectSize)
	versionID := backendMultipart(t, backend, bucket, key, body, nil, "")
	requireVersionID(t, versionID)
	assertBackendHead(t, s.client, bucket, key, versionID, int64(len(body)), nil)
	assertBackendRanges(t, s.client, bucket, key, versionID, body, backendMB)
}

// [Versioning] PutObjectAcl가 정상 동작하는지 확인
func TestPutObjectAclVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, key, body := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 19), "TestPutObjectAclVersioning", "test content"
	enableVersioning(t, s, bucket)
	source := put(t, s, bucket, key, body, nil)
	versionID := aws.ToString(source.VersionId)
	requireVersionID(t, versionID)
	_, err := backend.PutObjectAcl(ctx, &s3.PutObjectAclInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID), ACL: types.ObjectCannedACLPublicRead})
	if err != nil {
		t.Fatal(err)
	}
	assertBackendPublicReadACL(t, s.client, bucket, key, versionID)
}

// [Versioning] GetObjectAcl가 정상 동작하는지 확인
func TestGetObjectAclVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, key, body := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 20), "TestGetObjectAclVersioning", "test content"
	enableVersioning(t, s, bucket)
	source, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte(body)), ACL: types.ObjectCannedACLPublicRead,
	})
	if err != nil {
		t.Fatal(err)
	}
	versionID := aws.ToString(source.VersionId)
	requireVersionID(t, versionID)
	assertBackendPublicReadACL(t, backend, bucket, key, versionID)
}

// [Versioning] PutObjectTagging가 정상 동작하는지 확인
func TestPutObjectTaggingVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket, key, body := s.bucket(t, 21), "TestPutObjectTaggingVersioning", "test content"
	enableVersioning(t, s, bucket)
	source := put(t, s, bucket, key, body, nil)
	versionID := aws.ToString(source.VersionId)
	requireVersionID(t, versionID)
	backendPutTag(t, backend, bucket, key, versionID)
	assertBackendTags(t, s.client, bucket, key, versionID, backendTags())
}

// [Versioning] GetObjectTagging가 정상 동작하는지 확인
func TestGetObjectTaggingVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket, key, body := s.bucket(t, 22), "TestGetObjectTaggingVersioning", "test content"
	enableVersioning(t, s, bucket)
	source := put(t, s, bucket, key, body, nil)
	versionID := aws.ToString(source.VersionId)
	requireVersionID(t, versionID)
	backendPutTag(t, s.client, bucket, key, versionID)
	assertBackendTags(t, backend, bucket, key, versionID, backendTags())
}

// [Versioning] DeleteObjectTagging가 정상 동작하는지 확인
func TestDeleteObjectTaggingVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, key, body := s.bucket(t, 23), "TestDeleteObjectTaggingVersioning", "test content"
	enableVersioning(t, s, bucket)
	source := put(t, s, bucket, key, body, nil)
	versionID := aws.ToString(source.VersionId)
	requireVersionID(t, versionID)
	backendPutTag(t, s.client, bucket, key, versionID)
	if _, err := backend.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID)}); err != nil {
		t.Fatal(err)
	}
	assertBackendTags(t, s.client, bucket, key, versionID, nil)
}

// [Versioning] PutObjectRetention가 정상 동작하는지 확인
func TestPutObjectRetentionVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket := backendLockBucket(t, s)
	key := "TestPutObjectRetentionVersioning"
	putOut := put(t, s, bucket, key, "retained", nil)
	versionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, versionID)
	until := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Millisecond)
	retention := &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeGovernance, RetainUntilDate: &until}
	if _, err := backend.PutObjectRetention(ctx, &s3.PutObjectRetentionInput{
		Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID),
		Retention: retention, BypassGovernanceRetention: aws.Bool(true),
	}); err != nil {
		t.Fatal(err)
	}
}

// [Versioning] GetObjectRetention가 정상 동작하는지 확인
func TestGetObjectRetentionVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket := backendLockBucket(t, s)
	key := "TestGetObjectRetentionVersioning"
	putOut := put(t, s, bucket, key, "retained", nil)
	versionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, versionID)
	if out, err := backend.GetObjectRetention(ctx, &s3.GetObjectRetentionInput{
		Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID),
	}); err == nil {
		t.Fatalf("GetObjectRetention succeeded without retention: %#v", out.Retention)
	} else {
		assertAPIError(t, err)
	}
}

// [Versioning] PutObjectRetention 후 GetObjectRetention으로 조회가 정상 동작하는지 확인
func TestPutAndGetObjectRetentionVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket := backendLockBucket(t, s)
	key := "TestPutAndGetObjectRetentionVersioning"
	putOut := put(t, s, bucket, key, "retained", nil)
	versionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, versionID)
	until := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Millisecond)
	retention := &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeGovernance, RetainUntilDate: &until}
	if _, err := backend.PutObjectRetention(ctx, &s3.PutObjectRetentionInput{
		Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID),
		Retention: retention, BypassGovernanceRetention: aws.Bool(true),
	}); err != nil {
		t.Fatal(err)
	}
	out, err := backend.GetObjectRetention(ctx, &s3.GetObjectRetentionInput{
		Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID),
	})
	if err != nil {
		t.Fatal(err)
	}
	if out.Retention == nil || out.Retention.Mode != types.ObjectLockRetentionModeGovernance ||
		out.Retention.RetainUntilDate == nil || !out.Retention.RetainUntilDate.Equal(until) {
		t.Fatalf("retention=%#v", out.Retention)
	}
}

// PutObject 복제가 정상 동작하는지 확인
func TestPutObjectReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	sourceBucket, targetBucket, key := s.bucket(t, 27), s.bucket(t, 27), "TestPutObjectReplication"
	enableVersioning(t, s, sourceBucket)
	enableVersioning(t, s, targetBucket)
	putOut := put(t, s, sourceBucket, key, "test content", nil)
	versionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, versionID)
	backendReplicatePut(t, backend, sourceBucket, key, targetBucket, key, versionID)
	assertBackendBody(t, s.client, targetBucket, key, []byte("test content"), versionID)
	// 복제본은 REPLICA 로 표시되고 원본의 수정 시각을 그대로 갖는다
	ctx := context.Background()
	target, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(targetBucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	target.Body.Close()
	if target.ReplicationStatus != types.ReplicationStatusReplica {
		t.Fatalf("replication status=%q, want %q", target.ReplicationStatus, types.ReplicationStatusReplica)
	}
	source, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(sourceBucket), Key: aws.String(key), VersionId: aws.String(versionID)})
	if err != nil {
		t.Fatal(err)
	}
	if target.LastModified == nil || source.LastModified == nil || !target.LastModified.Equal(*source.LastModified) {
		t.Fatalf("last modified=%v, want %v", target.LastModified, source.LastModified)
	}
}

// PutObject 태그가 복제되는지 확인
func TestPutObjectWithTaggingReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	sourceBucket, targetBucket, key := s.bucket(t, 28), s.bucket(t, 28), "TestPutObjectWithTaggingReplication"
	enableVersioning(t, s, sourceBucket)
	enableVersioning(t, s, targetBucket)
	putOut := put(t, s, sourceBucket, key, "test content", nil)
	versionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, versionID)
	backendPutTag(t, s.client, sourceBucket, key, versionID)
	backendReplicatePut(t, backend, sourceBucket, key, targetBucket, key, versionID)
	assertBackendBody(t, s.client, targetBucket, key, []byte("test content"), versionID)
	assertBackendTags(t, s.client, targetBucket, key, versionID, backendTags())
}

// PutObject 헤더와 메타데이터가 복제되는지 확인
func TestPutObjectWithMetadataReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	sourceBucket, targetBucket, key := s.bucket(t, 29), s.bucket(t, 29), "TestPutObjectWithMetadataReplication"
	enableVersioning(t, s, sourceBucket)
	enableVersioning(t, s, targetBucket)
	metadata := map[string]string{"test-key": "testValue"}
	putOut, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(sourceBucket), Key: aws.String(key), Body: bytes.NewReader([]byte("test content")),
		Metadata: metadata,
	})
	if err != nil {
		t.Fatal(err)
	}
	versionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, versionID)
	backendReplicatePut(t, backend, sourceBucket, key, targetBucket, key, versionID)
	assertBackendBody(t, s.client, targetBucket, key, []byte("test content"), versionID)
	assertBackendHead(t, s.client, targetBucket, key, versionID, int64(len("test content")), metadata)
}

// CopyObject 복제가 정상 동작하는지 확인
func TestCopyObjectReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, sourceKey, intermediateKey, targetKey := s.bucket(t, 30), "TestCopyObjectReplicationSource", "TestCopyObjectReplicationIntermediate", "TestCopyObjectReplicationTarget"
	enableVersioning(t, s, bucket)
	versionID := prepareBackendCopy(t, backendCopySetup{
		client: s.client, bucket: bucket, sourceKey: sourceKey, targetKey: intermediateKey, body: []byte("test content"),
	})
	copyInput := &s3.CopyObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(targetKey),
		CopySource: aws.String(backendCopySource(bucket, intermediateKey, versionID)),
	}
	if _, err := backend.CopyObject(ctx, copyInput, versionOption(versionID)); err != nil {
		t.Fatal(err)
	}
	assertBackendBody(t, s.client, bucket, targetKey, []byte("test content"), versionID)
}

// CopyObject 태그가 복제되는지 확인
func TestCopyObjectWithTaggingReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, sourceKey, intermediateKey, targetKey := s.bucket(t, 31), "TestCopyObjectWithTaggingReplicationSource", "TestCopyObjectWithTaggingReplicationIntermediate", "TestCopyObjectWithTaggingReplicationTarget"
	enableVersioning(t, s, bucket)
	versionID := prepareBackendCopy(t, backendCopySetup{
		client: s.client, bucket: bucket, sourceKey: sourceKey, targetKey: intermediateKey,
		body: []byte("test content"), tagged: true,
	})
	copyInput := &s3.CopyObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(targetKey),
		CopySource: aws.String(backendCopySource(bucket, intermediateKey, versionID)),
	}
	if _, err := backend.CopyObject(ctx, copyInput, versionOption(versionID)); err != nil {
		t.Fatal(err)
	}
	assertBackendBody(t, s.client, bucket, targetKey, []byte("test content"), versionID)
	assertBackendTags(t, s.client, bucket, targetKey, versionID, backendTags())
}

// CopyObject 헤더와 메타데이터가 복제되는지 확인
func TestCopyObjectWithMetadataReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, sourceKey, intermediateKey, targetKey := s.bucket(t, 32), "TestCopyObjectWithMetadataReplicationSource", "TestCopyObjectWithMetadataReplicationIntermediate", "TestCopyObjectWithMetadataReplicationTarget"
	enableVersioning(t, s, bucket)
	metadata := map[string]string{"test-key": "testValue"}
	versionID := prepareBackendCopy(t, backendCopySetup{
		client: s.client, bucket: bucket, sourceKey: sourceKey, targetKey: intermediateKey,
		body: []byte("test content"), metadata: metadata,
	})
	copyInput := &s3.CopyObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(targetKey),
		CopySource: aws.String(backendCopySource(bucket, intermediateKey, versionID)),
	}
	if _, err := backend.CopyObject(ctx, copyInput, versionOption(versionID)); err != nil {
		t.Fatal(err)
	}
	assertBackendBody(t, s.client, bucket, targetKey, []byte("test content"), versionID)
	assertBackendHead(t, s.client, bucket, targetKey, versionID, int64(len("test content")), metadata)
}

// CopyObject 메타데이터가 Replace되었을 경우 복제되는지 확인
func TestCopyObjectMetadataReplaceReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, sourceKey, intermediateKey, targetKey := s.bucket(t, 33), "TestCopyObjectMetadataReplaceReplicationSource", "TestCopyObjectMetadataReplaceReplicationIntermediate", "TestCopyObjectMetadataReplaceReplicationTarget"
	enableVersioning(t, s, bucket)
	replacement := map[string]string{"test-key2": "testValue2"}
	versionID := prepareBackendCopyReplace(t, backendCopySetup{
		client: s.client, bucket: bucket, sourceKey: sourceKey, targetKey: intermediateKey,
		body: []byte("test content"), metadata: map[string]string{"test-key": "testValue"},
	}, replacement)
	copyInput := &s3.CopyObjectInput{
		Bucket:            aws.String(bucket),
		Key:               aws.String(targetKey),
		CopySource:        aws.String(backendCopySource(bucket, intermediateKey, versionID)),
		MetadataDirective: types.MetadataDirectiveCopy,
	}
	if _, err := backend.CopyObject(ctx, copyInput, versionOption(versionID)); err != nil {
		t.Fatal(err)
	}
	assertBackendBody(t, s.client, bucket, targetKey, []byte("test content"), versionID)
	assertBackendHead(t, s.client, bucket, targetKey, versionID, int64(len("test content")), replacement)
}

// MultipartUpload 복제가 정상 동작하는지 확인
func TestMultipartUploadReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket, sourceKey, targetKey := s.bucket(t, 34), "TestMultipartUploadReplicationSource", "TestMultipartUploadReplicationTarget"
	enableVersioning(t, s, bucket)
	body := backendPayload(backendObjectSize)
	versionID := backendMultipart(t, s.client, bucket, sourceKey, body, nil, "")
	backendReplicateMultipart(t, backend, bucket, sourceKey, bucket, targetKey, versionID)
	assertBackendHead(t, s.client, bucket, targetKey, versionID, int64(len(body)), nil)
	// 복제본은 REPLICA 로 표시된다
	assertReplicationStatus(t, s.client, bucket, targetKey, versionID, types.ReplicationStatusReplica)
	assertBackendRanges(t, s.client, bucket, targetKey, versionID, body, backendMB)
}

// MultipartUpload 태그가 복제되는지 확인
func TestMultipartUploadWithTaggingReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket, sourceKey, targetKey := s.bucket(t, 35), "TestMultipartUploadWithTaggingReplicationSource", "TestMultipartUploadWithTaggingReplicationTarget"
	enableVersioning(t, s, bucket)
	body := backendPayload(backendObjectSize)
	versionID := backendMultipart(t, s.client, bucket, sourceKey, body, nil, backendTaggingQuery())
	assertBackendTags(t, s.client, bucket, sourceKey, versionID, backendTags())
	backendReplicateMultipart(t, backend, bucket, sourceKey, bucket, targetKey, versionID)
	assertBackendHead(t, s.client, bucket, targetKey, versionID, int64(len(body)), nil)
	assertBackendTags(t, s.client, bucket, targetKey, versionID, backendTags())
	assertBackendRanges(t, s.client, bucket, targetKey, versionID, body, backendMB)
}

// MultipartUpload 헤더와 메타데이터가 복제되는지 확인
func TestMultipartUploadWithMetadataReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket, sourceKey, targetKey := s.bucket(t, 36), "TestMultipartUploadWithMetadataReplicationSource", "TestMultipartUploadWithMetadataReplicationTarget"
	enableVersioning(t, s, bucket)
	body := backendPayload(backendObjectSize)
	metadata := map[string]string{"test-key": "testValue"}
	versionID := backendMultipart(t, s.client, bucket, sourceKey, body, metadata, "")
	assertBackendHead(t, s.client, bucket, sourceKey, versionID, int64(len(body)), metadata)
	backendReplicateMultipart(t, backend, bucket, sourceKey, bucket, targetKey, versionID)
	assertBackendHead(t, s.client, bucket, targetKey, versionID, int64(len(body)), metadata)
	assertBackendHeaders(t, s.client, bucket, targetKey, versionID, "application/octet-stream", "")
	assertBackendRanges(t, s.client, bucket, targetKey, versionID, body, backendMB)
}

// PutObjectAcl 복제가 정상 동작하는지 확인
func TestPutObjectAclReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, sourceKey, targetKey := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 37), "TestPutObjectAclReplicationSource", "TestPutObjectAclReplicationTarget"
	enableVersioning(t, s, bucket)
	putOut := put(t, s, bucket, sourceKey, "test content", nil)
	versionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, versionID)
	if _, err := s.client.PutObjectAcl(ctx, &s3.PutObjectAclInput{Bucket: aws.String(bucket), Key: aws.String(sourceKey), VersionId: aws.String(versionID), ACL: types.ObjectCannedACLPublicRead}); err != nil {
		t.Fatal(err)
	}
	backendReplicatePut(t, backend, bucket, sourceKey, bucket, targetKey, versionID)
	backendReplicateACL(t, backend, bucket, sourceKey, bucket, targetKey, versionID)
	assertBackendBody(t, s.client, bucket, targetKey, []byte("test content"), versionID)
	assertBackendPublicReadACL(t, s.client, bucket, targetKey, versionID)
}

// putObjectTagging 복제가 정상 동작하는지 확인
func TestPutObjectTaggingReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket, sourceKey, targetKey := s.bucket(t, 38), "TestPutObjectTaggingReplicationSource", "TestPutObjectTaggingReplicationTarget"
	enableVersioning(t, s, bucket)
	putOut := put(t, s, bucket, sourceKey, "test content", nil)
	versionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, versionID)
	backendPutTag(t, s.client, bucket, sourceKey, versionID)
	backendReplicatePut(t, backend, bucket, sourceKey, bucket, targetKey, versionID)
	backendReplicateTags(t, backend, bucket, sourceKey, bucket, targetKey, versionID)
	assertBackendBody(t, s.client, bucket, targetKey, []byte("test content"), versionID)
	assertBackendTags(t, s.client, bucket, targetKey, versionID, backendTags())
}

// deleteObject 복제가 정상 동작하는지 확인
func TestDeleteObjectReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, sourceKey, targetKey := s.bucket(t, 39), "TestDeleteObjectReplicationSource", "TestDeleteObjectReplicationTarget"
	enableVersioning(t, s, bucket)
	putOut := put(t, s, bucket, sourceKey, "test content", nil)
	versionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, versionID)
	backendReplicatePut(t, backend, bucket, sourceKey, bucket, targetKey, versionID)
	deleted, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(sourceKey)})
	if err != nil {
		t.Fatal(err)
	}
	markerID := aws.ToString(deleted.VersionId)
	requireVersionID(t, markerID)
	if _, err := backend.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(targetKey), Body: bytes.NewReader(nil)}, deleteMarkerOption(markerID)); err != nil {
		t.Fatal(err)
	}
	versions := listBackendVersions(t, s.client, bucket)
	if len(versions.DeleteMarkers) != 2 || len(versions.Versions) != 2 {
		t.Fatalf("versions=%d deleteMarkers=%d, want 2/2", len(versions.Versions), len(versions.DeleteMarkers))
	}
	for _, marker := range versions.DeleteMarkers {
		if aws.ToString(marker.VersionId) != markerID {
			t.Fatalf("delete marker version=%q, want %q", aws.ToString(marker.VersionId), markerID)
		}
	}
	for _, version := range versions.Versions {
		if aws.ToString(version.VersionId) != versionID {
			t.Fatalf("object version=%q, want %q", aws.ToString(version.VersionId), versionID)
		}
	}
}

// deleteObjectTagging 복제가 정상 동작하는지 확인
func TestDeleteObjectTaggingReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, sourceKey, targetKey := s.bucket(t, 40), "TestDeleteObjectTaggingReplicationSource", "TestDeleteObjectTaggingReplicationTarget"
	enableVersioning(t, s, bucket)
	putOut := put(t, s, bucket, sourceKey, "test content", nil)
	versionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, versionID)
	backendReplicatePut(t, backend, bucket, sourceKey, bucket, targetKey, versionID)
	backendPutTag(t, s.client, bucket, sourceKey, versionID)
	backendReplicateTags(t, backend, bucket, sourceKey, bucket, targetKey, versionID)
	assertBackendTags(t, s.client, bucket, sourceKey, versionID, backendTags())
	assertBackendTags(t, s.client, bucket, targetKey, versionID, backendTags())
	if _, err := s.client.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(targetKey)}); err != nil {
		t.Fatal(err)
	}
	if _, err := backend.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(targetKey), VersionId: aws.String(versionID)}); err != nil {
		t.Fatal(err)
	}
	assertBackendTags(t, s.client, bucket, sourceKey, versionID, backendTags())
	assertBackendTags(t, s.client, bucket, targetKey, versionID, nil)
}

// 복제 시 원본 GetObject 응답에서 대상으로 넘어오는 체크섬 알고리즘 목록
var replicationChecksums = []types.ChecksumAlgorithm{types.ChecksumAlgorithmCrc32, types.ChecksumAlgorithmCrc32c, types.ChecksumAlgorithmCrc64nvme, types.ChecksumAlgorithmSha1, types.ChecksumAlgorithmSha256}

// [Versioning] Backend 헤더로 체크섬 값을 지정해 업로드하면 일반 업로드와 같이 체크섬이 저장되는지 확인
func TestPutObjectChecksumVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket := s.bucket(t, 41)
	enableVersioning(t, s, bucket)
	for _, algorithm := range replicationChecksums {
		key, backendKey := "client/"+string(algorithm), "backend/"+string(algorithm)

		// 대조군: 일반 클라이언트로 업로드하면 체크섬이 저장된다
		input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte(key))}
		setPutChecksum(input, algorithm, []byte(key), false)
		if _, err := s.client.PutObject(context.Background(), input); err != nil {
			t.Fatal(err)
		}
		assertStoredChecksum(t, s.client, bucket, key, "", algorithm, checksumValue(algorithm, []byte(key)))

		// Backend 클라이언트로 업로드
		input = &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(backendKey), Body: bytes.NewReader([]byte(backendKey))}
		setPutChecksum(input, algorithm, []byte(backendKey), false)
		if _, err := backend.PutObject(context.Background(), input); err != nil {
			t.Fatal(err)
		}
		assertStoredChecksum(t, s.client, bucket, backendKey, "", algorithm, checksumValue(algorithm, []byte(backendKey)))
	}
}

// [Versioning] 복제와 같이 원본 버전 ID와 체크섬 값을 지정해 Backend 헤더로 업로드하면 체크섬이 보존되는지 확인
func TestPutObjectChecksumVersioningWithVersionId(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket := s.bucket(t, 42)
	enableVersioning(t, s, bucket)
	body := []byte("test content")
	for _, algorithm := range replicationChecksums {
		sourceKey, targetKey := "source/"+string(algorithm), "target/"+string(algorithm)
		value := checksumValue(algorithm, body)

		input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(sourceKey), Body: bytes.NewReader(body)}
		setPutChecksum(input, algorithm, body, false)
		source, err := s.client.PutObject(context.Background(), input)
		if err != nil {
			t.Fatal(err)
		}
		versionID := aws.ToString(source.VersionId)
		requireVersionID(t, versionID)
		assertStoredChecksum(t, s.client, bucket, sourceKey, versionID, algorithm, value)

		// Backend 클라이언트로 원본과 같은 버전 ID, 체크섬 값을 지정해 업로드
		input = &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(targetKey), Body: bytes.NewReader(body)}
		setPutChecksum(input, algorithm, body, false)
		if _, err = backend.PutObject(context.Background(), input, versionOption(versionID)); err != nil {
			t.Fatal(err)
		}
		assertStoredChecksum(t, s.client, bucket, targetKey, versionID, algorithm, value)
	}
}

// [Versioning] Backend 헤더로 FULL_OBJECT 체크섬을 지정해 멀티파트 업로드하면 일반 업로드와 같이 체크섬이 저장되는지 확인
func TestMultipartUploadChecksumVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket := s.bucket(t, 43)
	enableVersioning(t, s, bucket)
	for _, algorithm := range []types.ChecksumAlgorithm{types.ChecksumAlgorithmCrc32, types.ChecksumAlgorithmCrc32c, types.ChecksumAlgorithmCrc64nvme} {
		key, backendKey := "client/"+string(algorithm), "backend/"+string(algorithm)

		// 대조군: 일반 클라이언트로 업로드하면 체크섬이 저장된다
		body := checksumMultipartUpload(t, s.client, bucket, key, algorithm)
		assertStoredChecksum(t, s.client, bucket, key, "", algorithm, checksumValue(algorithm, body))

		// Backend 클라이언트로 업로드
		backendBody := checksumMultipartUpload(t, backend, bucket, backendKey, algorithm)
		assertStoredChecksum(t, s.client, bucket, backendKey, "", algorithm, checksumValue(algorithm, backendBody))
	}
}

// 복제기와 같이 원본 체크섬 헤더(객체 전체 값)를 멀티파트 시작 요청에 복사하고 파트를 다르게 나눠
// Backend 헤더로 업로드해도 성공하는지 확인 (COMPOSITE, FULL_OBJECT)
func TestMultipartUploadChecksumReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)
	ctx := context.Background()
	const mb = 1024 * 1024

	bucket := s.bucket(t, 47)
	enableVersioning(t, s, bucket)
	combinations := []struct {
		checksumType types.ChecksumType
		algorithms   []types.ChecksumAlgorithm
	}{
		{types.ChecksumTypeComposite, []types.ChecksumAlgorithm{types.ChecksumAlgorithmCrc32, types.ChecksumAlgorithmCrc32c, types.ChecksumAlgorithmSha1, types.ChecksumAlgorithmSha256}},
		{types.ChecksumTypeFullObject, []types.ChecksumAlgorithm{types.ChecksumAlgorithmCrc32, types.ChecksumAlgorithmCrc32c, types.ChecksumAlgorithmCrc64nvme}},
	}
	for _, combination := range combinations {
		checksumType := combination.checksumType
		for _, algorithm := range combination.algorithms {
			sourceKey := "source/" + string(checksumType) + "/" + string(algorithm)
			targetKey := "target/" + string(checksumType) + "/" + string(algorithm)

			// 일반 클라이언트로 6MB + 5MB 멀티파트 업로드
			created, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(sourceKey), ChecksumAlgorithm: algorithm, ChecksumType: checksumType})
			if err != nil {
				t.Fatal(err)
			}
			var body, partSums []byte
			var parts []types.CompletedPart
			for i, size := range []int{6 * mb, 5 * mb} {
				partBody := bytes.Repeat([]byte{byte('a' + i)}, size)
				body = append(body, partBody...)
				part, err := s.client.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(bucket), Key: aws.String(sourceKey), UploadId: created.UploadId, PartNumber: aws.Int32(int32(i + 1)), Body: bytes.NewReader(partBody), ChecksumAlgorithm: algorithm})
				if err != nil {
					t.Fatal(err)
				}
				completed := types.CompletedPart{ETag: part.ETag, PartNumber: aws.Int32(int32(i + 1)), ChecksumCRC32: part.ChecksumCRC32, ChecksumCRC32C: part.ChecksumCRC32C, ChecksumCRC64NVME: part.ChecksumCRC64NVME, ChecksumSHA1: part.ChecksumSHA1, ChecksumSHA256: part.ChecksumSHA256}
				parts = append(parts, completed)
				sum, err := base64.StdEncoding.DecodeString(checksumValue(algorithm, partBody))
				if err != nil {
					t.Fatal(err)
				}
				partSums = append(partSums, sum...)
			}
			completed, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(sourceKey), UploadId: created.UploadId, ChecksumType: checksumType, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
			if err != nil {
				t.Fatal(err)
			}
			versionID := aws.ToString(completed.VersionId)
			want := checksumValue(algorithm, body)
			if checksumType == types.ChecksumTypeComposite {
				want = fmt.Sprintf("%s-%d", checksumValue(algorithm, partSums), len(parts))
			}
			assertStoredChecksum(t, s.client, bucket, sourceKey, versionID, algorithm, want)

			// 복제기와 같이 Backend 클라이언트로 원본을 HEAD 하고 체크섬 헤더를 멀티파트 시작 요청에 복사
			head, err := backend.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(sourceKey), VersionId: aws.String(versionID)})
			if err != nil {
				t.Fatal(err)
			}
			checksumHeaders := map[string]string{}
			if raw, ok := awsmiddleware.GetRawResponse(head.ResultMetadata).(*smithyhttp.Response); ok {
				for name, values := range raw.Header {
					if strings.HasPrefix(strings.ToLower(name), "x-amz-checksum-") && len(values) > 0 {
						checksumHeaders[name] = values[0]
					}
				}
			}
			target, err := backend.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(targetKey)}, func(options *s3.Options) {
				options.APIOptions = append(options.APIOptions, backendHeaders("replication-checksum-headers", checksumHeaders))
			})
			if err != nil {
				t.Fatal(err)
			}

			// 원본과 다른 경계(5MB 단위)로 나눠 체크섬 없이 업로드
			var targetParts []types.CompletedPart
			for start := 0; start < len(body); start += 5 * mb {
				number := aws.Int32(int32(len(targetParts) + 1))
				part, err := backend.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(bucket), Key: aws.String(targetKey), UploadId: target.UploadId, PartNumber: number, Body: bytes.NewReader(body[start:min(start+5*mb, len(body))])})
				if err != nil {
					t.Fatalf("%s part %d: %v", targetKey, *number, err)
				}
				targetParts = append(targetParts, types.CompletedPart{ETag: part.ETag, PartNumber: number})
			}
			if _, err = backend.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(targetKey), UploadId: target.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: targetParts}}, versionOption(versionID)); err != nil {
				t.Fatal(err)
			}

			// 업로드가 성공하고 내용이 같다. 대상 체크섬은 보지 않는다
			got, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(targetKey), VersionId: aws.String(versionID)})
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(got.Body)
			got.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(data, body) {
				t.Fatalf("%s body mismatch", targetKey)
			}
		}
	}
}

// GOVERNANCE 보존을 bypass + 빈 Retention 으로 제거하면 복제 대상의 보존도 제거되는지 확인
func TestPutObjectRetentionRemoveReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket := backendLockBucket(t, s)
	sourceKey, targetKey := "TestPutObjectRetentionRemoveReplicationSource", "TestPutObjectRetentionRemoveReplicationTarget"
	putOut := put(t, s, bucket, sourceKey, "test content", nil)
	versionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, versionID)
	until := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Second)
	retention := &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeGovernance, RetainUntilDate: &until}
	putSourceRetention := func(r *types.ObjectLockRetention, bypass bool) error {
		input := &s3.PutObjectRetentionInput{Bucket: aws.String(bucket), Key: aws.String(sourceKey), Retention: r}
		if bypass {
			input.BypassGovernanceRetention = aws.Bool(true)
		}
		_, err := s.client.PutObjectRetention(ctx, input)
		return err
	}
	assertTargetRetention := func() {
		t.Helper()
		out, err := s.client.GetObjectRetention(ctx, &s3.GetObjectRetentionInput{Bucket: aws.String(bucket), Key: aws.String(targetKey), VersionId: aws.String(versionID)})
		if err != nil {
			t.Fatal(err)
		}
		if out.Retention == nil || out.Retention.Mode != retention.Mode ||
			out.Retention.RetainUntilDate == nil || !out.Retention.RetainUntilDate.Equal(until) {
			t.Fatalf("target retention=%#v", out.Retention)
		}
	}

	// Backend 클라이언트로 복사
	backendReplicatePut(t, backend, bucket, sourceKey, bucket, targetKey, versionID)

	// 원본에 GOVERNANCE 보존 설정 후 Backend 클라이언트로 보존 복제
	if err := putSourceRetention(retention, false); err != nil {
		t.Fatal(err)
	}
	backendReplicateRetention(t, backend, bucket, sourceKey, bucket, targetKey, versionID)
	assertTargetRetention()

	// bypass 없이 빈 Retention 으로 제거하면 거부
	assertS3Error(t, putSourceRetention(&types.ObjectLockRetention{}, false), 403, "AccessDenied")

	// bypass + 빈 Retention 으로 원본 보존 제거
	if err := putSourceRetention(&types.ObjectLockRetention{}, true); err != nil {
		t.Fatal(err)
	}
	assertNoRetention(t, s.client, bucket, sourceKey, versionID)

	// Backend 클라이언트로 보존 제거 복제
	backendReplicateRetention(t, backend, bucket, sourceKey, bucket, targetKey, versionID)
	assertNoRetention(t, s.client, bucket, targetKey, versionID)

	// 제거 뒤 다시 설정한 보존도 복제
	if err := putSourceRetention(retention, false); err != nil {
		t.Fatal(err)
	}
	backendReplicateRetention(t, backend, bucket, sourceKey, bucket, targetKey, versionID)
	assertTargetRetention()
}

// 복제 상태 갱신 요청(PUT /{bucket}/-)으로 원본의 x-amz-replication-status 가 COMPLETED, FAILED 로 바뀌는지 확인
func TestPutObjectReplicationStatus(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, key := s.bucket(t, 45), "TestPutObjectReplicationStatus"
	enableVersioning(t, s, bucket)

	// 일반 클라이언트로 업로드. 갱신 전에는 복제 상태가 없다
	putOut := put(t, s, bucket, key, key, nil)
	versionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, versionID)
	assertReplicationStatus(t, s.client, bucket, key, versionID, "")

	objects := []types.ObjectIdentifier{
		{Key: aws.String(key), VersionId: aws.String(versionID)},
		{Key: aws.String("not-exist-key"), VersionId: aws.String(versionID)},
	}

	// Backend 클라이언트로 COMPLETED 기록. 없는 객체가 섞여 있어도 200
	if err := backendPutReplicationStatus(backend, bucket, "COMPLETED", objects); err != nil {
		t.Fatal(err)
	}
	assertReplicationStatus(t, s.client, bucket, key, versionID, types.ReplicationStatusCompleted)
	getOut, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID)})
	if err != nil {
		t.Fatal(err)
	}
	getOut.Body.Close()
	if getOut.ReplicationStatus != types.ReplicationStatusCompleted {
		t.Fatalf("GetObject replication status=%q, want COMPLETED", getOut.ReplicationStatus)
	}

	// Backend 클라이언트로 FAILED 기록
	if err := backendPutReplicationStatus(backend, bucket, "FAILED", objects); err != nil {
		t.Fatal(err)
	}
	assertReplicationStatus(t, s.client, bucket, key, versionID, types.ReplicationStatusFailed)

	// 갱신 요청이 "-" 객체나 새 버전을 만들지 않는다
	versions := listBackendVersions(t, s.client, bucket)
	if len(versions.Versions) != 1 || aws.ToString(versions.Versions[0].Key) != key || aws.ToString(versions.Versions[0].VersionId) != versionID {
		t.Fatalf("versions=%#v, want only %s(%s)", versions.Versions, key, versionID)
	}
}

// 복제 상태 갱신 요청에 REPLICA 상태나 빈 ObjectList 를 보내면 InvalidArgument 로 거부되는지 확인
func TestPutObjectReplicationStatusInvalid(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket, key := s.bucket(t, 46), "TestPutObjectReplicationStatusInvalid"
	enableVersioning(t, s, bucket)

	// 일반 클라이언트로 업로드
	putOut := put(t, s, bucket, key, key, nil)
	versionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, versionID)
	objects := []types.ObjectIdentifier{{Key: aws.String(key), VersionId: aws.String(versionID)}}

	// REPLICA 는 갱신할 수 없다
	assertS3Error(t, backendPutReplicationStatus(backend, bucket, "REPLICA", objects), 400, "InvalidArgument")

	// 빈 ObjectList 는 거부된다
	assertS3Error(t, backendPutReplicationStatus(backend, bucket, "COMPLETED", nil), 400, "InvalidArgument")

	// 복제 상태는 그대로 없고, "-" 객체도 만들어지지 않는다
	assertReplicationStatus(t, s.client, bucket, key, versionID, "")
	versions := listBackendVersions(t, s.client, bucket)
	if len(versions.Versions) != 1 || aws.ToString(versions.Versions[0].Key) != key {
		t.Fatalf("versions=%#v, want only %s", versions.Versions, key)
	}
}

// region 복제 외 백엔드 요청과 요청 판별 (KSAN 송신기 동작 기준)

// [Lifecycle] 수명주기 삭제(Backend DeleteObjects)는 보존·Legal Hold 가 걸린 버전을 지우지 못하고, 잠기지 않은 버전만 지우는지 확인
func TestLifecycleDeleteObjectsObjectLock(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	lifecycle := newBackendClientWithHeaders(t, s, backendLifecycleHeaders)

	ctx := context.Background()
	bucket := lockBucket(t, s, 48)
	t.Cleanup(func() { removeLockedVersions(t, s.client, bucket) })
	until := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Second)

	keys := []string{"retention", "legal-hold", "free"}
	inputs := map[string]*s3.PutObjectInput{
		"retention":  {ObjectLockMode: types.ObjectLockModeGovernance, ObjectLockRetainUntilDate: &until},
		"legal-hold": {ObjectLockLegalHoldStatus: types.ObjectLockLegalHoldStatusOn},
		"free":       {},
	}
	var objects []types.ObjectIdentifier
	for _, key := range keys {
		input := inputs[key]
		input.Bucket, input.Key, input.Body = aws.String(bucket), aws.String(key), strings.NewReader("test content")
		out, err := s.client.PutObject(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		objects = append(objects, types.ObjectIdentifier{Key: aws.String(key), VersionId: out.VersionId})
	}

	out, err := lifecycle.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(bucket), Delete: &types.Delete{Objects: objects}})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Deleted) != 1 || aws.ToString(out.Deleted[0].Key) != "free" {
		t.Fatalf("deleted=%#v, want only free", out.Deleted)
	}
	errorCodes := map[string]string{}
	for _, e := range out.Errors {
		errorCodes[aws.ToString(e.Key)] = aws.ToString(e.Code)
	}
	if len(out.Errors) != 2 || errorCodes["retention"] != "AccessDenied" || errorCodes["legal-hold"] != "AccessDenied" {
		t.Fatalf("errors=%v, want retention/legal-hold AccessDenied", errorCodes)
	}

	var remains []string
	for _, version := range listBackendVersions(t, s.client, bucket).Versions {
		remains = append(remains, aws.ToString(version.Key))
	}
	sort.Strings(remains)
	if strings.Join(remains, ",") != "legal-hold,retention" {
		t.Fatalf("remaining versions=%v, want [legal-hold retention]", remains)
	}
}

// [Lifecycle] 수명주기 만료(버전 지정 없는 Backend DeleteObjects)는 보존이 걸린 오브젝트에도 삭제 마커를 만드는지 확인.
// Object Lock 은 버전 삭제만 막고 삭제 마커 생성은 막지 않는다(일반 DeleteObjects 와 같다).
func TestLifecycleExpireLockedCurrentVersion(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	lifecycle := newBackendClientWithHeaders(t, s, backendLifecycleHeaders)

	ctx := context.Background()
	bucket, key := lockBucket(t, s, 49), "TestLifecycleExpireLockedCurrentVersion"
	t.Cleanup(func() { removeLockedVersions(t, s.client, bucket) })
	until := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Second)
	putOut, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader("test content"),
		ObjectLockMode: types.ObjectLockModeGovernance, ObjectLockRetainUntilDate: &until,
	})
	if err != nil {
		t.Fatal(err)
	}
	versionID := aws.ToString(putOut.VersionId)

	out, err := lifecycle.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(bucket), Delete: &types.Delete{Objects: []types.ObjectIdentifier{{Key: aws.String(key)}}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Errors) != 0 {
		t.Fatalf("errors=%s(%s), want none", aws.ToString(out.Errors[0].Key), aws.ToString(out.Errors[0].Code))
	}
	if len(out.Deleted) != 1 || !aws.ToBool(out.Deleted[0].DeleteMarker) {
		t.Fatalf("deleted=%#v, want one delete marker", out.Deleted)
	}

	listed := listBackendVersions(t, s.client, bucket)
	if len(listed.DeleteMarkers) != 1 {
		t.Fatalf("deleteMarkers=%d, want 1", len(listed.DeleteMarkers))
	}
	// 잠긴 버전은 그대로 남는다
	if len(listed.Versions) != 1 || aws.ToString(listed.Versions[0].VersionId) != versionID {
		t.Fatalf("versions=%s, want only %s", describeBackendVersions(listed.Versions), versionID)
	}
}

// [Lifecycle] 수명주기의 미완료 멀티파트 정리(Backend AbortMultipartUpload)로 사용자의 업로드가 중단되는지 확인
func TestLifecycleAbortMultipartUpload(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	lifecycle := newBackendClientWithHeaders(t, s, backendLifecycleHeaders)

	ctx := context.Background()
	bucket, key := s.bucket(t, 50), "TestLifecycleAbortMultipartUpload"
	created, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId, PartNumber: aws.Int32(1),
		Body: bytes.NewReader(bytes.Repeat([]byte("a"), 1024)),
	}); err != nil {
		t.Fatal(err)
	}

	abortInput := &s3.AbortMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId}
	aborted, err := lifecycle.AbortMultipartUpload(ctx, abortInput)
	if err != nil {
		t.Fatal(err)
	}
	if status := responseStatus(t, aborted.ResultMetadata); status != 204 {
		t.Fatalf("AbortMultipartUpload status=%d, want 204", status)
	}
	uploads, err := s.client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if len(uploads.Uploads) != 0 {
		t.Fatalf("uploads=%d, want 0", len(uploads.Uploads))
	}

	// 이미 중단된 업로드는 NoSuchUpload
	_, err = lifecycle.AbortMultipartUpload(ctx, abortInput)
	assertS3Error(t, err, 404, "NoSuchUpload")
}

// [PUT] 버전 관리를 쓰지 않는 버킷에 복제가 아닌 백엔드 PUT(로그 전달)을 하면 null 버전 하나로 덮어쓰는지 확인
func TestPutObjectBackendUnversioned(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	logging := newBackendClientWithHeaders(t, s, backendLoggingHeaders)

	bucket, key := s.bucket(t, 51), "TestPutObjectBackendUnversioned"
	put(t, s, bucket, key, "user content", nil)
	mustBackendPut(t, logging, bucket, key, []byte("first"), nil, "")
	mustBackendPut(t, logging, bucket, key, []byte("second"), nil, "")

	assertBackendBody(t, s.client, bucket, key, []byte("second"), "")

	versions := listBackendVersions(t, s.client, bucket).Versions
	if len(versions) != 1 || aws.ToString(versions[0].Key) != key || aws.ToString(versions[0].VersionId) != "null" {
		t.Fatalf("versions=%s, want only %s(null)", describeBackendVersions(versions), key)
	}
}

// [ERROR] 버전 관리가 Enabled 가 아닌 버킷에는 복제 PUT 이 BadRequest 로 거부되는지 확인
func TestPutObjectReplicationVersioningNotEnabled(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	ctx := context.Background()
	bucket, key := s.bucket(t, 52), "TestPutObjectReplicationVersioningNotEnabled"
	backendPut := func() error {
		_, err := backend.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader("test content")})
		return err
	}

	// 버전 관리 미사용
	assertS3Error(t, backendPut(), 400, "BadRequest")

	// 버전 관리 중지
	enableVersioning(t, s, bucket)
	suspendVersioning(t, s, bucket)
	assertS3Error(t, backendPut(), 400, "BadRequest")

	if versions := listBackendVersions(t, s.client, bucket).Versions; len(versions) != 0 {
		t.Fatalf("versions=%s, want none", describeBackendVersions(versions))
	}
}

// [Replication] 같은 버전 ID 로 복제를 다시 보내면(재시도) 버전이 늘지 않고 내용만 바뀌는지 확인
func TestPutObjectReplicationSameVersionId(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)

	bucket := s.bucket(t, 53)
	sourceKey, targetKey := "TestPutObjectReplicationSameVersionIdSource", "TestPutObjectReplicationSameVersionIdTarget"
	enableVersioning(t, s, bucket)
	source := put(t, s, bucket, sourceKey, "first", nil)
	versionID := aws.ToString(source.VersionId)
	requireVersionID(t, versionID)

	mustBackendPut(t, backend, bucket, targetKey, []byte("first"), nil, versionID)
	mustBackendPut(t, backend, bucket, targetKey, []byte("second"), nil, versionID)

	assertBackendBody(t, s.client, bucket, targetKey, []byte("second"), versionID)

	listed, err := s.client.ListObjectVersions(context.Background(), &s3.ListObjectVersionsInput{Bucket: aws.String(bucket), Prefix: aws.String(targetKey)})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Versions) != 1 || aws.ToString(listed.Versions[0].VersionId) != versionID || aws.ToInt64(listed.Versions[0].Size) != int64(len("second")) {
		t.Fatalf("versions=%s, want only %s(size %d)", describeBackendVersions(listed.Versions), versionID, len("second"))
	}
}

// [ERROR] 백엔드 헤더는 백엔드 키로 서명한 요청에서만 통하는지 확인
func TestBackendHeaderAuthentication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	if s.cfg.Backend.AccessKey == "" || s.cfg.Backend.SecretKey == "" {
		t.Fatal("config.ini의 Backend User 자격 증명을 설정하세요")
	}

	ctx := context.Background()
	bucket, key := s.bucket(t, 54), "TestBackendHeaderAuthentication"
	put(t, s, bucket, key, "test content", nil)
	getObject := func(client *s3.Client, optFns ...func(*s3.Options)) error {
		out, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}, optFns...)
		if err == nil {
			out.Body.Close()
		}
		return err
	}
	putObject := func(client *s3.Client, body string, optFns ...func(*s3.Options)) error {
		_, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader(body)}, optFns...)
		return err
	}

	// 일반 사용자 키 + 백엔드 헤더(backend·admin 네 가지, GW 모드와 무관): 백엔드 키 목록에 없는 키라 거부
	user := s3Client(s.cfg, s.cfg.Main)
	for _, header := range []string{backendKSANHeader, backendIFSHeader, backendKSANAdminHeader, backendIFSAdminHeader} {
		option := headersOption("backend-auth-headers", map[string]string{header: backendHeaderData})
		assertS3Error(t, getObject(user, option), 403, "InvalidAccessKeyId")
		assertS3Error(t, putObject(user, "changed", option), 403, "InvalidAccessKeyId")
	}

	// 백엔드 키 + 백엔드 헤더 없음: 일반 사용자 키 목록에 없는 키라 거부
	assertS3Error(t, getObject(s3Client(s.cfg, s.cfg.Backend)), 403, "InvalidAccessKeyId")

	// 서명 없는 요청 + 백엔드 헤더: 헤더를 무시하고 익명 요청으로 처리
	anonymous := anonymousClient(s)
	assertS3Error(t, getObject(anonymous, headersOption("backend-auth-headers", map[string]string{backendKSANHeader: backendHeaderData})), 403, "AccessDenied")

	// 복제 헤더만으로는 백엔드 요청이 되지 않는다(일반 요청으로 처리)
	if err := putObject(user, "test content", headersOption("backend-auth-headers", map[string]string{backendKSANReplicationHeader: backendHeaderData})); err != nil {
		t.Fatal(err)
	}

	assertBackendBody(t, s.client, bucket, key, []byte("test content"), "")
}

// [GET] 일반 사용자 요청의 버전 ID 헤더(x-ksan-version-id, x-ifs-version-id)는 무시하고 최신 버전을 돌려주는지 확인
func TestVersionIdHeaderIgnoredForUser(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}

	ctx := context.Background()
	bucket, key := s.bucket(t, 55), "TestVersionIdHeaderIgnoredForUser"
	enableVersioning(t, s, bucket)
	oldVersionID := aws.ToString(put(t, s, bucket, key, "first", nil).VersionId)
	newVersionID := aws.ToString(put(t, s, bucket, key, "second", nil).VersionId)

	user := s3Client(s.cfg, s.cfg.Main)
	for _, header := range []string{backendKSANVersionHeader, backendVersionHeader} {
		out, err := user.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)},
			headersOption("user-version-header", map[string]string{header: oldVersionID}))
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(out.Body)
		out.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if string(body) != "second" {
			t.Fatalf("%s: body=%q, want %q", header, body, "second")
		}
		if aws.ToString(out.VersionId) != newVersionID {
			t.Fatalf("%s: versionId=%q, want %q", header, aws.ToString(out.VersionId), newVersionID)
		}
	}
}

// [Lifecycle] 백엔드 단건 DeleteObject 도 보존·Legal Hold 가 걸린 버전은 지우지 못하고, 잠기지 않은 버전만 지우는지 확인
// (Backend DeleteObjects 와 같다)
func TestBackendDeleteObjectObjectLock(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	lifecycle := newBackendClientWithHeaders(t, s, backendLifecycleHeaders)

	ctx := context.Background()
	bucket := lockBucket(t, s, 56)
	t.Cleanup(func() { removeLockedVersions(t, s.client, bucket) })
	until := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Second)

	inputs := map[string]*s3.PutObjectInput{
		"retention":  {ObjectLockMode: types.ObjectLockModeGovernance, ObjectLockRetainUntilDate: &until},
		"legal-hold": {ObjectLockLegalHoldStatus: types.ObjectLockLegalHoldStatusOn},
		"free":       {},
	}
	versions := map[string]*string{}
	for _, key := range []string{"retention", "legal-hold", "free"} {
		input := inputs[key]
		input.Bucket, input.Key, input.Body = aws.String(bucket), aws.String(key), strings.NewReader("test content")
		out, err := s.client.PutObject(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		versions[key] = out.VersionId
	}

	for _, key := range []string{"retention", "legal-hold"} {
		_, err := lifecycle.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: versions[key]})
		if err == nil {
			t.Fatalf("%s: DeleteObject succeeded, want 403 AccessDenied", key)
		}
		assertS3Error(t, err, 403, "AccessDenied")
	}
	deleted, err := lifecycle.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String("free"), VersionId: versions["free"]})
	if err != nil {
		t.Fatal(err)
	}
	if status := responseStatus(t, deleted.ResultMetadata); status != 204 {
		t.Fatalf("DeleteObject status=%d, want 204", status)
	}

	var remains []string
	for _, version := range listBackendVersions(t, s.client, bucket).Versions {
		remains = append(remains, aws.ToString(version.Key))
	}
	sort.Strings(remains)
	if strings.Join(remains, ",") != "legal-hold,retention" {
		t.Fatalf("remaining versions=%v, want [legal-hold retention]", remains)
	}
}

// [Policy] 버전 지정 액션(s3:GetObjectVersion, s3:DeleteObjectVersion)을 허용받지 못한 사용자가 버전 ID 헤더를 붙여도
// 옛 버전을 읽거나 지우지 못하고, 헤더 없는 요청과 같게 처리되는지 확인
func TestVersionIdHeaderIgnoredWithPolicy(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}

	ctx := context.Background()
	bucket, key := s.bucket(t, 57), "TestVersionIdHeaderIgnoredWithPolicy"
	enableVersioning(t, s, bucket)
	oldVersionID := aws.ToString(put(t, s, bucket, key, "first", nil).VersionId)
	newVersionID := aws.ToString(put(t, s, bucket, key, "second", nil).VersionId)

	putPolicyStatements(t, s, bucket, effectStatement(s, "Allow", []string{"s3:GetObject", "s3:DeleteObject"}, bucketARN(bucket)+"/*", nil))

	// 쿼리로 버전을 지정하면 버전 지정 액션이 필요하다
	alt := s3Client(s.cfg, s.cfg.Alt)
	getOut, err := alt.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(oldVersionID)})
	if err == nil {
		getOut.Body.Close()
		t.Fatal("GetObject with versionId succeeded, want 403 AccessDenied")
	}
	assertS3Error(t, err, 403, "AccessDenied")
	_, err = alt.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(oldVersionID)})
	if err == nil {
		t.Fatal("DeleteObject with versionId succeeded, want 403 AccessDenied")
	}
	assertS3Error(t, err, 403, "AccessDenied")

	// 헤더는 무시된다: 조회는 최신 버전
	for _, header := range []string{backendKSANVersionHeader, backendVersionHeader} {
		out, err := alt.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)},
			headersOption("user-version-header", map[string]string{header: oldVersionID}))
		if err != nil {
			t.Fatalf("%s: GetObject: %v", header, err)
		}
		body, err := io.ReadAll(out.Body)
		out.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if string(body) != "second" {
			t.Fatalf("%s: body=%q, want %q", header, body, "second")
		}
		if aws.ToString(out.VersionId) != newVersionID {
			t.Fatalf("%s: versionId=%q, want %q", header, aws.ToString(out.VersionId), newVersionID)
		}
	}

	// 헤더는 무시된다: 삭제는 삭제 마커를 만들고 옛 버전은 남는다
	deleted, err := alt.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)},
		headersOption("user-version-header", map[string]string{backendKSANVersionHeader: oldVersionID}))
	if err != nil {
		t.Fatalf("%s: DeleteObject: %v", backendKSANVersionHeader, err)
	}
	if !aws.ToBool(deleted.DeleteMarker) {
		t.Fatalf("DeleteObject deleteMarker=%v, want true", aws.ToBool(deleted.DeleteMarker))
	}

	listed := listBackendVersions(t, s.client, bucket)
	if len(listed.DeleteMarkers) != 1 {
		t.Fatalf("deleteMarkers=%d, want 1", len(listed.DeleteMarkers))
	}
	var remains []string
	for _, version := range listed.Versions {
		remains = append(remains, aws.ToString(version.VersionId))
	}
	sort.Strings(remains)
	want := []string{oldVersionID, newVersionID}
	sort.Strings(want)
	if strings.Join(remains, ",") != strings.Join(want, ",") {
		t.Fatalf("versions=%s, want %v", describeBackendVersions(listed.Versions), want)
	}
}

// storageMoveArchiveClass는 수명주기 전이·복원에서 쓰는 아카이브 스토리지 클래스다. 사용자 디스크 풀에 GLACIER 풀이 있어야 한다.
// 이 클래스로 옮기는 첫 요청이 400 이면 GLACIER 풀이 없는 것으로 보고 건너뛴다.
const storageMoveArchiveClass = "GLACIER"

// [Lifecycle] storagemove 에 StorageClass 가 없거나 비어 있으면 400 이고 오브젝트가 그대로인지 확인
func TestBackendStorageMoveNoStorageClass(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}

	bucket, key := s.bucket(t, 65), "TestBackendStorageMoveNoStorageClass"
	put(t, s, bucket, key, key, nil)
	before := headStorageMoveObject(t, s.client, bucket, key, "")

	assertStorageMoveStatus(t, s, bucket, key, nil, nil, 400, "StorageClass 없음")
	assertStorageMoveStatus(t, s, bucket, key, aws.String(""), nil, 400, "StorageClass 빈 값")

	assertObjectUnchanged(t, s.client, bucket, key, "", before, key)
}

// [Lifecycle] storagemove 에 사용자 디스크 풀에 없는 StorageClass 를 주면 400 이고 오브젝트가 그대로인지 확인
func TestBackendStorageMoveUnknownStorageClass(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}

	bucket, key := s.bucket(t, 66), "TestBackendStorageMoveUnknownStorageClass"
	put(t, s, bucket, key, key, nil)
	before := headStorageMoveObject(t, s.client, bucket, key, "")

	assertStorageMoveStatus(t, s, bucket, key, aws.String("NOT_EXIST_CLASS"), nil, 400, "없는 클래스")

	assertObjectUnchanged(t, s.client, bucket, key, "", before, key)
}

// [Lifecycle] 이미 STANDARD 인 오브젝트에 StorageClass=STANDARD 로 두 번 보내면 둘 다 200 이고 아무것도 바뀌지 않는지 확인
func TestBackendStorageMoveSameClass(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}

	bucket, key := s.bucket(t, 67), "TestBackendStorageMoveSameClass"
	put(t, s, bucket, key, key, nil)
	before := headStorageMoveObject(t, s.client, bucket, key, "")

	for i := 1; i <= 2; i++ {
		assertStorageMoveStatus(t, s, bucket, key, aws.String("STANDARD"), nil, 200, fmt.Sprintf("%d번째", i))
		assertObjectUnchanged(t, s.client, bucket, key, "", before, key)
	}
}

// [Lifecycle] StorageClass 로 옮기면 HeadObject 의 StorageClass 가 그 값이 되고, 같은 요청을 다시 보내도 200 이고 그대로인지 확인
// (GW 수정 전에는 StorageClass 를 보지 않고 STANDARD↔GLACIER 를 뒤집는다)
func TestBackendStorageMoveArchive(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}

	bucket, key := s.bucket(t, 68), "TestBackendStorageMoveArchive"
	put(t, s, bucket, key, key, nil)
	before := headStorageMoveObject(t, s.client, bucket, key, "")

	for i := 1; i <= 2; i++ {
		message := fmt.Sprintf("%d번째", i)
		if i == 1 {
			archiveStorageMove(t, s, bucket, key, nil, message)
		} else {
			assertStorageMoveStatus(t, s, bucket, key, aws.String(storageMoveArchiveClass), nil, 200, message)
		}
		head := headStorageMoveObject(t, s.client, bucket, key, "")
		if string(head.StorageClass) != storageMoveArchiveClass {
			t.Fatalf("%s: storageClass=%q, want %q", message, head.StorageClass, storageMoveArchiveClass)
		}
		if aws.ToString(head.ETag) != aws.ToString(before.ETag) || aws.ToInt64(head.ContentLength) != aws.ToInt64(before.ContentLength) {
			t.Fatalf("%s: etag=%s size=%d, want etag=%s size=%d", message, aws.ToString(head.ETag), aws.ToInt64(head.ContentLength), aws.ToString(before.ETag), aws.ToInt64(before.ContentLength))
		}
	}

	// STANDARD 로 되돌리면 내용도 그대로 읽힌다
	assertStorageMoveStatus(t, s, bucket, key, aws.String("STANDARD"), nil, 200, "STANDARD 로 복귀")
	head := headStorageMoveObject(t, s.client, bucket, key, "")
	if head.StorageClass != "" && head.StorageClass != types.StorageClassStandard {
		t.Fatalf("storageClass=%q, want empty or STANDARD", head.StorageClass)
	}
	if aws.ToString(head.ETag) != aws.ToString(before.ETag) {
		t.Fatalf("etag=%s, want %s", aws.ToString(head.ETag), aws.ToString(before.ETag))
	}
	if _, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}); body != key {
		t.Fatalf("body=%q, want %q", body, key)
	}
}

// [Lifecycle] 버전 관리 버킷에서 비현재 버전을 옮겨도 현재 버전이 그대로인지 확인
func TestBackendStorageMoveNoncurrentVersion(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}

	bucket, key := s.bucket(t, 69), "TestBackendStorageMoveNoncurrentVersion"
	enableVersioning(t, s, bucket)
	oldVersionID := aws.ToString(put(t, s, bucket, key, "old", nil).VersionId)
	currentVersionID := aws.ToString(put(t, s, bucket, key, "current", nil).VersionId)
	current := headStorageMoveObject(t, s.client, bucket, key, "")

	archiveStorageMove(t, s, bucket, key, aws.String(oldVersionID), "비현재 버전 이동")

	// 옮긴 비현재 버전만 클래스가 바뀐다
	moved := headStorageMoveObject(t, s.client, bucket, key, oldVersionID)
	if string(moved.StorageClass) != storageMoveArchiveClass {
		t.Fatalf("moved storageClass=%q, want %q", moved.StorageClass, storageMoveArchiveClass)
	}
	if aws.ToString(moved.VersionId) != oldVersionID {
		t.Fatalf("moved versionId=%q, want %q", aws.ToString(moved.VersionId), oldVersionID)
	}

	// 현재 버전은 그대로다
	assertObjectUnchanged(t, s.client, bucket, key, "", current, "current")
	if got := aws.ToString(headStorageMoveObject(t, s.client, bucket, key, "").VersionId); got != currentVersionID {
		t.Fatalf("current versionId=%q, want %q", got, currentVersionID)
	}
	versions := listBackendVersions(t, s.client, bucket).Versions
	if len(versions) != 2 {
		t.Fatalf("versions=%s, want 2", describeBackendVersions(versions))
	}
	for _, version := range versions {
		if want := aws.ToString(version.VersionId) == currentVersionID; aws.ToBool(version.IsLatest) != want {
			t.Fatalf("%s isLatest=%v, want %v", aws.ToString(version.VersionId), aws.ToBool(version.IsLatest), want)
		}
	}
}

// [Lifecycle] 버전 관리 버킷에서 삭제 마커 버전에 storagemove 를 보내면 200(아무것도 하지 않음)이고 버전 목록이 그대로인지 확인
func TestBackendStorageMoveDeleteMarker(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}

	ctx := context.Background()
	bucket, key := s.bucket(t, 70), "TestBackendStorageMoveDeleteMarker"
	enableVersioning(t, s, bucket)
	versionID := aws.ToString(put(t, s, bucket, key, key, nil).VersionId)
	deleted, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	markerVersionID := aws.ToString(deleted.VersionId)
	before := headStorageMoveObject(t, s.client, bucket, key, versionID)

	archiveStorageMove(t, s, bucket, key, aws.String(markerVersionID), "삭제 마커")

	// 삭제 마커가 여전히 최신이고 이전 버전도 그대로다
	listed := listBackendVersions(t, s.client, bucket)
	if len(listed.DeleteMarkers) != 1 {
		t.Fatalf("deleteMarkers=%d, want 1", len(listed.DeleteMarkers))
	}
	marker := listed.DeleteMarkers[0]
	if aws.ToString(marker.VersionId) != markerVersionID {
		t.Fatalf("delete marker versionId=%q, want %q", aws.ToString(marker.VersionId), markerVersionID)
	}
	if !aws.ToBool(marker.IsLatest) {
		t.Fatal("delete marker isLatest=false, want true")
	}
	if len(listed.Versions) != 1 {
		t.Fatalf("versions=%s, want 1", describeBackendVersions(listed.Versions))
	}
	assertObjectUnchanged(t, s.client, bucket, key, versionID, before, key)
}

// storageMoveRaceSize는 이동 중 경합 테스트의 오브젝트 크기다. storagemove 가 충분히 오래 걸려 그 사이에 다른 요청이 끼어들 수 있어야 한다.
const storageMoveRaceSize = 256 * backendMB

// storageMoveRaceAttempts는 이동과 다른 요청이 겹치지 않으면 다시 시도하는 횟수다.
const storageMoveRaceAttempts = 3

// storageMoveRaceDelay는 storagemove 를 보낸 뒤 다른 요청을 보내기까지 기다리는 시간이다. GW 가 원본 메타를 읽은 뒤에 끼어들게 한다.
const storageMoveRaceDelay = 500 * time.Millisecond

// storageMoveRaceTimeout은 storagemove 응답을 기다리는 최대 시간이다 (Java 와 같은 10분). HTTP 클라이언트 타임아웃으로 건다.
const storageMoveRaceTimeout = 10 * time.Minute

// storageMoveRaceData는 경합 테스트가 올리는 256MB 본문이다. t.Parallel 로 두 테스트가 같이 돌아도 메모리를 한 번만 쓰도록
// 처음 쓸 때 한 번 만들어 읽기 전용으로 함께 쓴다(요청마다 bytes.NewReader 로 감싼다).
var storageMoveRaceData = sync.OnceValue(func() []byte { return make([]byte, storageMoveRaceSize) })

// [Lifecycle] storagemove 가 진행되는 동안 같은 오브젝트를 지우면, 이동이 끝난 뒤에도 오브젝트가 다시 생기지 않는지 확인
// (storagemove 응답은 404 여도 된다. GW 수정 전에는 이동이 지운 오브젝트를 GLACIER 로 다시 넣는다)
func TestBackendStorageMoveDeleteDuringMove(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}

	ctx := context.Background()
	bucket, key := s.bucket(t, 71), "TestBackendStorageMoveDeleteDuringMove"
	data := storageMoveRaceData()

	overlapped := false
	for attempt := 1; attempt <= storageMoveRaceAttempts && !overlapped; attempt++ {
		if _, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(data)}); err != nil {
			t.Fatal(err)
		}
		overlapped = runDuringStorageMove(t, s, bucket, key, func() {
			if _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}); err != nil {
				t.Fatal(err)
			}
		})
	}
	if !overlapped {
		t.Skipf("storagemove 와 DeleteObject 가 %d번 모두 겹치지 않았다", storageMoveRaceAttempts)
	}

	// 지운 오브젝트가 다시 생기지 않는다
	_, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err == nil {
		t.Fatal("HeadObject succeeded after delete, want 404")
	}
	var responseErr *smithyhttp.ResponseError
	if !errors.As(err, &responseErr) || responseErr.HTTPStatusCode() != 404 {
		t.Fatalf("HeadObject error=%v, want 404", err)
	}
	listed := listBackendVersions(t, s.client, bucket)
	if len(listed.Versions) != 0 {
		t.Fatalf("versions=%s, want none", describeBackendVersions(listed.Versions))
	}
	if len(listed.DeleteMarkers) != 0 {
		t.Fatalf("deleteMarkers=%d, want 0", len(listed.DeleteMarkers))
	}
}

// [Lifecycle] 버전 관리 없는 버킷에서 storagemove 가 진행되는 동안 같은 키에 다른 내용을 올리면, 이동이 끝난 뒤 새 내용이 남는지 확인
// (GW 수정 전에는 이동이 처음 읽은 옛 메타를 다시 넣어 새 내용을 덮어쓸 수 있다)
func TestBackendStorageMoveOverwriteDuringMove(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}

	ctx := context.Background()
	bucket, key := s.bucket(t, 72), "TestBackendStorageMoveOverwriteDuringMove"
	data := storageMoveRaceData()
	newContent := "new content"
	var newETag string

	overlapped := false
	for attempt := 1; attempt <= storageMoveRaceAttempts && !overlapped; attempt++ {
		if _, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(data)}); err != nil {
			t.Fatal(err)
		}
		overlapped = runDuringStorageMove(t, s, bucket, key, func() {
			newETag = aws.ToString(put(t, s, bucket, key, newContent, nil).ETag)
		})
	}
	if !overlapped {
		t.Skipf("storagemove 와 PutObject 가 %d번 모두 겹치지 않았다", storageMoveRaceAttempts)
	}

	// 이동이 끝난 뒤에도 새로 올린 내용이 남는다
	head := headStorageMoveObject(t, s.client, bucket, key, "")
	if aws.ToString(head.ETag) != newETag {
		t.Fatalf("etag=%s, want %s", aws.ToString(head.ETag), newETag)
	}
	if aws.ToInt64(head.ContentLength) != int64(len(newContent)) {
		t.Fatalf("contentLength=%d, want %d", aws.ToInt64(head.ContentLength), len(newContent))
	}
	if got := read(t, s, bucket, key); got != newContent {
		t.Fatalf("body=%q, want %q", got, newContent)
	}
	if versions := listBackendVersions(t, s.client, bucket).Versions; len(versions) != 1 {
		t.Fatalf("versions=%s, want 1", describeBackendVersions(versions))
	}
}

// runDuringStorageMove는 storagemove(GLACIER) 를 다른 goroutine 에서 보내고, storageMoveRaceDelay 뒤 그때까지 응답이 없으면 action 을 실행한다.
// action 이 storagemove 응답보다 먼저 끝났으면(이동 도중에 끼어들었으면) true 를 돌려준다.
// storagemove 응답은 5xx 만 아니면 된다. action 은 테스트 goroutine 에서 돌므로 t.Fatal 을 써도 된다.
func runDuringStorageMove(t *testing.T, s *suite, bucket, key string, action func()) bool {
	t.Helper()
	type moveResult struct {
		status int
		body   []byte
		err    error
	}
	done := make(chan moveResult, 1)
	go func() {
		status, body, err := storageMoveRequest(s, bucket, key, aws.String(storageMoveArchiveClass), nil)
		done <- moveResult{status, body, err}
	}()
	check := func(result moveResult) {
		t.Helper()
		if result.err != nil {
			t.Fatalf("storagemove: %v", result.err)
		}
		skipIfNoArchivePool(t, result.status, result.body)
		if result.status >= 500 {
			t.Fatalf("storagemove : %d %s", result.status, result.body)
		}
	}

	select {
	case result := <-done:
		check(result)
		t.Logf("storagemove 가 %v 안에 끝나 겹치지 않았다(status=%d)", storageMoveRaceDelay, result.status)
		return false
	case <-time.After(storageMoveRaceDelay):
	}

	// action 이 실패해 테스트가 끝나더라도 storagemove 응답까지는 기다린다(버킷 정리와 겹치지 않게).
	// storagemove 요청은 storageMoveRaceTimeout 이 지나면 끊기므로 무한히 기다리지 않는다.
	finished := false
	defer func() {
		if !finished {
			<-done
		}
	}()
	action()
	var result moveResult
	overlapped := true
	select {
	case result = <-done:
		overlapped = false
	default:
		result = <-done
	}
	if !overlapped {
		t.Logf("storagemove 가 action 보다 먼저 끝나 겹치지 않았다(status=%d)", result.status)
	}
	finished = true
	check(result)
	return overlapped
}

// backendStorageMove는 수명주기 송신기(KsanClient.storageMove)와 같이 Backend 헤더를 붙여 POST /{bucket}/{key}?storagemove 를 보내고
// 상태 코드와 본문을 돌려준다. storageClass·versionID 가 nil 이면 해당 쿼리를 빼고, 빈 문자열이면 빈 값으로 보낸다.
// 버전 ID 는 GW 가 읽는 versionId 로 보낸다(수명주기 KsanClient 는 VersionId 로 보내 GW 가 읽지 못한다).
// SDK 에 없는 내부 API 라 Backend 사용자 키로 직접 SigV4 서명한다.
func backendStorageMove(t *testing.T, s *suite, bucket, key string, storageClass, versionID *string) (int, []byte) {
	t.Helper()
	status, body, err := storageMoveRequest(s, bucket, key, storageClass, versionID)
	if err != nil {
		t.Fatal(err)
	}
	return status, body
}

// storageMoveRequest는 backendStorageMove 의 본체다. 다른 goroutine 에서도 부를 수 있도록 t 대신 error 를 돌려준다.
// 큰 오브젝트 이동은 오래 걸릴 수 있어 요청 전체에 storageMoveRaceTimeout 을 건다.
func storageMoveRequest(s *suite, bucket, key string, storageClass, versionID *string) (int, []byte, error) {
	user := s.cfg.Backend
	if user.AccessKey == "" || user.SecretKey == "" {
		return 0, nil, errors.New("config.ini의 Backend User 자격 증명을 설정하세요")
	}
	query := "storagemove&encoding-type=url"
	if storageClass != nil {
		query += "&StorageClass=" + url.QueryEscape(*storageClass)
	}
	if versionID != nil {
		query += "&versionId=" + url.QueryEscape(*versionID)
	}
	request, err := http.NewRequest(http.MethodPost, policyObjectURL(s, bucket, key)+"?"+query, nil)
	if err != nil {
		return 0, nil, err
	}
	payloadHash := hex.EncodeToString(sha256Sum(nil))
	request.Header.Set("X-Amz-Content-Sha256", payloadHash)
	request.Header.Set(backendKSANHeader, backendHeaderData)
	request.Header.Set(backendKSANLifecycleHeader, backendHeaderData)
	credential := aws.Credentials{AccessKeyID: user.AccessKey, SecretAccessKey: user.SecretKey}
	signer := v4.NewSigner(func(options *v4.SignerOptions) { options.DisableURIPathEscaping = true })
	if err := signer.SignHTTP(context.Background(), credential, request, payloadHash, "s3", policyRegion(s), time.Now().UTC()); err != nil {
		return 0, nil, err
	}
	// User-Agent 는 서명 대상이 아니다 (Java 와 같이 서명 뒤에 붙인다)
	request.Header.Set("User-Agent", backendLifecycleHeaders["User-Agent"])
	client := insecureHTTPClient()
	client.Timeout = storageMoveRaceTimeout
	response, err := client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return 0, nil, err
	}
	return response.StatusCode, body, nil
}

// assertStorageMoveStatus는 storagemove 요청의 상태 코드가 기대값인지 확인한다.
func assertStorageMoveStatus(t *testing.T, s *suite, bucket, key string, storageClass, versionID *string, want int, message string) {
	t.Helper()
	status, body := backendStorageMove(t, s, bucket, key, storageClass, versionID)
	if status != want {
		t.Fatalf("%s: storagemove status=%d, want %d : %s", message, status, want, body)
	}
}

// archiveStorageMove는 storageMoveArchiveClass 로 옮기고 200 인지 확인한다. 400 이면 GLACIER 풀이 없는 것으로 보고 건너뛴다.
func archiveStorageMove(t *testing.T, s *suite, bucket, key string, versionID *string, message string) {
	t.Helper()
	status, body := backendStorageMove(t, s, bucket, key, aws.String(storageMoveArchiveClass), versionID)
	skipIfNoArchivePool(t, status, body)
	if status != 200 {
		t.Fatalf("%s: storagemove status=%d, want 200 : %s", message, status, body)
	}
}

// skipIfNoArchivePool는 storageMoveArchiveClass 로 옮기는 요청이 400 이면 사용자 디스크 풀에 GLACIER 풀이 없는 것으로 보고 건너뛴다.
func skipIfNoArchivePool(t *testing.T, status int, body []byte) {
	t.Helper()
	if status == 400 {
		t.Skipf("사용자 디스크 풀에 %s 풀이 없다 : %s", storageMoveArchiveClass, body)
	}
}

// headStorageMoveObject는 오브젝트(versionID 가 비면 현재 버전)를 HeadObject 한다.
func headStorageMoveObject(t *testing.T, client *s3.Client, bucket, key, versionID string) *s3.HeadObjectOutput {
	t.Helper()
	input := &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	if versionID != "" {
		input.VersionId = aws.String(versionID)
	}
	out, err := client.HeadObject(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// assertObjectUnchanged는 오브젝트(버전)의 ETag·크기·수정 시각·버전 ID·StorageClass·내용이 before 와 같은지 확인한다.
func assertObjectUnchanged(t *testing.T, client *s3.Client, bucket, key, versionID string, before *s3.HeadObjectOutput, content string) {
	t.Helper()
	head := headStorageMoveObject(t, client, bucket, key, versionID)
	if aws.ToString(head.ETag) != aws.ToString(before.ETag) {
		t.Fatalf("etag=%s, want %s", aws.ToString(head.ETag), aws.ToString(before.ETag))
	}
	if aws.ToInt64(head.ContentLength) != aws.ToInt64(before.ContentLength) {
		t.Fatalf("contentLength=%d, want %d", aws.ToInt64(head.ContentLength), aws.ToInt64(before.ContentLength))
	}
	if !aws.ToTime(head.LastModified).Equal(aws.ToTime(before.LastModified)) {
		t.Fatalf("lastModified=%v, want %v", aws.ToTime(head.LastModified), aws.ToTime(before.LastModified))
	}
	if aws.ToString(head.VersionId) != aws.ToString(before.VersionId) {
		t.Fatalf("versionId=%q, want %q", aws.ToString(head.VersionId), aws.ToString(before.VersionId))
	}
	if head.StorageClass != before.StorageClass {
		t.Fatalf("storageClass=%q, want %q", head.StorageClass, before.StorageClass)
	}
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	if versionID != "" {
		input.VersionId = aws.String(versionID)
	}
	if _, body := getObjectBody(t, client, input); body != content {
		t.Fatalf("body=%q, want %q", body, content)
	}
}

// endregion

// 송신기별 헤더 묶음에 쓰는 헤더 이름과 값
const (
	backendHeaderData            = "NONE"
	backendIFSHeader             = "x-ifs-backend"
	backendKSANHeader            = "x-ksan-backend"
	backendKSANAdminHeader       = "x-ksan-admin"
	backendIFSAdminHeader        = "x-ifs-admin"
	backendKSANReplicationHeader = "x-ksan-replication"
	backendKSANLifecycleHeader   = "x-ksan-lifecycle"
	backendKSANLoggingHeader     = "x-ksan-logging"
	backendUserAgent             = "s3tests/1.1.0"
)

// backendLifecycleHeaders는 수명주기 송신기가 붙이는 헤더다 (복제 헤더가 없다).
var backendLifecycleHeaders = map[string]string{
	backendKSANHeader: backendHeaderData, backendKSANLifecycleHeader: backendHeaderData, "User-Agent": backendUserAgent + " lifecycle",
}

// backendLoggingHeaders는 로그 전달 송신기가 붙이는 헤더다 (복제 헤더가 없다).
var backendLoggingHeaders = map[string]string{
	backendKSANHeader: backendHeaderData, backendKSANLoggingHeader: backendHeaderData, "User-Agent": backendUserAgent + " logging",
}

// newBackendClientWithHeaders는 복제기가 아닌 송신기(수명주기·로그 전달)와 같은 헤더를 붙인 백엔드 클라이언트를 만든다.
func newBackendClientWithHeaders(t *testing.T, s *suite, headers map[string]string) *s3.Client {
	t.Helper()
	user := s.cfg.Backend
	if user.AccessKey == "" || user.SecretKey == "" {
		t.Fatal("config.ini의 Backend User 자격 증명을 설정하세요")
	}
	options := s3.Options{
		Region: s.cfg.Region, BaseEndpoint: aws.String(s.cfg.Endpoint()), UsePathStyle: true,
		Credentials: aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(user.AccessKey, user.SecretKey, "")),
	}
	options.APIOptions = append(options.APIOptions, backendHeaders("backend-sender-headers", headers))
	return s3.New(options)
}

// removeLockedVersions는 보존·Legal Hold 가 걸린 버전까지 모두 지운다(버킷 정리가 실패하지 않게).
func removeLockedVersions(t *testing.T, client *s3.Client, bucket string) {
	t.Helper()
	ctx := context.Background()
	listed, err := client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Logf("ListObjectVersions cleanup %s: %v", bucket, err)
		return
	}
	var objects []types.ObjectIdentifier
	for _, version := range listed.Versions {
		objects = append(objects, types.ObjectIdentifier{Key: version.Key, VersionId: version.VersionId})
	}
	for _, marker := range listed.DeleteMarkers {
		objects = append(objects, types.ObjectIdentifier{Key: marker.Key, VersionId: marker.VersionId})
	}
	for _, object := range objects {
		// Legal Hold 가 없는 버전·삭제 마커에서는 실패해도 된다
		_, _ = client.PutObjectLegalHold(ctx, &s3.PutObjectLegalHoldInput{
			Bucket: aws.String(bucket), Key: object.Key, VersionId: object.VersionId,
			LegalHold: &types.ObjectLockLegalHold{Status: types.ObjectLockLegalHoldStatusOff},
		})
		if _, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{
			Bucket: aws.String(bucket), Key: object.Key, VersionId: object.VersionId, BypassGovernanceRetention: aws.Bool(true),
		}); err != nil {
			t.Logf("DeleteObject cleanup %s/%s: %v", bucket, aws.ToString(object.Key), err)
		}
	}
}

// describeBackendVersions는 버전 목록을 실패 메시지용 "key(versionId, size)" 문자열로 만든다.
func describeBackendVersions(versions []types.ObjectVersion) string {
	items := make([]string, 0, len(versions))
	for _, version := range versions {
		items = append(items, fmt.Sprintf("%s(%s, %d)", aws.ToString(version.Key), aws.ToString(version.VersionId), aws.ToInt64(version.Size)))
	}
	return "[" + strings.Join(items, " ") + "]"
}

// backendReplicationStatusKey는 복제 상태 갱신 API 의 객체 이름이다.
// GW 는 Backend 헤더 + PUT + 이 이름 + x-amz-replication-status 헤더를 이 API 로 처리한다.
const backendReplicationStatusKey = "-"

// backendPutReplicationStatus는 복제기와 같이 원본 객체들의 복제 상태를 갱신한다.
// PUT /{bucket}/- 에 x-amz-replication-status 헤더와 {"ObjectList":[{"path","versionId"}]} 본문을 보낸다.
func backendPutReplicationStatus(backend *s3.Client, bucket, status string, objects []types.ObjectIdentifier) error {
	body := `{"ObjectList":[`
	for i, object := range objects {
		if i > 0 {
			body += ","
		}
		body += fmt.Sprintf(`{"path":"%s","versionId":"%s"}`, aws.ToString(object.Key), aws.ToString(object.VersionId))
	}
	body += "]}"
	_, err := backend.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(backendReplicationStatusKey), Body: bytes.NewReader([]byte(body)),
	}, func(options *s3.Options) {
		options.APIOptions = append(options.APIOptions, backendHeaders("backend-replication-status", map[string]string{
			"x-amz-replication-status": status, "x-ksan-replication": "NONE",
		}))
	})
	return err
}

// assertReplicationStatus는 일반 클라이언트 HeadObject 의 복제 상태가 기대값인지 확인한다. 빈 값은 헤더가 없어야 한다는 뜻이다.
func assertReplicationStatus(t *testing.T, client *s3.Client, bucket, key, versionID string, want types.ReplicationStatus) {
	t.Helper()
	out, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID)})
	if err != nil {
		t.Fatal(err)
	}
	if out.ReplicationStatus != want {
		t.Fatalf("%s replication status=%q, want %q", key, out.ReplicationStatus, want)
	}
}

// backendReplicateRetention은 복제기와 같이 원본 보존을 읽어 대상에 설정한다. 원본에 보존이 없으면 빈 Retention 으로 대상 보존을 제거한다.
// 복제기는 bypass 헤더를 보내지 않는다(Backend 요청은 GOVERNANCE 보존을 bypass 없이 바꿀 수 있다).
func backendReplicateRetention(t *testing.T, backend *s3.Client, sourceBucket, sourceKey, targetBucket, targetKey, versionID string) {
	t.Helper()
	ctx := context.Background()
	retention := &types.ObjectLockRetention{}
	out, err := backend.GetObjectRetention(ctx, &s3.GetObjectRetentionInput{Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), VersionId: aws.String(versionID)})
	if err == nil {
		retention = out.Retention
	} else {
		assertAPIErrorCode(t, err, "NoSuchObjectLockConfiguration")
	}
	if _, err := backend.PutObjectRetention(ctx, &s3.PutObjectRetentionInput{
		Bucket: aws.String(targetBucket), Key: aws.String(targetKey), VersionId: aws.String(versionID),
		Retention: retention,
	}); err != nil {
		t.Fatal(err)
	}
}

// assertNoRetention은 GetObjectRetention 이 NoSuchObjectLockConfiguration(404) 인지 확인한다.
func assertNoRetention(t *testing.T, client *s3.Client, bucket, key, versionID string) {
	t.Helper()
	_, err := client.GetObjectRetention(context.Background(), &s3.GetObjectRetentionInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID)})
	assertS3Error(t, err, 404, "NoSuchObjectLockConfiguration")
}

// checksumMultipartUpload는 FULL_OBJECT 체크섬을 지정해 파트 2개로 멀티파트 업로드하고 업로드한 본문을 반환한다.
func checksumMultipartUpload(t *testing.T, client *s3.Client, bucket, key string, algorithm types.ChecksumAlgorithm) []byte {
	t.Helper()
	ctx := context.Background()
	created, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), ChecksumAlgorithm: algorithm, ChecksumType: types.ChecksumTypeFullObject})
	if err != nil {
		t.Fatal(err)
	}
	var body []byte
	var parts []types.CompletedPart
	for i, size := range []int{5 * 1024 * 1024, 1024 * 1024} {
		partBody := bytes.Repeat([]byte{byte('a' + i)}, size)
		body = append(body, partBody...)
		part, err := client.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId, PartNumber: aws.Int32(int32(i + 1)), Body: bytes.NewReader(partBody), ChecksumAlgorithm: algorithm})
		if err != nil {
			t.Fatal(err)
		}
		parts = append(parts, types.CompletedPart{ETag: part.ETag, PartNumber: aws.Int32(int32(i + 1)), ChecksumCRC32: part.ChecksumCRC32, ChecksumCRC32C: part.ChecksumCRC32C, ChecksumCRC64NVME: part.ChecksumCRC64NVME})
	}
	if _, err = client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId, ChecksumType: types.ChecksumTypeFullObject, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}}); err != nil {
		t.Fatal(err)
	}
	return body
}

// assertStoredChecksum은 일반 클라이언트로 HeadObject(ChecksumMode=ENABLED)해 저장된 체크섬이 기대값과 같은지 확인한다.
func assertStoredChecksum(t *testing.T, client *s3.Client, bucket, key, versionID string, algorithm types.ChecksumAlgorithm, want string) {
	t.Helper()
	input := &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), ChecksumMode: types.ChecksumModeEnabled}
	if versionID != "" {
		input.VersionId = aws.String(versionID)
	}
	out, err := client.HeadObject(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	got := map[types.ChecksumAlgorithm]*string{
		types.ChecksumAlgorithmCrc32: out.ChecksumCRC32, types.ChecksumAlgorithmCrc32c: out.ChecksumCRC32C, types.ChecksumAlgorithmCrc64nvme: out.ChecksumCRC64NVME,
		types.ChecksumAlgorithmSha1: out.ChecksumSHA1, types.ChecksumAlgorithmSha256: out.ChecksumSHA256,
	}[algorithm]
	if aws.ToString(got) != want {
		t.Fatalf("%s %s checksum=%q want=%q", key, algorithm, aws.ToString(got), want)
	}
	if versionID != "" && aws.ToString(out.VersionId) != versionID {
		t.Fatalf("%s versionId=%q want=%q", key, aws.ToString(out.VersionId), versionID)
	}
}

func newBackendClient(t *testing.T, s *suite) *s3.Client {
	t.Helper()
	user := s.cfg.Backend
	if user.AccessKey == "" || user.SecretKey == "" {
		t.Fatal("config.ini의 Backend User 자격 증명을 설정하세요")
	}
	options := s3.Options{
		Region: s.cfg.Region, BaseEndpoint: aws.String(s.cfg.Endpoint()), UsePathStyle: true,
		Credentials: aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(user.AccessKey, user.SecretKey, "")),
	}
	options.APIOptions = append(options.APIOptions, backendHeaders("backend-headers", map[string]string{
		"x-ifs-admin": "NONE", "x-ifs-backend": "NONE", "x-ksan-backend": "NONE", "x-ifs-replication": "NONE",
	}))
	return s3.New(options)
}

func backendHeaders(name string, headers map[string]string) func(*middleware.Stack) error {
	return func(stack *middleware.Stack) error {
		return stack.Build.Add(middleware.BuildMiddlewareFunc(name, func(ctx context.Context, in middleware.BuildInput, next middleware.BuildHandler) (middleware.BuildOutput, middleware.Metadata, error) {
			if request, ok := in.Request.(*smithyhttp.Request); ok {
				for key, value := range headers {
					request.Header.Set(key, value)
				}
			}
			return next.HandleBuild(ctx, in)
		}), middleware.After)
	}
}

func versionOption(versionID string) func(*s3.Options) {
	return func(options *s3.Options) {
		options.APIOptions = append(options.APIOptions, backendHeaders("backend-version-headers", map[string]string{backendVersionHeader: versionID, backendKSANVersionHeader: versionID}))
	}
}

func deleteMarkerOption(versionID string) func(*s3.Options) {
	return func(options *s3.Options) {
		options.APIOptions = append(options.APIOptions, backendHeaders("backend-delete-marker-headers", map[string]string{backendDeleteMarkerHeader: versionID, backendKSANDeleteHeader: versionID}))
	}
}

// backendSkipHeaders는 복제기가 대상 요청에 옮기지 않는 응답 헤더다: 연결 단위 헤더와 SDK 가 직접 채우는 값.
var backendSkipHeaders = map[string]bool{
	"connection": true, "keep-alive": true, "transfer-encoding": true, "content-length": true, "date": true, "server": true,
}

// backendCopyHeaders는 복제기와 같이 원본 응답 헤더를 대상 요청 헤더로 옮긴다.
// 태그(x-amz-tagging)와 수정 시각(x-ksan-lastmodified)이 이 헤더로 함께 넘어간다.
// 원본 복제 상태는 옮기지 않는다(복제본은 REPLICA 로 따로 표시한다).
func backendCopyHeaders(t *testing.T, metadata middleware.Metadata) map[string]string {
	t.Helper()
	raw, ok := awsmiddleware.GetRawResponse(metadata).(*smithyhttp.Response)
	if !ok || raw == nil {
		t.Fatal("원본 응답의 HTTP 헤더를 얻지 못했다")
	}
	headers := map[string]string{}
	for name, values := range raw.Header {
		lower := strings.ToLower(name)
		if backendSkipHeaders[lower] || lower == backendReplicationStatusHeader || len(values) == 0 {
			continue
		}
		value := strings.Join(values, ",")
		if lower == "content-type" {
			// UTF-8 sign 에러를 배제하기 위해 소문자로 변경 (복제기와 동일)
			value = strings.ReplaceAll(value, "UTF-8", "utf-8")
		}
		headers[name] = value
	}
	return headers
}

// headersOption은 요청 한 번에만 헤더를 덧붙인다. SDK 가 붙인 같은 이름의 헤더는 덮어쓴다.
func headersOption(name string, headers map[string]string) func(*s3.Options) {
	return func(options *s3.Options) {
		options.APIOptions = append(options.APIOptions, backendHeaders(name, headers))
	}
}

func mustBackendPut(t *testing.T, client *s3.Client, bucket, key string, body []byte, metadata map[string]string, versionID string) *s3.PutObjectOutput {
	t.Helper()
	input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body), Metadata: metadata}
	var (
		out *s3.PutObjectOutput
		err error
	)
	if versionID == "" {
		out, err = client.PutObject(context.Background(), input)
	} else {
		out, err = client.PutObject(context.Background(), input, versionOption(versionID))
	}
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// backendReplicatePut은 복제기와 같은 방식으로 복제한다: Backend GetObject 응답 헤더를 통째로 옮겨 Backend PutObject 한 번으로 쓴다.
func backendReplicatePut(t *testing.T, client *s3.Client, sourceBucket, sourceKey, targetBucket, targetKey, versionID string) {
	t.Helper()
	ctx := context.Background()
	out, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), VersionId: aws.String(versionID)})
	if err != nil {
		t.Fatal(err)
	}
	body, readErr := io.ReadAll(out.Body)
	closeErr := out.Body.Close()
	if readErr != nil || closeErr != nil {
		t.Fatalf("read err=%v close err=%v", readErr, closeErr)
	}
	headers := backendCopyHeaders(t, out.ResultMetadata)
	headers[backendVersionHeader] = versionID
	headers[backendKSANVersionHeader] = versionID
	headers[backendReplicationStatusHeader] = string(types.ReplicationStatusReplica)
	input := &s3.PutObjectInput{
		Bucket: aws.String(targetBucket), Key: aws.String(targetKey), Body: bytes.NewReader(body), Metadata: out.Metadata,
	}
	if _, err := client.PutObject(ctx, input, headersOption("backend-replicate-put-headers", headers)); err != nil {
		t.Fatal(err)
	}
}

func backendMultipart(t *testing.T, client *s3.Client, bucket, key string, body []byte, metadata map[string]string, tagging string) string {
	t.Helper()
	ctx := context.Background()
	create := &s3.CreateMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Metadata: metadata, ContentType: aws.String("application/octet-stream"),
	}
	if tagging != "" {
		create.Tagging = aws.String(tagging)
	}
	created, err := client.CreateMultipartUpload(ctx, create)
	if err != nil {
		t.Fatal(err)
	}
	abortUpload := true
	defer func() {
		if abortUpload {
			_, _ = client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
				Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId,
			})
		}
	}()
	parts := make([]types.CompletedPart, 0, (len(body)+backendPartSize-1)/backendPartSize)
	for start, partNumber := 0, int32(1); start < len(body); start, partNumber = start+backendPartSize, partNumber+1 {
		end := min(start+backendPartSize, len(body))
		part, err := client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId,
			PartNumber: aws.Int32(partNumber), Body: bytes.NewReader(body[start:end]),
		})
		if err != nil {
			t.Fatal(err)
		}
		parts = append(parts, types.CompletedPart{ETag: part.ETag, PartNumber: aws.Int32(partNumber)})
	}
	completed, err := client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	})
	if err != nil {
		t.Fatal(err)
	}
	abortUpload = false
	versionID := aws.ToString(completed.VersionId)
	requireVersionID(t, versionID)
	return versionID
}

// backendReplicateMultipart는 복제기와 같은 방식으로 복제한다: Backend HeadObject 응답 헤더를 통째로 옮겨 멀티파트를 시작하고,
// 완료 요청에 버전 ID 와 REPLICA 를 싣는다.
func backendReplicateMultipart(t *testing.T, client *s3.Client, sourceBucket, sourceKey, targetBucket, targetKey, versionID string) {
	t.Helper()
	ctx := context.Background()
	head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), VersionId: aws.String(versionID)})
	if err != nil {
		t.Fatal(err)
	}
	create := &s3.CreateMultipartUploadInput{
		Bucket: aws.String(targetBucket), Key: aws.String(targetKey), Metadata: head.Metadata,
	}
	created, err := client.CreateMultipartUpload(ctx, create, headersOption("backend-replicate-multipart-headers", backendCopyHeaders(t, head.ResultMetadata)))
	if err != nil {
		t.Fatal(err)
	}
	abortUpload := true
	defer func() {
		if abortUpload {
			_, _ = client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
				Bucket: aws.String(targetBucket), Key: aws.String(targetKey), UploadId: created.UploadId,
			})
		}
	}()
	parts := make([]types.CompletedPart, 0, int((aws.ToInt64(head.ContentLength)+backendPartSize-1)/backendPartSize))
	for start, partNumber := int64(0), int32(1); start < aws.ToInt64(head.ContentLength); start, partNumber = start+backendPartSize, partNumber+1 {
		end := min(start+backendPartSize, aws.ToInt64(head.ContentLength)) - 1
		source, err := client.GetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), VersionId: aws.String(versionID),
			Range: aws.String(fmt.Sprintf("bytes=%d-%d", start, end)),
		})
		if err != nil {
			t.Fatal(err)
		}
		body, readErr := io.ReadAll(source.Body)
		closeErr := source.Body.Close()
		if readErr != nil || closeErr != nil {
			t.Fatalf("read err=%v close err=%v", readErr, closeErr)
		}
		part, uploadErr := client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket: aws.String(targetBucket), Key: aws.String(targetKey), UploadId: created.UploadId,
			PartNumber: aws.Int32(partNumber), Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body))),
		})
		if uploadErr != nil {
			t.Fatal(uploadErr)
		}
		parts = append(parts, types.CompletedPart{ETag: part.ETag, PartNumber: aws.Int32(partNumber)})
	}
	_, err = client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String(targetBucket), Key: aws.String(targetKey), UploadId: created.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	}, headersOption("backend-replicate-complete-headers", map[string]string{
		backendVersionHeader: versionID, backendKSANVersionHeader: versionID,
		backendReplicationStatusHeader: string(types.ReplicationStatusReplica),
	}))
	if err != nil {
		t.Fatal(err)
	}
	abortUpload = false
}

func backendPutTag(t *testing.T, client *s3.Client, bucket, key, versionID string) {
	t.Helper()
	input := &s3.PutObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key), Tagging: &types.Tagging{TagSet: backendTags()}}
	if versionID != "" {
		input.VersionId = aws.String(versionID)
	}
	if _, err := client.PutObjectTagging(context.Background(), input); err != nil {
		t.Fatal(err)
	}
}

func backendReplicateTags(t *testing.T, client *s3.Client, sourceBucket, sourceKey, targetBucket, targetKey, versionID string) {
	t.Helper()
	tags := getBackendTags(t, client, sourceBucket, sourceKey, versionID)
	if _, err := client.PutObjectTagging(context.Background(), &s3.PutObjectTaggingInput{
		Bucket: aws.String(targetBucket), Key: aws.String(targetKey), VersionId: aws.String(versionID),
		Tagging: &types.Tagging{TagSet: tags},
	}); err != nil {
		t.Fatal(err)
	}
}

func backendReplicateACL(t *testing.T, client *s3.Client, sourceBucket, sourceKey, targetBucket, targetKey, versionID string) {
	t.Helper()
	acl, err := client.GetObjectAcl(context.Background(), &s3.GetObjectAclInput{
		Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), VersionId: aws.String(versionID),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.PutObjectAcl(context.Background(), &s3.PutObjectAclInput{
		Bucket: aws.String(targetBucket), Key: aws.String(targetKey), VersionId: aws.String(versionID),
		AccessControlPolicy: &types.AccessControlPolicy{Owner: acl.Owner, Grants: acl.Grants},
	}); err != nil {
		t.Fatal(err)
	}
}

func assertBackendBody(t *testing.T, client *s3.Client, bucket, key string, want []byte, versionID string) {
	t.Helper()
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	if versionID != "" {
		input.VersionId = aws.String(versionID)
	}
	out, err := client.GetObject(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(out.Body)
	out.Body.Close()
	if err != nil || !bytes.Equal(body, want) || (versionID != "" && aws.ToString(out.VersionId) != versionID) {
		t.Fatalf("body=%q version=%q err=%v", body, aws.ToString(out.VersionId), err)
	}
}

func assertBackendTags(t *testing.T, client *s3.Client, bucket, key, versionID string, want []types.Tag) {
	t.Helper()
	got := getBackendTags(t, client, bucket, key, versionID)
	sortBackendTags(got)
	sortBackendTags(want)
	if len(got) != len(want) {
		t.Fatalf("tags=%v, want %v", got, want)
	}
	for i := range want {
		if aws.ToString(got[i].Key) != aws.ToString(want[i].Key) || aws.ToString(got[i].Value) != aws.ToString(want[i].Value) {
			t.Fatalf("tags=%v, want %v", got, want)
		}
	}
}

func assertBackendPublicReadACL(t *testing.T, client *s3.Client, bucket, key, versionID string) {
	t.Helper()
	input := &s3.GetObjectAclInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	if versionID != "" {
		input.VersionId = aws.String(versionID)
	}
	out, err := client.GetObjectAcl(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Grants) != 2 {
		t.Fatalf("grants=%v, want exactly 2", out.Grants)
	}
	var fullControl, publicRead bool
	for _, grant := range out.Grants {
		if grant.Permission == types.PermissionFullControl && grant.Grantee != nil && aws.ToString(grant.Grantee.ID) != "" {
			fullControl = true
		}
		if grant.Permission == types.PermissionRead && grant.Grantee != nil && aws.ToString(grant.Grantee.URI) == allUsersURI {
			publicRead = true
		}
	}
	if !fullControl || !publicRead {
		t.Fatalf("grants=%v err=%v", out.Grants, err)
	}
}

func assertBackendHead(t *testing.T, client *s3.Client, bucket, key, versionID string, size int64, metadata map[string]string) {
	t.Helper()
	out, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID),
	})
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToInt64(out.ContentLength) != size || aws.ToString(out.VersionId) != versionID ||
		!equalBackendMetadata(out.Metadata, metadata) {
		t.Fatalf("length=%d version=%q metadata=%v", aws.ToInt64(out.ContentLength), aws.ToString(out.VersionId), out.Metadata)
	}
}

func assertBackendHeaders(t *testing.T, client *s3.Client, bucket, key, versionID, contentType, cacheControl string) {
	t.Helper()
	out, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID),
	})
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(out.ContentType) != contentType || (cacheControl != "" && aws.ToString(out.CacheControl) != cacheControl) {
		t.Fatalf("contentType=%q cacheControl=%q, want %q/%q", aws.ToString(out.ContentType), aws.ToString(out.CacheControl), contentType, cacheControl)
	}
}

func assertBackendRanges(t *testing.T, client *s3.Client, bucket, key, versionID string, want []byte, step int) {
	t.Helper()
	for start := 0; start < len(want); start += step {
		end := min(start+step, len(want)) - 1
		out, err := client.GetObject(context.Background(), &s3.GetObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID),
			Range: aws.String(fmt.Sprintf("bytes=%d-%d", start, end)),
		})
		if err != nil {
			t.Fatal(err)
		}
		got, readErr := io.ReadAll(out.Body)
		closeErr := out.Body.Close()
		if readErr != nil || closeErr != nil || aws.ToInt64(out.ContentLength) != int64(end-start+1) || !bytes.Equal(got, want[start:end+1]) {
			t.Fatalf("range=%d-%d length=%d err=%v closeErr=%v", start, end, len(got), readErr, closeErr)
		}
	}
}

type backendCopySetup struct {
	client               *s3.Client
	bucket               string
	sourceKey, targetKey string
	body                 []byte
	metadata             map[string]string
	tagged               bool
}

func prepareBackendCopy(t *testing.T, setup backendCopySetup) string {
	t.Helper()
	input := &s3.PutObjectInput{
		Bucket: aws.String(setup.bucket), Key: aws.String(setup.sourceKey),
		Body: bytes.NewReader(setup.body), Metadata: setup.metadata,
	}
	if setup.tagged {
		input.Tagging = aws.String(backendTaggingQuery())
	}
	putOut, err := setup.client.PutObject(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	sourceVersionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, sourceVersionID)
	copyOut, err := setup.client.CopyObject(context.Background(), &s3.CopyObjectInput{
		Bucket: aws.String(setup.bucket), Key: aws.String(setup.targetKey),
		CopySource: aws.String(backendCopySource(setup.bucket, setup.sourceKey, sourceVersionID)),
	})
	if err != nil {
		t.Fatal(err)
	}
	versionID := aws.ToString(copyOut.VersionId)
	requireVersionID(t, versionID)
	return versionID
}

func prepareBackendCopyReplace(t *testing.T, setup backendCopySetup, replacement map[string]string) string {
	t.Helper()
	putOut, err := setup.client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(setup.bucket), Key: aws.String(setup.sourceKey),
		Body: bytes.NewReader(setup.body), Metadata: setup.metadata,
	})
	if err != nil {
		t.Fatal(err)
	}
	sourceVersionID := aws.ToString(putOut.VersionId)
	requireVersionID(t, sourceVersionID)
	copyOut, err := setup.client.CopyObject(context.Background(), &s3.CopyObjectInput{
		Bucket: aws.String(setup.bucket), Key: aws.String(setup.targetKey),
		CopySource: aws.String(backendCopySource(setup.bucket, setup.sourceKey, sourceVersionID)),
		Metadata:   replacement, MetadataDirective: types.MetadataDirectiveReplace,
	})
	if err != nil {
		t.Fatal(err)
	}
	versionID := aws.ToString(copyOut.VersionId)
	requireVersionID(t, versionID)
	return versionID
}

func backendLockBucket(t *testing.T, s *suite) string {
	t.Helper()
	bucket := newBucketName(s.cfg.BucketPrefix)
	input := createBucketInput(s.cfg, bucket)
	input.ObjectLockEnabledForBucket = aws.Bool(true)
	if _, err := s.client.CreateBucket(context.Background(), input); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !s.cfg.NotDelete {
			cleanupBucket(t, s, bucket)
		}
	})
	enableVersioning(t, s, bucket)
	return bucket
}

func listBackendVersions(t *testing.T, client *s3.Client, bucket string) *s3.ListObjectVersionsOutput {
	t.Helper()
	out, err := client.ListObjectVersions(context.Background(), &s3.ListObjectVersionsInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func getBackendTags(t *testing.T, client *s3.Client, bucket, key, versionID string) []types.Tag {
	t.Helper()
	input := &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	if versionID != "" {
		input.VersionId = aws.String(versionID)
	}
	out, err := client.GetObjectTagging(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	return append([]types.Tag(nil), out.TagSet...)
}

func backendTags() []types.Tag {
	return []types.Tag{{Key: aws.String("testKey"), Value: aws.String("testValue")}}
}

func backendTaggingQuery() string {
	return encodeBackendTags(backendTags())
}

func encodeBackendTags(tags []types.Tag) string {
	values := url.Values{}
	for _, tag := range tags {
		values.Add(aws.ToString(tag.Key), aws.ToString(tag.Value))
	}
	return values.Encode()
}

func sortBackendTags(tags []types.Tag) {
	sort.Slice(tags, func(i, j int) bool {
		if aws.ToString(tags[i].Key) == aws.ToString(tags[j].Key) {
			return aws.ToString(tags[i].Value) < aws.ToString(tags[j].Value)
		}
		return aws.ToString(tags[i].Key) < aws.ToString(tags[j].Key)
	})
}

func backendCopySource(bucket, key, versionID string) string {
	source := url.PathEscape(bucket + "/" + key)
	if versionID != "" {
		source += "?versionId=" + url.QueryEscape(versionID)
	}
	return source
}

func backendPayload(size int) []byte {
	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
	body := make([]byte, size)
	for i := range body {
		body[i] = alphabet[i%len(alphabet)]
	}
	return body
}

func requireVersionID(t *testing.T, versionID string) {
	t.Helper()
	if versionID == "" || versionID == "null" {
		t.Fatalf("invalid VersionId %q", versionID)
	}
}

func equalBackendMetadata(got, want map[string]string) bool {
	if len(got) != len(want) {
		return false
	}
	for key, value := range want {
		if got[key] != value {
			return false
		}
	}
	return true
}

func cleanupBucket(t *testing.T, s *suite, bucket string) {
	t.Helper()
	ctx := context.Background()
	abortBucketMultipartUploads(t, s.client, bucket)
	listed, _ := s.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket)})
	var objects []types.ObjectIdentifier
	if listed != nil {
		for _, object := range listed.Versions {
			objects = append(objects, types.ObjectIdentifier{Key: object.Key, VersionId: object.VersionId})
		}
		for _, marker := range listed.DeleteMarkers {
			objects = append(objects, types.ObjectIdentifier{Key: marker.Key, VersionId: marker.VersionId})
		}
	}
	if len(objects) != 0 {
		_, _ = s.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(bucket), BypassGovernanceRetention: aws.Bool(true), Delete: &types.Delete{Objects: objects, Quiet: aws.Bool(true)}})
	}
	_, _ = s.client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)})
}
