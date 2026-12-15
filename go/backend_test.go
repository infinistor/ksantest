package s3tests

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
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
	// 원본보다 5초 늦게 복제해, 복제 시각이 아니라 원본 수정 시각을 옮기는지 확인한다
	time.Sleep(5 * time.Second)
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

// endregion

// 송신기별 헤더 묶음에 쓰는 헤더 이름과 값
// region 복제기가 읽고 쓰는 백엔드 API 응답 (GW KsanGetObject·KsanHeadObject·KsanCreateMultipartUpload)

// Backend GetObject·HeadObject 가 일반 GetObject·HeadObject(ChecksumMode ENABLED)와 같은
// x-amz-checksum-<알고리즘>, x-amz-checksum-type 응답 헤더를 돌려주는지 확인.
// 수정 전 GW 의 KsanGetObject·KsanHeadObject 는 체크섬 헤더를 돌려주지 않아 복제본에 체크섬이 옮겨지지 않았다
// (replication-usage TC11). 단일 PUT 체크섬이므로 Backend 응답에는 x-amz-checksum-type: FULL_OBJECT 도 요구한다
// (일반 GetObject 의 x-amz-checksum-type 은 이 케이스에서 보지 않는다).
func TestBackendGetHeadObjectChecksumHeaders(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	client := backendUserClient(s)
	backend := newBackendClient(t, s)
	ctx := context.Background()

	// 복제 원본과 같이 버저닝 활성화
	bucket := s.bucket(t, 58)
	enableVersioning(t, s, bucket)

	var failures []string
	for _, algorithm := range replicationChecksums {
		key := "checksum/" + string(algorithm)
		value := checksumValue(algorithm, []byte(key))
		input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte(key))}
		setPutChecksum(input, algorithm, []byte(key), false)
		created, err := client.PutObject(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		versionID := aws.ToString(created.VersionId)
		checksumHeader := "x-amz-checksum-" + strings.ToLower(string(algorithm))

		// 대조군: 일반 GetObject·HeadObject(ChecksumMode ENABLED)
		getHeaders := getChecksumHeaders(t, client, bucket, key, versionID)
		headHeaders := headChecksumHeaders(t, client, bucket, key, versionID)
		if getHeaders[checksumHeader] != value || headHeaders[checksumHeader] != value {
			t.Fatalf("%s 일반 GetObject %s=%q HeadObject %s=%q, want %q", key, checksumHeader, getHeaders[checksumHeader], checksumHeader, headHeaders[checksumHeader], value)
		}

		// Backend GetObject·HeadObject 도 같은 체크섬 헤더를 돌려줘야 한다
		backendGetHeaders := getChecksumHeaders(t, backend, bucket, key, versionID)
		backendHeadHeaders := headChecksumHeaders(t, backend, bucket, key, versionID)
		// 단일 PUT 체크섬은 FULL_OBJECT 다. 일반 GetObject 가 x-amz-checksum-type 을 빠뜨려도 Backend 에는 요구한다
		expected := map[string]string{checksumHeader: value, "x-amz-checksum-type": string(types.ChecksumTypeFullObject)}
		if !maps.Equal(expected, backendGetHeaders) {
			failures = append(failures, fmt.Sprintf("%s Backend GetObject(KsanGetObject): 기대 %v, 실제 %v (일반 GetObject %v)", key, expected, backendGetHeaders, getHeaders))
		}
		if !maps.Equal(expected, backendHeadHeaders) {
			failures = append(failures, fmt.Sprintf("%s Backend HeadObject(KsanHeadObject): 기대 %v, 실제 %v (일반 HeadObject %v)", key, expected, backendHeadHeaders, headHeaders))
		}
	}

	assertNoFailures(t, failures, "Backend GetObject·HeadObject 의 x-amz-checksum-* 응답이 일반 요청과 다름 (GW KsanGetObject·KsanHeadObject 체크섬 헤더 누락, replication-usage TC11)")
}

// [Replication] 복제기와 같이 Backend PutObject(원본 GetObject 응답 헤더를 옮김)로 복제할 때
// 원본(일반·SSE-S3) × 대상 버킷(일반·기본 암호화 SSE-S3) 4가지 모두 암호화와 내용이 맞는지 확인.
// 원본이 SSE 이거나 대상 버킷에 기본 암호화가 있으면 복제본은 AES256, 둘 다 아니면 암호화하지 않는다.
func TestBackendPutObjectEncryptionReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	checkBackendEncryptionReplication(t, s, "PutObject", 60)
}

// [Replication] Backend CopyObject(원본 버전 ID 지정)로 복제할 때
// 원본(일반·SSE-S3) × 대상 버킷(일반·기본 암호화 SSE-S3) 4가지 모두 암호화와 내용이 맞는지 확인.
// 복제 CopyObject 는 일반 CopyObject 와 같이 동작해야 하므로, 같은 원본을 일반 클라이언트로 같은 대상 버킷에
// 복사한 결과의 암호화를 기대값으로 쓴다. CopyObject 는 원본 SSE 를 이어받지 않고 요청 헤더·대상 버킷 기본 암호화를 따른다.
func TestBackendCopyObjectEncryptionReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	checkBackendEncryptionReplication(t, s, "CopyObject", 61)
}

// [Replication] 복제기와 같이 Backend 멀티파트 업로드(원본 HeadObject 응답 헤더를 CreateMultipartUpload 에 옮김)로
// 복제할 때 원본(일반·SSE-S3 멀티파트) × 대상 버킷(일반·기본 암호화 SSE-S3) 4가지 모두 암호화와 내용이 맞는지 확인.
// 원본이 SSE 이거나 대상 버킷에 기본 암호화가 있으면 복제본은 AES256, 둘 다 아니면 암호화하지 않는다.
// replication-usage TC23(SSE 없는 멀티파트 → 기본 암호화 버킷)이 이 행렬의 일반→SSE 칸이다.
func TestBackendMultipartUploadEncryptionReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	checkBackendEncryptionReplication(t, s, "MultipartUpload", 59)
}

// backendEncryptionCases 는 복제 암호화 행렬에서 원본·대상 한 칸이다.
var backendEncryptionCases = []struct {
	label string
	sse   bool
}{{"일반", false}, {"SSE", true}}

// checkBackendEncryptionReplication 은 원본 버킷에 일반·SSE-S3 오브젝트를 하나씩 올리고, 일반 대상 버킷과 기본 암호화(SSE-S3)
// 대상 버킷에 operation(PutObject·CopyObject·MultipartUpload) 방식의 Backend 요청으로 복제해 4가지 결과를 한 번에 확인한다.
func checkBackendEncryptionReplication(t *testing.T, s *suite, operation string, id int) {
	t.Helper()
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	client := backendUserClient(s)
	backend := newBackendClient(t, s)
	ctx := context.Background()
	multipart := operation == "MultipartUpload"
	sourceBucket := s.bucket(t, id)
	targetBuckets := map[bool]string{false: s.bucket(t, id), true: s.bucket(t, id)}

	// 버저닝 활성화, SSE 대상 버킷은 기본 암호화(SSE-S3)
	enableVersioning(t, s, sourceBucket)
	for _, targetBucket := range targetBuckets {
		enableVersioning(t, s, targetBucket)
	}
	if _, err := client.PutBucketEncryption(ctx, &s3.PutBucketEncryptionInput{Bucket: aws.String(targetBuckets[true]), ServerSideEncryptionConfiguration: &types.ServerSideEncryptionConfiguration{
		Rules: []types.ServerSideEncryptionRule{{ApplyServerSideEncryptionByDefault: &types.ServerSideEncryptionByDefault{SSEAlgorithm: types.ServerSideEncryptionAes256}}},
	}}); err != nil {
		t.Fatal(err)
	}

	var failures []string
	for _, source := range backendEncryptionCases {
		// 일반 클라이언트로 원본 업로드 (멀티파트는 5MB + 1MB)
		sourceKey := "source-" + source.label
		var sse types.ServerSideEncryption
		if source.sse {
			sse = types.ServerSideEncryptionAes256
		}
		var body []byte
		var versionID string
		if multipart {
			created, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), ServerSideEncryption: sse})
			if err != nil {
				t.Fatal(err)
			}
			var parts []types.CompletedPart
			for _, size := range []int{5 * backendMB, backendMB} {
				part := randomTextToLong(size)
				body = append(body, part...)
				number := aws.Int32(int32(len(parts) + 1))
				uploaded, err := client.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), UploadId: created.UploadId, PartNumber: number, Body: bytes.NewReader(part)})
				if err != nil {
					t.Fatal(err)
				}
				parts = append(parts, types.CompletedPart{ETag: uploaded.ETag, PartNumber: number})
			}
			completed, err := client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), UploadId: created.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
			if err != nil {
				t.Fatal(err)
			}
			versionID = aws.ToString(completed.VersionId)
		} else {
			body = randomTextToLong(10 * 1024)
			created, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), Body: bytes.NewReader(body), ServerSideEncryption: sse})
			if err != nil {
				t.Fatal(err)
			}
			versionID = aws.ToString(created.VersionId)
		}
		// 대조군: 원본 암호화 상태
		sourceHead, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), VersionId: aws.String(versionID)})
		if err != nil {
			t.Fatal(err)
		}
		if sourceHead.ServerSideEncryption != sse {
			t.Fatalf("%s 원본 x-amz-server-side-encryption=%q, want %q", sourceKey, sourceHead.ServerSideEncryption, sse)
		}

		for _, target := range backendEncryptionCases {
			targetBucket := targetBuckets[target.sse]
			targetKey := source.label + "-to-" + target.label
			label := fmt.Sprintf("%s→%s(%s)", source.label, target.label, operation)
			switch operation {
			case "PutObject":
				err = tryBackendReplicatePut(t, backend, sourceBucket, sourceKey, targetBucket, targetKey, versionID)
			case "CopyObject":
				_, err = backend.CopyObject(ctx, &s3.CopyObjectInput{Bucket: aws.String(targetBucket), Key: aws.String(targetKey), CopySource: aws.String(backendCopySource(sourceBucket, sourceKey, versionID))}, versionOption(versionID))
			default:
				err = tryBackendReplicateMultipart(t, backend, sourceBucket, sourceKey, targetBucket, targetKey, versionID)
			}
			if err != nil {
				failures = append(failures, fmt.Sprintf("%s: Backend 요청 실패 %s", label, s3ErrorText(t, err)))
				continue
			}

			// 복제 PUT·멀티파트는 원본 헤더(SSE 포함)를 옮기므로 원본 SSE 또는 대상 기본 암호화를 따른다.
			// 복제 CopyObject 는 일반 CopyObject 결과와 같아야 한다
			var expected types.ServerSideEncryption
			if operation == "CopyObject" {
				userKey := targetKey + "-user"
				if _, err := client.CopyObject(ctx, &s3.CopyObjectInput{Bucket: aws.String(targetBucket), Key: aws.String(userKey), CopySource: aws.String(backendCopySource(sourceBucket, sourceKey, versionID))}); err != nil {
					t.Fatal(err)
				}
				userHead, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(targetBucket), Key: aws.String(userKey)})
				if err != nil {
					t.Fatal(err)
				}
				expected = userHead.ServerSideEncryption
			} else if source.sse || target.sse {
				expected = types.ServerSideEncryptionAes256
			}
			targetHead, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(targetBucket), Key: aws.String(targetKey), VersionId: aws.String(versionID)})
			if err != nil {
				t.Fatal(err)
			}
			if targetHead.ServerSideEncryption != expected {
				failures = append(failures, fmt.Sprintf("%s: x-amz-server-side-encryption 기대 %q, 실제 %q", label, expected, targetHead.ServerSideEncryption))
			}
			targetBody := readBackendBody(t, client, &s3.GetObjectInput{Bucket: aws.String(targetBucket), Key: aws.String(targetKey), VersionId: aws.String(versionID)})
			if !bytes.Equal(body, targetBody) {
				failures = append(failures, fmt.Sprintf("%s: 내용 기대 %d바이트 MD5 %s, 실제 %d바이트 MD5 %s", label, len(body), md5Base64(string(body)), len(targetBody), md5Base64(string(targetBody))))
			}
		}
	}

	assertNoFailures(t, failures, fmt.Sprintf("Backend %s 복제의 암호화·내용이 기대와 다름 (PUT·멀티파트: 원본이 SSE 이거나 대상 버킷에 기본 암호화가 있으면 AES256, CopyObject: 일반 CopyObject 와 같아야 함. GW Ksan* 백엔드 API 문제)", operation))
}

// endregion

// region 원본 파트 구성대로 복제 (Backend GetObjectAttributes)

// layoutPartSizes 는 원본 멀티파트 파트 크기다. 복제기 PartSize(기본 1GB, 11.151 은 MultipartSize 5MB)와 다른 경계이고 마지막만 5MB 미만이다
var layoutPartSizes = []int{5 * backendMB, 7 * backendMB, 5*backendMB + 1, backendMB - 17}

// layoutMaxParts 는 GetObjectAttributes ObjectParts 이어 받기를 보려고 한 번에 받을 파트 수를 일부러 작게 준 값이다
const layoutMaxParts = 2

// layoutCase 는 원본 체크섬 조합이다. algorithm 이 비면 체크섬 없이 올린다
type layoutCase struct {
	algorithm    types.ChecksumAlgorithm
	checksumType types.ChecksumType
}

func (l layoutCase) label() string {
	if l.algorithm == "" {
		return "none"
	}
	return string(l.checksumType) + "/" + string(l.algorithm)
}

// layoutCases 는 체크섬 없음 + COMPOSITE(CRC32·CRC32C·SHA1·SHA256) + FULL_OBJECT(CRC32·CRC32C·CRC64NVME) 이다.
// replicationChecksums 가운데 각 타입이 지원하는 알고리즘만 고른다(Java CheckSum.COMPOSITE_ALGORITHMS·FULL_OBJECT_ALGORITHMS).
func layoutCases() []layoutCase {
	cases := []layoutCase{{}}
	for _, checksumType := range []types.ChecksumType{types.ChecksumTypeComposite, types.ChecksumTypeFullObject} {
		for _, algorithm := range replicationChecksums {
			composite := algorithm != types.ChecksumAlgorithmCrc64nvme
			fullObject := algorithm == types.ChecksumAlgorithmCrc32 || algorithm == types.ChecksumAlgorithmCrc32c || algorithm == types.ChecksumAlgorithmCrc64nvme
			if (checksumType == types.ChecksumTypeComposite && composite) || (checksumType == types.ChecksumTypeFullObject && fullObject) {
				cases = append(cases, layoutCase{algorithm, checksumType})
			}
		}
	}
	return cases
}

// uploadLayoutSource 는 일반 클라이언트로 layoutPartSizes 대로 멀티파트 업로드하고 버전 ID 와 본문을 돌려준다.
func uploadLayoutSource(t *testing.T, client *s3.Client, bucket, key string, layout layoutCase) (string, []byte) {
	t.Helper()
	ctx := context.Background()
	created, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), ChecksumAlgorithm: layout.algorithm, ChecksumType: layout.checksumType})
	if err != nil {
		t.Fatal(err)
	}
	var body []byte
	var parts []types.CompletedPart
	for _, size := range layoutPartSizes {
		part := randomTextToLong(size)
		body = append(body, part...)
		number := aws.Int32(int32(len(parts) + 1))
		uploaded, err := client.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId, PartNumber: number, Body: bytes.NewReader(part), ChecksumAlgorithm: layout.algorithm})
		if err != nil {
			t.Fatal(err)
		}
		completed := types.CompletedPart{ETag: uploaded.ETag, PartNumber: number}
		if layout.algorithm != "" {
			value := checksumSet{uploaded.ChecksumCRC32, uploaded.ChecksumCRC32C, uploaded.ChecksumCRC64NVME, uploaded.ChecksumSHA1, uploaded.ChecksumSHA256}.get(layout.algorithm)
			setCompletedPartChecksum(&completed, layout.algorithm, aws.ToString(value))
		}
		parts = append(parts, completed)
	}
	completed, err := client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId, ChecksumType: layout.checksumType, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	if err != nil {
		t.Fatal(err)
	}
	return aws.ToString(completed.VersionId), body
}

// checksumSet 은 체크섬 묶음(Checksum·ObjectPart·HeadObjectOutput·UploadPartOutput 공용)의 알고리즘별 값이다.
type checksumSet struct {
	crc32, crc32c, crc64nvme, sha1, sha256 *string
}

func (c checksumSet) get(algorithm types.ChecksumAlgorithm) *string {
	switch algorithm {
	case types.ChecksumAlgorithmCrc32:
		return c.crc32
	case types.ChecksumAlgorithmCrc32c:
		return c.crc32c
	case types.ChecksumAlgorithmCrc64nvme:
		return c.crc64nvme
	case types.ChecksumAlgorithmSha1:
		return c.sha1
	case types.ChecksumAlgorithmSha256:
		return c.sha256
	}
	return nil
}

// text 는 체크섬 값들을 replicationChecksums 순서로 "알고리즘=값" 을 쉼표로 이어 돌려준다. 없으면 빈 문자열이다.
func (c checksumSet) text() string {
	var values []string
	for _, algorithm := range replicationChecksums {
		if value := c.get(algorithm); value != nil {
			values = append(values, string(algorithm)+"="+*value)
		}
	}
	return strings.Join(values, ",")
}

// setCompletedPartChecksum 은 CompletedPart 에 algorithm 의 체크섬 값을 넣는다.
func setCompletedPartChecksum(part *types.CompletedPart, algorithm types.ChecksumAlgorithm, value string) {
	switch algorithm {
	case types.ChecksumAlgorithmCrc32:
		part.ChecksumCRC32 = aws.String(value)
	case types.ChecksumAlgorithmCrc32c:
		part.ChecksumCRC32C = aws.String(value)
	case types.ChecksumAlgorithmCrc64nvme:
		part.ChecksumCRC64NVME = aws.String(value)
	case types.ChecksumAlgorithmSha1:
		part.ChecksumSHA1 = aws.String(value)
	case types.ChecksumAlgorithmSha256:
		part.ChecksumSHA256 = aws.String(value)
	}
}

// setUploadPartChecksum 은 UploadPart 요청에 algorithm 의 체크섬 값을 넣는다.
// 체크섬 헤더가 이미 있으면 SDK 는 WHEN_SUPPORTED 기본 CRC32 를 덧붙이지 않는다.
func setUploadPartChecksum(input *s3.UploadPartInput, algorithm types.ChecksumAlgorithm, value string) {
	switch algorithm {
	case types.ChecksumAlgorithmCrc32:
		input.ChecksumCRC32 = aws.String(value)
	case types.ChecksumAlgorithmCrc32c:
		input.ChecksumCRC32C = aws.String(value)
	case types.ChecksumAlgorithmCrc64nvme:
		input.ChecksumCRC64NVME = aws.String(value)
	case types.ChecksumAlgorithmSha1:
		input.ChecksumSHA1 = aws.String(value)
	case types.ChecksumAlgorithmSha256:
		input.ChecksumSHA256 = aws.String(value)
	}
}

// layoutAttributes 는 GetObjectAttributes(ETag·Checksum·ObjectParts·ObjectSize)를 비교용으로 모은 값이다.
// Java 의 맵과 같이 응답에 없는 값은 "null", ObjectParts 가 없으면 TotalPartsCount 는 빈 문자열(키 없음)이다.
type layoutAttributes struct {
	ETag, ObjectSize, Checksum, ChecksumType, TotalPartsCount string
	// Parts 는 "번호:크기:체크섬" 이다
	Parts []string
}

// sameExceptParts 는 파트 목록을 뺀 나머지가 같은지 본다.
func (a layoutAttributes) sameExceptParts(b layoutAttributes) bool {
	return a.ETag == b.ETag && a.ObjectSize == b.ObjectSize && a.Checksum == b.Checksum && a.ChecksumType == b.ChecksumType && a.TotalPartsCount == b.TotalPartsCount
}

func (a layoutAttributes) equal(b layoutAttributes) bool {
	return a.sameExceptParts(b) && slices.Equal(a.Parts, b.Parts)
}

func (a layoutAttributes) String() string {
	return fmt.Sprintf("{ETag=%s, ObjectSize=%s, Checksum=%s, ChecksumType=%s, TotalPartsCount=%s, Parts=%v}", a.ETag, a.ObjectSize, a.Checksum, a.ChecksumType, a.TotalPartsCount, a.Parts)
}

// restText 는 파트 목록을 뺀 나머지를 실패 메시지용으로 돌려준다.
func (a layoutAttributes) restText() string {
	return fmt.Sprintf("{ETag=%s, ObjectSize=%s, Checksum=%s, ChecksumType=%s, TotalPartsCount=%s}", a.ETag, a.ObjectSize, a.Checksum, a.ChecksumType, a.TotalPartsCount)
}

// nullText 는 Java 의 String.valueOf 와 같이 nil 을 "null" 로 바꾼다.
func nullText[T any](value *T) string {
	if value == nil {
		return "null"
	}
	return fmt.Sprint(*value)
}

// objectAttributes 는 GetObjectAttributes 를 비교용 값으로 바꾼다.
// ObjectParts 는 maxParts 단위로 NextPartNumberMarker 를 따라 끝까지 이어 받는다.
func objectAttributes(client *s3.Client, bucket, key, versionID string, maxParts int32) (layoutAttributes, error) {
	result := layoutAttributes{Parts: []string{}}
	var marker *string
	for page := 1; ; page++ {
		out, err := client.GetObjectAttributes(context.Background(), &s3.GetObjectAttributesInput{
			Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID), MaxParts: aws.Int32(maxParts), PartNumberMarker: marker,
			ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesEtag, types.ObjectAttributesChecksum, types.ObjectAttributesObjectParts, types.ObjectAttributesObjectSize},
		})
		if err != nil {
			return result, err
		}
		if page == 1 {
			result.ETag = "null"
			if out.ETag != nil {
				result.ETag = strings.ReplaceAll(*out.ETag, `"`, "")
			}
			result.ObjectSize = nullText(out.ObjectSize)
			result.Checksum, result.ChecksumType = "null", "null"
			if out.Checksum != nil {
				result.Checksum = checksumSet{out.Checksum.ChecksumCRC32, out.Checksum.ChecksumCRC32C, out.Checksum.ChecksumCRC64NVME, out.Checksum.ChecksumSHA1, out.Checksum.ChecksumSHA256}.text()
				if out.Checksum.ChecksumType != "" {
					result.ChecksumType = string(out.Checksum.ChecksumType)
				}
			}
		}
		objectParts := out.ObjectParts
		if objectParts == nil {
			break
		}
		if result.TotalPartsCount == "" {
			result.TotalPartsCount = nullText(objectParts.TotalPartsCount)
		}
		for _, part := range objectParts.Parts {
			result.Parts = append(result.Parts, fmt.Sprintf("%s:%s:%s", nullText(part.PartNumber), nullText(part.Size),
				checksumSet{part.ChecksumCRC32, part.ChecksumCRC32C, part.ChecksumCRC64NVME, part.ChecksumSHA1, part.ChecksumSHA256}.text()))
		}
		if !aws.ToBool(objectParts.IsTruncated) || objectParts.NextPartNumberMarker == nil || page >= 100 {
			break
		}
		marker = objectParts.NextPartNumberMarker
	}
	return result, nil
}

// partHeads 는 HeadObject partNumber=1..N 의 "번호:Content-Length:x-amz-mp-parts-count" 다. N 은 partNumber=1 의 파트 수다.
func partHeads(client *s3.Client, bucket, key, versionID string) ([]string, error) {
	ctx := context.Background()
	first, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID), PartNumber: aws.Int32(1)})
	if err != nil {
		return nil, err
	}
	count := int32(1)
	if first.PartsCount != nil {
		count = *first.PartsCount
	}
	heads := []string{fmt.Sprintf("1:%s:%s", nullText(first.ContentLength), nullText(first.PartsCount))}
	for number := int32(2); number <= count; number++ {
		head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID), PartNumber: aws.Int32(number)})
		if err != nil {
			return nil, err
		}
		heads = append(heads, fmt.Sprintf("%d:%s:%s", number, nullText(head.ContentLength), nullText(head.PartsCount)))
	}
	return heads, nil
}

// layoutParts 는 올린 본문과 layoutPartSizes 로 만든 실제 파트 구성 "번호:크기:알고리즘=파트 체크섬" 이다(체크섬 없음은 "번호:크기:").
func layoutParts(body []byte, layout layoutCase) []string {
	var parts []string
	offset := 0
	for index, size := range layoutPartSizes {
		part := body[offset : offset+size]
		offset += size
		checksum := ""
		if layout.algorithm != "" {
			checksum = string(layout.algorithm) + "=" + checksumValue(layout.algorithm, part)
		}
		parts = append(parts, fmt.Sprintf("%d:%d:%s", index+1, size, checksum))
	}
	return parts
}

// [Replication] 복제기가 원본 파트 구성을 읽을 Backend GetObjectAttributes 가 일반 요청과 같은 값을 돌려주는지 확인.
// 원본은 파트 크기가 고르지 않은 멀티파트(5MB·7MB·5MB+1·1MB-17)를 체크섬 없음·COMPOSITE·FULL_OBJECT 조합마다
// 하나씩 올리고, ObjectParts 는 max-parts 2 로 이어 받아 비교한다.
// 파트 목록만은 일반 요청과 같거나 실제 올린 구성과 같으면 된다. 일반 요청(AWS 와 같음)은 COMPOSITE 에만 파트 목록을
// 주지만, 11.151 Backend 요청은 체크섬 없음·FULL_OBJECT 에도 실제 파트 크기·파트 체크섬을 준다.
func TestBackendGetObjectAttributesParts(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	client := backendUserClient(s)
	backend := newBackendClient(t, s)
	bucket := s.bucket(t, 62)
	enableVersioning(t, s, bucket)

	var failures []string
	for _, layout := range layoutCases() {
		key := "source/" + layout.label()
		versionID, body := uploadLayoutSource(t, client, bucket, key, layout)
		actualParts := layoutParts(body, layout)

		// 대조군: 일반 GetObjectAttributes. COMPOSITE 는 실제 파트 구성을 그대로 준다
		expected, err := objectAttributes(client, bucket, key, versionID, layoutMaxParts)
		if err != nil {
			t.Fatal(err)
		}
		if expected.TotalPartsCount != fmt.Sprint(len(layoutPartSizes)) {
			t.Fatalf("%s 일반 TotalPartsCount=%s, want %d", key, expected.TotalPartsCount, len(layoutPartSizes))
		}
		if layout.checksumType == types.ChecksumTypeComposite && !slices.Equal(actualParts, expected.Parts) {
			t.Fatalf("%s 일반 ObjectParts=%v, want %v", key, expected.Parts, actualParts)
		}

		got, err := objectAttributes(backend, bucket, key, versionID, layoutMaxParts)
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s Backend GetObjectAttributes 실패 %s", key, s3ErrorText(t, err)))
			continue
		}
		// 파트 목록 외에는 일반 요청과 같아야 한다
		if !expected.sameExceptParts(got) {
			failures = append(failures, fmt.Sprintf("%s Backend GetObjectAttributes: 기대 %s, 실제 %s", key, expected.restText(), got.restText()))
		}
		if !slices.Equal(got.Parts, expected.Parts) && !slices.Equal(got.Parts, actualParts) {
			failures = append(failures, fmt.Sprintf("%s Backend ObjectParts: 일반 %v 또는 실제 구성 %v 이어야 하는데 %v", key, expected.Parts, actualParts, got.Parts))
		}
	}

	assertNoFailures(t, failures, "Backend GetObjectAttributes 가 일반 요청과 다름 (복제기가 원본 파트 구성을 읽을 수 없음)")
}

// [Replication] Backend HeadObject 에 partNumber 를 주면 일반 HeadObject 와 같이 그 파트의 크기와
// x-amz-mp-parts-count 를 돌려주는지 확인(원본은 TestBackendGetObjectAttributesParts 와 같은 고르지 않은 파트).
// 2026-12-04 11.151: FAIL. KsanHeadObject 가 partNumber 를 무시하고 객체 전체 크기를 돌려주며 x-amz-mp-parts-count 가 없다.
func TestBackendHeadObjectPartNumber(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	client := backendUserClient(s)
	backend := newBackendClient(t, s)
	bucket := s.bucket(t, 64)
	enableVersioning(t, s, bucket)

	var failures []string
	for _, layout := range []layoutCase{{}, {types.ChecksumAlgorithmCrc32, types.ChecksumTypeComposite}, {types.ChecksumAlgorithmCrc32, types.ChecksumTypeFullObject}} {
		key := "source/" + layout.label()
		versionID, _ := uploadLayoutSource(t, client, bucket, key, layout)

		// 대조군: 일반 HeadObject partNumber
		expected, err := partHeads(client, bucket, key, versionID)
		if err != nil {
			t.Fatal(err)
		}
		if len(expected) != len(layoutPartSizes) {
			t.Fatalf("%s 일반 HeadObject partNumber 수=%d, want %d (%v)", key, len(expected), len(layoutPartSizes), expected)
		}
		got, err := partHeads(backend, bucket, key, versionID)
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s Backend HeadObject partNumber 실패 %s", key, s3ErrorText(t, err)))
		} else if !slices.Equal(expected, got) {
			failures = append(failures, fmt.Sprintf("%s Backend HeadObject partNumber: 기대 %v, 실제 %v", key, expected, got))
		}
	}

	assertNoFailures(t, failures, `Backend HeadObject partNumber 가 일반 HeadObject 와 다름 ("번호:Content-Length:x-amz-mp-parts-count", GW KsanHeadObject partNumber 무시)`)
}

// [Replication] 원본 파트 구성대로 복제하는 복제기와 같이 Backend 요청만으로 멀티파트 복제하면
// 복제본의 ETag·체크섬(알고리즘·값·ChecksumType)·파트 수·파트별 크기·체크섬·내용이 원본과 같은지 확인.
// 순서: 파트 경계·파트 체크섬을 Backend GetObjectAttributes ObjectParts(COMPOSITE)로, 파트 목록이 없으면
// (FULL_OBJECT·체크섬 없음) Backend HeadObject partNumber 로 정함 → Backend HeadObject 헤더를 옮기고 체크섬
// 알고리즘·타입을 지정해 CreateMultipartUpload → 파트마다 Backend 범위 GetObject → 파트 체크섬을 붙여 UploadPart
// → 버전 ID 헤더로 Complete. Backend GetObjectAttributes 가 실패하면 실패로 적고, 업로드 쪽을 계속 보려고
// 일반 GetObjectAttributes·HeadObject 로 구성을 읽는다(replication-usage MP01 과 같은 기준).
func TestBackendMultipartUploadLayoutReplication(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	client := backendUserClient(s)
	backend := newBackendClient(t, s)
	bucket := s.bucket(t, 63)
	enableVersioning(t, s, bucket)

	var failures []string
	for _, layout := range layoutCases() {
		sourceKey := "source/" + layout.label()
		targetKey := "target/" + layout.label()
		versionID, sourceBody := uploadLayoutSource(t, client, bucket, sourceKey, layout)

		if err := backendLayoutMultipartUpload(t, client, backend, bucket, sourceKey, bucket, targetKey, versionID, &failures); err != nil {
			failures = append(failures, fmt.Sprintf("%s Backend 멀티파트 복제 실패 %s", targetKey, s3ErrorText(t, err)))
			continue
		}

		// 일반 클라이언트로 원본·복제본 비교
		expected, err := objectAttributes(client, bucket, sourceKey, versionID, layoutMaxParts)
		if err != nil {
			t.Fatal(err)
		}
		got, err := objectAttributes(client, bucket, targetKey, versionID, layoutMaxParts)
		if err != nil {
			t.Fatal(err)
		}
		if !expected.equal(got) {
			failures = append(failures, fmt.Sprintf("%s GetObjectAttributes: 원본 %s, 복제본 %s", targetKey, expected, got))
		}
		expectedHeads, err := partHeads(client, bucket, sourceKey, versionID)
		if err != nil {
			t.Fatal(err)
		}
		gotHeads, err := partHeads(client, bucket, targetKey, versionID)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(expectedHeads, gotHeads) {
			failures = append(failures, fmt.Sprintf("%s HeadObject partNumber: 원본 %v, 복제본 %v", targetKey, expectedHeads, gotHeads))
		}
		expectedChecksum := headChecksumText(t, client, bucket, sourceKey, versionID)
		gotChecksum := headChecksumText(t, client, bucket, targetKey, versionID)
		if expectedChecksum != gotChecksum {
			failures = append(failures, fmt.Sprintf("%s HeadObject 체크섬: 원본 %s, 복제본 %s", targetKey, expectedChecksum, gotChecksum))
		}
		body := readBackendBody(t, client, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(targetKey), VersionId: aws.String(versionID)})
		if !bytes.Equal(sourceBody, body) {
			failures = append(failures, fmt.Sprintf("%s 내용: 기대 %d바이트 MD5 %s, 실제 %d바이트 MD5 %s", targetKey, len(sourceBody), md5Base64(string(sourceBody)), len(body), md5Base64(string(body))))
		}
	}

	assertNoFailures(t, failures, "원본 파트 구성대로 한 Backend 멀티파트 복제본이 원본과 다름")
}

// [Replication] 1~9일에 수정된 객체의 Last-Modified 헤더 원문이 일자를 두 자리("01 Nov")로 쓰는지 확인.
// SDK 는 한 자리 일자도 받아들이므로 파싱된 값이 아니라 원문을 비교하고, 실행 날짜와 상관없도록
// x-ksan-lastmodified(ksan 모드)·x-ifs-timestamp(ifs 모드)로 수정 시각을 지정한다.
// 2026-12-15 227(ifs 모드): FAIL. Ifs32PutObject 가 x-ifs-timestamp 를 Last-Modified 에 반영하지 않아 올린 시각이 온다.
func TestPutObjectReplicationLastModifiedFormat(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	if s.cfg.Endpoint() == "" {
		t.Skip("Backend API is unavailable on AWS")
	}
	backend := newBackendClient(t, s)
	ctx := context.Background()
	bucket := s.bucket(t, 65)
	sourceKey, targetKey := "source/TestPutObjectReplicationLastModifiedFormat", "target/TestPutObjectReplicationLastModifiedFormat"
	lastModified := time.Date(2026, 11, 1, 0, 35, 33, 0, time.UTC).UnixNano()
	const expected = "Sun, 01 Nov 2026 00:35:33 GMT"

	enableVersioning(t, s, bucket)
	source, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(sourceKey), Body: strings.NewReader("test content")})
	if err != nil {
		t.Fatal(err)
	}
	versionID := aws.ToString(source.VersionId)
	requireVersionID(t, versionID)

	// 수정 시각을 1일로 지정해 복제
	_, err = backend.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(targetKey), Body: strings.NewReader("test content")},
		headersOption("backend-last-modified-headers", map[string]string{
			backendVersionHeader: versionID, backendKSANVersionHeader: versionID,
			backendReplicationStatusHeader: string(types.ReplicationStatusReplica),
			backendKSANLastModified:        fmt.Sprint(lastModified),
			backendIFSTimestamp:            fmt.Sprint(math.MaxInt64 - lastModified + 1),
		}))
	if err != nil {
		t.Fatal(err)
	}

	var failures []string
	check := func(name string, metadata middleware.Metadata) {
		raw, ok := awsmiddleware.GetRawResponse(metadata).(*smithyhttp.Response)
		if !ok || raw == nil {
			t.Fatalf("%s 응답의 HTTP 헤더를 얻지 못했다", name)
		}
		if got := raw.Header.Get("Last-Modified"); got != expected {
			failures = append(failures, fmt.Sprintf("%s: 기대 %s, 실제 %s", name, expected, got))
		}
	}
	for _, target := range []struct {
		name   string
		client *s3.Client
	}{{"일반", s.client}, {"Backend", backend}} {
		got, err := target.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(targetKey)})
		if err != nil {
			t.Fatal(err)
		}
		_ = got.Body.Close()
		check(target.name+" GetObject", got.ResultMetadata)
		head, err := target.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(targetKey)})
		if err != nil {
			t.Fatal(err)
		}
		check(target.name+" HeadObject", head.ResultMetadata)
	}

	assertNoFailures(t, failures, "Last-Modified 헤더 원문이 HTTP 날짜 형식과 다름")
}

// backendLayoutMultipartUpload 는 원본 파트 구성대로 복제하는 복제기와 같이 Backend 요청만으로 멀티파트 복제한다.
// Backend GetObjectAttributes 가 실패하면 failures 에 적고 일반 클라이언트(client)로 구성을 읽는다.
func backendLayoutMultipartUpload(t *testing.T, client, backend *s3.Client, sourceBucket, sourceKey, targetBucket, targetKey, versionID string, failures *[]string) error {
	t.Helper()
	ctx := context.Background()
	layoutClient := backend // 파트 구성을 읽는 클라이언트
	attributes, err := objectAttributes(backend, sourceBucket, sourceKey, versionID, 1000)
	if err != nil {
		*failures = append(*failures, fmt.Sprintf("%s Backend GetObjectAttributes 실패 %s (일반 요청으로 구성을 읽어 계속)", sourceKey, s3ErrorText(t, err)))
		layoutClient = client
		if attributes, err = objectAttributes(client, sourceBucket, sourceKey, versionID, 1000); err != nil {
			return err
		}
	}
	// 체크섬 알고리즘·타입: "CRC32=값" 의 알고리즘과 ChecksumType
	var algorithm types.ChecksumAlgorithm
	if attributes.Checksum != "null" && attributes.Checksum != "" {
		algorithm = types.ChecksumAlgorithm(attributes.Checksum[:strings.Index(attributes.Checksum, "=")])
	}
	var checksumType types.ChecksumType
	if attributes.ChecksumType != "null" {
		checksumType = types.ChecksumType(attributes.ChecksumType)
	}

	// 파트 경계: ObjectParts 가 있으면 그 크기·체크섬, 없으면 HeadObject partNumber 크기
	var sizes []int64
	var partChecksums []string
	if len(attributes.Parts) > 0 {
		for _, part := range attributes.Parts {
			fields := strings.SplitN(part, ":", 3)
			size, err := strconv.ParseInt(fields[1], 10, 64)
			if err != nil {
				t.Fatalf("part %q: %v", part, err)
			}
			sizes = append(sizes, size)
			checksum := ""
			if fields[2] != "" {
				checksum = fields[2][strings.Index(fields[2], "=")+1:]
			}
			partChecksums = append(partChecksums, checksum)
		}
	} else {
		heads, err := partHeads(layoutClient, sourceBucket, sourceKey, versionID)
		if err != nil {
			return err
		}
		for _, head := range heads {
			size, err := strconv.ParseInt(strings.Split(head, ":")[1], 10, 64)
			if err != nil {
				t.Fatalf("part head %q: %v", head, err)
			}
			sizes = append(sizes, size)
			partChecksums = append(partChecksums, "")
		}
	}

	// 원본 HeadObject 헤더(메타데이터·체크섬 헤더 포함)를 옮기고 체크섬 알고리즘·타입을 지정해 시작
	head, err := backend.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), VersionId: aws.String(versionID)})
	if err != nil {
		return err
	}
	created, err := backend.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(targetBucket), Key: aws.String(targetKey), Metadata: head.Metadata, ChecksumAlgorithm: algorithm, ChecksumType: checksumType},
		headersOption("backend-layout-multipart-headers", backendCopyHeaders(t, head.ResultMetadata)))
	if err != nil {
		return err
	}

	var completedParts []types.CompletedPart
	var offset int64
	for index, size := range sizes {
		number := aws.Int32(int32(index + 1))
		source, err := backend.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), VersionId: aws.String(versionID), Range: aws.String(fmt.Sprintf("bytes=%d-%d", offset, offset+size-1))})
		if err != nil {
			return err
		}
		offset += size
		part, readErr := io.ReadAll(source.Body)
		closeErr := source.Body.Close()
		if readErr != nil || closeErr != nil {
			t.Fatalf("read err=%v close err=%v", readErr, closeErr)
		}
		// 파트 체크섬: ObjectParts 값, 없으면(FULL_OBJECT) 파트 내용으로 계산
		partChecksum := ""
		if algorithm != "" {
			partChecksum = partChecksums[index]
			if partChecksum == "" {
				partChecksum = checksumValue(algorithm, part)
			}
		}
		input := &s3.UploadPartInput{Bucket: aws.String(targetBucket), Key: aws.String(targetKey), UploadId: created.UploadId, PartNumber: number, Body: bytes.NewReader(part)}
		if partChecksum != "" {
			setUploadPartChecksum(input, algorithm, partChecksum)
		}
		uploaded, err := backend.UploadPart(ctx, input)
		if err != nil {
			return err
		}
		completed := types.CompletedPart{ETag: uploaded.ETag, PartNumber: number}
		if partChecksum != "" {
			setCompletedPartChecksum(&completed, algorithm, partChecksum)
		}
		completedParts = append(completedParts, completed)
	}
	_, err = backend.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(targetBucket), Key: aws.String(targetKey), UploadId: created.UploadId, ChecksumType: checksumType, MultipartUpload: &types.CompletedMultipartUpload{Parts: completedParts}},
		versionOption(versionID))
	return err
}

// backendUserClient 는 일반 클라이언트와 같되 Java getClient() 와 같이 체크섬 계산·검증을 WHEN_REQUIRED 로 둔다.
// Go SDK 기본값(WHEN_SUPPORTED)은 체크섬을 지정하지 않은 업로드에도 CRC32 를 붙여 "체크섬 없음" 원본을 만들 수 없다.
func backendUserClient(s *suite) *s3.Client {
	return s3.New(s.client.Options(), func(options *s3.Options) {
		options.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		options.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
}

// checksumResponseHeaders 는 응답 헤더 중 x-amz-checksum-* 만 이름을 소문자로 바꿔 모은다.
func checksumResponseHeaders(t *testing.T, metadata middleware.Metadata) map[string]string {
	t.Helper()
	raw, ok := awsmiddleware.GetRawResponse(metadata).(*smithyhttp.Response)
	if !ok || raw == nil {
		t.Fatal("응답의 HTTP 헤더를 얻지 못했다")
	}
	headers := map[string]string{}
	for name, values := range raw.Header {
		if lower := strings.ToLower(name); strings.HasPrefix(lower, "x-amz-checksum-") && len(values) > 0 {
			headers[lower] = values[0]
		}
	}
	return headers
}

// getChecksumHeaders 는 GetObject(ChecksumMode ENABLED) 응답의 x-amz-checksum-* 헤더다.
// Java 는 본문을 읽지 않고 헤더만 보므로 본문은 읽어 버리고 SDK 체크섬 검증 오류도 보지 않는다.
func getChecksumHeaders(t *testing.T, client *s3.Client, bucket, key, versionID string) map[string]string {
	t.Helper()
	out, err := client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID), ChecksumMode: types.ChecksumModeEnabled})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, out.Body)
	_ = out.Body.Close()
	return checksumResponseHeaders(t, out.ResultMetadata)
}

// headChecksumHeaders 는 HeadObject(ChecksumMode ENABLED) 응답의 x-amz-checksum-* 헤더다.
func headChecksumHeaders(t *testing.T, client *s3.Client, bucket, key, versionID string) map[string]string {
	t.Helper()
	out, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID), ChecksumMode: types.ChecksumModeEnabled})
	if err != nil {
		t.Fatal(err)
	}
	return checksumResponseHeaders(t, out.ResultMetadata)
}

// headChecksumText 는 HeadObject(ChecksumMode ENABLED) 체크섬 값들을 checksumSet.text 형식으로 돌려준다.
func headChecksumText(t *testing.T, client *s3.Client, bucket, key, versionID string) string {
	t.Helper()
	out, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(versionID), ChecksumMode: types.ChecksumModeEnabled})
	if err != nil {
		t.Fatal(err)
	}
	return checksumSet{out.ChecksumCRC32, out.ChecksumCRC32C, out.ChecksumCRC64NVME, out.ChecksumSHA1, out.ChecksumSHA256}.text()
}

// readBackendBody 는 GetObject 본문을 모두 읽는다.
func readBackendBody(t *testing.T, client *s3.Client, input *s3.GetObjectInput) []byte {
	t.Helper()
	out, err := client.GetObject(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	body, readErr := io.ReadAll(out.Body)
	closeErr := out.Body.Close()
	if readErr != nil || closeErr != nil {
		t.Fatalf("read err=%v close err=%v", readErr, closeErr)
	}
	return body
}

// s3ErrorText 는 S3 오류 응답을 Java 의 "상태코드 에러코드" 형식으로 바꾼다.
// Java 는 AwsServiceException(서버 응답)만 실패 목록에 모으고 그 밖의 예외는 테스트를 멈추므로, 서버 응답이 아닌 오류는 t.Fatal 한다.
func s3ErrorText(t *testing.T, err error) string {
	t.Helper()
	var responseErr *smithyhttp.ResponseError
	if !errors.As(err, &responseErr) {
		t.Fatal(err)
	}
	code := ""
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code = apiErr.ErrorCode()
	}
	return fmt.Sprintf("%d %s", responseErr.HTTPStatusCode(), code)
}

// assertNoFailures 는 모아 둔 실패가 있으면 한 번에 실패시킨다.
func assertNoFailures(t *testing.T, failures []string, message string) {
	t.Helper()
	if len(failures) > 0 {
		t.Fatalf("%s:\n%s", message, strings.Join(failures, "\n"))
	}
}

// endregion

const (
	backendHeaderData            = "NONE"
	backendIFSHeader             = "x-ifs-backend"
	backendKSANHeader            = "x-ksan-backend"
	backendKSANAdminHeader       = "x-ksan-admin"
	backendIFSAdminHeader        = "x-ifs-admin"
	backendKSANReplicationHeader = "x-ksan-replication"
	backendKSANLifecycleHeader   = "x-ksan-lifecycle"
	backendKSANLoggingHeader     = "x-ksan-logging"
	backendKSANLastModified      = "x-ksan-lastmodified" // 복제본에 남길 원본 수정 시각, ksan 모드 (epoch 나노초)
	backendIFSTimestamp          = "x-ifs-timestamp"     // 같은 값, ifs 모드 (DB 정렬 값: MaxInt64 - epoch 나노초 + 1)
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
	if err := tryBackendReplicatePut(t, client, sourceBucket, sourceKey, targetBucket, targetKey, versionID); err != nil {
		t.Fatal(err)
	}
}

// tryBackendReplicatePut은 backendReplicatePut 과 같되 요청 실패를 돌려준다(실패를 모아 마지막에 단언하는 테스트용).
func tryBackendReplicatePut(t *testing.T, client *s3.Client, sourceBucket, sourceKey, targetBucket, targetKey, versionID string) error {
	t.Helper()
	ctx := context.Background()
	out, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), VersionId: aws.String(versionID)})
	if err != nil {
		return err
	}
	body, readErr := io.ReadAll(out.Body)
	closeErr := out.Body.Close()
	if readErr != nil || closeErr != nil {
		return fmt.Errorf("read err=%v close err=%v", readErr, closeErr)
	}
	headers := backendCopyHeaders(t, out.ResultMetadata)
	headers[backendVersionHeader] = versionID
	headers[backendKSANVersionHeader] = versionID
	headers[backendReplicationStatusHeader] = string(types.ReplicationStatusReplica)
	input := &s3.PutObjectInput{
		Bucket: aws.String(targetBucket), Key: aws.String(targetKey), Body: bytes.NewReader(body), Metadata: out.Metadata,
	}
	_, err = client.PutObject(ctx, input, headersOption("backend-replicate-put-headers", headers))
	return err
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
	if err := tryBackendReplicateMultipart(t, client, sourceBucket, sourceKey, targetBucket, targetKey, versionID); err != nil {
		t.Fatal(err)
	}
}

// tryBackendReplicateMultipart는 backendReplicateMultipart 와 같되 요청 실패를 돌려준다(실패를 모아 마지막에 단언하는 테스트용).
func tryBackendReplicateMultipart(t *testing.T, client *s3.Client, sourceBucket, sourceKey, targetBucket, targetKey, versionID string) error {
	t.Helper()
	ctx := context.Background()
	head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(sourceBucket), Key: aws.String(sourceKey), VersionId: aws.String(versionID)})
	if err != nil {
		return err
	}
	create := &s3.CreateMultipartUploadInput{
		Bucket: aws.String(targetBucket), Key: aws.String(targetKey), Metadata: head.Metadata,
	}
	created, err := client.CreateMultipartUpload(ctx, create, headersOption("backend-replicate-multipart-headers", backendCopyHeaders(t, head.ResultMetadata)))
	if err != nil {
		return err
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
			return err
		}
		body, readErr := io.ReadAll(source.Body)
		closeErr := source.Body.Close()
		if readErr != nil || closeErr != nil {
			return fmt.Errorf("read err=%v close err=%v", readErr, closeErr)
		}
		part, uploadErr := client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket: aws.String(targetBucket), Key: aws.String(targetKey), UploadId: created.UploadId,
			PartNumber: aws.Int32(partNumber), Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body))),
		})
		if uploadErr != nil {
			return uploadErr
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
		return err
	}
	abortUpload = false
	return nil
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
