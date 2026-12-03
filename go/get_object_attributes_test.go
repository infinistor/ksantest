package s3tests

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

var basicObjectAttributes = []types.ObjectAttributes{types.ObjectAttributesObjectSize, types.ObjectAttributesStorageClass, types.ObjectAttributesEtag}

// 기본 GetObjectAttributes 테스트 모든 속성을 요청하고 응답이 올바른지 확인
func TestGetObjectAttributesBasic(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	b, key := s.bucket(t, 1), "TestGetObjectAttributesBasic"
	putOut, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: bytes.NewReader([]byte(key))})
	if err != nil {
		t.Fatal(err)
	}
	out := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: basicObjectAttributes})
	if aws.ToInt64(out.ObjectSize) != int64(len(key)) || aws.ToString(out.ETag) == "" || out.StorageClass != types.StorageClassStandard {
		t.Fatalf("attributes=%#v", out)
	}
	if strings.Trim(aws.ToString(putOut.ETag), "\"") != strings.Trim(aws.ToString(out.ETag), "\"") {
		t.Fatalf("ETag=%q want=%q", aws.ToString(out.ETag), aws.ToString(putOut.ETag))
	}
}

// 특정 속성만 요청하는 테스트
func TestGetObjectAttributesSpecificAttributes(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	b, key := s.bucket(t, 2), "TestGetObjectAttributesSpecificAttributes"
	if _, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: bytes.NewReader([]byte(key))}); err != nil {
		t.Fatal(err)
	}
	size := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize}})
	if aws.ToInt64(size.ObjectSize) != int64(len(key)) || size.Checksum != nil {
		t.Fatalf("size=%v checksum=%#v", size.ObjectSize, size.Checksum)
	}
	etag := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesEtag}})
	if aws.ToString(etag.ETag) == "" || etag.ObjectSize != nil {
		t.Fatalf("etag=%q size=%v", aws.ToString(etag.ETag), etag.ObjectSize)
	}
}

// 멀티파트 업로드된 객체에 대한 GetObjectAttributes 테스트
func TestGetObjectAttributesMultipart(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	b, key := s.bucket(t, 3), "TestGetObjectAttributesMultipart"
	created, err := s.client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{Bucket: aws.String(b), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	partBody := bytes.Repeat([]byte("m"), 5*1024*1024)
	parts := make([]types.CompletedPart, 0, 2)
	for i := 1; i <= 2; i++ {
		part, partErr := s.client.UploadPart(context.Background(), &s3.UploadPartInput{Bucket: aws.String(b), Key: aws.String(key), UploadId: created.UploadId, PartNumber: aws.Int32(int32(i)), Body: bytes.NewReader(partBody)})
		if partErr != nil {
			t.Fatal(partErr)
		}
		parts = append(parts, types.CompletedPart{ETag: part.ETag, PartNumber: aws.Int32(int32(i))})
	}
	if _, err = s.client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{Bucket: aws.String(b), Key: aws.String(key), UploadId: created.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}}); err != nil {
		t.Fatal(err)
	}
	out := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize, types.ObjectAttributesStorageClass, types.ObjectAttributesEtag, types.ObjectAttributesObjectParts}})
	wantSize := int64(2 * len(partBody))
	if aws.ToInt64(out.ObjectSize) != wantSize || out.ObjectParts == nil || aws.ToInt32(out.ObjectParts.TotalPartsCount) != 2 {
		t.Fatalf("size=%v parts=%#v", out.ObjectSize, out.ObjectParts)
	}
}

// 체크섬 알고리즘을 사용한 객체에 대한 GetObjectAttributes 테스트
func TestGetObjectAttributesWithChecksum(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	b, key := s.bucket(t, 4), "TestGetObjectAttributesWithChecksum"
	if _, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: bytes.NewReader([]byte(key)), ChecksumAlgorithm: types.ChecksumAlgorithmSha256}); err != nil {
		t.Fatal(err)
	}
	out := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesChecksum}})
	if out.Checksum == nil || aws.ToString(out.Checksum.ChecksumSHA256) == "" {
		t.Fatalf("checksum=%#v", out.Checksum)
	}
}

// 존재하지 않는 객체에 대한 GetObjectAttributes 테스트
func TestGetObjectAttributesNonExistentObject(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	b := s.bucket(t, 5)
	_, err := s.client.GetObjectAttributes(context.Background(), &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String("TestGetObjectAttributesNonExistentObject"), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize}})
	assertS3Error(t, err, 404, "NoSuchKey")
}

// 존재하지 않는 버킷에 대한 GetObjectAttributes 테스트
func TestGetObjectAttributesNonExistentBucket(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	_, err := s.client.GetObjectAttributes(context.Background(), &s3.GetObjectAttributesInput{Bucket: aws.String("missing-" + uniqueBucketSuffix(t)), Key: aws.String("TestGetObjectAttributesNonExistentBucket"), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize}})
	assertS3Error(t, err, 404, "NoSuchBucket")
}

// 속성을 지정하지 않은 GetObjectAttributes 테스트
func TestGetObjectAttributesNoAttributes(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	b := s.bucket(t, 7)
	key := "TestGetObjectAttributesNoAttributes"
	put(t, s, b, key, key, nil)
	_, err := s.client.GetObjectAttributes(context.Background(), &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key)})
	if err == nil {
		t.Fatal("request without attributes was accepted")
	}
	// Java는 서비스까지 도달(HTTP 400). Go SDK는 요청 전송 전에 ObjectAttributes를
	// 클라이언트 측 필수로 검증(*smithy.OperationError).
	var responseErr *smithyhttp.ResponseError
	if errors.As(err, &responseErr) {
		assertHTTPError(t, err, 400)
		return
	}
	var opErr *smithy.OperationError
	if !errors.As(err, &opErr) {
		t.Fatalf("want client validation or HTTP 400, got %T: %v", err, err)
	}
}

// 버전 ID를 사용한 GetObjectAttributes 테스트
func TestGetObjectAttributesWithVersionId(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	b := s.bucket(t, 8)
	enableVersioning(t, s, b)
	key := "TestGetObjectAttributesWithVersionId"
	first := put(t, s, b, key, "first", nil)
	second := put(t, s, b, key, "second-version", nil)
	one := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: first.VersionId, ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize}})
	two := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: second.VersionId, ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize}})
	if aws.ToInt64(one.ObjectSize) != 5 || aws.ToInt64(two.ObjectSize) != 14 || aws.ToString(one.VersionId) != aws.ToString(first.VersionId) || aws.ToString(two.VersionId) != aws.ToString(second.VersionId) {
		t.Fatalf("first=%#v second=%#v", one, two)
	}
}

// 잘못된 버전 ID를 사용한 GetObjectAttributes 테스트
func TestGetObjectAttributesInvalidVersionId(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	b := s.bucket(t, 9)
	enableVersioning(t, s, b)
	put(t, s, b, "key", "first", nil)
	put(t, s, b, "key", "second-version", nil)
	_, err := s.client.GetObjectAttributes(context.Background(), &s3.GetObjectAttributesInput{
		Bucket:           aws.String(b),
		Key:              aws.String("key"),
		VersionId:        aws.String("f0lPRNkF3bFOqnocdRx5wLUxaJoESQ59"),
		ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize},
	})
	assertS3Error(t, err, 404, "NoSuchVersion")
}

// 대용량 멀티파트 업로드 객체에 대한 GetObjectAttributes 테스트
func TestGetObjectAttributesLargeMultipart(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	b, key := s.bucket(t, 10), "TestGetObjectAttributesLargeMultipart"
	created, err := s.client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{Bucket: aws.String(b), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	partBody := bytes.Repeat([]byte("m"), 5*1024*1024)
	parts := make([]types.CompletedPart, 0, 20)
	for i := 1; i <= 20; i++ {
		part, partErr := s.client.UploadPart(context.Background(), &s3.UploadPartInput{Bucket: aws.String(b), Key: aws.String(key), UploadId: created.UploadId, PartNumber: aws.Int32(int32(i)), Body: bytes.NewReader(partBody)})
		if partErr != nil {
			t.Fatal(partErr)
		}
		parts = append(parts, types.CompletedPart{ETag: part.ETag, PartNumber: aws.Int32(int32(i))})
	}
	if _, err = s.client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{Bucket: aws.String(b), Key: aws.String(key), UploadId: created.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}}); err != nil {
		t.Fatal(err)
	}
	out := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize, types.ObjectAttributesStorageClass, types.ObjectAttributesEtag, types.ObjectAttributesObjectParts}})
	wantSize := int64(20 * len(partBody))
	if aws.ToInt64(out.ObjectSize) != wantSize || out.ObjectParts == nil || aws.ToInt32(out.ObjectParts.TotalPartsCount) != 20 {
		t.Fatalf("size=%v parts=%#v", out.ObjectSize, out.ObjectParts)
	}
}

// 메타데이터가 있는 객체에 대한 GetObjectAttributes 테스트
func TestGetObjectAttributesWithMetadata(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	b, key := s.bucket(t, 11), "TestGetObjectAttributesWithMetadata"
	putOut, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: bytes.NewReader([]byte(key)), Metadata: map[string]string{"custom-key1": "custom-value1", "custom-key2": "custom-value2"}})
	if err != nil {
		t.Fatal(err)
	}
	out := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: basicObjectAttributes})
	if aws.ToInt64(out.ObjectSize) != int64(len(key)) || aws.ToString(out.ETag) == "" || out.StorageClass != types.StorageClassStandard {
		t.Fatalf("attributes=%#v", out)
	}
	if strings.Trim(aws.ToString(putOut.ETag), "\"") != strings.Trim(aws.ToString(out.ETag), "\"") {
		t.Fatalf("ETag=%q want=%q", aws.ToString(out.ETag), aws.ToString(putOut.ETag))
	}
	head, err := s.client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	if err != nil || head.Metadata["custom-key1"] != "custom-value1" {
		t.Fatalf("metadata=%v err=%v", head.Metadata, err)
	}
}

// SSE-S3 암호화된 객체에 대한 GetObjectAttributes 테스트
func TestGetObjectAttributesWithSSES3(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	b, key := s.bucket(t, 12), "TestGetObjectAttributesWithSSES3"
	putOut, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: bytes.NewReader([]byte(key)), ServerSideEncryption: types.ServerSideEncryptionAes256})
	if err != nil {
		t.Fatal(err)
	}
	out := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: basicObjectAttributes})
	if aws.ToInt64(out.ObjectSize) != int64(len(key)) || aws.ToString(out.ETag) == "" || out.StorageClass != types.StorageClassStandard {
		t.Fatalf("attributes=%#v", out)
	}
	if strings.Trim(aws.ToString(putOut.ETag), "\"") != strings.Trim(aws.ToString(out.ETag), "\"") {
		t.Fatalf("ETag=%q want=%q", aws.ToString(out.ETag), aws.ToString(putOut.ETag))
	}
	head, err := s.client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	if err != nil || head.ServerSideEncryption != types.ServerSideEncryptionAes256 {
		t.Fatalf("encryption=%q err=%v", head.ServerSideEncryption, err)
	}
}

// 모든 가능한 속성을 요청하는 GetObjectAttributes 테스트
func TestGetObjectAttributesAllAttributes(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	b, key := s.bucket(t, 15), "TestGetObjectAttributesAllAttributes"
	created, err := s.client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{Bucket: aws.String(b), Key: aws.String(key), ChecksumAlgorithm: types.ChecksumAlgorithmCrc64nvme, ChecksumType: types.ChecksumTypeFullObject})
	if err != nil {
		t.Fatal(err)
	}
	partBody := bytes.Repeat([]byte("m"), 5*1024*1024)
	part, partErr := s.client.UploadPart(context.Background(), &s3.UploadPartInput{Bucket: aws.String(b), Key: aws.String(key), UploadId: created.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader(partBody), ChecksumAlgorithm: types.ChecksumAlgorithmCrc64nvme})
	if partErr != nil {
		t.Fatal(partErr)
	}
	parts := []types.CompletedPart{{ETag: part.ETag, PartNumber: aws.Int32(1), ChecksumCRC64NVME: part.ChecksumCRC64NVME}}
	if _, err = s.client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{Bucket: aws.String(b), Key: aws.String(key), UploadId: created.UploadId, ChecksumType: types.ChecksumTypeFullObject, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}}); err != nil {
		t.Fatal(err)
	}
	out := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize, types.ObjectAttributesStorageClass, types.ObjectAttributesEtag, types.ObjectAttributesObjectParts, types.ObjectAttributesChecksum}})
	wantSize := int64(len(partBody))
	if aws.ToInt64(out.ObjectSize) != wantSize || out.ObjectParts == nil || aws.ToInt32(out.ObjectParts.TotalPartsCount) != 1 {
		t.Fatalf("size=%v parts=%#v", out.ObjectSize, out.ObjectParts)
	}
	if out.Checksum == nil || aws.ToString(out.Checksum.ChecksumCRC64NVME) == "" {
		t.Fatalf("checksum=%#v", out.Checksum)
	}
}

func getAttributes(t *testing.T, client *s3.Client, input *s3.GetObjectAttributesInput) *s3.GetObjectAttributesOutput {
	t.Helper()
	out, err := client.GetObjectAttributes(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// 아래 2개 테스트(java testV2 GetObjectAttributes)는 aws-sdk-go-v2로 재현할 수 없어 미구현한다.
//   - testGetObjectAttributesAsync
//   - testGetObjectAttributesAsyncError
// 사유: 두 테스트는 java의 S3AsyncClient(비동기 클라이언트)로 GetObjectAttributes를 호출해
// CompletableFuture 동작을 검증한다. aws-sdk-go-v2에는 별도의 비동기 S3 클라이언트가 없고
// 모든 오퍼레이션이 context 기반 동기 호출이므로, 비동기 클라이언트 전용 시나리오를 재현할 수 없다.
// (동기 경로는 TestGetObjectAttributesBasic / TestGetObjectAttributesNonExistentBucket 등에서 이미 검증)

// 알 수 없는 속성 이름이 하나라도 있으면 거부된다
func TestGetObjectAttributesInvalidAttribute(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	b, key := s.bucket(t, 16), "TestGetObjectAttributesInvalidAttribute"
	put(t, s, b, key, "content", nil)
	for _, attributes := range [][]types.ObjectAttributes{{"Invalid"}, {types.ObjectAttributesEtag, "Invalid"}} {
		_, err := s.client.GetObjectAttributes(context.Background(), &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: attributes})
		assertS3Error(t, err, 400, "InvalidArgument")
	}
}

// 권한이 없는 사용자는 속성을 조회할 수 없다
func TestGetObjectAttributesAccessDenied(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	alt := altClientOrSkip(t, s)
	b, key := s.bucket(t, 17), "TestGetObjectAttributesAccessDenied"
	put(t, s, b, key, "content", nil)
	_, err := alt.GetObjectAttributes(context.Background(), &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesEtag, types.ObjectAttributesObjectSize}})
	assertS3Error(t, err, 403, "AccessDenied")
}

// 최신 버전이 삭제 마커이면 없는 키로 취급하고, 버전을 지정하면 그 아래 버전을 조회할 수 있다
func TestGetObjectAttributesDeleteMarker(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	b, key := s.bucket(t, 18), "TestGetObjectAttributesDeleteMarker"
	enableVersioning(t, s, b)
	versionID := put(t, s, b, key, "content", nil).VersionId
	if _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(b), Key: aws.String(key)}); err != nil {
		t.Fatal(err)
	}

	_, err := s.client.GetObjectAttributes(ctx, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesEtag}})
	assertS3Error(t, err, 404, "NoSuchKey")

	out := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: versionID, ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize}})
	if aws.ToString(out.VersionId) != aws.ToString(versionID) || aws.ToInt64(out.ObjectSize) != 7 {
		t.Fatalf("VersionId=%q want=%q ObjectSize=%d", aws.ToString(out.VersionId), aws.ToString(versionID), aws.ToInt64(out.ObjectSize))
	}
}

// 파트 크기: 5 MiB, 5 MiB, 1 KiB (마지막 파트만 짧다)
var attributesPartSizes = []int64{5 * 1024 * 1024, 5 * 1024 * 1024, 1024}

// attributesPartSizes 3파트를 CRC32 COMPOSITE 또는 CRC64NVME FULL_OBJECT 로 올리고 완료한다.
// 완료 응답의 객체 체크섬과 UploadPart 응답의 파트 체크섬을 돌려준다.
func uploadChecksumParts(t *testing.T, s *suite, b, key string, checksumType types.ChecksumType) (string, []string) {
	t.Helper()
	ctx := context.Background()
	composite := checksumType == types.ChecksumTypeComposite
	algorithm := types.ChecksumAlgorithmCrc64nvme
	if composite {
		algorithm = types.ChecksumAlgorithmCrc32
	}
	created, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(b), Key: aws.String(key), ChecksumAlgorithm: algorithm, ChecksumType: checksumType})
	if err != nil {
		t.Fatal(err)
	}
	var parts []types.CompletedPart
	var partChecksums []string
	for index, size := range attributesPartSizes {
		partNumber := aws.Int32(int32(index + 1))
		body := bytes.Repeat([]byte{byte('a' + index)}, int(size))
		out, err := s.client.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(b), Key: aws.String(key), UploadId: created.UploadId, PartNumber: partNumber, Body: bytes.NewReader(body), ChecksumAlgorithm: algorithm})
		if err != nil {
			t.Fatal(err)
		}
		part := types.CompletedPart{ETag: out.ETag, PartNumber: partNumber}
		if composite {
			part.ChecksumCRC32 = out.ChecksumCRC32
			partChecksums = append(partChecksums, aws.ToString(out.ChecksumCRC32))
		} else {
			partChecksums = append(partChecksums, aws.ToString(out.ChecksumCRC64NVME))
		}
		parts = append(parts, part)
	}
	complete, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(b), Key: aws.String(key), UploadId: created.UploadId, ChecksumType: checksumType, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	if err != nil {
		t.Fatal(err)
	}
	if composite {
		return aws.ToString(complete.ChecksumCRC32), partChecksums
	}
	return aws.ToString(complete.ChecksumCRC64NVME), partChecksums
}

func objectPartNumbers(parts []types.ObjectPart) []int32 {
	numbers := []int32{}
	for _, part := range parts {
		numbers = append(numbers, aws.ToInt32(part.PartNumber))
	}
	return numbers
}

// CRC32 COMPOSITE 멀티파트 객체의 ObjectParts 는 파트별 번호·크기·체크섬을 돌려주고, 객체 체크섬에는 파트 수 접미사가 없다
func TestGetObjectAttributesPartsComposite(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	b, key := s.bucket(t, 19), "TestGetObjectAttributesPartsComposite"
	checksum, partChecksums := uploadChecksumParts(t, s, b, key, types.ChecksumTypeComposite)

	out := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesChecksum, types.ObjectAttributesObjectParts}})

	// 객체 체크섬은 완료 응답의 값에서 파트 수 접미사(-3)를 뺀 값이다
	want, found := strings.CutSuffix(checksum, "-3")
	if !found {
		t.Fatalf("complete checksum=%q", checksum)
	}
	if out.Checksum == nil || aws.ToString(out.Checksum.ChecksumCRC32) != want || out.Checksum.ChecksumType != types.ChecksumTypeComposite {
		t.Fatalf("checksum=%#v want=%q", out.Checksum, want)
	}
	// COMPOSITE 객체는 파트마다 번호·크기·체크섬을 돌려준다
	p := out.ObjectParts
	if p == nil || aws.ToInt32(p.TotalPartsCount) != 3 || aws.ToBool(p.IsTruncated) || len(p.Parts) != 3 {
		t.Fatalf("parts=%#v", p)
	}
	for index, part := range p.Parts {
		if aws.ToInt32(part.PartNumber) != int32(index+1) || aws.ToInt64(part.Size) != attributesPartSizes[index] || aws.ToString(part.ChecksumCRC32) != partChecksums[index] {
			t.Fatalf("part %d: number=%d size=%d checksum=%q want checksum=%q", index+1, aws.ToInt32(part.PartNumber), aws.ToInt64(part.Size), aws.ToString(part.ChecksumCRC32), partChecksums[index])
		}
	}
}

// ObjectParts 의 MaxParts·PartNumberMarker 페이지 넘김
func TestGetObjectAttributesPartsPagination(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	b, key := s.bucket(t, 20), "TestGetObjectAttributesPartsPagination"
	uploadChecksumParts(t, s, b, key, types.ChecksumTypeComposite)
	attributes := []types.ObjectAttributes{types.ObjectAttributesObjectParts}

	// MaxParts 로 잘라도 TotalPartsCount 는 전체 파트 수이고, 다음 마커는 마지막으로 돌려준 파트 번호다
	first := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: attributes, MaxParts: aws.Int32(2)}).ObjectParts
	if first == nil || aws.ToInt32(first.TotalPartsCount) != 3 || aws.ToInt32(first.MaxParts) != 2 || !aws.ToBool(first.IsTruncated) || aws.ToString(first.NextPartNumberMarker) != "2" || !slices.Equal(objectPartNumbers(first.Parts), []int32{1, 2}) {
		t.Fatalf("first total=%d max=%d truncated=%v next=%q parts=%v", aws.ToInt32(first.TotalPartsCount), aws.ToInt32(first.MaxParts), aws.ToBool(first.IsTruncated), aws.ToString(first.NextPartNumberMarker), objectPartNumbers(first.Parts))
	}
	// PartNumberMarker 는 그 번호 다음 파트부터 돌려준다
	second := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: attributes, PartNumberMarker: first.NextPartNumberMarker}).ObjectParts
	if second == nil || aws.ToInt32(second.TotalPartsCount) != 3 || aws.ToString(second.PartNumberMarker) != "2" || aws.ToBool(second.IsTruncated) || !slices.Equal(objectPartNumbers(second.Parts), []int32{3}) {
		t.Fatalf("second total=%d marker=%q truncated=%v parts=%v", aws.ToInt32(second.TotalPartsCount), aws.ToString(second.PartNumberMarker), aws.ToBool(second.IsTruncated), objectPartNumbers(second.Parts))
	}
}

// CRC64NVME FULL_OBJECT 멀티파트 객체는 ObjectParts 에 파트 수만 있고 파트 목록이 없다
func TestGetObjectAttributesPartsFullObject(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	b, key := s.bucket(t, 21), "TestGetObjectAttributesPartsFullObject"
	checksum, _ := uploadChecksumParts(t, s, b, key, types.ChecksumTypeFullObject)

	out := getAttributes(t, s.client, &s3.GetObjectAttributesInput{Bucket: aws.String(b), Key: aws.String(key), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesChecksum, types.ObjectAttributesObjectParts}})

	// 객체 체크섬은 완료 응답의 값 그대로다
	if out.Checksum == nil || aws.ToString(out.Checksum.ChecksumCRC64NVME) != checksum || out.Checksum.ChecksumType != types.ChecksumTypeFullObject {
		t.Fatalf("checksum=%#v want=%q", out.Checksum, checksum)
	}
	// FULL_OBJECT 객체는 파트 수만 돌려주고 파트 목록은 없다
	if out.ObjectParts == nil || aws.ToInt32(out.ObjectParts.TotalPartsCount) != 3 || len(out.ObjectParts.Parts) != 0 {
		t.Fatalf("parts=%#v", out.ObjectParts)
	}
}

// HeadObject partNumber 응답의 체크섬은 COMPOSITE 면 그 파트의 값이고 FULL_OBJECT 면 없다
func TestGetObjectAttributesPartNumberChecksum(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	b := s.bucket(t, 22)
	_, partChecksums := uploadChecksumParts(t, s, b, "composite", types.ChecksumTypeComposite)
	uploadChecksumParts(t, s, b, "full-object", types.ChecksumTypeFullObject)

	// COMPOSITE 객체를 partNumber 로 받으면 그 파트의 체크섬이 온다
	for _, partNumber := range []int32{1, 3} {
		head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String("composite"), PartNumber: aws.Int32(partNumber), ChecksumMode: types.ChecksumModeEnabled})
		if err != nil {
			t.Fatal(err)
		}
		if aws.ToString(head.ChecksumCRC32) != partChecksums[partNumber-1] || head.ChecksumType != types.ChecksumTypeComposite {
			t.Fatalf("part %d checksum=%q type=%q want=%q", partNumber, aws.ToString(head.ChecksumCRC32), head.ChecksumType, partChecksums[partNumber-1])
		}
	}
	// FULL_OBJECT 객체를 partNumber 로 받으면 체크섬이 오지 않는다
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String("full-object"), PartNumber: aws.Int32(1), ChecksumMode: types.ChecksumModeEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if head.ChecksumCRC64NVME != nil || aws.ToInt64(head.ContentLength) != attributesPartSizes[0] {
		t.Fatalf("checksum=%q length=%d", aws.ToString(head.ChecksumCRC64NVME), aws.ToInt64(head.ContentLength))
	}
}
