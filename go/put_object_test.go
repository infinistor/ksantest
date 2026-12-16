package s3tests

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"hash/crc64"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// 오브젝트가 올바르게 생성되는지 확인
func TestBucketListDistinct(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	first, second := s.bucket(t, 1), s.bucket(t, 1)
	key := "TestBucketListDistinct"
	put(t, s, first, key, key, nil)
	out, err := s.client.ListObjects(ctx, &s3.ListObjectsInput{Bucket: aws.String(second)})
	if err != nil || len(out.Contents) != 0 {
		t.Fatalf("contents=%v err=%v", out.Contents, err)
	}
}

// 존재하지 않는 버킷에 오브젝트 업로드할 경우 실패 확인
func TestObjectWriteToNonExistBucket(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestObjectWriteToNonExistBucket"
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("missing-" + uniqueBucketSuffix(t)), Key: aws.String(key), Body: bytes.NewReader([]byte(key))})
	assertS3Error(t, err, 404, "NoSuchBucket")
}

// 0바이트로 업로드한 오브젝트가 실제로 0바이트인지 확인
func TestObjectHeadZeroBytes(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 3)
	key := "TestObjectHeadZeroBytes"
	put(t, s, bucket, key, "", nil)
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil || aws.ToInt64(out.ContentLength) != 0 {
		t.Fatalf("length=%v err=%v", out.ContentLength, err)
	}
}

// 업로드한 오브젝트의 ETag가 올바른지 확인
func TestObjectWriteCheckEtag(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	out := put(t, s, s.bucket(t, 4), "TestObjectWriteCheckEtag", "bar", nil)
	if strings.Trim(aws.ToString(out.ETag), `"`) != "37b51d194a7513e45b56f6524f2d51f2" {
		t.Fatalf("ETag=%q", aws.ToString(out.ETag))
	}
}

// 캐시(시간)를 설정하고 업로드한 오브젝트가 올바르게 반영되었는지 확인
func TestObjectWriteCacheControl(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, key, value := s.bucket(t, 5), "TestObjectWriteCacheControl", "public, max-age=14HttpStatus.SC_BAD_REQUEST"
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte(key)), ContentLength: aws.Int64(int64(len(key))), ContentType: aws.String("text/plain"), CacheControl: aws.String(value)})
	if err != nil {
		t.Fatal(err)
	}
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil || aws.ToString(head.CacheControl) != value || read(t, s, bucket, key) != key {
		t.Fatalf("cache=%q err=%v", aws.ToString(head.CacheControl), err)
	}
}

// 캐시(날짜)를 설정하고 업로드한 오브젝트가 올바르게 반영되었는지 확인
func TestObjectWriteExpires(t *testing.T) {
	t.Parallel()
	t.Skip("JAVA에서는 헤더만료일시 설정이 내부전용으로 되어있어 설정되지 않음")
}

// 오브젝트의 기본 작업을 모드 올바르게 할 수 있는지 확인(read, write, update, delete)
func TestObjectWriteReadUpdateReadDelete(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 7)
	key := "TestObjectWriteReadUpdateReadDelete"
	put(t, s, bucket, key, key, nil)
	if read(t, s, bucket, key) != key {
		t.Fatal("initial body mismatch")
	}
	updated := key + "Updated"
	put(t, s, bucket, key, updated, nil)
	if read(t, s, bucket, key) != updated {
		t.Fatal("updated body mismatch")
	}
	if _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}); err != nil {
		t.Fatal(err)
	}
}

// 오브젝트에 메타데이터를 추가하여 업로드 할 경우 올바르게 적용되었는지 확인
func TestObjectSetGetMetadataNoneToGood(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, key := s.bucket(t, 8), "TestObjectSetGetMetadataNoneToGood"
	put(t, s, bucket, key, key, map[string]string{"meta1": "my"})
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	got, ok := head.Metadata["meta1"]
	if err != nil || !ok || got != "my" {
		t.Fatalf("metadata=%v err=%v", head.Metadata, err)
	}
}

// 오브젝트에 빈 메타데이터를 추가하여 업로드 할 경우 올바르게 적용되었는지 확인
func TestObjectSetGetMetadataNoneToEmpty(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, key := s.bucket(t, 9), "TestObjectSetGetMetadataNoneToEmpty"
	put(t, s, bucket, key, key, map[string]string{"meta1": ""})
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	got, ok := head.Metadata["meta1"]
	if err != nil || !ok || got != "" {
		t.Fatalf("metadata=%v err=%v", head.Metadata, err)
	}
}

// 메타 데이터 업데이트가 올바르게 적용되었는지 확인
func TestObjectSetGetMetadataOverwriteToEmpty(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, key := s.bucket(t, 10), "TestObjectSetGetMetadataOverwriteToEmpty"
	put(t, s, bucket, key, key, map[string]string{"meta1": "my"})
	put(t, s, bucket, key, key, map[string]string{"meta1": ""})
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	got, ok := head.Metadata["meta1"]
	if err != nil || !ok || got != "" {
		t.Fatalf("metadata=%v err=%v", head.Metadata, err)
	}
}

// 메타데이터에 올바르지 않는 문자열[EOF(\x04)를 사용할 경우 실패 확인
func TestObjectSetGetNonUtf8Metadata(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, key := s.bucket(t, 11), "TestObjectSetGetNonUtf8Metadata"
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte(key)), Metadata: map[string]string{"meta1": "\nmy_meta"}})
	if err == nil {
		t.Fatal("invalid metadata was accepted")
	}
}

// 메타데이터에 올바르지 않는 문자[EOF(\x04)를 문자열 맨앞에 사용할 경우 실패 확인
func TestObjectSetGetMetadataEmptyToUnreadablePrefix(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, key := s.bucket(t, 12), "TestObjectSetGetMetadataEmptyToUnreadablePrefix"
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte(key)), Metadata: map[string]string{"meta1": "\nasdf"}})
	if err == nil {
		t.Fatal("invalid metadata was accepted")
	}
}

// 메타데이터에 올바르지 않는 문자[EOF(\x04)를 문자열 맨뒤에 사용할 경우 실패 확인
func TestObjectSetGetMetadataEmptyToUnreadableSuffix(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, key := s.bucket(t, 13), "TestObjectSetGetMetadataEmptyToUnreadableSuffix"
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte(key)), Metadata: map[string]string{"meta1": "asdf\n"}})
	if err == nil {
		t.Fatal("invalid metadata was accepted")
	}
}

// 오브젝트를 메타데이타 없이 덮어쓰기 했을 때, 메타데이타 값이 비어있는지 확인
func TestObjectMetadataReplacedOnPut(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, key := s.bucket(t, 14), "TestObjectMetadataReplacedOnPut"
	put(t, s, bucket, key, key, map[string]string{"meta1": "bar"})
	put(t, s, bucket, key, key, nil)
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil || len(head.Metadata) != 0 {
		t.Fatalf("metadata=%v err=%v", head.Metadata, err)
	}
}

// body의 내용을utf-8로 인코딩한 오브젝트를 업로드 했을때 올바르게 업로드 되었는지 확인
func TestObjectWriteFile(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 15)
	key := "TestObjectWriteFile"
	put(t, s, bucket, key, string([]byte(key)), nil)
	if read(t, s, bucket, key) != key {
		t.Fatal("ASCII body mismatch")
	}
}

// 오브젝트 이름과 내용이 모두 특수문자인 오브젝트 여러개를 업로드 할 경우 모두 재대로 업로드 되는지 확인
func TestBucketCreateSpecialKeyNames(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 16)
	keys := []string{"!", "-", "_", ".", "'", "()", "&", "$", "@", "=", ";", "/", ":", "+", "  ", ",", "?", "{}", "^", "%", "`", "[]", "<>", "~", "#", "|"}
	for _, key := range keys {
		put(t, s, bucket, key, strings.TrimSuffix(key, "/"), nil)
	}
	out, err := s.client.ListObjects(ctx, &s3.ListObjectsInput{Bucket: aws.String(bucket)})
	if err != nil || len(out.Contents) != len(keys) {
		t.Fatalf("contents=%d want=%d err=%v", len(out.Contents), len(keys), err)
	}
	for _, object := range out.Contents {
		key := aws.ToString(object.Key)
		if got := read(t, s, bucket, key); got != strings.TrimSuffix(key, "/") && !(strings.HasSuffix(key, "/") && got == "") {
			t.Fatalf("key=%q body=%q", key, got)
		}
	}
}

// [_], [/]가 포함된 이름을 가진 오브젝트를 업로드 한뒤 prefix정보를 설정한 GetObjectList가 가능한지 확인
func TestBucketListSpecialPrefix(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 17)
	keys := []string{"Bla/1", "Bla/2", "Bla/3", "Bla/4", "abcd"}
	for _, key := range keys {
		put(t, s, bucket, key, key, nil)
	}
	out, err := s.client.ListObjects(ctx, &s3.ListObjectsInput{Bucket: aws.String(bucket), Prefix: aws.String("Bla/")})
	if err != nil || len(out.Contents) != 4 {
		t.Fatalf("contents=%d want=%d err=%v", len(out.Contents), 4, err)
	}
	for _, object := range out.Contents {
		key := aws.ToString(object.Key)
		if got := read(t, s, bucket, key); got != strings.TrimSuffix(key, "/") && !(strings.HasSuffix(key, "/") && got == "") {
			t.Fatalf("key=%q body=%q", key, got)
		}
	}
}

// [버킷의 Lock옵션을 활성화] LegalHold와 Lock유지기한을 설정하여 오브젝트 업로드할 경우 설정이 적용되는지 메타데이터를 통해 확인
func TestObjectLockUploadingObj(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket := newBucketName(s.cfg.BucketPrefix)
	input := createBucketInput(s.cfg, bucket)
	input.ObjectLockEnabledForBucket = aws.Bool(true)
	_, err := s.client.CreateBucket(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !s.cfg.NotDelete {
			cleanupBucket(t, s, bucket)
		}
	})
	key := "TestObjectLockUploadingObj"
	retain := time.Date(2030, 2, 1, 0, 0, 0, 0, time.UTC)
	digest := md5.Sum([]byte(key))
	out, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte(key)), ContentMD5: aws.String(base64.StdEncoding.EncodeToString(digest[:])), ContentType: aws.String("text/plain"), ObjectLockMode: types.ObjectLockModeGovernance, ObjectLockRetainUntilDate: &retain, ObjectLockLegalHoldStatus: types.ObjectLockLegalHoldStatusOn})
	if err != nil {
		t.Fatal(err)
	}
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: out.VersionId})
	if err != nil || head.ObjectLockMode != types.ObjectLockModeGovernance || head.ObjectLockLegalHoldStatus != types.ObjectLockLegalHoldStatusOn || head.ObjectLockRetainUntilDate == nil || !head.ObjectLockRetainUntilDate.Equal(retain) {
		t.Fatalf("lock=%v/%v/%v err=%v", head.ObjectLockMode, head.ObjectLockLegalHoldStatus, head.ObjectLockRetainUntilDate, err)
	}
	_, err = s.client.PutObjectLegalHold(ctx, &s3.PutObjectLegalHoldInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: out.VersionId, LegalHold: &types.ObjectLockLegalHold{Status: types.ObjectLockLegalHoldStatusOff}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket:                    aws.String(bucket),
		Key:                       aws.String(key),
		VersionId:                 out.VersionId,
		BypassGovernanceRetention: aws.Bool(true),
	}); err != nil {
		t.Fatal(err)
	}
}

// 오브젝트의 중간에 공백문자가 들어갔을 경우 올바르게 동작하는지 확인
func TestObjectInfixSpace(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 19)
	keys := []string{"a a/", "b b/f1", "c/f 2", "d d/f 3"}
	for _, key := range keys {
		put(t, s, bucket, key, strings.TrimSuffix(key, "/"), nil)
	}
	out, err := s.client.ListObjects(ctx, &s3.ListObjectsInput{Bucket: aws.String(bucket)})
	if err != nil || len(out.Contents) != len(keys) {
		t.Fatalf("contents=%d want=%d err=%v", len(out.Contents), len(keys), err)
	}
	for _, object := range out.Contents {
		key := aws.ToString(object.Key)
		if got := read(t, s, bucket, key); got != strings.TrimSuffix(key, "/") && !(strings.HasSuffix(key, "/") && got == "") {
			t.Fatalf("key=%q body=%q", key, got)
		}
	}
}

// 오브젝트의 마지막에 공백문자가 들어갔을 경우 올바르게 동작하는지 확인
func TestObjectSuffixSpace(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 20)
	keys := []string{"a /", "b /f1", "c/f2 ", "d /f3 "}
	for _, key := range keys {
		put(t, s, bucket, key, strings.TrimSuffix(key, "/"), nil)
	}
	out, err := s.client.ListObjects(ctx, &s3.ListObjectsInput{Bucket: aws.String(bucket)})
	if err != nil || len(out.Contents) != len(keys) {
		t.Fatalf("contents=%d want=%d err=%v", len(out.Contents), len(keys), err)
	}
	for _, object := range out.Contents {
		key := aws.ToString(object.Key)
		if got := read(t, s, bucket, key); got != strings.TrimSuffix(key, "/") && !(strings.HasSuffix(key, "/") && got == "") {
			t.Fatalf("key=%q body=%q", key, got)
		}
	}
}

// [AWS SDK V2] 특수문자를 포함한 오브젝트 업로드 성공 확인
func TestPutObjectSpecialCharacters(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 21)
	keys := []string{"!", "!/", "!/!", "$", "$/", "$/$", "'", "'/", "'/'", "(", "(/", "(/(", ")", ")/", ")/)", "*", "*/", "*/*", ":", ":/", ":/:", "[", "[/", "[/[", "]", "]/", "]/]"}
	for _, key := range keys {
		put(t, s, bucket, key, strings.TrimSuffix(key, "/"), nil)
	}
	out, err := s.client.ListObjects(ctx, &s3.ListObjectsInput{Bucket: aws.String(bucket)})
	if err != nil || len(out.Contents) != len(keys) {
		t.Fatalf("contents=%d want=%d err=%v", len(out.Contents), len(keys), err)
	}
	for _, object := range out.Contents {
		key := aws.ToString(object.Key)
		if got := read(t, s, bucket, key); got != strings.TrimSuffix(key, "/") && !(strings.HasSuffix(key, "/") && got == "") {
			t.Fatalf("key=%q body=%q", key, got)
		}
	}
}

// [AWS SDK V2] 특수문자를 포함한 오브젝트 업로드 성공 확인 (UseChunkEncoding = true)
// go-v2 는 서명한 청크(STREAMING-AWS4-HMAC-SHA256-PAYLOAD)를 만들지 못하므로, HTTPS + 체크섬 트레일러로
// aws-chunked 전송을 만든다. 실제로 aws-chunked 로 나갔는지 요청마다 확인한다.
// (java testPutObjectSpecialCharactersUseChunkEncoding 대응)
func TestPutObjectSpecialCharactersUseChunkEncoding(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	testPutObjectSpecialCharactersWith(t, s, 22, policyHTTPSClient(s), withChunkEncoding, requireAwsChunked(t))
}

// [AWS SDK V2, UseChunkEncoding = true, DisablePayloadSigning = true] 특수문자를 포함한 오브젝트 업로드 성공 확인
// go-v2 는 HTTPS 에서 체크섬을 계산(WhenSupported)하면 본문을 aws-chunked 트레일러(STREAMING-UNSIGNED-PAYLOAD-TRAILER)로 보낸다.
// 이 방식은 본문 서명이 원래 꺼져 있어 Java chunkedEncodingEnabled(true) + disablePayloadSigning 과 같은 요청이 된다.
func TestPutObjectUseSpecialCharactersChunkEncodingAndDisablePayloadSigning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	testPutObjectSpecialCharactersWith(t, s, 23, policyHTTPSClient(s), withChunkEncoding, requireAwsChunked(t))
}

// [AWS SDK V2, UseChunkEncoding = false] 특수문자를 포함한 오브젝트 업로드 성공 확인
// 체크섬 계산을 WhenRequired 로 두면 aws-chunked 없이 본문 해시로 서명한 단일 PUT 으로 보낸다.
func TestPutObjectSpecialCharactersNotChunkEncoding(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	testPutObjectSpecialCharactersWith(t, s, 24, s.client, withoutChunkEncoding, withSignedPayload)
}

// [AWS SDK V2, UseChunkEncoding = false, DisablePayloadSigning = true] 특수문자를 포함한 오브젝트 업로드 성공 확인
func TestPutObjectSpecialCharactersNotChunkEncodingAndDisablePayloadSigning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	testPutObjectSpecialCharactersWith(t, s, 25, policyHTTPSClient(s), withoutChunkEncoding, withUnsignedPayload)
}

// testPutObjectSpecialCharactersWith는 client 에 optFns 를 적용해 특수문자 키를 올리고, 목록과 본문을 확인한다.
func testPutObjectSpecialCharactersWith(t *testing.T, s *suite, id int, client *s3.Client, optFns ...func(*s3.Options)) {
	t.Helper()
	ctx := context.Background()
	bucket := s.bucket(t, id)
	keys := []string{"!", "!/", "!/!", "$", "$/", "$/$", "'", "'/", "'/'", "(", "(/", "(/(", ")", ")/", ")/)", "*", "*/", "*/*", ":", ":/", ":/:", "[", "[/", "[/[", "]", "]/", "]/]"}
	for _, key := range keys {
		body := strings.TrimSuffix(key, "/")
		if _, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte(body))}, optFns...); err != nil {
			t.Fatalf("PutObject key=%q: %v", key, err)
		}
	}
	out, err := s.client.ListObjects(ctx, &s3.ListObjectsInput{Bucket: aws.String(bucket)})
	if err != nil || len(out.Contents) != len(keys) {
		t.Fatalf("contents=%d want=%d err=%v", len(out.Contents), len(keys), err)
	}
	for _, object := range out.Contents {
		key := aws.ToString(object.Key)
		if got := read(t, s, bucket, key); got != strings.TrimSuffix(key, "/") && !(strings.HasSuffix(key, "/") && got == "") {
			t.Fatalf("key=%q body=%q", key, got)
		}
	}
}

// withChunkEncoding은 체크섬을 항상 계산하게 해 HTTPS 에서 aws-chunked 트레일러로 보내게 한다(Java chunkedEncodingEnabled(true) 대응).
func withChunkEncoding(o *s3.Options) {
	o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenSupported
}

// requireAwsChunked는 본문이 있는 요청이 Content-Encoding: aws-chunked 로 나가지 않으면 테스트를 실패시킨다.
// 서명·체크섬 미들웨어가 헤더를 다 붙인 뒤(전송 직전)에 확인한다.
func requireAwsChunked(t *testing.T) func(*s3.Options) {
	t.Helper()
	return func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			return stack.Deserialize.Add(middleware.DeserializeMiddlewareFunc("requireAwsChunked", func(ctx context.Context, in middleware.DeserializeInput, next middleware.DeserializeHandler) (middleware.DeserializeOutput, middleware.Metadata, error) {
				if request, ok := in.Request.(*smithyhttp.Request); ok {
					if length, known, _ := request.StreamLength(); !known || length > 0 {
						if encoding := request.Header.Get("Content-Encoding"); !strings.Contains(encoding, "aws-chunked") {
							t.Errorf("%s %s: Content-Encoding=%q x-amz-content-sha256=%q, aws-chunked 로 보내지 않았다", request.Method, request.URL.Path, encoding, request.Header.Get("X-Amz-Content-Sha256"))
						}
					}
				}
				return next.HandleDeserialize(ctx, in)
			}), middleware.After)
		})
	}
}

// withoutChunkEncoding은 체크섬을 필요할 때만 계산하게 해 aws-chunked 트레일러 전송을 끈다(Java chunkedEncodingEnabled(false) 대응).
func withoutChunkEncoding(o *s3.Options) {
	o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
}

// 폴더의 이름과 동일한 오브젝트 업로드가 가능한지 확인
func TestPutObjectDirAndFile(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	for _, keys := range [][]string{{"aaa", "aaa/"}, {"aaa/", "aaa"}, {"aaa", "aaa/bbb/ccc"}} {
		bucket := s.bucket(t, 26)
		for _, key := range keys {
			put(t, s, bucket, key, strings.TrimSuffix(key, "/"), nil)
		}
		out, err := s.client.ListObjects(ctx, &s3.ListObjectsInput{Bucket: aws.String(bucket)})
		if err != nil || len(out.Contents) != 2 {
			t.Fatalf("contents=%v err=%v", out.Contents, err)
		}
	}
}

// 오브젝트를 여러번 업로드 했을때 올바르게 반영되는지 확인
func TestObjectOverwrite(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 27)
	put(t, s, bucket, "temp", strings.Repeat("a", 10*1024), nil)
	want := strings.Repeat("b", 1024*1024)
	put(t, s, bucket, "temp", want, nil)
	if got := read(t, s, bucket, "temp"); got != want {
		t.Fatalf("length=%d want=%d", len(got), len(want))
	}
}

// 오브젝트 이름에 이모지가 포함될 경우 올바르게 업로드 되는지 확인
func TestObjectEmoji(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, key := s.bucket(t, 28), "test❤🍕🍔🚗"
	put(t, s, bucket, key, key, nil)
	out, err := s.client.ListObjects(ctx, &s3.ListObjectsInput{Bucket: aws.String(bucket)})
	if err != nil || len(out.Contents) != 1 || aws.ToString(out.Contents[0].Key) != key {
		t.Fatalf("contents=%v err=%v", out.Contents, err)
	}
}

// 메타데이터에 utf-8이 포함될 경우 올바르게 업로드 되는지 확인
func TestObjectSetGetMetadataUtf8(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, key := s.bucket(t, 29), "foo"
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte("bar")), ContentType: aws.String("text/plain; charset=UTF-8"), Metadata: map[string]string{"meta1": "utf-8", "meta2": "UTF-8"}})
	if err != nil {
		t.Fatal(err)
	}
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil || head.Metadata["meta1"] != "utf-8" || head.Metadata["meta2"] != "UTF-8" {
		t.Fatalf("metadata=%v err=%v", head.Metadata, err)
	}
}

// 유저 메타데이터 키가 대소문자가 섞여 있어도 소문자로 반환되는지 확인
func TestObjectSetGetMetadataMixedCaseKey(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, key := s.bucket(t, 49), "foo"
	put(t, s, bucket, key, key, map[string]string{"Meta1": "value1", "META2": "value2", "mEtA3": "value3"})
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil || len(head.Metadata) != 3 ||
		head.Metadata["meta1"] != "value1" ||
		head.Metadata["meta2"] != "value2" ||
		head.Metadata["meta3"] != "value3" {
		t.Fatalf("metadata=%v err=%v", head.Metadata, err)
	}
}

// 체크섬 계산 및 검증 클라이언트 옵션 조합별 오브젝트 업로드 성공 확인
func TestPutObjectChecksum(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 31)
	configs := []struct {
		name     string
		request  aws.RequestChecksumCalculation
		response aws.ResponseChecksumValidation
	}{
		{"required-required", aws.RequestChecksumCalculationWhenRequired, aws.ResponseChecksumValidationWhenRequired},
		{"required-supported", aws.RequestChecksumCalculationWhenRequired, aws.ResponseChecksumValidationWhenSupported},
		{"supported-required", aws.RequestChecksumCalculationWhenSupported, aws.ResponseChecksumValidationWhenRequired},
		{"supported-supported", aws.RequestChecksumCalculationWhenSupported, aws.ResponseChecksumValidationWhenSupported},
	}
	algorithms := []types.ChecksumAlgorithm{types.ChecksumAlgorithmCrc32, types.ChecksumAlgorithmCrc32c, types.ChecksumAlgorithmSha1, types.ChecksumAlgorithmSha256}
	for _, config := range configs {
		config := config
		t.Run(config.name, func(t *testing.T) {
			for _, algorithm := range algorithms {
				algorithm := algorithm
				t.Run(string(algorithm), func(t *testing.T) {
					key := "TestPutObjectChecksum/" + config.name + "/" + string(algorithm)
					body := []byte(key)
					input := &s3.PutObjectInput{
						Bucket:            aws.String(bucket),
						Key:               aws.String(key),
						Body:              bytes.NewReader(body),
						ChecksumAlgorithm: algorithm,
					}
					out, err := s.client.PutObject(context.Background(), input, func(options *s3.Options) {
						options.RequestChecksumCalculation = config.request
						options.ResponseChecksumValidation = config.response
					})
					if err != nil {
						t.Fatal(err)
					}
					want := checksumValue(algorithm, body)
					got := map[types.ChecksumAlgorithm]string{
						types.ChecksumAlgorithmCrc32:  aws.ToString(out.ChecksumCRC32),
						types.ChecksumAlgorithmCrc32c: aws.ToString(out.ChecksumCRC32C),
						types.ChecksumAlgorithmSha1:   aws.ToString(out.ChecksumSHA1),
						types.ChecksumAlgorithmSha256: aws.ToString(out.ChecksumSHA256),
					}[algorithm]
					if got != want {
						t.Fatalf("checksum=%q want=%q", got, want)
					}
				})
			}
		})
	}
}

// 사전 계산한 체크섬 값을 직접 지정하여 오브젝트 업로드 시 검증 성공 확인
func TestPutObjectChecksumWithValue(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 32)
	algorithms := []types.ChecksumAlgorithm{types.ChecksumAlgorithmCrc32, types.ChecksumAlgorithmCrc32c, types.ChecksumAlgorithmSha1, types.ChecksumAlgorithmSha256}
	for _, algorithm := range algorithms {
		algorithm := algorithm
		t.Run(string(algorithm), func(t *testing.T) {
			key := "TestPutObjectChecksumWithValue/" + string(algorithm)
			body := []byte(key)
			input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body), ChecksumAlgorithm: algorithm}
			setPutChecksum(input, algorithm, body, false)
			out, err := s.client.PutObject(context.Background(), input)
			if err != nil {
				t.Fatal(err)
			}
			want := checksumValue(algorithm, body)
			got := map[types.ChecksumAlgorithm]string{types.ChecksumAlgorithmCrc32: aws.ToString(out.ChecksumCRC32), types.ChecksumAlgorithmCrc32c: aws.ToString(out.ChecksumCRC32C), types.ChecksumAlgorithmSha1: aws.ToString(out.ChecksumSHA1), types.ChecksumAlgorithmSha256: aws.ToString(out.ChecksumSHA256)}[algorithm]
			if got != want {
				t.Fatalf("checksum=%q want=%q", got, want)
			}
		})
	}
}

// 체크섬 계산/검증 설정 조합에서 모든 알고리즘의 PutObject 체크섬이 올바른지 확인 (UseChunkEncoding = true)
// ChecksumAlgorithm 을 지정하고 HTTPS 로 보내면 go-v2 는 체크섬을 aws-chunked 트레일러로 보낸다. 요청마다 확인한다.
// java testPutObjectChecksumUseChunkEncoding은 동일 시나리오를 동기/비동기 클라이언트로 각각 수행하나,
// aws-sdk-go-v2에는 별도의 S3AsyncClient가 없어 동기 경로만 구현한다.
func TestPutObjectChecksumUseChunkEncoding(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 30)
	httpsClient := policyHTTPSClient(s)
	configs := []struct {
		name     string
		request  aws.RequestChecksumCalculation
		response aws.ResponseChecksumValidation
	}{
		{"required-required", aws.RequestChecksumCalculationWhenRequired, aws.ResponseChecksumValidationWhenRequired},
		{"required-supported", aws.RequestChecksumCalculationWhenRequired, aws.ResponseChecksumValidationWhenSupported},
		{"supported-required", aws.RequestChecksumCalculationWhenSupported, aws.ResponseChecksumValidationWhenRequired},
		{"supported-supported", aws.RequestChecksumCalculationWhenSupported, aws.ResponseChecksumValidationWhenSupported},
	}
	algorithms := []types.ChecksumAlgorithm{types.ChecksumAlgorithmCrc32, types.ChecksumAlgorithmCrc32c, types.ChecksumAlgorithmSha1, types.ChecksumAlgorithmSha256}
	for _, config := range configs {
		config := config
		t.Run(config.name, func(t *testing.T) {
			for _, algorithm := range algorithms {
				algorithm := algorithm
				t.Run(string(algorithm), func(t *testing.T) {
					key := "TestPutObjectChecksumUseChunkEncoding/" + config.name + "/" + string(algorithm)
					body := []byte(key)
					input := &s3.PutObjectInput{
						Bucket:            aws.String(bucket),
						Key:               aws.String(key),
						Body:              bytes.NewReader(body),
						ChecksumAlgorithm: algorithm,
					}
					out, err := httpsClient.PutObject(context.Background(), input, func(options *s3.Options) {
						options.RequestChecksumCalculation = config.request
						options.ResponseChecksumValidation = config.response
					}, requireAwsChunked(t))
					if err != nil {
						t.Fatal(err)
					}
					want := checksumValue(algorithm, body)
					got := map[types.ChecksumAlgorithm]string{
						types.ChecksumAlgorithmCrc32:  aws.ToString(out.ChecksumCRC32),
						types.ChecksumAlgorithmCrc32c: aws.ToString(out.ChecksumCRC32C),
						types.ChecksumAlgorithmSha1:   aws.ToString(out.ChecksumSHA1),
						types.ChecksumAlgorithmSha256: aws.ToString(out.ChecksumSHA256),
					}[algorithm]
					if got != want {
						t.Fatalf("checksum=%q want=%q", got, want)
					}
				})
			}
		})
	}
}

// 잘못된 체크섬 값을 지정하여 오브젝트 업로드 시 BadDigest 실패 확인
func TestPutObjectChecksumFailure(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 33)
	algorithms := []types.ChecksumAlgorithm{types.ChecksumAlgorithmCrc32, types.ChecksumAlgorithmCrc32c, types.ChecksumAlgorithmSha1, types.ChecksumAlgorithmSha256}
	for _, algorithm := range algorithms {
		algorithm := algorithm
		t.Run(string(algorithm), func(t *testing.T) {
			key := "TestPutObjectChecksumFailure/" + string(algorithm)
			body := []byte(key)
			input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body), ChecksumAlgorithm: algorithm}
			setPutChecksum(input, algorithm, body, true)
			_, err := s.client.PutObject(context.Background(), input)
			assertS3Error(t, err, 400, "BadDigest")
		})
	}
}

// 일치하는 If-Match 조건으로 오브젝트 덮어쓰기 성공 확인
func TestPutObjectIfMatchGood(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 34), "TestPutObjectIfMatchGood"
	first := put(t, s, bucket, key, "old", nil)
	ctx := context.Background()
	input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte("new"))}
	input.IfMatch = first.ETag
	_, err := s.client.PutObject(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if got := read(t, s, bucket, key); got != "new" {
		t.Fatalf("body=%q want=%q", got, "new")
	}
}

// 일치하지 않는 If-Match 조건으로 오브젝트 덮어쓰기 시 412 실패 확인
func TestPutObjectIfMatchFailed(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 35), "TestPutObjectIfMatchFailed"
	put(t, s, bucket, key, "old", nil)
	ctx := context.Background()
	input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte("new"))}
	input.IfMatch = aws.String("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
	_, err := s.client.PutObject(ctx, input)
	assertS3Error(t, err, 412, "PreconditionFailed")
	if got := read(t, s, bucket, key); got != "old" {
		t.Fatalf("body=%q want=%q", got, "old")
	}
}

// 존재하지 않는 키에 If-None-Match: * 조건으로 업로드 성공 확인
func TestPutObjectIfNoneMatchGood(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 36)
	origKey := "TestPutObjectIfNoneMatchGood"
	put(t, s, bucket, origKey, "old", nil)
	ctx := context.Background()
	key := origKey + "-new"
	input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte("new"))}
	input.IfNoneMatch = aws.String("*")
	_, err := s.client.PutObject(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if got := read(t, s, bucket, key); got != "new" {
		t.Fatalf("body=%q want=%q", got, "new")
	}
}

// 이미 존재하는 키에 If-None-Match: * 조건으로 업로드 시 412 실패 확인
func TestPutObjectIfNoneMatchFailed(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 37), "TestPutObjectIfNoneMatchFailed"
	put(t, s, bucket, key, "old", nil)
	ctx := context.Background()
	input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte("new"))}
	input.IfNoneMatch = aws.String("*")
	_, err := s.client.PutObject(ctx, input)
	assertS3Error(t, err, 412, "PreconditionFailed")
	if got := read(t, s, bucket, key); got != "old" {
		t.Fatalf("body=%q want=%q", got, "old")
	}
}

// If-Match와 If-None-Match를 함께 지정하면 501로 거부되는지 확인
func TestPutObjectIfMatchAndIfNoneMatch(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 38), "TestPutObjectIfMatchAndIfNoneMatch"
	first := put(t, s, bucket, key, "old", nil)
	ctx := context.Background()
	input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte("new"))}
	input.IfMatch = first.ETag
	input.IfNoneMatch = aws.String("*")
	_, err := s.client.PutObject(ctx, input)
	assertS3Error(t, err, 501, "NotImplemented")
	if got := read(t, s, bucket, key); got != "old" {
		t.Fatalf("body=%q want=%q", got, "old")
	}
}

// 최대 길이(1024자)의 오브젝트 키로 업로드 성공 확인
func TestPutObjectKeyMaxLength(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 39)
	key := strings.Repeat("a", 1024)
	body := "test-max-length"
	out := put(t, s, bucket, key, body, nil)
	if aws.ToString(out.ETag) == "" || read(t, s, bucket, key) != body {
		t.Fatalf("key bytes=%d ETag=%q", len([]byte(key)), aws.ToString(out.ETag))
	}
}

// 최소 길이(1자)의 오브젝트 키로 업로드 성공 확인
func TestPutObjectKeyMinLength(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 40)
	key, body := "a", "test-min-length"
	out := put(t, s, bucket, key, body, nil)
	if aws.ToString(out.ETag) == "" || read(t, s, bucket, key) != body {
		t.Fatalf("key bytes=%d ETag=%q", len([]byte(key)), aws.ToString(out.ETag))
	}
}

// 최대 길이(1024바이트)를 초과하는 오브젝트 키로 업로드 실패 확인
func TestPutObjectKeyTooLong(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 41)
	key := strings.Repeat("a", 1025)
	_, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader([]byte("test-too-long")),
	})
	assertS3Error(t, err, 400, "KeyTooLongError")
}

// 특수문자로 시작하는 오브젝트 키로 업로드 성공 확인
func TestPutObjectKeySpecialCharactersAtStart(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 42)
	specialChars := []string{"!", "@", "#", "$", "%", "^", "&", "*", "(", ")", "-", "_", "+", "=", "[", "]", "{", "}", "|", "\\", ":", ";", "\"", "'", "<", ">", ",", ".", "?", "/", "~", "`"}
	for _, specialChar := range specialChars {
		remaining := 1024 - len(specialChar)
		key := specialChar + randomText(remaining)
		body := "test-body-" + specialChar
		if len(key) != 1024 {
			t.Fatalf("key length=%d want=1024 special=%q", len(key), specialChar)
		}
		out := put(t, s, bucket, key, body, nil)
		if aws.ToString(out.ETag) == "" || read(t, s, bucket, key) != body {
			t.Fatalf("special=%q ETag=%q", specialChar, aws.ToString(out.ETag))
		}
	}
}

// 특수문자로 끝나는 오브젝트 키로 업로드 성공 확인
func TestPutObjectKeySpecialCharactersAtEnd(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 43)
	specialChars := []string{"!", "@", "#", "$", "%", "^", "&", "*", "(", ")", "-", "_", "+", "=", "[", "]", "{", "}", "|", "\\", ":", ";", "\"", "'", "<", ">", ",", ".", "?", "/", "~", "`"}
	for _, specialChar := range specialChars {
		remaining := 1024 - len(specialChar)
		key := randomText(remaining) + specialChar
		body := "test-body-" + specialChar
		if len(key) != 1024 {
			t.Fatalf("key length=%d want=1024 special=%q", len(key), specialChar)
		}
		out := put(t, s, bucket, key, body, nil)
		if aws.ToString(out.ETag) == "" || read(t, s, bucket, key) != body {
			t.Fatalf("special=%q ETag=%q", specialChar, aws.ToString(out.ETag))
		}
	}
}

// 유니코드 문자를 포함한 오브젝트 키로 업로드 성공 확인
func TestPutObjectKeyUnicodeCharacters(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 44)
	for _, char := range []string{"한", "中", "日", "а", "α", "ع", "т", "ф"} {
		count := 200/len([]byte(char)) - 1
		key := strings.Repeat(char, count)
		body := "unicode-" + char
		out := put(t, s, bucket, key, body, nil)
		if aws.ToString(out.ETag) == "" || read(t, s, bucket, key) != body {
			t.Fatalf("key bytes=%d ETag=%q", len([]byte(key)), aws.ToString(out.ETag))
		}
	}
}

// 1024바이트를 초과하는 유니코드 키로 업로드 실패 확인
func TestPutObjectKeyUnicodeCharactersTooLong(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 45)
	for _, char := range []string{"한", "中", "日", "а", "α", "ع", "т", "ф"} {
		charBytes := len([]byte(char))
		key := strings.Repeat(char, 1024/charBytes+1)
		if len([]byte(key)) <= 1024 {
			t.Fatalf("key bytes=%d want >1024 char=%q", len([]byte(key)), char)
		}
		_, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{
			Bucket: aws.String(bucket),
			Key:    aws.String(key),
			Body:   bytes.NewReader([]byte("unicode-test-fail-" + char)),
		})
		assertS3Error(t, err, 400, "KeyTooLongError")
	}
}

// 앞뒤 공백문자를 포함한 오브젝트 키로 업로드 성공 확인
func TestPutObjectKeyWithLeadingAndTrailingSpaces(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 46)
	for _, n := range []int{1, 2, 3, 5} {
		key := strings.Repeat(" ", n) + strings.Repeat("a", 1024-2*n) + strings.Repeat(" ", n)
		body := fmt.Sprintf("space-%d", n)
		out := put(t, s, bucket, key, body, nil)
		if aws.ToString(out.ETag) == "" || read(t, s, bucket, key) != body {
			t.Fatalf("key bytes=%d ETag=%q", len([]byte(key)), aws.ToString(out.ETag))
		}
	}
}

// 연속된 슬래시를 포함한 오브젝트 키로 업로드 성공 확인
func TestPutObjectKeyWithConsecutiveSlashes(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 47)
	for _, key := range []string{"folder//double-slash", "folder///triple-slash", "//leading-double-slash", "trailing-double-slash//", "folder////multiple-slashes"} {
		body := "slash-" + strings.ReplaceAll(key, "/", "-")
		out := put(t, s, bucket, key, body, nil)
		if aws.ToString(out.ETag) == "" || read(t, s, bucket, key) != body {
			t.Fatalf("key bytes=%d ETag=%q", len([]byte(key)), aws.ToString(out.ETag))
		}
	}
}

// 다양한 경계 길이의 오브젝트 키로 업로드 성공 확인
func TestPutObjectKeyBoundaryLengths(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 48)
	for _, n := range []int{1023, 1024, 500, 100, 50} {
		key := strings.Repeat("a", n)
		body := fmt.Sprintf("boundary-%d", n)
		out := put(t, s, bucket, key, body, nil)
		if aws.ToString(out.ETag) == "" || read(t, s, bucket, key) != body {
			t.Fatalf("key bytes=%d ETag=%q", len([]byte(key)), aws.ToString(out.ETag))
		}
	}
}

// aws-chunked로 업로드하면 전송용 인코딩인 aws-chunked는 Content-Encoding에 저장되지 않는지 확인
func TestPutObjectAwsChunkedNotStored(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 50)
	key := "testPutObjectAwsChunkedNotStored"
	content := string(randomTextToLong(100))

	putObjectAwsChunked(t, s, bucket, key, content, "aws-chunked")

	// aws-chunked는 전송용 인코딩이므로 저장되지 않아야 한다
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil || head.ContentEncoding != nil {
		t.Fatalf("HeadObject ContentEncoding=%q err=%v", contentEncodingOf(head), err)
	}
	get, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	defer get.Body.Close()
	if get.ContentEncoding != nil {
		t.Fatalf("GetObject ContentEncoding=%q", aws.ToString(get.ContentEncoding))
	}
	if body, err := io.ReadAll(get.Body); err != nil || string(body) != content {
		t.Fatalf("body=%q err=%v", body, err)
	}
}

// aws-chunked,gzip으로 업로드하면 aws-chunked만 빠지고 gzip은 저장되는지 확인
func TestPutObjectAwsChunkedWithGzip(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 51)
	key := "testPutObjectAwsChunkedWithGzip"
	content := string(randomTextToLong(100))

	putObjectAwsChunked(t, s, bucket, key, content, "aws-chunked,gzip")

	// aws-chunked만 빠지고 gzip은 남아야 한다
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil || aws.ToString(head.ContentEncoding) != "gzip" {
		t.Fatalf("HeadObject ContentEncoding=%q err=%v", contentEncodingOf(head), err)
	}
	get, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	defer get.Body.Close()
	if aws.ToString(get.ContentEncoding) != "gzip" {
		t.Fatalf("GetObject ContentEncoding=%q", aws.ToString(get.ContentEncoding))
	}
	if body, err := io.ReadAll(get.Body); err != nil || string(body) != content {
		t.Fatalf("body=%q err=%v", body, err)
	}
}

// 본문을 서명하지 않는(UNSIGNED-PAYLOAD) PutObject에 Content-Encoding: aws-chunked를 실으면 거부되는지 확인
func TestPutObjectAwsChunkedUnsignedPayload(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 52)
	key := "testPutObjectAwsChunkedUnsignedPayload"
	content := randomTextToLong(100)

	// 실제 aws-chunked 본문이 아니므로 다른 인코딩과 함께 와도 거부된다
	for _, contentEncoding := range []string{"aws-chunked", "aws-chunked,gzip"} {
		_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(content),
			ContentEncoding: aws.String(contentEncoding)}, withUnsignedPayload)
		assertS3Error(t, err, 400, "InvalidArgument")
	}
}

// 본문을 서명한(SHA256) PutObject에 Content-Encoding: aws-chunked를 실으면 값이 그대로 저장되는지 확인
func TestPutObjectAwsChunkedSignedPayload(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket := s.bucket(t, 53)
	content := string(randomTextToLong(100))

	// 서명된 본문에서는 aws-chunked가 전송 인코딩으로 해석되지 않고 일반 값으로 저장된다
	for key, contentEncoding := range map[string]string{
		"testPutObjectAwsChunkedSignedPayload":     "aws-chunked",
		"testPutObjectAwsChunkedSignedPayloadGzip": "aws-chunked,gzip",
	} {
		if _, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte(content)),
			ContentEncoding: aws.String(contentEncoding)}, withSignedPayload); err != nil {
			t.Fatalf("PutObject %q: %v", contentEncoding, err)
		}
		head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err != nil || aws.ToString(head.ContentEncoding) != contentEncoding {
			t.Fatalf("HeadObject ContentEncoding=%q want=%q err=%v", contentEncodingOf(head), contentEncoding, err)
		}
		if body := read(t, s, bucket, key); body != content {
			t.Fatalf("body=%q want=%q", body, content)
		}
	}
}

// withUnsignedPayload는 요청을 x-amz-content-sha256: UNSIGNED-PAYLOAD로 서명하도록 SDK를 설정한다.
func withUnsignedPayload(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, v4.SwapComputePayloadSHA256ForUnsignedPayloadMiddleware)
}

// withSignedPayload는 본문 SHA256을 계산해 서명하도록 SDK를 설정한다.
// PutObject는 기본적으로 HTTPS에서 UNSIGNED-PAYLOAD를 쓰므로(dynamic payload signing) 계산 미들웨어로 되돌린다.
func withSignedPayload(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
		compute := &v4.ComputePayloadSHA256{}
		_, err := stack.Finalize.Swap(compute.ID(), compute)
		return err
	})
}

// contentEncodingOf는 HeadObject 실패 시(nil 응답)에도 안전하게 Content-Encoding을 꺼낸다.
func contentEncodingOf(head *s3.HeadObjectOutput) string {
	if head == nil {
		return ""
	}
	return aws.ToString(head.ContentEncoding)
}

const (
	awsChunkedStreamingPayload = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	awsChunkedChunkSize        = 64 * 1024
	awsChunkedEmptySHA256      = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)

// putObjectAwsChunked는 aws-chunked(STREAMING-AWS4-HMAC-SHA256-PAYLOAD)로 오브젝트를 업로드한다.
// aws-cli 2.x처럼 Content-Encoding에 aws-chunked가 붙은 요청을 재현한다.
// contentEncoding은 aws-chunked를 맨 앞에 둔 Content-Encoding 값이다 (예: "aws-chunked,gzip").
func putObjectAwsChunked(t *testing.T, s *suite, bucket, key, content, contentEncoding string) {
	t.Helper()
	region := s.cfg.Region
	if region == "" {
		region = "us-east-1"
	}
	data := []byte(content)
	objectURL := postBucketURL(s, bucket)
	if !strings.HasSuffix(objectURL, "/") {
		objectURL += "/"
	}
	objectURL += url.PathEscape(key)

	// 청크 서명이 seed 서명에 연결되므로 전체 본문 길이를 먼저 계산해 헤더에 싣는다
	var chunkSizes []int
	for offset := 0; offset < len(data); offset += awsChunkedChunkSize {
		chunkSizes = append(chunkSizes, min(awsChunkedChunkSize, len(data)-offset))
	}
	chunkSizes = append(chunkSizes, 0)
	totalLength := 0
	for _, size := range chunkSizes {
		totalLength += len(fmt.Sprintf("%x", size)) + len(";chunk-signature=") + 64 + 2 + size + 2
	}

	req, err := http.NewRequest(http.MethodPut, objectURL, nil)
	if err != nil {
		t.Fatalf("aws-chunked request: %v", err)
	}
	req.Header.Set("X-Amz-Content-Sha256", awsChunkedStreamingPayload)
	req.Header.Set("Content-Encoding", contentEncoding)
	req.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", len(data)))
	req.ContentLength = int64(totalLength)

	credVal, err := credentials.NewStaticCredentialsProvider(s.cfg.Main.AccessKey, s.cfg.Main.SecretKey, "").Retrieve(context.Background())
	if err != nil {
		t.Fatalf("aws-chunked credentials: %v", err)
	}
	now := time.Now().UTC()
	if err := v4.NewSigner().SignHTTP(context.Background(), credVal, req, awsChunkedStreamingPayload, "s3", region, now); err != nil {
		t.Fatalf("aws-chunked sign: %v", err)
	}
	authorization := req.Header.Get("Authorization")
	idx := strings.LastIndex(authorization, "Signature=")
	if idx < 0 {
		t.Fatalf("aws-chunked seed signature not found: %q", authorization)
	}
	previousSignature := authorization[idx+len("Signature="):]

	// 각 청크 서명은 직전 서명(첫 청크는 seed 서명)에 연결된다
	amzDate := now.Format("20060102T150405Z")
	date := now.Format("20060102")
	scope := date + "/" + region + "/s3/aws4_request"
	signingKey := hmacSHA256([]byte("AWS4"+s.cfg.Main.SecretKey), date)
	signingKey = hmacSHA256(signingKey, region)
	signingKey = hmacSHA256(signingKey, "s3")
	signingKey = hmacSHA256(signingKey, "aws4_request")

	var body bytes.Buffer
	offset := 0
	for _, size := range chunkSizes {
		chunk := data[offset : offset+size]
		offset += size
		stringToSign := "AWS4-HMAC-SHA256-PAYLOAD\n" + amzDate + "\n" + scope + "\n" + previousSignature + "\n" +
			awsChunkedEmptySHA256 + "\n" + hex.EncodeToString(sha256Sum(chunk))
		signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))
		fmt.Fprintf(&body, "%x;chunk-signature=%s\r\n", size, signature)
		body.Write(chunk)
		body.WriteString("\r\n")
		previousSignature = signature
	}
	if body.Len() != totalLength {
		t.Fatalf("aws-chunked length=%d want=%d", body.Len(), totalLength)
	}
	req.Body = io.NopCloser(bytes.NewReader(body.Bytes()))

	resp, err := insecureHTTPClient().Do(req)
	if err != nil {
		t.Fatalf("aws-chunked PutObject: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(resp.Body)
		t.Fatalf("aws-chunked PutObject: status=%d body=%s", resp.StatusCode, msg)
	}
}

func setPutChecksum(input *s3.PutObjectInput, algorithm types.ChecksumAlgorithm, body []byte, wrong bool) {
	valueBody := body
	if wrong {
		valueBody = append(append([]byte(nil), body...), []byte("-wrong")...)
	}
	value := checksumValue(algorithm, valueBody)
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

func checksumValue(algorithm types.ChecksumAlgorithm, body []byte) string {
	var sum []byte
	switch algorithm {
	case types.ChecksumAlgorithmCrc32:
		value := crc32.ChecksumIEEE(body)
		sum = []byte{byte(value >> 24), byte(value >> 16), byte(value >> 8), byte(value)}
	case types.ChecksumAlgorithmCrc32c:
		value := crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli))
		sum = []byte{byte(value >> 24), byte(value >> 16), byte(value >> 8), byte(value)}
	case types.ChecksumAlgorithmCrc64nvme:
		// CRC64NVME 다항식 0xAD93D23594C93659의 비트 반전값
		value := crc64.Checksum(body, crc64.MakeTable(0x9A6C9329AC4BC9B5))
		sum = []byte{byte(value >> 56), byte(value >> 48), byte(value >> 40), byte(value >> 32), byte(value >> 24), byte(value >> 16), byte(value >> 8), byte(value)}
	case types.ChecksumAlgorithmSha1:
		value := sha1.Sum(body)
		sum = value[:]
	case types.ChecksumAlgorithmSha256:
		value := sha256.Sum256(body)
		sum = value[:]
	}
	return base64.StdEncoding.EncodeToString(sum)
}

// md5Base64는 Content-MD5 헤더에 넣을 값을 돌려준다.
func md5Base64(content string) string {
	sum := md5.Sum([]byte(content))
	return base64.StdEncoding.EncodeToString(sum[:])
}

// Content-MD5 가 본문과 맞으면 저장된다
func TestPutObjectContentMd5(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	b, key := s.bucket(t, 54), "TestPutObjectContentMd5"
	_, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: strings.NewReader(key), ContentMD5: aws.String(md5Base64(key))})
	if err != nil {
		t.Fatal(err)
	}
	if got := read(t, s, b, key); got != key {
		t.Fatalf("body=%q want=%q", got, key)
	}
}

// 본문과 다른 MD5 를 주면 저장되지 않는다
func TestPutObjectContentMd5Mismatch(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	b, key := s.bucket(t, 55), "TestPutObjectContentMd5Mismatch"
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: strings.NewReader("content"), ContentMD5: aws.String(md5Base64("other"))})
	assertS3Error(t, err, 400, "BadDigest")
	_, err = s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	assertS3Error(t, err, 404, "NoSuchKey")
}

// base64 가 아니거나 길이가 MD5(16바이트)가 아닌 Content-MD5 는 거부된다
func TestPutObjectContentMd5Invalid(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	b, key := s.bucket(t, 56), "TestPutObjectContentMd5Invalid"
	for _, contentMD5 := range []string{"not-base64!!", "YWJj"} {
		_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: strings.NewReader("content"), ContentMD5: aws.String(contentMD5)})
		assertS3Error(t, err, 400, "InvalidDigest")
	}
	_, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	assertS3Error(t, err, 404, "NoSuchKey")
}

// 알 수 없는 스토리지 클래스는 거부된다
func TestPutObjectInvalidStorageClass(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	b, key := s.bucket(t, 58), "TestPutObjectInvalidStorageClass"
	_, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: strings.NewReader("content"), StorageClass: types.StorageClass("INVALID")})
	assertS3Error(t, err, 400, "InvalidStorageClass")
}

// Content-* 헤더를 주고 올리면 조회할 때 그대로 돌려준다
func TestPutObjectContentHeaders(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	b, key := s.bucket(t, 59), "TestPutObjectContentHeaders"
	contentType, disposition, encoding, language := "text/plain", `attachment; filename="a.txt"`, "gzip", "ko-KR"
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(b), Key: aws.String(key), Body: strings.NewReader("content"),
		ContentType: aws.String(contentType), ContentDisposition: aws.String(disposition), ContentEncoding: aws.String(encoding), ContentLanguage: aws.String(language),
	})
	if err != nil {
		t.Fatal(err)
	}
	check := func(name string, gotType, gotDisposition, gotEncoding, gotLanguage *string) {
		t.Helper()
		if aws.ToString(gotType) != contentType || aws.ToString(gotDisposition) != disposition || aws.ToString(gotEncoding) != encoding || aws.ToString(gotLanguage) != language {
			t.Fatalf("%s type=%q disposition=%q encoding=%q language=%q", name, aws.ToString(gotType), aws.ToString(gotDisposition), aws.ToString(gotEncoding), aws.ToString(gotLanguage))
		}
	}
	head := headObject(t, s.client, b, key)
	check("HeadObject", head.ContentType, head.ContentDisposition, head.ContentEncoding, head.ContentLanguage)
	got, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	got.Body.Close()
	check("GetObject", got.ContentType, got.ContentDisposition, got.ContentEncoding, got.ContentLanguage)

	// 주지 않은 헤더는 돌려주지 않는다
	// (Content-Type 기본값 binary/octet-stream 은 확인하지 않는다: go SDK 가 PutObject 에 항상 application/octet-stream 을 붙인다)
	put(t, s, b, key+"_default", "content", nil)
	head = headObject(t, s.client, b, key+"_default")
	if head.ContentDisposition != nil || head.ContentEncoding != nil || head.ContentLanguage != nil {
		t.Fatalf("default disposition=%v encoding=%v language=%v", head.ContentDisposition, head.ContentEncoding, head.ContentLanguage)
	}
}

// 웹사이트 리다이렉트 위치는 / 나 http://, https:// 로 시작해야 한다
func TestPutObjectWebsiteRedirectLocation(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	b, key := s.bucket(t, 60), "TestPutObjectWebsiteRedirectLocation"
	for index, location := range []string{"/other", "http://example.com/", "https://example.com/path"} {
		target := fmt.Sprintf("%s%d", key, index)
		_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(target), Body: strings.NewReader("content"), WebsiteRedirectLocation: aws.String(location)})
		if err != nil {
			t.Fatalf("PutObject location=%q: %v", location, err)
		}
		if head := headObject(t, s.client, b, target); aws.ToString(head.WebsiteRedirectLocation) != location {
			t.Fatalf("WebsiteRedirectLocation=%q want=%q", aws.ToString(head.WebsiteRedirectLocation), location)
		}
	}

	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: strings.NewReader("content"), WebsiteRedirectLocation: aws.String("other")})
	assertS3Error(t, err, 400, "InvalidRedirectLocation")
}

// 사용자 메타데이터는 합쳐서 2KB 까지
func TestPutObjectMetadataTooLarge(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	b, key := s.bucket(t, 61), "TestPutObjectMetadataTooLarge"
	value := strings.Repeat("v", 2000)
	put(t, s, b, key, "content", map[string]string{"key": value})
	if head := headObject(t, s.client, b, key); len(head.Metadata) != 1 || head.Metadata["key"] != value {
		t.Fatalf("metadata count=%d", len(head.Metadata))
	}

	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key + "_big"), Body: strings.NewReader("content"), Metadata: map[string]string{"key": strings.Repeat("v", 2100)}})
	assertS3Error(t, err, 400, "MetadataTooLarge")
}

// 알 수 없는 canned ACL 은 거부된다
func TestPutObjectInvalidAcl(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	b, key := s.bucket(t, 62), "TestPutObjectInvalidAcl"
	_, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: strings.NewReader("content"), ACL: types.ObjectCannedACL("invalid")})
	assertS3Error(t, err, 400, "InvalidArgument")
}

// 권한이 없는 사용자와 익명 사용자는 올릴 수 없다
func TestPutObjectAccessDenied(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	alt := altClientOrSkip(t, s)
	b, key := s.bucket(t, 63), "TestPutObjectAccessDenied"
	for _, other := range []*s3.Client{alt, anonymousClient(s)} {
		_, err := other.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: strings.NewReader("content")})
		assertS3Error(t, err, 403, "AccessDenied")
	}
	_, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	assertS3Error(t, err, 404, "NoSuchKey")
}

// 키의 대괄호를 인코딩하지 않고 보내도 올리고 읽고 지울 수 있다
// AWS SDK for .NET 3.x 는 '[' 와 ']' 를 그대로 보내고, 서명은 %5B, %5D 로 계산한다.
// 최신 SDK 는 인코딩해서 보내므로 직접 서명해 그대로 보낸다.
func TestPutObjectUnescapedBrackets(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	b, key, content := s.bucket(t, 64), "Transient/[NSCM]TestPutObjectUnescapedBrackets.xlsx", "content"
	credential := aws.Credentials{AccessKeyID: s.cfg.Main.AccessKey, SecretAccessKey: s.cfg.Main.SecretKey}
	send := func(method, body string) (int, []byte) {
		request, err := http.NewRequest(method, policyObjectURL(s, b, key), strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if raw := request.URL.RequestURI(); !strings.Contains(raw, "[NSCM]") {
			t.Fatalf("request target is encoded: %s", raw)
		}
		request.Header.Set("User-Agent", dotnetV3UserAgent)
		request.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
		if err := v4.NewSigner().SignHTTP(ctx, credential, request, "UNSIGNED-PAYLOAD", "s3", policyRegion(s), time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
		return sendPolicyRequest(t, request)
	}

	if status, body := send(http.MethodPut, content); status != 200 {
		t.Fatalf("PUT status=%d body=%s", status, body)
	}
	assertObjectBody(t, s, b, key, content)
	if status, body := send(http.MethodGet, ""); status != 200 || string(body) != content {
		t.Fatalf("GET status=%d body=%s", status, body)
	}
	if status, body := send(http.MethodDelete, ""); status != 204 {
		t.Fatalf("DELETE status=%d body=%s", status, body)
	}
	_, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	assertS3Error(t, err, 404, "NoSuchKey")
}

const dotnetV3UserAgent = "aws-sdk-dotnet-coreclr/3.7.7.14 aws-sdk-dotnet-core/3.7.100.14 .NET_Core/8.0.10"
