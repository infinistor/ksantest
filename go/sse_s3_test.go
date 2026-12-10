package s3tests

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const ssePartSize = 5 * 1024 * 1024

// 1Byte 오브젝트를 SSE-S3 설정하여 업/다운로드가 올바르게 동작하는지 확인
func TestSseS3EncryptedTransfer1b(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 1)
	body := randomTextToLong(1)
	if _, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("test"), Body: bytes.NewReader(body), ServerSideEncryption: types.ServerSideEncryptionAes256}); err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, "test", body, true)
}

// 1KB 오브젝트를 SSE-S3 설정하여 업/다운로드가 올바르게 동작하는지 확인
func TestSseS3EncryptedTransfer1kb(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 2)
	body := randomTextToLong(1024)
	if _, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("test"), Body: bytes.NewReader(body), ServerSideEncryption: types.ServerSideEncryptionAes256}); err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, "test", body, true)
}

// 1MB 오브젝트를 SSE-S3 설정하여 업/다운로드가 올바르게 동작하는지 확인
func TestSseS3EncryptedTransfer1MB(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 3)
	body := randomTextToLong(1024 * 1024)
	if _, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("test"), Body: bytes.NewReader(body), ServerSideEncryption: types.ServerSideEncryptionAes256}); err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, "test", body, true)
}

// 13Byte 오브젝트를 SSE-S3 설정하여 업/다운로드가 올바르게 동작하는지 확인
func TestSseS3EncryptedTransfer13b(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 4)
	body := randomTextToLong(13)
	if _, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("test"), Body: bytes.NewReader(body), ServerSideEncryption: types.ServerSideEncryptionAes256}); err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, "test", body, true)
}

// SSE-S3 설정하여 업로드한 오브젝트의 헤더정보읽기가 가능한지 확인
func TestSseS3EncryptionMethodHead(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 5)
	body := randomTextToLong(1000)
	_, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("obj"), Body: bytes.NewReader(body), Metadata: map[string]string{"foo": "bar"}, ServerSideEncryption: types.ServerSideEncryptionAes256})
	if err != nil {
		t.Fatal(err)
	}
	head, err := s.client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String("obj")})
	if err != nil {
		t.Fatal(err)
	}
	if head.Metadata["foo"] != "bar" || head.ServerSideEncryption != types.ServerSideEncryptionAes256 {
		t.Fatalf("HeadObject metadata=%v encryption=%q", head.Metadata, head.ServerSideEncryption)
	}
}

// 멀티파트업로드를 SSE-S3 설정하여 업로드 가능 확인
func TestSseS3EncryptionMultipartUpload(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 6)
	body := randomTextToLong(50 * 1024 * 1024)
	completeMultipart(t, s.client, bucket, "multipartEnc", body, true, map[string]string{"foo": "bar"})
	head, err := s.client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String("multipartEnc")})
	if err != nil {
		t.Fatal(err)
	}
	if head.ContentLength == nil || *head.ContentLength != int64(len(body)) || head.ContentType == nil || *head.ContentType != "text/plain" || head.Metadata["foo"] != "bar" || head.ServerSideEncryption != types.ServerSideEncryptionAes256 {
		t.Fatalf("multipart head=%#v", head)
	}
	assertObjectRanges(t, s.client, bucket, "multipartEnc", body, []int{1024 * 1024, 10 * 1024 * 1024})
}

// 버킷의 SSE-S3 설정 확인
func TestGetBucketEncryption(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 7)
	out, err := s.client.GetBucketEncryption(context.Background(), &s3.GetBucketEncryptionInput{Bucket: aws.String(bucket)})
	if s.cfg.Endpoint() == "" {
		if err != nil {
			t.Fatal(err)
		}
		assertAESRule(t, out.ServerSideEncryptionConfiguration)
		return
	}
	if err == nil {
		t.Fatalf("GetBucketEncryption unexpectedly succeeded: %#v", out)
	}
}

// 버킷의 SSE-S3 설정이 가능한지 확인
func TestPutBucketEncryption(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 8)
	putAESBucketEncryption(t, s.client, bucket)
}

// 버킷의 SSE-S3 설정 삭제가 가능한지 확인
func TestDeleteBucketEncryption(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 9)
	putAESBucketEncryption(t, s.client, bucket)
	getAndAssertAESBucketEncryption(t, s.client, bucket)
	if _, err := s.client.DeleteBucketEncryption(context.Background(), &s3.DeleteBucketEncryptionInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	out, err := s.client.GetBucketEncryption(context.Background(), &s3.GetBucketEncryptionInput{Bucket: aws.String(bucket)})
	if s.cfg.Endpoint() == "" {
		if err != nil {
			t.Fatal(err)
		}
		assertAESRule(t, out.ServerSideEncryptionConfiguration)
	} else if err == nil {
		t.Fatalf("bucket encryption remains after delete: %#v", out)
	}
}

// 버킷의 SSE-S3 설정이 오브젝트에 반영되는지 확인
func TestPutBucketEncryptionAndObjectSetCheck(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 10)
	putAESBucketEncryption(t, s.client, bucket)
	getAndAssertAESBucketEncryption(t, s.client, bucket)
	for _, key := range []string{"for/bar", "test/"} {
		put(t, s, bucket, key, key, nil)
		head, err := s.client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err != nil || head.ServerSideEncryption != types.ServerSideEncryptionAes256 {
			t.Fatalf("HeadObject(%q) encryption=%q err=%v", key, head.ServerSideEncryption, err)
		}
	}
}

// 버킷에 SSE-S3 설정하여 업로드한 1kb 오브젝트를 복사 가능한지 확인
func TestCopyObjectEncryption1kb(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 11)
	putAESBucketEncryption(t, s.client, bucket)
	body := randomTextToLong(1024)
	_, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("bar"), Body: bytes.NewReader(body)})
	if err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, "bar", body, true)
	if _, err := s.client.CopyObject(context.Background(), &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String("foo"), CopySource: aws.String(bucket + "/bar")}); err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, "foo", body, true)
}

// 버킷에 SSE-S3 설정하여 업로드한 256kb 오브젝트를 복사 가능한지 확인
func TestCopyObjectEncryption256kb(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 12)
	putAESBucketEncryption(t, s.client, bucket)
	body := randomTextToLong(256 * 1024)
	_, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("bar"), Body: bytes.NewReader(body)})
	if err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, "bar", body, true)
	if _, err := s.client.CopyObject(context.Background(), &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String("foo"), CopySource: aws.String(bucket + "/bar")}); err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, "foo", body, true)
}

// 버킷에 SSE-S3 설정하여 업로드한 1mb 오브젝트를 복사 가능한지 확인
func TestCopyObjectEncryption1mb(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 13)
	putAESBucketEncryption(t, s.client, bucket)
	body := randomTextToLong(1024 * 1024)
	_, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("bar"), Body: bytes.NewReader(body)})
	if err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, "bar", body, true)
	if _, err := s.client.CopyObject(context.Background(), &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String("foo"), CopySource: aws.String(bucket + "/bar")}); err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, "foo", body, true)
}

// [버킷에 SSE-S3 설정] 업로드, 다운로드 성공 확인
func TestSseS3BucketPutGet(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 14)
	putAESBucketEncryption(t, s.client, bucket)
	getAndAssertAESBucketEncryption(t, s.client, bucket)
	body := randomTextToLong(1000)
	putBytes(t, s.client, bucket, "bar", body)
	assertSSEObject(t, s, bucket, "bar", body, true)
}

// [버킷에 SSE-S3 설정, UseChunkEncoding = true] aws-chunked 로 업로드, 다운로드 성공 확인
// HTTPS + 체크섬 트레일러로 aws-chunked 전송을 만들고, 실제로 그렇게 나갔는지 확인한다.
func TestSseS3BucketPutGetUseChunkEncoding(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 15)
	putAESBucketEncryption(t, s.client, bucket)
	getAndAssertAESBucketEncryption(t, s.client, bucket)
	body := randomTextToLong(1000)
	key := "TestSseS3BucketPutGetUseChunkEncoding"
	if _, err := policyHTTPSClient(s).PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body)}, withChunkEncoding, requireAwsChunked(t)); err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, key, body, true)
}

// [버킷에 SSE-S3 설정]PresignedURL로 오브젝트 업로드, 다운로드 성공 확인
func TestSseS3BucketPresignedUrlPutGet(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 17)
	putAESBucketEncryption(t, s.client, bucket)
	getAndAssertAESBucketEncryption(t, s.client, bucket)
	presign := s3.NewPresignClient(s.client)
	body := []byte("foo")
	putURL, err := presign.PresignPutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("foo")})
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequest(http.MethodPut, putURL.URL, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for name, values := range putURL.SignedHeader {
		if strings.EqualFold(name, "Host") {
			request.Host = values[0]
		} else {
			request.Header[name] = append([]string(nil), values...)
		}
	}
	response, err := insecureHTTPClient().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("presigned PUT status=%d", response.StatusCode)
	}
	getURL, err := presign.PresignGetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("foo")})
	if err != nil {
		t.Fatal(err)
	}
	response, err = insecureHTTPClient().Get(getURL.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	got, readErr := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusOK || readErr != nil || !bytes.Equal(got, body) {
		t.Fatalf("presigned GET status=%d body=%q err=%v", response.StatusCode, got, readErr)
	}
}

// [PresignedURL, SignatureV4] SSE-S3 설정 버킷에 업로드, 다운로드 성공 확인
// aws-sdk-go-v2의 presign은 항상 SigV4를 사용하므로 V4 변형은 기본 presign 동작과 동일하다.
// (java testSseS3BucketPresignedUrlPutGetV4 대응)
func TestSseS3BucketPresignedUrlPutGetV4(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 18)
	putAESBucketEncryption(t, s.client, bucket)
	getAndAssertAESBucketEncryption(t, s.client, bucket)
	presign := s3.NewPresignClient(s.client)
	body := []byte("foo")
	putURL, err := presign.PresignPutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("foo")})
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequest(http.MethodPut, putURL.URL, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for name, values := range putURL.SignedHeader {
		if strings.EqualFold(name, "Host") {
			request.Host = values[0]
		} else {
			request.Header[name] = append([]string(nil), values...)
		}
	}
	response, err := insecureHTTPClient().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("presigned PUT status=%d", response.StatusCode)
	}
	getURL, err := presign.PresignGetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("foo")})
	if err != nil {
		t.Fatal(err)
	}
	response, err = insecureHTTPClient().Get(getURL.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	got, readErr := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusOK || readErr != nil || !bytes.Equal(got, body) {
		t.Fatalf("presigned GET status=%d body=%q err=%v", response.StatusCode, got, readErr)
	}
}

// [버킷에 SSE-S3 설정, UseChunkEncoding = false] aws-chunked 없이 업로드, 다운로드 성공 확인
// 체크섬 계산을 WhenRequired 로 두어 Java chunkedEncodingEnabled(false) 와 같은 단일 PUT 으로 보낸다.
func TestSseS3BucketPutGetNotChunkEncoding(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 16)
	putAESBucketEncryption(t, s.client, bucket)
	getAndAssertAESBucketEncryption(t, s.client, bucket)
	body := randomTextToLong(1000)
	key := "TestSseS3BucketPutGetNotChunkEncoding"
	if _, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body)}, withoutChunkEncoding); err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, key, body, true)
}

// SSE-S3설정한 오브젝트를 여러번 반복하여 다운로드 성공 확인
func TestSseS3GetObjectMany(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 19)
	putAESBucketEncryption(t, s.client, bucket)
	body := randomTextToLong(15 * 1024 * 1024)
	putBytes(t, s.client, bucket, "foo", body)
	for i := 0; i < 50; i++ {
		assertSSEObject(t, s, bucket, "foo", body, true)
	}
}

// SSE-S3설정한 오브젝트를 여러번 반복하여 Range 다운로드 성공 확인
func TestSseS3RangeObjectMany(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 20)
	putAESBucketEncryption(t, s.client, bucket)
	body := randomTextToLong(15 * 1024 * 1024)
	putBytes(t, s.client, bucket, "foo", body)
	for i := 0; i < 100; i++ {
		length := 1 + (i*7919)%65536
		start := (i * 104729) % (len(body) - length)
		assertRange(t, s.client, bucket, "foo", body, start, start+length-1)
	}
}

// SSE-S3 설정하여 멀티파트로 업로드한 오브젝트를 multi copy 로 복사 가능한지 확인
func TestSseS3EncryptionMultipartCopyPartUpload(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 21)
	body := randomTextToLong(50 * 1024 * 1024)
	completeMultipart(t, s.client, bucket, "multipartEnc", body, true, map[string]string{"foo": "bar"})
	copyMultipart(t, s.client, bucket, "multipartEnc", "multipartEncCopy", len(body), map[string]string{"foo": "bar"})
	assertObjectRanges(t, s.client, bucket, "multipartEncCopy", body, []int{1024 * 1024})
}

// SSE-S3 설정하여 Multipart와 Copy Part를 모두 사용하여 오브젝트가 업로드 가능한지 확인
func TestSseS3EncryptionMultipartCopyMany(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 22)
	body := randomTextToLong(10 * 1024 * 1024)
	completeMultipart(t, s.client, bucket, "multipartEnc", body, true, nil)
	first := append(append([]byte(nil), body...), body...)
	copyThenUpload(t, s.client, bucket, "multipartEnc", "my_multipart1", len(body), body)
	assertObjectRanges(t, s.client, bucket, "my_multipart1", first, []int{1024 * 1024})
	second := append(append([]byte(nil), first...), body...)
	copyThenUpload(t, s.client, bucket, "my_multipart1", "my_multipart2", len(first), body)
	assertObjectRanges(t, s.client, bucket, "my_multipart2", second, []int{1024 * 1024})
}

// sse-s3설정은 소급적용 되지 않음을 확인
func TestSseS3NotRetroactive(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 23)
	plain := randomTextToLong(1000)
	putBytes(t, s.client, bucket, "put", plain)
	if _, err := s.client.CopyObject(context.Background(), &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String("copy"), CopySource: aws.String(bucket + "/put")}); err != nil {
		t.Fatal(err)
	}
	multiBody := randomTextToLong(ssePartSize)
	completeMultipart(t, s.client, bucket, "multi", multiBody, false, nil)
	putAESBucketEncryption(t, s.client, bucket)
	assertObjectBytes(t, s.client, bucket, "put", plain)
	assertObjectBytes(t, s.client, bucket, "copy", plain)
	assertObjectBytes(t, s.client, bucket, "multi", multiBody)
	encrypted := randomTextToLong(1000)
	putBytes(t, s.client, bucket, "put2", encrypted)
	if _, err := s.client.CopyObject(context.Background(), &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String("copy2"), CopySource: aws.String(bucket + "/put2")}); err != nil {
		t.Fatal(err)
	}
	multipartBody := randomTextToLong(ssePartSize)
	completeMultipart(t, s.client, bucket, "multi2", multipartBody, false, nil)
	if _, err := s.client.DeleteBucketEncryption(context.Background(), &s3.DeleteBucketEncryptionInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, "put2", encrypted, true)
	assertSSEObject(t, s, bucket, "copy2", encrypted, true)
	assertSSEObject(t, s, bucket, "multi2", multipartBody, true)
}

// SSE-S3로 업로드한 오브젝트를 멀티파트 업로드로 덮어쓰기 성공 확인
func TestSseS3MultipartUploadOverwriteExistingObject(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 24)
	key := "TestSseS3MultipartUploadOverwriteExistingObject"
	putAESBucketEncryption(t, s.client, bucket)
	partBody := randomTextToLong(5 * 1024 * 1024)
	putBytes(t, s.client, bucket, key, partBody)
	created, err := s.client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	parts := make([]types.CompletedPart, 0, 2)
	var want []byte
	for number := int32(1); number <= 2; number++ {
		out, err := s.client.UploadPart(context.Background(), &s3.UploadPartInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId, PartNumber: aws.Int32(number), Body: bytes.NewReader(partBody)})
		if err != nil {
			t.Fatal(err)
		}
		parts = append(parts, types.CompletedPart{ETag: out.ETag, PartNumber: aws.Int32(number)})
		want = append(want, partBody...)
	}
	if _, err := s.client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}}); err != nil {
		t.Fatal(err)
	}
	assertSSEObject(t, s, bucket, key, want, true)
}

// SSE-S3 멀티파트로 업로드된 오브젝트를 putObject로 덮어쓴 뒤 파일이 정상인지 확인
func TestSseS3PutObjectOverwriteMultipartUpload(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 25)
	key := "TestSseS3PutObjectOverwriteMultipartUpload"
	putAESBucketEncryption(t, s.client, bucket)
	completeMultipart(t, s.client, bucket, key, randomTextToLong(10*1024*1024), false, nil)
	content := randomTextToLong(1 * 1024 * 1024)
	putBytes(t, s.client, bucket, key, content)
	head, err := s.client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil || aws.ToInt64(head.ContentLength) != int64(len(content)) || head.ServerSideEncryption != types.ServerSideEncryptionAes256 {
		t.Fatalf("HeadObject length=%d encryption=%q err=%v", aws.ToInt64(head.ContentLength), head.ServerSideEncryption, err)
	}
	assertSSEObject(t, s, bucket, key, content, true)
	assertObjectRanges(t, s.client, bucket, key, content, []int{1024})
}

func aesBucketConfiguration() *types.ServerSideEncryptionConfiguration {
	return &types.ServerSideEncryptionConfiguration{Rules: []types.ServerSideEncryptionRule{{ApplyServerSideEncryptionByDefault: &types.ServerSideEncryptionByDefault{SSEAlgorithm: types.ServerSideEncryptionAes256}, BucketKeyEnabled: aws.Bool(false)}}}
}

func putAESBucketEncryption(t *testing.T, client *s3.Client, bucket string) {
	t.Helper()
	_, err := client.PutBucketEncryption(context.Background(), &s3.PutBucketEncryptionInput{Bucket: aws.String(bucket), ServerSideEncryptionConfiguration: aesBucketConfiguration()})
	if err != nil {
		t.Fatal(err)
	}
}

func getAndAssertAESBucketEncryption(t *testing.T, client *s3.Client, bucket string) {
	t.Helper()
	out, err := client.GetBucketEncryption(context.Background(), &s3.GetBucketEncryptionInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	assertAESRule(t, out.ServerSideEncryptionConfiguration)
}

func assertAESRule(t *testing.T, configuration *types.ServerSideEncryptionConfiguration) {
	t.Helper()
	if configuration == nil || len(configuration.Rules) != 1 || configuration.Rules[0].ApplyServerSideEncryptionByDefault == nil || configuration.Rules[0].ApplyServerSideEncryptionByDefault.SSEAlgorithm != types.ServerSideEncryptionAes256 {
		t.Fatalf("encryption configuration=%#v", configuration)
	}
}

func putBytes(t *testing.T, client *s3.Client, bucket, key string, body []byte) {
	t.Helper()
	if _, err := client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body)}); err != nil {
		t.Fatal(err)
	}
}

func assertSSEObject(t *testing.T, s *suite, bucket, key string, want []byte, encrypted bool) {
	t.Helper()
	out, err := s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	got, err := io.ReadAll(out.Body)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("GetObject(%q) size=%d err=%v, want size=%d", key, len(got), err, len(want))
	}
	if encrypted != (out.ServerSideEncryption == types.ServerSideEncryptionAes256) {
		t.Fatalf("GetObject(%q) encryption=%q, want encrypted=%v", key, out.ServerSideEncryption, encrypted)
	}
}

func assertObjectBytes(t *testing.T, client *s3.Client, bucket, key string, want []byte) {
	t.Helper()
	out, err := client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	got, err := io.ReadAll(out.Body)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("GetObject(%q) size=%d err=%v, want size=%d", key, len(got), err, len(want))
	}
}

func completeMultipart(t *testing.T, client *s3.Client, bucket, key string, body []byte, explicitSSE bool, metadata map[string]string) {
	t.Helper()
	input := &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), ContentType: aws.String("text/plain"), Metadata: metadata}
	if explicitSSE {
		input.ServerSideEncryption = types.ServerSideEncryptionAes256
	}
	created, err := client.CreateMultipartUpload(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	parts := uploadByteParts(t, client, bucket, key, aws.ToString(created.UploadId), body, 1)
	_, err = client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	if err != nil {
		t.Fatal(err)
	}
}

func uploadByteParts(t *testing.T, client *s3.Client, bucket, key, uploadID string, body []byte, firstPart int32) []types.CompletedPart {
	t.Helper()
	parts := make([]types.CompletedPart, 0, (len(body)+ssePartSize-1)/ssePartSize)
	partNumber := firstPart
	for start := 0; start < len(body); start += ssePartSize {
		end := min(start+ssePartSize, len(body))
		out, err := client.UploadPart(context.Background(), &s3.UploadPartInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: aws.String(uploadID), PartNumber: aws.Int32(partNumber), Body: bytes.NewReader(body[start:end])})
		if err != nil {
			t.Fatal(err)
		}
		parts = append(parts, types.CompletedPart{ETag: out.ETag, PartNumber: aws.Int32(partNumber)})
		partNumber++
	}
	return parts
}

func copyMultipart(t *testing.T, client *s3.Client, bucket, sourceKey, targetKey string, size int, metadata map[string]string) {
	t.Helper()
	created, err := client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(targetKey), Metadata: metadata})
	if err != nil {
		t.Fatal(err)
	}
	parts := copyByteParts(t, client, bucket, sourceKey, targetKey, aws.ToString(created.UploadId), size)
	_, err = client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(targetKey), UploadId: created.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	if err != nil {
		t.Fatal(err)
	}
}

func copyThenUpload(t *testing.T, client *s3.Client, bucket, sourceKey, targetKey string, sourceSize int, appended []byte) {
	t.Helper()
	created, err := client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(targetKey)})
	if err != nil {
		t.Fatal(err)
	}
	uploadID := aws.ToString(created.UploadId)
	parts := copyByteParts(t, client, bucket, sourceKey, targetKey, uploadID, sourceSize)
	parts = append(parts, uploadByteParts(t, client, bucket, targetKey, uploadID, appended, int32(len(parts)+1))...)
	_, err = client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(targetKey), UploadId: created.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	if err != nil {
		t.Fatal(err)
	}
}

func copyByteParts(t *testing.T, client *s3.Client, bucket, sourceKey, targetKey, uploadID string, size int) []types.CompletedPart {
	t.Helper()
	parts := make([]types.CompletedPart, 0, (size+ssePartSize-1)/ssePartSize)
	partNumber := int32(1)
	for start := 0; start < size; start += ssePartSize {
		end := min(start+ssePartSize, size) - 1
		out, err := client.UploadPartCopy(context.Background(), &s3.UploadPartCopyInput{Bucket: aws.String(bucket), Key: aws.String(targetKey), UploadId: aws.String(uploadID), PartNumber: aws.Int32(partNumber), CopySource: aws.String(bucket + "/" + sourceKey), CopySourceRange: aws.String(fmt.Sprintf("bytes=%d-%d", start, end))})
		if err != nil {
			t.Fatal(err)
		}
		if out.CopyPartResult == nil || out.CopyPartResult.ETag == nil {
			t.Fatalf("UploadPartCopy part %d returned no ETag", partNumber)
		}
		parts = append(parts, types.CompletedPart{ETag: out.CopyPartResult.ETag, PartNumber: aws.Int32(partNumber)})
		partNumber++
	}
	return parts
}

func assertObjectRanges(t *testing.T, client *s3.Client, bucket, key string, body []byte, steps []int) {
	t.Helper()
	for _, step := range steps {
		for start := 0; start < len(body); start += step {
			end := min(start+step, len(body)) - 1
			assertRange(t, client, bucket, key, body, start, end)
		}
	}
}

func assertRange(t *testing.T, client *s3.Client, bucket, key string, body []byte, start, end int) {
	t.Helper()
	out, err := client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Range: aws.String(fmt.Sprintf("bytes=%d-%d", start, end))})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	got, err := io.ReadAll(out.Body)
	if err != nil || !bytes.Equal(got, body[start:end+1]) {
		t.Fatalf("range %d-%d size=%d err=%v", start, end, len(got), err)
	}
}

func sseEncryptionRule(algorithm types.ServerSideEncryption) types.ServerSideEncryptionRule {
	return types.ServerSideEncryptionRule{ApplyServerSideEncryptionByDefault: &types.ServerSideEncryptionByDefault{SSEAlgorithm: algorithm}}
}

func putEncryptionRules(client *s3.Client, bucket string, rules ...types.ServerSideEncryptionRule) (*s3.PutBucketEncryptionOutput, error) {
	if rules == nil {
		rules = []types.ServerSideEncryptionRule{}
	}
	return client.PutBucketEncryption(context.Background(), &s3.PutBucketEncryptionInput{Bucket: aws.String(bucket), ServerSideEncryptionConfiguration: &types.ServerSideEncryptionConfiguration{Rules: rules}})
}

// 잘못된 버킷 암호화 설정은 거부된다
func TestPutBucketEncryptionInvalid(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 26)
	aes := sseEncryptionRule(types.ServerSideEncryptionAes256)
	invalidRules := [][]types.ServerSideEncryptionRule{
		{sseEncryptionRule(types.ServerSideEncryption("INVALID"))}, // 없는 알고리즘
		{},         // 규칙 없음
		{aes, aes}, // 규칙은 하나만
	}
	for _, rules := range invalidRules {
		_, err := putEncryptionRules(s.client, bucket, rules...)
		assertS3Error(t, err, 400, "MalformedXML")
	}
	// AES256 에는 KMS 키를 지정할 수 없다
	rule := sseEncryptionRule(types.ServerSideEncryptionAes256)
	rule.ApplyServerSideEncryptionByDefault.KMSMasterKeyID = aws.String("key-id")
	_, err := putEncryptionRules(s.client, bucket, rule)
	assertS3Error(t, err, 400, "InvalidArgument")
}

// 버킷 암호화 설정의 BucketKeyEnabled 가 유지된다
func TestPutBucketEncryptionBucketKey(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 27)
	rule := sseEncryptionRule(types.ServerSideEncryptionAes256)
	rule.BucketKeyEnabled = aws.Bool(true)
	if _, err := putEncryptionRules(s.client, bucket, rule); err != nil {
		t.Fatal(err)
	}
	out, err := s.client.GetBucketEncryption(context.Background(), &s3.GetBucketEncryptionInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	assertAESRule(t, out.ServerSideEncryptionConfiguration)
	if !aws.ToBool(out.ServerSideEncryptionConfiguration.Rules[0].BucketKeyEnabled) {
		t.Fatalf("BucketKeyEnabled = %v, want true", out.ServerSideEncryptionConfiguration.Rules[0].BucketKeyEnabled)
	}
}

// 암호화 설정이 없어도 삭제는 성공한다
func TestDeleteBucketEncryptionTwice(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 28)
	rule := sseEncryptionRule(types.ServerSideEncryptionAes256)
	rule.BucketKeyEnabled = aws.Bool(true)
	if _, err := putEncryptionRules(s.client, bucket, rule); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		out, err := s.client.DeleteBucketEncryption(context.Background(), &s3.DeleteBucketEncryptionInput{Bucket: aws.String(bucket)})
		if err != nil {
			t.Fatal(err)
		}
		if status := responseStatus(t, out.ResultMetadata); status != 204 {
			t.Fatalf("HTTP status = %d, want 204", status)
		}
	}
}

// 다른 사용자는 버킷 암호화 설정을 조회·설정·삭제할 수 없다
func TestBucketEncryptionAccessDenied(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	alt := altClientOrSkip(t, s)
	bucket := s.bucket(t, 29)
	_, err := alt.GetBucketEncryption(context.Background(), &s3.GetBucketEncryptionInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 403, "AccessDenied")
	_, err = putEncryptionRules(alt, bucket, sseEncryptionRule(types.ServerSideEncryptionAes256))
	assertS3Error(t, err, 403, "AccessDenied")
	_, err = alt.DeleteBucketEncryption(context.Background(), &s3.DeleteBucketEncryptionInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 403, "AccessDenied")
}

// 없는 버킷의 암호화 설정 조회·설정·삭제는 실패한다
func TestBucketEncryptionBucketNotExist(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucketNameOnly(30)
	_, err := s.client.GetBucketEncryption(context.Background(), &s3.GetBucketEncryptionInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucket")
	_, err = putEncryptionRules(s.client, bucket, sseEncryptionRule(types.ServerSideEncryptionAes256))
	assertS3Error(t, err, 404, "NoSuchBucket")
	_, err = s.client.DeleteBucketEncryption(context.Background(), &s3.DeleteBucketEncryptionInput{Bucket: aws.String(bucket)})
	assertS3Error(t, err, 404, "NoSuchBucket")
}

// 없는 암호화 알고리즘으로는 오브젝트를 만들 수 없다
func TestSseS3InvalidAlgorithm(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestSseS3InvalidAlgorithm"
	bucket := s.bucket(t, 31)
	invalid := types.ServerSideEncryption("INVALID")
	put(t, s, bucket, "source", "content", nil)

	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader("content"), ServerSideEncryption: invalid})
	assertS3Error(t, err, 400, "InvalidArgument")
	_, err = s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), ServerSideEncryption: invalid})
	assertS3Error(t, err, 400, "InvalidArgument")
	_, err = s.client.CopyObject(ctx, &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), CopySource: aws.String(bucket + "/source"), ServerSideEncryption: invalid})
	assertS3Error(t, err, 400, "InvalidArgument")
	_, err = s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	assertS3Status(t, err, 404)
}
