package s3tests

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// 버킷에 존재하지 않는 오브젝트 다운로드를 할 경우 실패 확인
func TestObjectReadNotExist(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	_, err := s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(s.bucket(t, 1)), Key: aws.String("TestObjectReadNotExist")})
	assertS3Error(t, err, 404, "NoSuchKey")
}

// 존재하는 오브젝트 이름과 ETag 값으로 오브젝트를 가져오는지 확인
func TestGetObjectIfMatchGood(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 2), "TestGetObjectIfMatchGood"
	created := put(t, s, bucket, key, "bar", nil)
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfMatch = created.ETag
	out, err := s.client.GetObject(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	if err != nil || string(body) != "bar" {
		t.Fatalf("body=%q err=%v", body, err)
	}
}

// 오브젝트와 일치하지 않는 ETag 값을 설정하여 오브젝트 조회 실패 확인
func TestGetObjectIfMatchFailed(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 3), "TestGetObjectIfMatchFailed"
	put(t, s, bucket, key, "bar", nil)
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfMatch = aws.String("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
	_, err := s.client.GetObject(context.Background(), input)
	assertS3Error(t, err, 412, "PreconditionFailed")
}

// 오브젝트와 일치하는 ETag 값을 IfsNoneMatch에 설정하여 오브젝트 조회 실패
func TestGetObjectIfNoneMatchGood(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 4), "TestGetObjectIfNoneMatchGood"
	created := put(t, s, bucket, key, "bar", nil)
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfNoneMatch = created.ETag
	_, err := s.client.GetObject(context.Background(), input)
	assertHTTPError(t, err, 304)
}

// 오브젝트와 일치하지 않는 ETag 값을 IfsNoneMatch에 설정하여 오브젝트 조회 성공
func TestGetObjectIfNoneMatchFailed(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 5), "TestGetObjectIfNoneMatchFailed"
	put(t, s, bucket, key, "bar", nil)
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfNoneMatch = aws.String("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
	out, err := s.client.GetObject(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	if err != nil || string(body) != "bar" {
		t.Fatalf("body=%q err=%v", body, err)
	}
}

// [지정일을 오브젝트 업로드 시간 이전으로 설정] 지정일(ifModifiedSince)보다 이후에 수정된 오브젝트를 조회 성공
func TestGetObjectIfModifiedSinceGood(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 6), "TestGetObjectIfModifiedSinceGood"
	put(t, s, bucket, key, "bar", nil)
	past := time.Date(1994, 9, 29, 19, 43, 31, 0, time.UTC)
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfModifiedSince = &past
	out, err := s.client.GetObject(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	if err != nil || string(body) != "bar" {
		t.Fatalf("body=%q err=%v", body, err)
	}
}

// [지정일을 오브젝트 업로드 시간 이후로 설정] 지정일(ifModifiedSince)보다 이전에 수정된 오브젝트 조회 실패
func TestGetObjectIfModifiedSinceFailed(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 7), "TestGetObjectIfModifiedSinceFailed"
	put(t, s, bucket, key, "bar", nil)
	head := headObject(t, s.client, bucket, key)
	after := head.LastModified.Add(time.Second)
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfModifiedSince = &after
	time.Sleep(time.Second)
	_, err := s.client.GetObject(context.Background(), input)
	assertHTTPError(t, err, 304)
}

// [지정일을 오브젝트 업로드 시간 이전으로 설정] 지정일(ifUnmodifiedSince) 이후 수정되지 않은 오브젝트 조회 실패
func TestGetObjectIfUnmodifiedSinceGood(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 8), "TestGetObjectIfUnmodifiedSinceGood"
	put(t, s, bucket, key, "bar", nil)
	past := time.Date(1994, 9, 29, 19, 43, 31, 0, time.UTC)
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfUnmodifiedSince = &past
	_, err := s.client.GetObject(context.Background(), input)
	assertS3Error(t, err, 412, "PreconditionFailed")
}

// [지정일을 오브젝트 업로드 시간 이후으로 설정] 지정일(ifUnmodifiedSince) 이후 수정되지 않은 오브젝트 조회 성공
func TestGetObjectIfUnmodifiedSinceFailed(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 9), "TestGetObjectIfUnmodifiedSinceFailed"
	put(t, s, bucket, key, "bar", nil)
	future := time.Date(2100, 9, 29, 19, 43, 31, 0, time.UTC)
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfUnmodifiedSince = &future
	out, err := s.client.GetObject(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	if err != nil || string(body) != "bar" {
		t.Fatalf("body=%q err=%v", body, err)
	}
}

// If-Match(일치)와 If-Unmodified-Since(불일치)를 함께 사용할 경우 ETag 조건이 우선되어 성공하는지 확인
func TestGetObjectIfMatchWithIfUnmodifiedSince(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 10), "TestGetObjectIfMatchWithIfUnmodifiedSince"
	created := put(t, s, bucket, key, "bar", nil)
	past := time.Date(1994, 9, 29, 19, 43, 31, 0, time.UTC)
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfMatch, input.IfUnmodifiedSince = created.ETag, &past
	out, err := s.client.GetObject(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	if err != nil || string(body) != "bar" {
		t.Fatalf("body=%q err=%v", body, err)
	}
}

// If-None-Match(불일치)와 If-Modified-Since(일치)를 함께 사용할 경우 ETag 조건이 우선되어 304가 반환되는지 확인
func TestGetObjectIfNoneMatchWithIfModifiedSince(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 11), "TestGetObjectIfNoneMatchWithIfModifiedSince"
	created := put(t, s, bucket, key, "bar", nil)
	past := time.Date(1994, 9, 29, 19, 43, 31, 0, time.UTC)
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfNoneMatch, input.IfModifiedSince = created.ETag, &past
	_, err := s.client.GetObject(context.Background(), input)
	assertHTTPError(t, err, 304)
}

// If-Match와 If-None-Match에 동일한 ETag를 지정하면 304가 반환되는지 확인
func TestGetObjectIfMatchAndIfNoneMatch(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 12), "TestGetObjectIfMatchAndIfNoneMatch"
	created := put(t, s, bucket, key, "bar", nil)
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfMatch, input.IfNoneMatch = created.ETag, created.ETag
	_, err := s.client.GetObject(context.Background(), input)
	assertHTTPError(t, err, 304)
}

// If-Match와 If-None-Match: * 를 함께 지정하면 304가 반환되는지 확인
func TestGetObjectIfMatchAndIfNoneMatchAny(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 13), "TestGetObjectIfMatchAndIfNoneMatchAny"
	created := put(t, s, bucket, key, "bar", nil)
	input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfMatch, input.IfNoneMatch = created.ETag, aws.String("*")
	_, err := s.client.GetObject(context.Background(), input)
	assertHTTPError(t, err, 304)
}

// HeadObject에서 일치하는 If-Match 조건으로 성공 확인
func TestHeadObjectIfMatchGood(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 14), "TestHeadObjectIfMatchGood"
	created := put(t, s, bucket, key, "bar", nil)
	input := &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfMatch = created.ETag
	out, err := s.client.HeadObject(context.Background(), input)
	if err != nil || aws.ToInt64(out.ContentLength) != 3 || aws.ToString(out.ETag) != aws.ToString(created.ETag) {
		t.Fatalf("head=%#v err=%v", out, err)
	}
}

// HeadObject에서 일치하지 않는 If-Match 조건으로 412 실패 확인
func TestHeadObjectIfMatchFailed(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 15), "TestHeadObjectIfMatchFailed"
	put(t, s, bucket, key, "bar", nil)
	input := &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfMatch = aws.String("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
	_, err := s.client.HeadObject(context.Background(), input)
	assertHTTPError(t, err, 412)
}

// HeadObject에서 일치하는 If-None-Match 조건으로 304 반환 확인
func TestHeadObjectIfNoneMatchGood(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 16), "TestHeadObjectIfNoneMatchGood"
	created := put(t, s, bucket, key, "bar", nil)
	input := &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfNoneMatch = created.ETag
	_, err := s.client.HeadObject(context.Background(), input)
	assertHTTPError(t, err, 304)
}

// HeadObject에서 일치하지 않는 If-None-Match 조건으로 성공 확인
func TestHeadObjectIfNoneMatchFailed(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 17), "TestHeadObjectIfNoneMatchFailed"
	put(t, s, bucket, key, "bar", nil)
	input := &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfNoneMatch = aws.String("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
	out, err := s.client.HeadObject(context.Background(), input)
	if err != nil || aws.ToInt64(out.ContentLength) != 3 {
		t.Fatalf("head=%#v err=%v", out, err)
	}
}

// HeadObject에서 오브젝트 업로드 이전 시간의 If-Modified-Since 조건으로 성공 확인
func TestHeadObjectIfModifiedSinceGood(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 18), "TestHeadObjectIfModifiedSinceGood"
	put(t, s, bucket, key, "bar", nil)
	past := time.Date(1994, 9, 29, 19, 43, 31, 0, time.UTC)
	input := &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfModifiedSince = &past
	out, err := s.client.HeadObject(context.Background(), input)
	if err != nil || aws.ToInt64(out.ContentLength) != 3 {
		t.Fatalf("head=%#v err=%v", out, err)
	}
}

// HeadObject에서 오브젝트 업로드 이후 시간의 If-Modified-Since 조건으로 304 반환 확인
func TestHeadObjectIfModifiedSinceFailed(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 19), "TestHeadObjectIfModifiedSinceFailed"
	put(t, s, bucket, key, "bar", nil)
	head := headObject(t, s.client, bucket, key)
	after := head.LastModified.Add(time.Second)
	input := &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfModifiedSince = &after
	time.Sleep(time.Second)
	_, err := s.client.HeadObject(context.Background(), input)
	assertHTTPError(t, err, 304)
}

// HeadObject에서 오브젝트 업로드 이전 시간의 If-Unmodified-Since 조건으로 412 실패 확인
func TestHeadObjectIfUnmodifiedSinceGood(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 20), "TestHeadObjectIfUnmodifiedSinceGood"
	put(t, s, bucket, key, "bar", nil)
	past := time.Date(1994, 9, 29, 19, 43, 31, 0, time.UTC)
	input := &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfUnmodifiedSince = &past
	_, err := s.client.HeadObject(context.Background(), input)
	assertHTTPError(t, err, 412)
}

// HeadObject에서 오브젝트 업로드 이후 시간의 If-Unmodified-Since 조건으로 성공 확인
func TestHeadObjectIfUnmodifiedSinceFailed(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 21), "TestHeadObjectIfUnmodifiedSinceFailed"
	put(t, s, bucket, key, "bar", nil)
	future := time.Date(2100, 9, 29, 19, 43, 31, 0, time.UTC)
	input := &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	input.IfUnmodifiedSince = &future
	out, err := s.client.HeadObject(context.Background(), input)
	if err != nil || aws.ToInt64(out.ContentLength) != 3 {
		t.Fatalf("head=%#v err=%v", out, err)
	}
}

// 지정한 범위로 오브젝트 다운로드가 가능한지 확인
func TestRangedRequestResponseCode(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 22), "obj"
	content, requestRange, want, wantRange := "contentData", "bytes=4-7", "entD", "bytes 4-7/11"
	put(t, s, bucket, key, content, nil)
	out, err := s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Range: aws.String(requestRange)})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	if err != nil || string(body) != want || aws.ToString(out.ContentRange) != wantRange {
		t.Fatalf("length=%d range=%q want length=%d range=%q err=%v", len(body), aws.ToString(out.ContentRange), len(want), wantRange, err)
	}
}

// 지정한 범위로 대용량인 오브젝트 다운로드가 가능한지 확인
func TestRangedBigRequestResponseCode(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 23), "obj"
	content := stringsRepeatPattern(8 * 1024 * 1024)
	requestRange := "bytes=3145728-5242880"
	want := content[3145728:5242881]
	wantRange := "bytes 3145728-5242880/8388608"
	put(t, s, bucket, key, content, nil)
	out, err := s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Range: aws.String(requestRange)})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	if err != nil || string(body) != want || aws.ToString(out.ContentRange) != wantRange {
		t.Fatalf("length=%d range=%q want length=%d range=%q err=%v", len(body), aws.ToString(out.ContentRange), len(want), wantRange, err)
	}
}

// 특정지점부터 끝까지 오브젝트 다운로드 가능한지 확인
func TestRangedRequestSkipLeadingBytesResponseCode(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 24), "obj"
	content := "contentData"
	requestRange, want, wantRange := "bytes=4-", content[4:], "bytes 4-10/11"
	put(t, s, bucket, key, content, nil)
	out, err := s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Range: aws.String(requestRange)})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	if err != nil || string(body) != want || aws.ToString(out.ContentRange) != wantRange {
		t.Fatalf("length=%d range=%q want length=%d range=%q err=%v", len(body), aws.ToString(out.ContentRange), len(want), wantRange, err)
	}
}

// 끝에서 부터 특정 길이까지 오브젝트 다운로드 가능한지 확인
func TestRangedRequestReturnTrailingBytesResponseCode(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 25), "obj"
	content := "contentData"
	requestRange, want, wantRange := "bytes=-7", content[len(content)-7:], "bytes 4-10/11"
	put(t, s, bucket, key, content, nil)
	out, err := s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Range: aws.String(requestRange)})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	if err != nil || string(body) != want || aws.ToString(out.ContentRange) != wantRange {
		t.Fatalf("length=%d range=%q want length=%d range=%q err=%v", len(body), aws.ToString(out.ContentRange), len(want), wantRange, err)
	}
}

// 오브젝트의 크기를 초과한 범위를 설정하여 다운로드 할경우 실패 확인
func TestRangedRequestInvalidRange(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 26), "obj"
	put(t, s, bucket, key, "contentData", nil)
	_, err := s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Range: aws.String("bytes=40-50")})
	assertS3Error(t, err, 416, "InvalidRange")
}

// 비어있는 오브젝트를 범위를 지정하여 다운로드 실패 확인
func TestRangedRequestEmptyObject(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 27), "obj"
	put(t, s, bucket, key, "", nil)
	_, err := s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Range: aws.String("bytes=40-50")})
	assertS3Error(t, err, 416, "InvalidRange")
}

// 같은 오브젝트를 여러번 반복하여 다운로드 성공 확인
func TestGetObjectMany(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 28), "foo"
	data := stringsRepeatPattern(15 * 1024 * 1024)
	put(t, s, bucket, key, data, nil)
	for i := 0; i < 50; i++ {
		input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
		start, end := 0, len(data)-1
		out := getObject(t, s.client, input)
		body, err := io.ReadAll(out.Body)
		out.Body.Close()
		if err != nil || !bytes.Equal(body, []byte(data[start:end+1])) {
			t.Fatalf("iteration=%d range=%d-%d length=%d err=%v", i, start, end, len(body), err)
		}
	}
}

// 같은 오브젝트를 여러번 반복하여 Range 다운로드 성공 확인
func TestRangeObjectMany(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 29), "foo"
	data := stringsRepeatPattern(15 * 1024 * 1024)
	put(t, s, bucket, key, data, nil)
	for i := 0; i < 50; i++ {
		start := (i * 7919) % (len(data) - 65536)
		end := start + 65535
		input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Range: aws.String(fmt.Sprintf("bytes=%d-%d", start, end))}
		out := getObject(t, s.client, input)
		body, err := io.ReadAll(out.Body)
		out.Body.Close()
		if err != nil || !bytes.Equal(body, []byte(data[start:end+1])) {
			t.Fatalf("iteration=%d range=%d-%d length=%d err=%v", i, start, end, len(body), err)
		}
	}
}

// 모든 체크섬 알고리즘으로 업로드한 오브젝트의 Range 다운로드 내용 확인
func TestRangeGetChecksum(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket := s.bucket(t, 36)
	data := []byte(stringsRepeatPattern(5 * 1024 * 1024))
	algorithms := []types.ChecksumAlgorithm{
		types.ChecksumAlgorithmCrc32,
		types.ChecksumAlgorithmCrc32c,
		types.ChecksumAlgorithmSha1,
		types.ChecksumAlgorithmSha256,
	}

	for _, algorithm := range algorithms {
		algorithm := algorithm
		t.Run(string(algorithm), func(t *testing.T) {
			key := "TestRangeGetChecksum/" + string(algorithm)
			out, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{
				Bucket:            aws.String(bucket),
				Key:               aws.String(key),
				Body:              bytes.NewReader(data),
				ChecksumAlgorithm: algorithm,
			})
			if err != nil {
				t.Fatal(err)
			}

			want := checksumValue(algorithm, data)
			got := map[types.ChecksumAlgorithm]string{
				types.ChecksumAlgorithmCrc32:  aws.ToString(out.ChecksumCRC32),
				types.ChecksumAlgorithmCrc32c: aws.ToString(out.ChecksumCRC32C),
				types.ChecksumAlgorithmSha1:   aws.ToString(out.ChecksumSHA1),
				types.ChecksumAlgorithmSha256: aws.ToString(out.ChecksumSHA256),
			}[algorithm]
			if got != want {
				t.Fatalf("checksum=%q want=%q", got, want)
			}

			for i := 0; i < 50; i++ {
				start := (i * 7919) % (len(data) - 65536)
				end := start + 65535
				input := &s3.GetObjectInput{
					Bucket: aws.String(bucket),
					Key:    aws.String(key),
					Range:  aws.String(fmt.Sprintf("bytes=%d-%d", start, end)),
				}
				response := getObject(t, s.client, input)
				body, readErr := io.ReadAll(response.Body)
				response.Body.Close()
				if readErr != nil || !bytes.Equal(body, data[start:end+1]) {
					t.Fatalf("iteration=%d range=%d-%d length=%d err=%v", i, start, end, len(body), readErr)
				}
			}
		})
	}
}

// GetObject의 반환헤더값을 설정하여 업로드 할 경우 적용되었는지 확인
func TestObjectResponseHeaders(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 30), "testObjectResponseHeaders"
	put(t, s, bucket, key, key, nil)
	expires := time.Now().UTC().Truncate(time.Second)
	out := getObject(t, s.client, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), ResponseCacheControl: aws.String("no-cache"), ResponseContentDisposition: aws.String("bla"), ResponseContentEncoding: aws.String("aaa"), ResponseContentLanguage: aws.String("esperanto"), ResponseContentType: aws.String("foo/bar"), ResponseExpires: &expires})
	defer out.Body.Close()
	if aws.ToString(out.CacheControl) != "no-cache" || aws.ToString(out.ContentDisposition) != "bla" || aws.ToString(out.ContentEncoding) != "aaa" || aws.ToString(out.ContentLanguage) != "esperanto" || aws.ToString(out.ContentType) != "foo/bar" {
		t.Fatalf("response headers cache=%q disposition=%q encoding=%q language=%q type=%q", aws.ToString(out.CacheControl), aws.ToString(out.ContentDisposition), aws.ToString(out.ContentEncoding), aws.ToString(out.ContentLanguage), aws.ToString(out.ContentType))
	}
}

// 멀티파트로 업로드 된 오브젝트를 다운로드 할때 파트 번호를 지정하여 다운로드 가능한지 확인
func TestMultipartObjectRange(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 31), "testMultipartObjectRange"
	ctx := context.Background()
	data := bytes.Repeat([]byte("m"), 5*1024*1024)
	created, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	part, err := s.client.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader(data)})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{ETag: part.ETag, PartNumber: aws.Int32(1)}}}})
	if err != nil {
		t.Fatal(err)
	}
	out := getObject(t, s.client, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), PartNumber: aws.Int32(1)})
	body, err := io.ReadAll(out.Body)
	out.Body.Close()
	if err != nil || !bytes.Equal(body, data) {
		t.Fatalf("length=%d want=%d err=%v", len(body), len(data), err)
	}
}

// GetObject에서 파일을 읽지 않고 버려도 무시되는지 확인
func TestGetObjectIgnore(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket, key := s.bucket(t, 32), "testObjectIgnore"
	put(t, s, bucket, key, key, nil)
	out := getObject(t, s.client, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if aws.ToInt64(out.ContentLength) != int64(len(key)) {
		t.Fatalf("length=%v", out.ContentLength)
	}
	out.Body.Close()
}

// 삭제한 파일 GetObject 실패 확인
func TestGetObjectAfterDelete(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key, body := s.bucket(t, 33), "deleted", "testContent"
	put(t, s, bucket, key, body, nil)
	if read(t, s, bucket, key) != body {
		t.Fatal("initial body mismatch")
	}
	_, err := s.client.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	assertS3Error(t, err, 404, "NoSuchKey")
}

// 버저닝한 버킷에서 삭제한 파일 GetObject 실패 확인
func TestGetObjectAfterDeleteVersioning(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key, body := s.bucket(t, 34), "deleted", "testContent"
	enableVersioning(t, s, bucket)
	put(t, s, bucket, key, body, nil)
	if read(t, s, bucket, key) != body {
		t.Fatal("initial body mismatch")
	}
	_, err := s.client.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	assertS3Error(t, err, 404, "NoSuchKey")
}

// 버저닝한 버킷에서 DeleteMarker로 GetObject 실패 확인
func TestGetObjectDeleteMarker(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key, body := s.bucket(t, 35), "marker", "testContent"
	enableVersioning(t, s, bucket)
	put(t, s, bucket, key, body, nil)
	_, err := s.client.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	listed, err := s.client.ListObjectVersions(context.Background(), &s3.ListObjectVersionsInput{Bucket: aws.String(bucket)})
	if err != nil || len(listed.DeleteMarkers) != 1 || len(listed.Versions) != 1 {
		t.Fatalf("markers=%v versions=%v err=%v", listed.DeleteMarkers, listed.Versions, err)
	}
	_, err = s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: listed.DeleteMarkers[0].VersionId})
	assertS3Error(t, err, 405, "MethodNotAllowed")
	out := getObject(t, s.client, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionId: listed.Versions[0].VersionId})
	defer out.Body.Close()
	bytesBody, err := io.ReadAll(out.Body)
	if err != nil || string(bytesBody) != body {
		t.Fatalf("body=%q err=%v", bytesBody, err)
	}
}

func getObject(t *testing.T, client *s3.Client, input *s3.GetObjectInput) *s3.GetObjectOutput {
	t.Helper()
	out, err := client.GetObject(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	return out
}
func headObject(t *testing.T, client *s3.Client, bucket, key string) *s3.HeadObjectOutput {
	t.Helper()
	out, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	return out
}
func stringsRepeatPattern(size int) string {
	pattern := []byte("0123456789abcdef")
	data := make([]byte, size)
	for i := range data {
		data[i] = pattern[i%len(pattern)]
	}
	return string(data)
}

// putDigits는 10바이트(0123456789) 오브젝트를 하나 넣은 버킷을 만든다.
func putDigits(t *testing.T, s *suite, id int, key string) string {
	t.Helper()
	bucket := s.bucket(t, id)
	put(t, s, bucket, key, "0123456789", nil)
	return bucket
}

// getObjectBody는 GetObject 응답과 본문을 함께 돌려준다.
func getObjectBody(t *testing.T, client *s3.Client, input *s3.GetObjectInput) (*s3.GetObjectOutput, string) {
	t.Helper()
	out, err := client.GetObject(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	if err != nil {
		t.Fatal(err)
	}
	return out, string(body)
}

// 없는 버킷의 오브젝트를 조회하면 NoSuchBucket
func TestGetObjectBucketNotExist(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	b := s.bucketNameOnly(37)
	_, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String("key")})
	assertS3Error(t, err, 404, "NoSuchBucket")
	// HEAD 는 본문이 없어 상태 코드만 온다
	_, err = s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String("key")})
	assertS3Status(t, err, 404)
}

// 없는 오브젝트의 HEAD 는 404
func TestHeadObjectNotExist(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	_, err := s.client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(s.bucket(t, 38)), Key: aws.String("key")})
	assertS3Status(t, err, 404)
}

// 권한이 없는 사용자와 익명 사용자는 조회할 수 없다
func TestGetObjectAccessDenied(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	alt := altClientOrSkip(t, s)
	key := "TestGetObjectAccessDenied"
	b := putDigits(t, s, 39, key)
	for _, other := range []*s3.Client{alt, anonymousClient(s)} {
		_, err := other.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
		assertS3Error(t, err, 403, "AccessDenied")
		// 목록 권한이 없으면 없는 키도 404 가 아니라 403 이다
		_, err = other.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String("not_exist")})
		assertS3Error(t, err, 403, "AccessDenied")
		_, err = other.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
		assertS3Status(t, err, 403)
	}
}

// 여러 구간, 잘못된 형식, 다른 단위, 뒤집힌 구간은 무시하고 전체를 200 으로 돌려준다
func TestRangedRequestIgnored(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	key := "TestRangedRequestIgnored"
	b := putDigits(t, s, 40, key)
	for _, value := range []string{"bytes=0-1,3-4", "bytes=abc", "items=0-1", "bytes=5-2"} {
		out, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), Range: aws.String(value)})
		if status := responseStatus(t, out.ResultMetadata); status != 200 || out.ContentRange != nil || body != "0123456789" {
			t.Fatalf("range=%q status=%d ContentRange=%q body=%q", value, status, aws.ToString(out.ContentRange), body)
		}
	}
}

// 크기를 넘는 구간은 잘라서 돌려주고, 시작이 크기 이상이면 416
func TestRangedRequestBeyondEnd(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	key := "TestRangedRequestBeyondEnd"
	b := putDigits(t, s, 41, key)
	// 끝이 크기를 넘으면 마지막 바이트까지로 잘린다
	out, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), Range: aws.String("bytes=5-100")})
	if status := responseStatus(t, out.ResultMetadata); status != 206 || aws.ToString(out.ContentRange) != "bytes 5-9/10" || body != "56789" {
		t.Fatalf("status=%d ContentRange=%q body=%q", status, aws.ToString(out.ContentRange), body)
	}

	// 뒤에서부터의 길이가 크기를 넘으면 전체를 206 으로 돌려준다
	out, body = getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), Range: aws.String("bytes=-100")})
	if status := responseStatus(t, out.ResultMetadata); status != 206 || aws.ToString(out.ContentRange) != "bytes 0-9/10" || body != "0123456789" {
		t.Fatalf("status=%d ContentRange=%q body=%q", status, aws.ToString(out.ContentRange), body)
	}

	// 시작이 크기와 같거나, 뒤에서 0바이트를 요청하면 416
	for _, value := range []string{"bytes=10-20", "bytes=-0"} {
		_, err := s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), Range: aws.String(value)})
		assertS3Error(t, err, 416, "InvalidRange")
	}
}

// HEAD 에도 Range 를 줄 수 있다
func TestHeadObjectRange(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	key := "TestHeadObjectRange"
	b := putDigits(t, s, 42, key)
	out, err := s.client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key), Range: aws.String("bytes=0-4")})
	if err != nil {
		t.Fatal(err)
	}
	if status := responseStatus(t, out.ResultMetadata); status != 206 || aws.ToInt64(out.ContentLength) != 5 || aws.ToString(out.ContentRange) != "bytes 0-4/10" {
		t.Fatalf("status=%d ContentLength=%d ContentRange=%q", status, aws.ToInt64(out.ContentLength), aws.ToString(out.ContentRange))
	}
}

// 멀티파트가 아닌 오브젝트는 1번 파트가 전체다
func TestGetObjectPartNumber(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectPartNumber"
	b := putDigits(t, s, 43, key)
	out, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(1)})
	if status := responseStatus(t, out.ResultMetadata); status != 206 || aws.ToString(out.ContentRange) != "bytes 0-9/10" || out.PartsCount != nil || body != "0123456789" {
		t.Fatalf("status=%d ContentRange=%q PartsCount=%v body=%q", status, aws.ToString(out.ContentRange), out.PartsCount, body)
	}

	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(1)})
	if err != nil {
		t.Fatal(err)
	}
	if status := responseStatus(t, head.ResultMetadata); status != 206 || aws.ToInt64(head.ContentLength) != 10 {
		t.Fatalf("HeadObject status=%d ContentLength=%d", status, aws.ToInt64(head.ContentLength))
	}

	_, err = s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(2)})
	assertS3Error(t, err, 416, "InvalidPartNumber")
}

// 파트 번호는 1~10000 이고 Range 와 함께 쓸 수 없다
func TestGetObjectPartNumberInvalid(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectPartNumberInvalid"
	b := putDigits(t, s, 44, key)
	for _, partNumber := range []int32{0, 10001} {
		_, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(partNumber)})
		assertS3Error(t, err, 400, "InvalidArgument")
	}
	_, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(1), Range: aws.String("bytes=0-1")})
	assertS3Error(t, err, 400, "InvalidRequest")
}

// 버저닝을 쓰지 않는 버킷의 오브젝트는 null 버전이다
func TestGetObjectVersionIdUnversioned(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectVersionIdUnversioned"
	b := putDigits(t, s, 45, key)
	if _, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: aws.String("null")}); body != "0123456789" {
		t.Fatalf("body=%q", body)
	}
	_, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: aws.String("invalid")})
	assertS3Error(t, err, 400, "InvalidArgument")
	_, err = s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: aws.String("invalid")})
	assertS3Status(t, err, 400)
}

// 버저닝을 켠 뒤에 만든 오브젝트에는 null 버전이 없다
func TestGetObjectNullVersionNotExist(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	b, key := s.bucket(t, 46), "TestGetObjectNullVersionNotExist"
	enableVersioning(t, s, b)
	put(t, s, b, key, "content", nil)
	_, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: aws.String("null")})
	assertS3Error(t, err, 404, "NoSuchVersion")
	_, err = s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: aws.String("null")})
	assertS3Status(t, err, 404)
}

// 익명 요청에는 response-* 재정의를 쓸 수 없다
func TestGetObjectResponseHeadersAnonymous(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	key := "TestGetObjectResponseHeadersAnonymous"
	b := putDigits(t, s, 47, key)
	_, err := anonymousClient(s).GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), ResponseContentType: aws.String("text/html")})
	assertS3Error(t, err, 400, "InvalidRequest")
}

// HEAD 에도 response-* 재정의가 적용된다
func TestHeadObjectResponseHeaders(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	key := "TestHeadObjectResponseHeaders"
	b := putDigits(t, s, 48, key)
	out, err := s.client.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: aws.String(b), Key: aws.String(key),
		ResponseContentType:        aws.String("text/html"),
		ResponseContentDisposition: aws.String("inline"),
		ResponseCacheControl:       aws.String("max-age=1"),
		ResponseContentEncoding:    aws.String("identity"),
		ResponseContentLanguage:    aws.String("en"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(out.ContentType) != "text/html" || aws.ToString(out.ContentDisposition) != "inline" || aws.ToString(out.CacheControl) != "max-age=1" || aws.ToString(out.ContentEncoding) != "identity" || aws.ToString(out.ContentLanguage) != "en" {
		t.Fatalf("type=%q disposition=%q cache=%q encoding=%q language=%q", aws.ToString(out.ContentType), aws.ToString(out.ContentDisposition), aws.ToString(out.CacheControl), aws.ToString(out.ContentEncoding), aws.ToString(out.ContentLanguage))
	}
}

// 아무것도 지정하지 않고 올린 오브젝트의 기본 응답 헤더
// (Content-Type 기본값 binary/octet-stream 은 확인하지 않는다: go SDK 가 PutObject 에 항상 application/octet-stream 을 붙인다)
func TestGetObjectDefaultHeaders(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	key := "TestGetObjectDefaultHeaders"
	b := putDigits(t, s, 49, key)
	check := func(name string, acceptRanges, etag *string, contentLength *int64, lastModified *time.Time) {
		t.Helper()
		if aws.ToString(acceptRanges) != "bytes" || aws.ToInt64(contentLength) != 10 || aws.ToString(etag) != `"781e5e245d69b566979b86e28d23f2c7"` || lastModified == nil {
			t.Fatalf("%s AcceptRanges=%q ContentLength=%d ETag=%q LastModified=%v", name, aws.ToString(acceptRanges), aws.ToInt64(contentLength), aws.ToString(etag), lastModified)
		}
	}
	got, _ := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	check("GetObject", got.AcceptRanges, got.ETag, got.ContentLength, got.LastModified)
	head := headObject(t, s.client, b, key)
	check("HeadObject", head.AcceptRanges, head.ETag, head.ContentLength, head.LastModified)
}

// If-Match: * 는 오브젝트가 있으면 통과, If-None-Match: * 는 304
func TestGetObjectIfMatchWildcard(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	key := "TestGetObjectIfMatchWildcard"
	b := putDigits(t, s, 50, key)
	if _, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), IfMatch: aws.String("*")}); body != "0123456789" {
		t.Fatalf("body=%q", body)
	}
	_, err := s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), IfNoneMatch: aws.String("*")})
	assertS3Status(t, err, 304)
}

// partNumber 테스트용 멀티파트 파트 크기: 5MB, 5MB, 1MB 로 고르지 않게 나눈다
var partNumberSizes = []int{5 * 1024 * 1024, 5 * 1024 * 1024, 1024 * 1024}

const partNumberTotal = 11 * 1024 * 1024

// partNumber 번 파트의 [시작, 끝)
func partNumberBounds(partNumber int) (int, int) {
	start := 0
	for i := 0; i < partNumber-1; i++ {
		start += partNumberSizes[i]
	}
	return start, start + partNumberSizes[partNumber-1]
}

// partNumber 번 파트의 "bytes 시작-끝/전체"
func partNumberContentRange(partNumber int) string {
	start, end := partNumberBounds(partNumber)
	return fmt.Sprintf("bytes %d-%d/%d", start, end-1, partNumberTotal)
}

// 5MB·5MB·1MB 멀티파트 업로드를 마치고 본문과 파트 목록을 돌려준다
func uploadPartNumberObject(t *testing.T, client *s3.Client, bucket, key string) ([]byte, []types.CompletedPart) {
	t.Helper()
	body := randomTextToLong(partNumberTotal)
	created, err := client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	parts := uploadByteParts(t, client, bucket, key, aws.ToString(created.UploadId), body, 1)
	_, err = client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	if err != nil {
		t.Fatal(err)
	}
	return body, parts
}

// 멀티파트 오브젝트를 partNumber 로 받으면 파트마다 206, Content-Range, 파트 수 3, 전체 ETag 가 오고 4 는 416
func TestGetObjectPartNumberMultipart(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectPartNumberMultipart"
	b := s.bucket(t, 51)
	body, _ := uploadPartNumberObject(t, s.client, b, key)
	eTag := aws.ToString(headObject(t, s.client, b, key).ETag)

	for partNumber := 1; partNumber <= len(partNumberSizes); partNumber++ {
		start, end := partNumberBounds(partNumber)
		out, got := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(int32(partNumber))})
		if status := responseStatus(t, out.ResultMetadata); status != 206 || aws.ToString(out.ContentRange) != partNumberContentRange(partNumber) ||
			aws.ToInt64(out.ContentLength) != int64(end-start) || aws.ToInt32(out.PartsCount) != int32(len(partNumberSizes)) ||
			aws.ToString(out.ETag) != eTag || got != string(body[start:end]) {
			t.Fatalf("part %d: status=%d ContentRange=%q ContentLength=%d PartsCount=%v ETag=%q bodyMatch=%v", partNumber, status,
				aws.ToString(out.ContentRange), aws.ToInt64(out.ContentLength), out.PartsCount, aws.ToString(out.ETag), got == string(body[start:end]))
		}

		head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(int32(partNumber))})
		if err != nil {
			t.Fatal(err)
		}
		if status := responseStatus(t, head.ResultMetadata); status != 206 || aws.ToString(head.ContentRange) != partNumberContentRange(partNumber) ||
			aws.ToInt64(head.ContentLength) != int64(end-start) || aws.ToInt32(head.PartsCount) != int32(len(partNumberSizes)) || aws.ToString(head.ETag) != eTag {
			t.Fatalf("head part %d: status=%d ContentRange=%q ContentLength=%d PartsCount=%v ETag=%q", partNumber, status,
				aws.ToString(head.ContentRange), aws.ToInt64(head.ContentLength), head.PartsCount, aws.ToString(head.ETag))
		}
	}

	// 파트 수를 넘는 번호는 416 InvalidPartNumber
	_, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(4)})
	assertS3Error(t, err, 416, "InvalidPartNumber")
	_, err = s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(4)})
	assertS3Status(t, err, 416)
}

// versionId 와 partNumber 를 함께 주면 그 버전의 파트를 받고, 최신 버전(단일 PUT)은 2번 파트가 없다
func TestGetObjectPartNumberVersionId(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectPartNumberVersionId"
	b := s.bucket(t, 52)
	checkConfigureVersioningRetry(t, s, b, types.BucketVersioningStatusEnabled)

	// 이전 버전은 멀티파트, 최신 버전은 단일 PUT
	body, _ := uploadPartNumberObject(t, s.client, b, key)
	oldVersionID := aws.ToString(headObject(t, s.client, b, key).VersionId)
	newVersionID := aws.ToString(put(t, s, b, key, "0123456789", nil).VersionId)

	// versionId 를 주면 그 버전의 파트를 받는다
	start, end := partNumberBounds(2)
	out, got := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: aws.String(oldVersionID), PartNumber: aws.Int32(2)})
	if status := responseStatus(t, out.ResultMetadata); status != 206 || aws.ToString(out.VersionId) != oldVersionID ||
		aws.ToString(out.ContentRange) != partNumberContentRange(2) || aws.ToInt32(out.PartsCount) != int32(len(partNumberSizes)) || got != string(body[start:end]) {
		t.Fatalf("status=%d VersionId=%q ContentRange=%q PartsCount=%v bodyMatch=%v", status, aws.ToString(out.VersionId),
			aws.ToString(out.ContentRange), out.PartsCount, got == string(body[start:end]))
	}

	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: aws.String(oldVersionID), PartNumber: aws.Int32(3)})
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(head.VersionId) != oldVersionID || aws.ToInt64(head.ContentLength) != int64(partNumberSizes[2]) || aws.ToInt32(head.PartsCount) != int32(len(partNumberSizes)) {
		t.Fatalf("HeadObject VersionId=%q ContentLength=%d PartsCount=%v", aws.ToString(head.VersionId), aws.ToInt64(head.ContentLength), head.PartsCount)
	}

	// versionId 가 없으면 최신 버전(단일 PUT)이라 1번 파트가 전체이고 2번은 없다
	latest, got := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(1)})
	if aws.ToString(latest.VersionId) != newVersionID || aws.ToString(latest.ContentRange) != "bytes 0-9/10" || latest.PartsCount != nil || got != "0123456789" {
		t.Fatalf("latest VersionId=%q ContentRange=%q PartsCount=%v body=%q", aws.ToString(latest.VersionId), aws.ToString(latest.ContentRange), latest.PartsCount, got)
	}
	_, err = s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(2)})
	assertS3Error(t, err, 416, "InvalidPartNumber")
	_, err = s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: aws.String(newVersionID), PartNumber: aws.Int32(2)})
	assertS3Error(t, err, 416, "InvalidPartNumber")
}

// SSE-C 멀티파트 오브젝트를 키와 partNumber 로 받을 수 있고, 키가 없으면 400
func TestGetObjectPartNumberSseC(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectPartNumberSseC"
	b := ssecBucket(t, s, 53)
	body := randomTextToLong(partNumberTotal)
	completeSSECMultipart(t, s.client, b, key, body, nil)

	// 키를 주면 그 파트를 복호화해 받는다
	input := sseCGetInput(b, key)
	input.PartNumber = aws.Int32(2)
	start, end := partNumberBounds(2)
	out, got := getObjectBody(t, s.client, input)
	if status := responseStatus(t, out.ResultMetadata); status != 206 || aws.ToString(out.ContentRange) != partNumberContentRange(2) ||
		aws.ToInt32(out.PartsCount) != int32(len(partNumberSizes)) || aws.ToString(out.SSECustomerKeyMD5) != sseCKeyMD5 || got != string(body[start:end]) {
		t.Fatalf("status=%d ContentRange=%q PartsCount=%v SSECustomerKeyMD5=%q bodyMatch=%v", status, aws.ToString(out.ContentRange),
			out.PartsCount, aws.ToString(out.SSECustomerKeyMD5), got == string(body[start:end]))
	}

	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(3),
		SSECustomerAlgorithm: aws.String(sseCAlgorithm), SSECustomerKey: aws.String(sseCKey), SSECustomerKeyMD5: aws.String(sseCKeyMD5)})
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToInt64(head.ContentLength) != int64(partNumberSizes[2]) || aws.ToInt32(head.PartsCount) != int32(len(partNumberSizes)) {
		t.Fatalf("HeadObject ContentLength=%d PartsCount=%v", aws.ToInt64(head.ContentLength), head.PartsCount)
	}

	// 키가 없으면 partNumber 로도 받을 수 없다
	_, err = s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(2)})
	assertS3Error(t, err, 400, "InvalidRequest")
	_, err = s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(2)})
	assertS3Status(t, err, 400)
}

// partNumber 요청의 If-Match/If-None-Match 는 파트 ETag 가 아니라 오브젝트 전체 ETag 와 비교한다
func TestGetObjectPartNumberConditional(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectPartNumberConditional"
	b := s.bucket(t, 54)
	body, parts := uploadPartNumberObject(t, s.client, b, key)
	eTag := headObject(t, s.client, b, key).ETag
	partETag := parts[1].ETag
	start, end := partNumberBounds(2)
	part2 := string(body[start:end])

	out, got := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(2), IfMatch: eTag})
	if status := responseStatus(t, out.ResultMetadata); status != 206 || got != part2 {
		t.Fatalf("If-Match 전체 ETag: status=%d bodyMatch=%v", status, got == part2)
	}
	_, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(2), IfMatch: partETag})
	assertS3Error(t, err, 412, "PreconditionFailed")

	_, err = s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(2), IfNoneMatch: eTag})
	assertS3Status(t, err, 304)
	if _, got := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), PartNumber: aws.Int32(2), IfNoneMatch: partETag}); got != part2 {
		t.Fatal("If-None-Match 파트 ETag: 본문이 2번 파트와 다름")
	}
}

// getChecksumAlgorithms는 aws-sdk-go-v2 가 계산할 수 있는 체크섬 알고리즘이다.
var getChecksumAlgorithms = []types.ChecksumAlgorithm{types.ChecksumAlgorithmCrc32, types.ChecksumAlgorithmCrc32c, types.ChecksumAlgorithmCrc64nvme, types.ChecksumAlgorithmSha1, types.ChecksumAlgorithmSha256}

// getObjectChecksum은 GetObject 응답에서 algorithm 의 체크섬 값을 돌려준다.
func getObjectChecksum(out *s3.GetObjectOutput, algorithm types.ChecksumAlgorithm) string {
	switch algorithm {
	case types.ChecksumAlgorithmCrc32:
		return aws.ToString(out.ChecksumCRC32)
	case types.ChecksumAlgorithmCrc32c:
		return aws.ToString(out.ChecksumCRC32C)
	case types.ChecksumAlgorithmCrc64nvme:
		return aws.ToString(out.ChecksumCRC64NVME)
	case types.ChecksumAlgorithmSha1:
		return aws.ToString(out.ChecksumSHA1)
	case types.ChecksumAlgorithmSha256:
		return aws.ToString(out.ChecksumSHA256)
	}
	return ""
}

// noChecksumModeClient는 체크섬 모드를 자동으로 붙이지 않는 클라이언트다(Go SDK 기본값은 자동으로 붙인다).
func noChecksumModeClient(s *suite) *s3.Client {
	return s3.New(s.client.Options(), func(o *s3.Options) {
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
}

// putChecksumObject는 algorithm 체크섬을 붙여 body 를 올린다.
func putChecksumObject(t *testing.T, s *suite, bucket, key string, algorithm types.ChecksumAlgorithm, body string) {
	t.Helper()
	input := &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader(body)}
	setPutChecksum(input, algorithm, []byte(body), false)
	if _, err := s.client.PutObject(context.Background(), input); err != nil {
		t.Fatal(err)
	}
}

// 단일 PUT 오브젝트를 체크섬 모드로 GET 하면 저장한 체크섬과 FULL_OBJECT 타입이 오고, 모드가 없으면 체크섬 헤더가 없다
func TestGetObjectChecksumMode(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	b := s.bucket(t, 55)
	data := string(randomTextToLong(1024))
	plainClient := noChecksumModeClient(s)

	for _, algorithm := range getChecksumAlgorithms {
		key := "TestGetObjectChecksumMode/" + string(algorithm)
		putChecksumObject(t, s, b, key, algorithm, data)

		out, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), ChecksumMode: types.ChecksumModeEnabled})
		if got, want := getObjectChecksum(out, algorithm), checksumValue(algorithm, []byte(data)); got != want || out.ChecksumType != types.ChecksumTypeFullObject {
			t.Fatalf("%s: checksum=%q want=%q type=%q", algorithm, got, want, out.ChecksumType)
		}
		if body != data {
			t.Fatalf("%s: 본문이 다름", algorithm)
		}

		out, body = getObjectBody(t, plainClient, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
		if got := getObjectChecksum(out, algorithm); got != "" || out.ChecksumType != "" {
			t.Fatalf("%s: 체크섬 모드 없이 checksum=%q type=%q", algorithm, got, out.ChecksumType)
		}
		if body != data {
			t.Fatalf("%s: 본문이 다름", algorithm)
		}
	}
}

// Range GET 에는 체크섬 모드를 켜도 오브젝트 체크섬이 오지 않는다
func TestGetObjectChecksumModeRange(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	b := s.bucket(t, 56)
	data := string(randomTextToLong(1024))

	for _, algorithm := range []types.ChecksumAlgorithm{types.ChecksumAlgorithmCrc32, types.ChecksumAlgorithmCrc64nvme, types.ChecksumAlgorithmSha256} {
		key := "TestGetObjectChecksumModeRange/" + string(algorithm)
		putChecksumObject(t, s, b, key, algorithm, data)

		out, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), Range: aws.String("bytes=0-99"), ChecksumMode: types.ChecksumModeEnabled})
		if got := getObjectChecksum(out, algorithm); got != "" || out.ChecksumType != "" {
			t.Fatalf("%s: Range 응답 checksum=%q type=%q", algorithm, got, out.ChecksumType)
		}
		if aws.ToString(out.ContentRange) != "bytes 0-99/1024" || body != data[:100] {
			t.Fatalf("%s: Content-Range=%q 또는 본문이 다름", algorithm, aws.ToString(out.ContentRange))
		}
	}
}

// checksumPartsBody는 uploadChecksumParts 가 올린 본문(파트마다 'a'·'b'·'c' 반복)과 partNumber 번 파트의 본문을 돌려준다.
func checksumPartsBody(partNumber int) (string, string) {
	var whole, part []byte
	for index, size := range attributesPartSizes {
		chunk := bytes.Repeat([]byte{byte('a' + index)}, int(size))
		whole = append(whole, chunk...)
		if index+1 == partNumber {
			part = chunk
		}
	}
	return string(whole), string(part)
}

// COMPOSITE 멀티파트는 GET 에 "체크섬-파트수", partNumber GET 에 파트 체크섬이 오고, FULL_OBJECT 는 partNumber GET 에 체크섬이 없다
func TestGetObjectChecksumModeMultipart(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	b := s.bucket(t, 57)

	checksum, partChecksums := uploadChecksumParts(t, s, b, "composite", types.ChecksumTypeComposite)
	whole, _ := checksumPartsBody(0)
	out, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String("composite"), ChecksumMode: types.ChecksumModeEnabled})
	suffix := fmt.Sprintf("-%d", len(attributesPartSizes))
	if aws.ToString(out.ChecksumCRC32) != checksum || !strings.HasSuffix(checksum, suffix) || out.ChecksumType != types.ChecksumTypeComposite {
		t.Fatalf("COMPOSITE GET: checksum=%q want=%q type=%q", aws.ToString(out.ChecksumCRC32), checksum, out.ChecksumType)
	}
	if body != whole {
		t.Fatal("COMPOSITE GET: 본문이 다름")
	}
	for partNumber := 1; partNumber <= len(attributesPartSizes); partNumber++ {
		_, partBody := checksumPartsBody(partNumber)
		out, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String("composite"), PartNumber: aws.Int32(int32(partNumber)), ChecksumMode: types.ChecksumModeEnabled})
		if aws.ToString(out.ChecksumCRC32) != partChecksums[partNumber-1] || out.ChecksumType != types.ChecksumTypeComposite {
			t.Fatalf("part %d: checksum=%q want=%q type=%q", partNumber, aws.ToString(out.ChecksumCRC32), partChecksums[partNumber-1], out.ChecksumType)
		}
		if body != partBody {
			t.Fatalf("part %d: 본문이 다름", partNumber)
		}
	}

	checksum, _ = uploadChecksumParts(t, s, b, "full-object", types.ChecksumTypeFullObject)
	out, body = getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String("full-object"), ChecksumMode: types.ChecksumModeEnabled})
	if aws.ToString(out.ChecksumCRC64NVME) != checksum || out.ChecksumType != types.ChecksumTypeFullObject {
		t.Fatalf("FULL_OBJECT GET: checksum=%q want=%q type=%q", aws.ToString(out.ChecksumCRC64NVME), checksum, out.ChecksumType)
	}
	if body != whole {
		t.Fatal("FULL_OBJECT GET: 본문이 다름")
	}
	_, part2 := checksumPartsBody(2)
	out, body = getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String("full-object"), PartNumber: aws.Int32(2), ChecksumMode: types.ChecksumModeEnabled})
	if out.ChecksumCRC64NVME != nil || body != part2 {
		t.Fatalf("FULL_OBJECT part 2: checksum=%q 또는 본문이 다름", aws.ToString(out.ChecksumCRC64NVME))
	}
}

// Range 와 If-Match/If-None-Match/If-Modified-Since/If-Unmodified-Since 를 함께 주면 통과는 206, 실패는 412·304 다
func TestGetObjectRangeConditional(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectRangeConditional"
	b := putDigits(t, s, 58, key)
	head := headObject(t, s.client, b, key)
	lastModified := aws.ToTime(head.LastModified)
	before := lastModified.Add(-24 * time.Hour)
	input := func(set func(*s3.GetObjectInput)) *s3.GetObjectInput {
		in := &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), Range: aws.String("bytes=0-4")}
		set(in)
		return in
	}

	matched := map[string]*s3.GetObjectInput{
		"If-Match":            input(func(in *s3.GetObjectInput) { in.IfMatch = head.ETag }),
		"If-None-Match":       input(func(in *s3.GetObjectInput) { in.IfNoneMatch = aws.String(`"wrong"`) }),
		"If-Modified-Since":   input(func(in *s3.GetObjectInput) { in.IfModifiedSince = aws.Time(before) }),
		"If-Unmodified-Since": input(func(in *s3.GetObjectInput) { in.IfUnmodifiedSince = aws.Time(lastModified) }),
	}
	for name, in := range matched {
		out, body := getObjectBody(t, s.client, in)
		if aws.ToString(out.ContentRange) != "bytes 0-4/10" || body != "01234" {
			t.Fatalf("%s: Content-Range=%q body=%q", name, aws.ToString(out.ContentRange), body)
		}
	}

	_, err := s.client.GetObject(ctx, input(func(in *s3.GetObjectInput) { in.IfMatch = aws.String(`"wrong"`) }))
	assertS3Error(t, err, 412, "PreconditionFailed")
	_, err = s.client.GetObject(ctx, input(func(in *s3.GetObjectInput) { in.IfUnmodifiedSince = aws.Time(before) }))
	assertS3Error(t, err, 412, "PreconditionFailed")
	_, err = s.client.GetObject(ctx, input(func(in *s3.GetObjectInput) { in.IfNoneMatch = head.ETag }))
	assertS3Status(t, err, 304)
	_, err = s.client.GetObject(ctx, input(func(in *s3.GetObjectInput) { in.IfModifiedSince = aws.Time(lastModified) }))
	assertS3Status(t, err, 304)
}

// 미래 날짜의 If-Modified-Since 와 날짜 형식이 아닌 If-Modified-Since·If-Unmodified-Since 는 무시하고 200 이다
func TestGetObjectIfModifiedSinceIgnored(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectIfModifiedSinceIgnored"
	b := putDigits(t, s, 59, key)
	future := time.Now().Add(24 * time.Hour)

	if _, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), IfModifiedSince: aws.Time(future)}); body != "0123456789" {
		t.Fatalf("미래 If-Modified-Since: body=%q", body)
	}
	if _, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key), IfModifiedSince: aws.Time(future)}); err != nil {
		t.Fatalf("미래 If-Modified-Since HEAD: %v", err)
	}

	for _, header := range []string{"If-Modified-Since", "If-Unmodified-Since"} {
		out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)}, func(o *s3.Options) {
			o.APIOptions = append(o.APIOptions, smithyhttp.AddHeaderValue(header, "invalid-date"))
		})
		if err != nil {
			t.Fatalf("%s 형식 오류: %v", header, err)
		}
		body, _ := io.ReadAll(out.Body)
		out.Body.Close()
		if string(body) != "0123456789" {
			t.Fatalf("%s 형식 오류: body=%q", header, body)
		}
	}
}

// GET 응답에 보존 모드·보존 기한·법적 보존 상태 헤더가 오고, 잠금이 없으면 헤더가 없다
func TestGetObjectObjectLockHeaders(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectObjectLockHeaders"
	b := lockBucket(t, s, 60)
	versionID := put(t, s, b, key, "0123456789", nil).VersionId

	out, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	if out.ObjectLockMode != "" || out.ObjectLockRetainUntilDate != nil || out.ObjectLockLegalHoldStatus != "" || body != "0123456789" {
		t.Fatalf("잠금 전: mode=%q until=%v hold=%q", out.ObjectLockMode, out.ObjectLockRetainUntilDate, out.ObjectLockLegalHoldStatus)
	}

	retainUntil := time.Date(2030, 2, 1, 0, 0, 0, 0, time.UTC)
	defer func() {
		_, _ = s.client.PutObjectLegalHold(ctx, &s3.PutObjectLegalHoldInput{Bucket: aws.String(b), Key: aws.String(key), LegalHold: &types.ObjectLockLegalHold{Status: types.ObjectLockLegalHoldStatusOff}})
		_, _ = s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: versionID, BypassGovernanceRetention: aws.Bool(true)})
	}()
	if _, err := s.client.PutObjectRetention(ctx, &s3.PutObjectRetentionInput{Bucket: aws.String(b), Key: aws.String(key), Retention: &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeGovernance, RetainUntilDate: aws.Time(retainUntil)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.client.PutObjectLegalHold(ctx, &s3.PutObjectLegalHoldInput{Bucket: aws.String(b), Key: aws.String(key), LegalHold: &types.ObjectLockLegalHold{Status: types.ObjectLockLegalHoldStatusOn}}); err != nil {
		t.Fatal(err)
	}

	out, body = getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	if out.ObjectLockMode != types.ObjectLockModeGovernance || !aws.ToTime(out.ObjectLockRetainUntilDate).Equal(retainUntil) || out.ObjectLockLegalHoldStatus != types.ObjectLockLegalHoldStatusOn {
		t.Fatalf("잠금 후: mode=%q until=%v hold=%q", out.ObjectLockMode, out.ObjectLockRetainUntilDate, out.ObjectLockLegalHoldStatus)
	}
	if body != "0123456789" {
		t.Fatalf("body=%q", body)
	}
}

// assertDeleteMarkerError는 err 가 status·code 이고 x-amz-delete-marker: true 와 마커의 버전 ID 가 붙었는지 확인한다.
// code 가 비면 상태 코드만 본다(HEAD).
func assertDeleteMarkerError(t *testing.T, err error, status int, code, markerID string) {
	t.Helper()
	if code == "" {
		assertS3Status(t, err, status)
	} else {
		assertS3Error(t, err, status, code)
	}
	if marker, version := errorHeader(t, err, "x-amz-delete-marker"), errorHeader(t, err, "x-amz-version-id"); marker != "true" || version != markerID {
		t.Fatalf("x-amz-delete-marker=%q x-amz-version-id=%q want true, %q", marker, version, markerID)
	}
}

// 최신 버전이 삭제 마커면 GET·HEAD 404, 마커 버전 지정은 405 이고 둘 다 x-amz-delete-marker 와 마커 버전 ID 가 붙는다
func TestGetObjectDeleteMarkerHeaders(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectDeleteMarkerHeaders"
	b := s.bucket(t, 61)
	enableVersioning(t, s, b)
	versionID := put(t, s, b, key, "0123456789", nil).VersionId
	deleted, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	markerID := aws.ToString(deleted.VersionId)

	_, err = s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	assertDeleteMarkerError(t, err, 404, "NoSuchKey", markerID)
	_, err = s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	assertDeleteMarkerError(t, err, 404, "", markerID)

	_, err = s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: aws.String(markerID)})
	assertDeleteMarkerError(t, err, 405, "MethodNotAllowed", markerID)
	_, err = s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: aws.String(markerID)})
	assertDeleteMarkerError(t, err, 405, "", markerID)

	out, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: versionID})
	if aws.ToString(out.VersionId) != aws.ToString(versionID) || out.DeleteMarker != nil || body != "0123456789" {
		t.Fatalf("이전 버전: VersionId=%q DeleteMarker=%v body=%q", aws.ToString(out.VersionId), out.DeleteMarker, body)
	}
}

// 올릴 때 지정한 Content-Type·Disposition·Cache-Control·Language·Expires·website-redirect 가 GET·HEAD 에 오고, response-* 가 저장된 값을 덮어쓴다
func TestGetObjectStoredHeaders(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectStoredHeaders"
	b := s.bucket(t, 62)
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: strings.NewReader("0123456789"),
		ContentType: aws.String("text/plain"), ContentDisposition: aws.String(`attachment; filename="digits.txt"`), CacheControl: aws.String("no-cache"),
		ContentLanguage: aws.String("ko"), Expires: aws.Time(time.Date(2037, 1, 1, 0, 0, 0, 0, time.UTC)), WebsiteRedirectLocation: aws.String("/redirect")})
	if err != nil {
		t.Fatal(err)
	}
	type stored struct{ contentType, disposition, cacheControl, language, expires, redirect string }
	want := stored{"text/plain", `attachment; filename="digits.txt"`, "no-cache", "ko", "Thu, 01 Jan 2037 00:00:00 GMT", "/redirect"}

	out, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	if got := (stored{aws.ToString(out.ContentType), aws.ToString(out.ContentDisposition), aws.ToString(out.CacheControl), aws.ToString(out.ContentLanguage), aws.ToString(out.ExpiresString), aws.ToString(out.WebsiteRedirectLocation)}); got != want || body != "0123456789" {
		t.Fatalf("GET: %+v want %+v", got, want)
	}
	head := headObject(t, s.client, b, key)
	if got := (stored{aws.ToString(head.ContentType), aws.ToString(head.ContentDisposition), aws.ToString(head.CacheControl), aws.ToString(head.ContentLanguage), aws.ToString(head.ExpiresString), aws.ToString(head.WebsiteRedirectLocation)}); got != want {
		t.Fatalf("HEAD: %+v want %+v", got, want)
	}

	out, body = getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key),
		ResponseContentType: aws.String("application/json"), ResponseContentDisposition: aws.String("inline"), ResponseCacheControl: aws.String("max-age=60"),
		ResponseContentLanguage: aws.String("en"), ResponseExpires: aws.Time(time.Date(2038, 1, 1, 0, 0, 0, 0, time.UTC))})
	want = stored{"application/json", "inline", "max-age=60", "en", "Fri, 01 Jan 2038 00:00:00 GMT", "/redirect"}
	if got := (stored{aws.ToString(out.ContentType), aws.ToString(out.ContentDisposition), aws.ToString(out.CacheControl), aws.ToString(out.ContentLanguage), aws.ToString(out.ExpiresString), aws.ToString(out.WebsiteRedirectLocation)}); got != want || body != "0123456789" {
		t.Fatalf("response-*: %+v want %+v", got, want)
	}
}

// getPresignedURL은 URL 을 그대로 GET 해 상태 코드·헤더·본문을 돌려준다(presigned URL 확인용).
func getPresignedURL(t *testing.T, url string) (int, http.Header, string) {
	t.Helper()
	resp, err := insecureHTTPClient().Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, string(body)
}

// xmlErrorCode는 오류 응답 본문의 <Code> 를 돌려준다.
func xmlErrorCode(body string) string {
	if match := regexp.MustCompile(`<Code>(.*?)</Code>`).FindStringSubmatch(body); match != nil {
		return match[1]
	}
	return ""
}

// presigned GET URL 에는 response-* 를 쓸 수 있고, versionId 를 넣어 서명하면 그 버전을 받는다
func TestGetObjectPresignedResponseHeaders(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectPresignedResponseHeaders"
	b := s.bucket(t, 63)
	enableVersioning(t, s, b)
	oldVersionID := put(t, s, b, key, "old", nil).VersionId
	put(t, s, b, key, "0123456789", nil)
	presign := s3.NewPresignClient(s.client)

	signed, err := presign.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key),
		ResponseContentType: aws.String("text/html"), ResponseContentDisposition: aws.String("inline")}, s3.WithPresignExpires(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	status, header, body := getPresignedURL(t, signed.URL)
	if status != 200 || header.Get("Content-Type") != "text/html" || header.Get("Content-Disposition") != "inline" || body != "0123456789" {
		t.Fatalf("response-*: status=%d Content-Type=%q Content-Disposition=%q body=%q", status, header.Get("Content-Type"), header.Get("Content-Disposition"), body)
	}

	signed, err = presign.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: oldVersionID,
		ResponseContentType: aws.String("text/html")}, s3.WithPresignExpires(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	status, header, body = getPresignedURL(t, signed.URL)
	if status != 200 || header.Get("x-amz-version-id") != aws.ToString(oldVersionID) || header.Get("Content-Type") != "text/html" || body != "old" {
		t.Fatalf("versionId: status=%d version=%q Content-Type=%q body=%q", status, header.Get("x-amz-version-id"), header.Get("Content-Type"), body)
	}
}

// presigned GET URL 의 서명을 바꾸거나 다른 키에 쓰면 403 SignatureDoesNotMatch, 만료되면 403 AccessDenied
func TestGetObjectPresignedInvalid(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectPresignedInvalid"
	b := putDigits(t, s, 64, key)
	put(t, s, b, "other", "0123456789", nil)
	presign := s3.NewPresignClient(s.client)
	signed, err := presign.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)}, s3.WithPresignExpires(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	url := signed.URL
	if _, _, body := getPresignedURL(t, url); body != "0123456789" {
		t.Fatalf("정상 URL: body=%q", body)
	}

	signature := regexp.MustCompile(`X-Amz-Signature=([0-9a-f]+)`).FindStringSubmatch(url)[1]
	last := "0"
	if strings.HasSuffix(signature, "0") {
		last = "1"
	}
	cases := map[string]string{
		"서명 변경": strings.Replace(url, signature, signature[:len(signature)-1]+last, 1),
		"다른 키":  strings.Replace(url, "/"+key+"?", "/other?", 1),
	}
	for name, target := range cases {
		if status, _, body := getPresignedURL(t, target); status != 403 || xmlErrorCode(body) != "SignatureDoesNotMatch" {
			t.Fatalf("%s: status=%d body=%s", name, status, body)
		}
	}

	expired, err := presign.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)}, s3.WithPresignExpires(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	if status, _, body := getPresignedURL(t, expired.URL); status != 403 || xmlErrorCode(body) != "AccessDenied" {
		t.Fatalf("만료: status=%d body=%s", status, body)
	}
}

// versionId 와 If-Match/If-None-Match 를 함께 주면 최신 버전이 아니라 그 버전의 ETag 와 비교한다
func TestGetObjectConditionalVersionId(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectConditionalVersionId"
	b := s.bucket(t, 65)
	enableVersioning(t, s, b)
	old := put(t, s, b, key, "old", nil)
	latestETag := put(t, s, b, key, "0123456789", nil).ETag
	input := func(versionID, ifMatch, ifNoneMatch *string) *s3.GetObjectInput {
		return &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), VersionId: versionID, IfMatch: ifMatch, IfNoneMatch: ifNoneMatch}
	}

	if _, body := getObjectBody(t, s.client, input(old.VersionId, old.ETag, nil)); body != "old" {
		t.Fatalf("이전 버전 If-Match: body=%q", body)
	}
	_, err := s.client.GetObject(ctx, input(old.VersionId, latestETag, nil))
	assertS3Error(t, err, 412, "PreconditionFailed")
	_, err = s.client.GetObject(ctx, input(old.VersionId, nil, old.ETag))
	assertS3Status(t, err, 304)
	if _, body := getObjectBody(t, s.client, input(old.VersionId, nil, latestETag)); body != "old" {
		t.Fatalf("이전 버전 If-None-Match: body=%q", body)
	}

	_, err = s.client.GetObject(ctx, input(nil, old.ETag, nil))
	assertS3Error(t, err, 412, "PreconditionFailed")
	if _, body := getObjectBody(t, s.client, input(nil, latestETag, nil)); body != "0123456789" {
		t.Fatalf("최신 버전 If-Match: body=%q", body)
	}
}

// 같은 키의 멀티파트 업로드가 끝나지 않았으면 기존 오브젝트를 받고, 업로드만 있는 키는 404, 완료한 뒤에야 새 내용을 받는다
func TestGetObjectMultipartInProgress(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectMultipartInProgress"
	b := putDigits(t, s, 66, key)
	eTag := aws.ToString(headObject(t, s.client, b, key).ETag)
	part := string(randomTextToLong(5 * 1024 * 1024))
	startUpload := func(k string) (*string, *string) {
		created, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(b), Key: aws.String(k)})
		if err != nil {
			t.Fatal(err)
		}
		uploaded, err := s.client.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(b), Key: aws.String(k), UploadId: created.UploadId, PartNumber: aws.Int32(1), Body: strings.NewReader(part)})
		if err != nil {
			t.Fatal(err)
		}
		return created.UploadId, uploaded.ETag
	}

	uploadID, _ := startUpload(key)
	if out, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)}); aws.ToString(out.ETag) != eTag || body != "0123456789" {
		t.Fatalf("업로드 중: ETag=%q want=%q body=%q", aws.ToString(out.ETag), eTag, body)
	}

	pendingID, pendingETag := startUpload("pending")
	_, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String("pending")})
	assertS3Error(t, err, 404, "NoSuchKey")
	_, err = s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b), Key: aws.String("pending")})
	assertS3Status(t, err, 404)

	if _, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(b), Key: aws.String(key), UploadId: uploadID}); err != nil {
		t.Fatal(err)
	}
	if got := read(t, s, b, key); got != "0123456789" {
		t.Fatalf("중단 뒤: body=%q", got)
	}
	_, err = s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(b), Key: aws.String("pending"), UploadId: pendingID,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: pendingETag}}}})
	if err != nil {
		t.Fatal(err)
	}
	if got := read(t, s, b, "pending"); got != part {
		t.Fatal("완료 뒤: 본문이 파트와 다름")
	}
}

// Content-Encoding: gzip 으로 올린 오브젝트는 GET·HEAD 에 헤더가 그대로 오고 본문도 압축된 그대로이며, response-content-encoding 은 헤더만 덮어쓴다
func TestGetObjectStoredContentEncoding(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectStoredContentEncoding"
	b := s.bucket(t, 67)
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	writer.Write([]byte("0123456789"))
	writer.Close()
	body := compressed.String()
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: strings.NewReader(body),
		ContentEncoding: aws.String("gzip"), ContentType: aws.String("text/plain")})
	if err != nil {
		t.Fatal(err)
	}

	out, got := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	if aws.ToString(out.ContentEncoding) != "gzip" || aws.ToInt64(out.ContentLength) != int64(len(body)) || got != body {
		t.Fatalf("GET: Content-Encoding=%q Content-Length=%d 본문 같음=%v", aws.ToString(out.ContentEncoding), aws.ToInt64(out.ContentLength), got == body)
	}
	if encoding := aws.ToString(headObject(t, s.client, b, key).ContentEncoding); encoding != "gzip" {
		t.Fatalf("HEAD: Content-Encoding=%q", encoding)
	}

	out, got = getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), ResponseContentEncoding: aws.String("identity")})
	if aws.ToString(out.ContentEncoding) != "identity" || got != body {
		t.Fatalf("response-content-encoding: Content-Encoding=%q 본문 같음=%v", aws.ToString(out.ContentEncoding), got == body)
	}
}

// 사용자 메타데이터가 GET·HEAD 에 오고 키가 소문자로 바뀌며, 없으면 비어 있다
func TestGetObjectUserMetadata(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	key := "TestGetObjectUserMetadata"
	b := s.bucket(t, 68)
	put(t, s, b, key, "0123456789", map[string]string{"meta1": "my", "Mixed-Case": "Value Two"})
	put(t, s, b, "plain", "0123456789", nil)

	want := map[string]string{"meta1": "my", "mixed-case": "Value Two"}
	out, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	if !reflect.DeepEqual(out.Metadata, want) || body != "0123456789" {
		t.Fatalf("GET: metadata=%v want %v", out.Metadata, want)
	}
	if got := headObject(t, s.client, b, key).Metadata; !reflect.DeepEqual(got, want) {
		t.Fatalf("HEAD: metadata=%v want %v", got, want)
	}
	if out, _ := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String("plain")}); len(out.Metadata) != 0 {
		t.Fatalf("메타데이터 없음: %v", out.Metadata)
	}
}

// GET·HEAD 에 x-amz-tagging-count 가 오고 태그를 바꾸면 따라 바뀌며, 태그가 없으면 헤더가 없다
func TestGetObjectTagCount(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectTagCount"
	b := s.bucket(t, 69)
	if _, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(b), Key: aws.String(key), Body: strings.NewReader("0123456789"), Tagging: aws.String("a=1&b=2")}); err != nil {
		t.Fatal(err)
	}
	put(t, s, b, "plain", "0123456789", nil)
	tagCount := func(k string) *int32 {
		out, _ := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(k)})
		return out.TagCount
	}

	if got := tagCount(key); aws.ToInt32(got) != 2 {
		t.Fatalf("GET TagCount=%v want 2", got)
	}
	if got := headObject(t, s.client, b, key).TagCount; aws.ToInt32(got) != 2 {
		t.Fatalf("HEAD TagCount=%v want 2", got)
	}

	_, err := s.client.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: aws.String(b), Key: aws.String(key), Tagging: &types.Tagging{TagSet: []types.Tag{
		{Key: aws.String("a"), Value: aws.String("1")}, {Key: aws.String("b"), Value: aws.String("2")}, {Key: aws.String("c"), Value: aws.String("3")}}}})
	if err != nil {
		t.Fatal(err)
	}
	if got := tagCount(key); aws.ToInt32(got) != 3 {
		t.Fatalf("태그 변경 뒤 TagCount=%v want 3", got)
	}
	if _, err := s.client.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: aws.String(b), Key: aws.String(key)}); err != nil {
		t.Fatal(err)
	}
	if got := tagCount(key); got != nil {
		t.Fatalf("태그 삭제 뒤 TagCount=%d want 없음", *got)
	}
	if got := tagCount("plain"); got != nil {
		t.Fatalf("태그 없는 오브젝트 TagCount=%d want 없음", *got)
	}
}

// multipartETag는 파트 ETag 들로 멀티파트 오브젝트의 ETag("파트 MD5 를 이은 값의 MD5-파트수")를 만든다.
func multipartETag(t *testing.T, parts []types.CompletedPart) string {
	t.Helper()
	hash := md5.New()
	for _, part := range parts {
		sum, err := hex.DecodeString(strings.Trim(aws.ToString(part.ETag), `"`))
		if err != nil {
			t.Fatal(err)
		}
		hash.Write(sum)
	}
	return fmt.Sprintf(`"%s-%d"`, hex.EncodeToString(hash.Sum(nil)), len(parts))
}

// 멀티파트 오브젝트를 partNumber 없이 받으면 ETag 가 파트 MD5 로 만든 "MD5-3" 이고 x-amz-mp-parts-count 가 없다
func TestGetObjectMultipartPartsCount(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	key := "TestGetObjectMultipartPartsCount"
	b := s.bucket(t, 70)
	body, parts := uploadPartNumberObject(t, s.client, b, key)
	eTag := multipartETag(t, parts)

	out, got := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)})
	if aws.ToString(out.ETag) != eTag || aws.ToInt64(out.ContentLength) != partNumberTotal || out.PartsCount != nil || got != string(body) {
		t.Fatalf("GET: ETag=%q want=%q Content-Length=%d PartsCount=%v", aws.ToString(out.ETag), eTag, aws.ToInt64(out.ContentLength), out.PartsCount)
	}
	head := headObject(t, s.client, b, key)
	if aws.ToString(head.ETag) != eTag || aws.ToInt64(head.ContentLength) != partNumberTotal || head.PartsCount != nil {
		t.Fatalf("HEAD: ETag=%q want=%q Content-Length=%d PartsCount=%v", aws.ToString(head.ETag), eTag, aws.ToInt64(head.ContentLength), head.PartsCount)
	}
}

// If-Match/If-None-Match 에 ETag 를 쉼표로 여러 개 주면 하나라도 같을 때 통과(If-Match)·304(If-None-Match)다
func TestGetObjectIfMatchETagList(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectIfMatchETagList"
	b := putDigits(t, s, 71, key)
	eTag := aws.ToString(headObject(t, s.client, b, key).ETag)
	hit := `"wrong", ` + eTag
	miss := `"wrong1", "wrong2"`

	for _, value := range []string{hit, `"wrong", *`} {
		if _, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), IfMatch: aws.String(value)}); body != "0123456789" {
			t.Fatalf("If-Match %s: body=%q", value, body)
		}
	}
	_, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), IfMatch: aws.String(miss)})
	assertS3Error(t, err, 412, "PreconditionFailed")

	_, err = s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), IfNoneMatch: aws.String(hit)})
	assertS3Status(t, err, 304)
	if _, body := getObjectBody(t, s.client, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), IfNoneMatch: aws.String(miss)}); body != "0123456789" {
		t.Fatalf("If-None-Match %s: body=%q", miss, body)
	}
}

// If-Match/If-None-Match 에 따옴표 없는 ETag 나 W/ 를 붙인 weak ETag 를 줘도 같은 ETag 로 본다
func TestGetObjectIfMatchETagFormat(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectIfMatchETagFormat"
	b := putDigits(t, s, 72, key)
	eTag := aws.ToString(headObject(t, s.client, b, key).ETag)

	for _, value := range []string{strings.Trim(eTag, `"`), "W/" + eTag} {
		out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), IfMatch: aws.String(value)})
		if err != nil {
			t.Fatalf("If-Match %s: %v", value, err)
		}
		out.Body.Close()
		_, err = s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key), IfNoneMatch: aws.String(value)})
		assertS3Status(t, err, 304)
	}
}

// Range 와 If-Range 를 함께 주면 ETag·Last-Modified 가 같을 때만 206, 다르면 전체 200 이다
func TestGetObjectIfRange(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	key := "TestGetObjectIfRange"
	b := putDigits(t, s, 73, key)
	head := headObject(t, s.client, b, key)
	eTag := aws.ToString(head.ETag)
	lastModified := aws.ToTime(head.LastModified).UTC()
	httpDate := func(value time.Time) string { return value.UTC().Format(http.TimeFormat) }
	get := func(value string, ranged bool) (*s3.GetObjectOutput, string) {
		t.Helper()
		in := &s3.GetObjectInput{Bucket: aws.String(b), Key: aws.String(key)}
		if ranged {
			in.Range = aws.String("bytes=0-4")
		}
		out, err := s.client.GetObject(ctx, in, withRequestHeader("If-Range", value))
		if err != nil {
			t.Fatalf("If-Range %s: %v", value, err)
		}
		defer out.Body.Close()
		body, err := io.ReadAll(out.Body)
		if err != nil {
			t.Fatal(err)
		}
		return out, string(body)
	}

	// ETag(W/ 포함)·Last-Modified 와 같으면 Range 대로 206 이다
	for _, value := range []string{eTag, "W/" + eTag, httpDate(lastModified)} {
		out, body := get(value, true)
		if aws.ToString(out.ContentRange) != "bytes 0-4/10" || body != "01234" {
			t.Fatalf("If-Range %s: Content-Range=%q body=%q", value, aws.ToString(out.ContentRange), body)
		}
	}

	// 다르면 Range 를 무시하고 전체를 200 으로 준다(Last-Modified 보다 늦은 날짜여도 같지 않으면 전체다)
	for _, value := range []string{`"wrong"`, httpDate(lastModified.Add(-24 * time.Hour)), httpDate(lastModified.Add(24 * time.Hour))} {
		out, body := get(value, true)
		if out.ContentRange != nil || body != "0123456789" {
			t.Fatalf("If-Range %s: Content-Range=%q body=%q", value, aws.ToString(out.ContentRange), body)
		}
	}

	// Range 가 없으면 If-Range 와 상관없이 전체다
	if _, body := get(eTag, false); body != "0123456789" {
		t.Fatalf("Range 없음: body=%q", body)
	}
}
