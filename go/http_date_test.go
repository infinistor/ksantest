package s3tests

import (
	"context"
	"fmt"
	"io"
	"regexp"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// RFC7231 (RFC 9110 5.6.7) HTTP-date 형식 테스트. 조건부 헤더는 SDK 타입 필드(항상 IMF-fixdate)
// 대신 서명 전에 원문 헤더 문자열로 넣는다 (backendHeaders).

// 1994-11-06 08:49:37 GMT. 일(6)이 한 자리라 asctime 의 공백 채움을 확인한다.
var httpDatePast = time.Date(1994, 11, 6, 8, 49, 37, 0, time.UTC)

var imfFixdatePattern = regexp.MustCompile(`^(Mon|Tue|Wed|Thu|Fri|Sat|Sun), [0-9]{2} (Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) [0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} GMT$`)

type httpDateFormat struct {
	name   string
	layout string
}

// 영어 요일·월 이름을 쓰는 Go 레이아웃. asctime 의 "_2" 는 공백으로 채운 두 자리 일이다.
var httpDateFormats = []httpDateFormat{
	{"IMF-fixdate", "Mon, 02 Jan 2006 15:04:05 GMT"},
	{"RFC850", "Monday, 02-Jan-06 15:04:05 GMT"},
	{"asctime", "Mon Jan _2 15:04:05 2006"},
}

func (f httpDateFormat) format(at time.Time) string {
	return at.UTC().Format(f.layout)
}

func httpDateHeader(name, value string) func(*s3.Options) {
	return func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, backendHeaders("http-date-"+name, map[string]string{name: value}))
	}
}

func httpDateRawHeaders(t *testing.T, raw any) (lastModified, date string) {
	t.Helper()
	response, ok := raw.(*smithyhttp.Response)
	if !ok || response == nil {
		t.Fatal("raw HTTP response not found in result metadata")
	}
	return response.Header.Get("Last-Modified"), response.Header.Get("Date")
}

// Last-Modified 와 Date 응답 헤더 원문이 IMF-fixdate(두 자리 일) 인지 확인한다 (GetObject, HeadObject)
// RFC7231
func TestLastModifiedImfFixdate(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, key := s.bucket(t, 1), "TestLastModifiedImfFixdate"
	put(t, s, bucket, key, "bar", nil)

	get, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, get.Body)
	get.Body.Close()
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	for op, raw := range map[string]any{
		"GetObject":  awsmiddleware.GetRawResponse(get.ResultMetadata),
		"HeadObject": awsmiddleware.GetRawResponse(head.ResultMetadata),
	} {
		lastModified, date := httpDateRawHeaders(t, raw)
		if !imfFixdatePattern.MatchString(lastModified) {
			t.Errorf("%s Last-Modified = %q, want IMF-fixdate", op, lastModified)
		}
		if !imfFixdatePattern.MatchString(date) {
			t.Errorf("%s Date = %q, want IMF-fixdate", op, date)
		}
	}
}

func httpDateGet(s *suite, bucket, key string, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	out, err := s.client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}, opts...)
	if err == nil {
		_, _ = io.Copy(io.Discard, out.Body)
		out.Body.Close()
	}
	return out, err
}

// If-Modified-Since 를 세 가지 날짜 형식으로 보낸다: 과거 -> 200, Last-Modified -> 304 (GetObject)
// RFC7231
func TestGetObjectIfModifiedSinceFormats(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 2), "TestGetObjectIfModifiedSinceFormats"
	put(t, s, bucket, key, "bar", nil)
	lastModified := *headObject(t, s.client, bucket, key).LastModified
	for _, f := range httpDateFormats {
		if _, err := httpDateGet(s, bucket, key, httpDateHeader("If-Modified-Since", f.format(httpDatePast))); err != nil {
			t.Errorf("%s past: %v", f.name, err)
		}
		_, err := httpDateGet(s, bucket, key, httpDateHeader("If-Modified-Since", f.format(lastModified)))
		if err == nil {
			t.Errorf("%s Last-Modified: want 304, got success", f.name)
			continue
		}
		assertHTTPError(t, err, 304)
	}
}

// If-Unmodified-Since 를 세 가지 날짜 형식으로 보낸다: 과거 -> 412, Last-Modified -> 200 (GetObject)
// RFC7231
func TestGetObjectIfUnmodifiedSinceFormats(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 3), "TestGetObjectIfUnmodifiedSinceFormats"
	put(t, s, bucket, key, "bar", nil)
	lastModified := *headObject(t, s.client, bucket, key).LastModified
	for _, f := range httpDateFormats {
		_, err := httpDateGet(s, bucket, key, httpDateHeader("If-Unmodified-Since", f.format(httpDatePast)))
		if err == nil {
			t.Errorf("%s past: want 412, got success", f.name)
		} else {
			assertS3Error(t, err, 412, "PreconditionFailed")
		}
		if _, err := httpDateGet(s, bucket, key, httpDateHeader("If-Unmodified-Since", f.format(lastModified))); err != nil {
			t.Errorf("%s Last-Modified: %v", f.name, err)
		}
	}
}

// HeadObject 에서 If-Modified-Since 과거 -> 200, Last-Modified -> 304, If-Unmodified-Since 과거 -> 412
// RFC7231
func TestHeadObjectIfModifiedSinceFormats(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, key := s.bucket(t, 4), "TestHeadObjectIfModifiedSinceFormats"
	put(t, s, bucket, key, "bar", nil)
	lastModified := *headObject(t, s.client, bucket, key).LastModified
	input := func() *s3.HeadObjectInput {
		return &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	}
	for _, f := range httpDateFormats {
		if _, err := s.client.HeadObject(ctx, input(), httpDateHeader("If-Modified-Since", f.format(httpDatePast))); err != nil {
			t.Errorf("%s If-Modified-Since past: %v", f.name, err)
		}
		_, err := s.client.HeadObject(ctx, input(), httpDateHeader("If-Modified-Since", f.format(lastModified)))
		if err == nil {
			t.Errorf("%s If-Modified-Since Last-Modified: want 304, got success", f.name)
		} else {
			assertHTTPError(t, err, 304)
		}
		_, err = s.client.HeadObject(ctx, input(), httpDateHeader("If-Unmodified-Since", f.format(httpDatePast)))
		if err == nil {
			t.Errorf("%s If-Unmodified-Since past: want 412, got success", f.name)
		} else {
			assertHTTPError(t, err, 412)
		}
	}
}

// x-amz-copy-source-if-(un)modified-since 를 세 가지 날짜 형식으로 보낸다
// unmodified 과거 -> 412, modified 원본 Last-Modified -> 412, modified 과거 -> 복사 성공
// RFC7231
func TestCopyObjectIfSourceDateFormats(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	ctx := context.Background()
	bucket, source := s.bucket(t, 5), "TestCopyObjectIfSourceDateFormats"
	put(t, s, bucket, source, "bar", nil)
	lastModified := *headObject(t, s.client, bucket, source).LastModified
	for i, f := range httpDateFormats {
		copyInput := func(target string) *s3.CopyObjectInput {
			return &s3.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String(target), CopySource: copySource(bucket, source, "")}
		}
		target := fmt.Sprintf("%sTarget%d", source, i)
		_, err := s.client.CopyObject(ctx, copyInput(target), httpDateHeader("x-amz-copy-source-if-unmodified-since", f.format(httpDatePast)))
		if err == nil {
			t.Errorf("%s unmodified-since past: want 412, got success", f.name)
		} else {
			assertS3Error(t, err, 412, "PreconditionFailed")
		}
		_, err = s.client.CopyObject(ctx, copyInput(target), httpDateHeader("x-amz-copy-source-if-modified-since", f.format(lastModified)))
		if err == nil {
			t.Errorf("%s modified-since Last-Modified: want 412, got success", f.name)
		} else {
			assertS3Error(t, err, 412, "PreconditionFailed")
		}
		if _, err := s.client.CopyObject(ctx, copyInput(target), httpDateHeader("x-amz-copy-source-if-modified-since", f.format(httpDatePast))); err != nil {
			t.Errorf("%s modified-since past: %v", f.name, err)
			continue
		}
		assertCopied(t, s.client, bucket, target, "bar", nil)
	}
}

// 잘못된 날짜 값은 무시하고 조건 없이 처리한다 (RFC 9110 13.1.3, 13.1.4)
// RFC7231
func TestConditionalInvalidDateIgnored(t *testing.T) {
	t.Parallel()
	s := newSuite(t)
	bucket, key := s.bucket(t, 6), "TestConditionalInvalidDateIgnored"
	put(t, s, bucket, key, "bar", nil)
	for _, name := range []string{"If-Modified-Since", "If-Unmodified-Since"} {
		if _, err := httpDateGet(s, bucket, key, httpDateHeader(name, "not-a-date")); err != nil {
			t.Errorf("%s not-a-date: want 200, got %v", name, err)
		}
	}
}
