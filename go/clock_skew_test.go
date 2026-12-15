package s3tests

import (
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Go SDK 의 시계 보정(Clock Skew Correction) 동작 확인.
// Go SDK 는 클라이언트마다 시차(s3.Client.timeOffset)를 기억해 서명 시각에 더한다.
// 서버가 시각 오류로 거부하면 응답 Date 헤더로 시차를 다시 계산해 재요청한다.
// 시차가 클라이언트 단위라 다른 테스트에 영향이 없어 병렬로 돌린다.

// clockSkew: 서명 시각을 어긋나게 할 크기. 서버 허용 오차를 확실히 넘겨야 한다.
// AWS 는 15분, KSAN 은 설정(MaxTimeSkew)에 따르며 기본값이 9000초(2.5시간)라 1일로 둔다.
const clockSkew = 24 * time.Hour

// clockSkewTolerance: 보정 뒤 남는 시차 허용 범위. 응답 Date 헤더가 초 단위이고 왕복 시간이 있다.
const clockSkewTolerance = time.Minute

// 기억한 시차가 1일 틀렸을 때 SDK 가 서버 시각으로 보정해 재요청에 성공하는지 확인
func TestClockSkewCorrected(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 1)
	key := "obj"
	client := s3.New(s.client.Options())
	offset := clientTimeOffset(t, client)
	offset.Store(int64(clockSkew))

	// 첫 요청은 1일 빠른 시각으로 서명돼 거부되고, SDK 가 보정해 재요청한다.
	out, err := client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader(key)})
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	// 시차는 성공 응답으로도 갱신되므로, 실제로 거부 후 재요청했는지는 시도 기록으로 확인한다.
	attempts, ok := retry.GetAttemptResults(out.ResultMetadata)
	if !ok || len(attempts.Results) != 2 {
		t.Fatalf("시도 기록 = %+v, want 거부 1회 + 재요청 성공 1회", attempts.Results)
	}
	assertAPIErrorCode(t, attempts.Results[0].Err, "RequestTimeTooSkewed")
	if !attempts.Results[0].Retried {
		t.Fatalf("첫 시도가 재요청되지 않았습니다: %+v", attempts.Results[0])
	}

	// 서버 시각으로 다시 계산한 시차는 0 근처여야 한다.
	if got := time.Duration(offset.Load()); got.Abs() > clockSkewTolerance {
		t.Fatalf("보정 뒤 시차 = %v, want 0 근처", got)
	}

	// 보정된 시차로 다음 요청은 바로 성공한다.
	get, err := client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatalf("GetObject: %v", err)
	}
	defer get.Body.Close()
	body, err := io.ReadAll(get.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != key {
		t.Fatalf("body = %q, want %q", body, key)
	}
}

// DisableClockSkewCorrection 을 켜면 서명 시각이 1일 어긋나도 보정하지 않고 RequestTimeTooSkewed 로 실패하는지 확인
func TestClockSkewNotCorrected(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 2)
	key := "obj"
	client := s3.New(s.client.Options(), func(o *s3.Options) {
		o.DisableClockSkewCorrection = true
		// 보정을 끄면 기억한 시차를 서명에 쓰지 않으므로, 서명기에서 직접 시각을 어긋나게 한다.
		o.HTTPSignerV4 = skewedSigner{inner: o.HTTPSignerV4, skew: clockSkew}
		// 복사해 온 옵션에는 기존 서명기로 만든 인증 스킴이 들어 있어, 비워야 새 서명기로 다시 만든다.
		o.AuthSchemes = nil
	})
	// 보정이 꺼졌으면 기억한 시차는 서명에 쓰이지도, 응답으로 고쳐지지도 않아야 한다.
	offset := clientTimeOffset(t, client)
	offset.Store(int64(clockSkew))

	_, err := client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader(key)})
	assertS3Error(t, err, http.StatusForbidden, "RequestTimeTooSkewed")

	if got := time.Duration(offset.Load()); got != clockSkew {
		t.Fatalf("보정을 껐는데 시차가 바뀌었습니다: %v, want %v", got, clockSkew)
	}
}

// clientTimeOffset: 클라이언트가 기억하는 시차(나노초). 공개되지 않은 필드라 reflect·unsafe 로 꺼낸다.
// SDK 를 올려 이름이나 타입이 바뀌면 원인을 알 수 있게 바로 실패시킨다.
func clientTimeOffset(t *testing.T, client *s3.Client) *atomic.Int64 {
	t.Helper()
	field := reflect.ValueOf(client).Elem().FieldByName("timeOffset")
	if !field.IsValid() || field.Type() != reflect.TypeOf((*atomic.Int64)(nil)) {
		t.Fatalf("s3.Client.timeOffset(*atomic.Int64) 필드를 찾지 못했습니다. SDK 버전이 바뀌어 시계 보정 내부 구현이 달라졌는지 확인하세요.")
	}
	offset := reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Interface().(*atomic.Int64)
	if offset == nil {
		t.Fatal("s3.Client.timeOffset 이 초기화되지 않았습니다")
	}
	return offset
}

// skewedSigner: 서명 시각에 skew 를 더해 서명한다. 로컬 시계가 skew 만큼 어긋난 것처럼 보낸다.
type skewedSigner struct {
	inner s3.HTTPSignerV4
	skew  time.Duration
}

func (s skewedSigner) SignHTTP(ctx context.Context, credentials aws.Credentials, r *http.Request, payloadHash string, service string, region string, signingTime time.Time, optFns ...func(*v4.SignerOptions)) error {
	if s.inner == nil {
		return errors.New("기본 서명기가 없습니다")
	}
	return s.inner.SignHTTP(ctx, credentials, r, payloadHash, service, region, signingTime.Add(s.skew), optFns...)
}
