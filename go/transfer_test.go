package s3tests

// 고수준 전송 도구(feature/s3/transfermanager)의 자동 멀티파트 업로드·병렬 다운로드를 검증한다.
// java testV2 Transfer(S3TransferManager + Java 멀티파트 클라이언트)와 1:1 로 맞춘다.
// 기준값·파트 크기·동시 수는 언어별 기본값이 달라서 모든 테스트에서 직접 지정한다.
// 준비와 검증은 일반 클라이언트로 하고, 검증 대상 호출만 transfermanager 로 한다.

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"hash/crc64"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const (
	// 멀티파트 시작 기준값
	transferThreshold = 8 * 1024 * 1024
	// 파트 크기. KSAN·AWS 의 최소 파트 크기
	transferPartSize = 5 * 1024 * 1024
	// 동시에 보내는 파트 요청 수
	transferConcurrency = 4
	// 5 + 5 + 2 MiB 로 나뉘어 마지막 파트가 짧은 크기
	transferMultipartSize = 12 * 1024 * 1024
)

// 고수준 전송 도구가 계산할 수 있는 체크섬 알고리즘 (Java Crt.CRT_ALGORITHMS 와 같음).
// transfermanager types 에는 CRC64NVME 상수가 없어서 문자열로 넘긴다
var transferAlgorithms = []string{"CRC32", "CRC32C", "CRC64NVME", "SHA1", "SHA256"}

// region helpers

// transferManager 는 일반 클라이언트와 같은 설정에 체크섬만 WHEN_SUPPORTED 로 바꾼 클라이언트로 전송 도구를 만든다.
// FailTimeout 을 주지 않으면 취소된 컨텍스트로 AbortMultipartUpload 를 보내 정리가 실패할 수 있다
func transferManager(s *suite, secure bool, getObjectType tmtypes.GetObjectType) *transfermanager.Client {
	options := s.client.Options()
	options.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenSupported
	options.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenSupported
	if secure {
		cfg := s.cfg
		cfg.Secure = true
		if endpoint := cfg.Endpoint(); endpoint != "" {
			options.BaseEndpoint = aws.String(endpoint)
		}
		options.HTTPClient = insecureHTTPClient()
	}
	return transfermanager.New(s3.New(options), func(o *transfermanager.Options) {
		o.MultipartUploadThreshold = transferThreshold
		o.PartSizeBytes = transferPartSize
		o.Concurrency = transferConcurrency
		o.FailTimeout = 30 * time.Second
		o.GetObjectType = getObjectType
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenSupported
	})
}

func transferUpload(tm *transfermanager.Client, input *transfermanager.UploadObjectInput, body io.Reader) (*transfermanager.UploadObjectOutput, error) {
	input.Body = body
	return tm.UploadObject(context.Background(), input)
}

func mustTransferUpload(t *testing.T, tm *transfermanager.Client, input *transfermanager.UploadObjectInput, data []byte) *transfermanager.UploadObjectOutput {
	t.Helper()
	out, err := transferUpload(tm, input, bytes.NewReader(data))
	if err != nil {
		t.Fatalf("UploadObject %s: %v", aws.ToString(input.Key), err)
	}
	return out
}

// transferDownload 는 전송 도구로 임시 파일에 받아 내용을 돌려준다
func transferDownload(t *testing.T, tm *transfermanager.Client, input *transfermanager.DownloadFileInput) ([]byte, error) {
	t.Helper()
	input.FilePath = filepath.Join(t.TempDir(), "transfer.bin")
	if _, err := tm.DownloadFile(context.Background(), input); err != nil {
		return nil, err
	}
	return os.ReadFile(input.FilePath)
}

func mustTransferDownload(t *testing.T, tm *transfermanager.Client, input *transfermanager.DownloadFileInput) []byte {
	t.Helper()
	data, err := transferDownload(t, tm, input)
	if err != nil {
		t.Fatalf("DownloadFile %s: %v", aws.ToString(input.Key), err)
	}
	return data
}

// transferEtagParts 는 ETag 의 "-N" 접미사로 파트 수를 얻는다. 단일 PUT 이면 0
func transferEtagParts(etag string) int {
	value := strings.ReplaceAll(etag, "\"", "")
	index := strings.LastIndex(value, "-")
	if index < 0 {
		return 0
	}
	n, _ := strconv.Atoi(value[index+1:])
	return n
}

func transferHead(t *testing.T, client *s3.Client, bucket, key string, partNumber int32, checksum bool) *s3.HeadObjectOutput {
	t.Helper()
	input := &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	if partNumber > 0 {
		input.PartNumber = aws.Int32(partNumber)
	}
	if checksum {
		input.ChecksumMode = types.ChecksumModeEnabled
	}
	out, err := client.HeadObject(context.Background(), input)
	if err != nil {
		t.Fatalf("HeadObject %s: %v", key, err)
	}
	return out
}

func transferCheckContent(t *testing.T, client *s3.Client, bucket, key string, data []byte) {
	t.Helper()
	out, err := client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatalf("GetObject %s: %v", key, err)
	}
	defer out.Body.Close()
	got, err := io.ReadAll(out.Body)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("GetObject %s: content differs (len %d, want %d)", key, len(got), len(data))
	}
}

// transferCheckParts 는 업로드가 기대한 파트 수·파트 크기로 나뉘었는지 확인한다. 파트 크기가 비어 있으면 단일 PUT 이다
func transferCheckParts(t *testing.T, client *s3.Client, bucket, key string, out *transfermanager.UploadObjectOutput, partSizes []int64) {
	t.Helper()
	if got := transferEtagParts(aws.ToString(out.ETag)); got != len(partSizes) {
		t.Fatalf("%s parts = %d, want %d (ETag %s)", key, got, len(partSizes), aws.ToString(out.ETag))
	}
	if head := transferHead(t, client, bucket, key, 0, false); aws.ToString(head.ETag) != aws.ToString(out.ETag) {
		t.Fatalf("%s ETag = %s, want %s", key, aws.ToString(head.ETag), aws.ToString(out.ETag))
	}
	sizes := make([]int64, 0, len(partSizes))
	for i := range partSizes {
		sizes = append(sizes, aws.ToInt64(transferHead(t, client, bucket, key, int32(i+1), false).ContentLength))
	}
	if len(partSizes) > 0 && !reflect.DeepEqual(sizes, partSizes) {
		t.Fatalf("%s part sizes = %v, want %v", key, sizes, partSizes)
	}
}

func transferChecksumBytes(algorithm string, data []byte) []byte {
	switch algorithm {
	case "CRC32":
		return binary.BigEndian.AppendUint32(nil, crc32.ChecksumIEEE(data))
	case "CRC32C":
		return binary.BigEndian.AppendUint32(nil, crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli)))
	case "CRC64NVME":
		return binary.BigEndian.AppendUint64(nil, crc64.Checksum(data, crc64.MakeTable(0x9A6C9329AC4BC9B5)))
	case "SHA1":
		sum := sha1.Sum(data)
		return sum[:]
	case "SHA256":
		sum := sha256.Sum256(data)
		return sum[:]
	}
	panic("unsupported checksum algorithm: " + algorithm)
}

func transferChecksumOf(algorithm string, data []byte) string {
	return base64.StdEncoding.EncodeToString(transferChecksumBytes(algorithm, data))
}

// transferCompositeChecksum 은 파트별 체크섬을 이어 붙여 다시 체크섬을 낸 COMPOSITE 값 ("값-N")
func transferCompositeChecksum(algorithm string, data []byte, partSize int) string {
	var joined []byte
	count := 0
	for offset := 0; offset < len(data); offset += partSize {
		joined = append(joined, transferChecksumBytes(algorithm, data[offset:min(len(data), offset+partSize)])...)
		count++
	}
	return transferChecksumOf(algorithm, joined) + "-" + strconv.Itoa(count)
}

func transferStoredChecksum(head *s3.HeadObjectOutput, algorithm string) string {
	switch algorithm {
	case "CRC32":
		return aws.ToString(head.ChecksumCRC32)
	case "CRC32C":
		return aws.ToString(head.ChecksumCRC32C)
	case "CRC64NVME":
		return aws.ToString(head.ChecksumCRC64NVME)
	case "SHA1":
		return aws.ToString(head.ChecksumSHA1)
	case "SHA256":
		return aws.ToString(head.ChecksumSHA256)
	}
	return ""
}

// transferPutMultipart 는 일반 클라이언트로 파트 크기대로 멀티파트 업로드한다 (다운로드 테스트 준비용)
func transferPutMultipart(t *testing.T, client *s3.Client, bucket, key string, data []byte, sseC bool) {
	t.Helper()
	ctx := context.Background()
	create := &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	if sseC {
		create.SSECustomerAlgorithm, create.SSECustomerKey, create.SSECustomerKeyMD5 = aws.String(sseCAlgorithm), aws.String(sseCKey), aws.String(sseCKeyMD5)
	}
	upload, err := client.CreateMultipartUpload(ctx, create)
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	var parts []types.CompletedPart
	for offset := 0; offset < len(data); offset += transferPartSize {
		partNumber := aws.Int32(int32(len(parts) + 1))
		input := &s3.UploadPartInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: upload.UploadId, PartNumber: partNumber,
			Body: bytes.NewReader(data[offset:min(len(data), offset+transferPartSize)])}
		if sseC {
			input.SSECustomerAlgorithm, input.SSECustomerKey, input.SSECustomerKeyMD5 = aws.String(sseCAlgorithm), aws.String(sseCKey), aws.String(sseCKeyMD5)
		}
		out, err := client.UploadPart(ctx, input)
		if err != nil {
			t.Fatalf("UploadPart %d: %v", aws.ToInt32(partNumber), err)
		}
		parts = append(parts, types.CompletedPart{PartNumber: partNumber, ETag: out.ETag})
	}
	complete := &s3.CompleteMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: upload.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}}
	if sseC {
		complete.SSECustomerAlgorithm, complete.SSECustomerKey, complete.SSECustomerKeyMD5 = aws.String(sseCAlgorithm), aws.String(sseCKey), aws.String(sseCKeyMD5)
	}
	if _, err := client.CompleteMultipartUpload(ctx, complete); err != nil {
		t.Fatalf("CompleteMultipartUpload: %v", err)
	}
}

// transferHTTPSClient 는 SSE-C 처럼 TLS 가 필요한 준비·검증 요청용 일반 클라이언트다
func transferHTTPSClient(s *suite) *s3.Client {
	options := s.client.Options()
	cfg := s.cfg
	cfg.Secure = true
	if endpoint := cfg.Endpoint(); endpoint != "" {
		options.BaseEndpoint = aws.String(endpoint)
	}
	options.HTTPClient = insecureHTTPClient()
	return s3.New(options)
}

// transferUnknownLengthReader 는 길이를 알려 주지 않는(Seeker 가 아닌) 본문이다
type transferUnknownLengthReader struct{ r io.Reader }

func (u transferUnknownLengthReader) Read(p []byte) (int, error) { return u.r.Read(p) }

// transferFailingReader 는 정해진 위치까지 읽으면 오류를 돌려준다
type transferFailingReader struct {
	data   []byte
	failAt int
	pos    int
}

func (f *transferFailingReader) Read(p []byte) (int, error) {
	if f.pos >= f.failAt {
		return 0, errors.New("upload source failed at " + strconv.Itoa(f.pos))
	}
	n := copy(p, f.data[f.pos:f.failAt])
	f.pos += n
	return n, nil
}

// endregion

// region 멀티파트 시작 기준·파트 분할

// 기준값보다 1 바이트 작은 업로드는 단일 PutObject 로 올라가는지 확인
func TestTransferUploadBelowThreshold(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 1)
	key := "below"
	data := randomTextToLong(transferThreshold - 1)

	out := mustTransferUpload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}, data)
	transferCheckParts(t, s.client, bucket, key, out, nil)
	transferCheckContent(t, s.client, bucket, key, data)
}

// 기준값과 같은 크기의 업로드가 나뉘는지 확인
func TestTransferUploadAtThreshold(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 2)
	key := "at"
	data := randomTextToLong(transferThreshold)

	// transfermanager 는 기준값과 같으면 멀티파트(5 + 3 MiB)로 올린다 (n < threshold 일 때만 단일 PUT).
	// Java 멀티파트 클라이언트는 단일 PutObject 로 올린다
	out := mustTransferUpload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}, data)
	transferCheckParts(t, s.client, bucket, key, out, []int64{transferPartSize, transferThreshold - transferPartSize})
	transferCheckContent(t, s.client, bucket, key, data)
}

// 기준값보다 1 바이트 큰 업로드가 두 파트로 나뉘는지 확인
func TestTransferUploadAboveThreshold(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 3)
	key := "above"
	data := randomTextToLong(transferThreshold + 1)

	out := mustTransferUpload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}, data)
	transferCheckParts(t, s.client, bucket, key, out, []int64{transferPartSize, transferThreshold + 1 - transferPartSize})
	transferCheckContent(t, s.client, bucket, key, data)
}

// 파트 크기의 배수가 아니면 마지막 파트만 짧은지 확인
func TestTransferUploadLastPartShort(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 4)
	key := "short"
	data := randomTextToLong(transferMultipartSize)

	out := mustTransferUpload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}, data)
	transferCheckParts(t, s.client, bucket, key, out, []int64{transferPartSize, transferPartSize, transferMultipartSize - 2*transferPartSize})
	transferCheckContent(t, s.client, bucket, key, data)
}

// 파트 크기의 배수면 모든 파트 크기가 같은지 확인
func TestTransferUploadPartSizeMultiple(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 5)
	key := "multiple"
	data := randomTextToLong(3 * transferPartSize)

	out := mustTransferUpload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}, data)
	transferCheckParts(t, s.client, bucket, key, out, []int64{transferPartSize, transferPartSize, transferPartSize})
	transferCheckContent(t, s.client, bucket, key, data)
}

// 0 바이트 업로드가 단일 PutObject 로 올라가는지 확인
func TestTransferUploadEmpty(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 6)
	key := "empty"

	out := mustTransferUpload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}, []byte{})
	transferCheckParts(t, s.client, bucket, key, out, nil)
	if got := aws.ToInt64(transferHead(t, s.client, bucket, key, 0, false).ContentLength); got != 0 {
		t.Fatalf("ContentLength = %d, want 0", got)
	}
}

// 없는 버킷에 업로드하면 단일·멀티파트 모두 404 NoSuchBucket 인지 확인
func TestTransferUploadNoSuchBucket(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucketNameOnly(7)
	tm := transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts)

	_, err := transferUpload(tm, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String("single")}, bytes.NewReader(randomTextToLong(100)))
	assertS3Error(t, err, 404, "NoSuchBucket")
	_, err = transferUpload(tm, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String("multipart")}, bytes.NewReader(randomTextToLong(transferThreshold+1)))
	assertS3Error(t, err, 404, "NoSuchBucket")
}

// 길이를 모르는 본문도 파트 크기로 나눠 올리는지 확인
func TestTransferUploadStream(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 8)
	key := "stream"
	data := randomTextToLong(transferMultipartSize)

	out, err := transferUpload(transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)},
		transferUnknownLengthReader{bytes.NewReader(data)})
	if err != nil {
		t.Fatalf("UploadObject: %v", err)
	}
	transferCheckParts(t, s.client, bucket, key, out, []int64{transferPartSize, transferPartSize, transferMultipartSize - 2*transferPartSize})
	transferCheckContent(t, s.client, bucket, key, data)
}

// endregion

// region 헤더 전달

// 메타데이터·Content-Type·Cache-Control·Content-Disposition 이 멀티파트 업로드에 전달되는지 확인
func TestTransferUploadMetadata(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 9)
	key := "metadata"
	metadata := map[string]string{"x-test-a": "value-a", "x-test-b": "value-b"}

	out := mustTransferUpload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		Metadata: metadata, ContentType: aws.String("text/x-transfer"), CacheControl: aws.String("max-age=60"), ContentDisposition: aws.String("attachment")},
		randomTextToLong(transferMultipartSize))
	if got := transferEtagParts(aws.ToString(out.ETag)); got != 3 {
		t.Fatalf("parts = %d, want 3", got)
	}

	// CreateMultipartUpload 로 넘어간 헤더가 최종 오브젝트에 남는다
	head := transferHead(t, s.client, bucket, key, 0, false)
	if !reflect.DeepEqual(head.Metadata, metadata) {
		t.Fatalf("Metadata = %v, want %v", head.Metadata, metadata)
	}
	if aws.ToString(head.ContentType) != "text/x-transfer" || aws.ToString(head.CacheControl) != "max-age=60" || aws.ToString(head.ContentDisposition) != "attachment" {
		t.Fatalf("ContentType=%q CacheControl=%q ContentDisposition=%q", aws.ToString(head.ContentType), aws.ToString(head.CacheControl), aws.ToString(head.ContentDisposition))
	}
}

// 태그가 멀티파트 업로드에 전달되는지 확인
func TestTransferUploadTagging(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 10)
	key := "tagging"

	out := mustTransferUpload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		Tagging: aws.String("a=1&b=2")}, randomTextToLong(transferMultipartSize))
	if got := transferEtagParts(aws.ToString(out.ETag)); got != 3 {
		t.Fatalf("parts = %d, want 3", got)
	}

	tags, err := s.client.GetObjectTagging(context.Background(), &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, tag := range tags.TagSet {
		got[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
	}
	if !reflect.DeepEqual(got, map[string]string{"a": "1", "b": "2"}) {
		t.Fatalf("tags = %v", got)
	}
}

// canned ACL 이 멀티파트 업로드에 전달되는지 확인
func TestTransferUploadAcl(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := ownershipBucket(t, s, types.ObjectOwnershipObjectWriter, 11)
	key := "acl"
	data := randomTextToLong(transferMultipartSize)

	out := mustTransferUpload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		ACL: tmtypes.ObjectCannedACLPublicRead}, data)
	if got := transferEtagParts(aws.ToString(out.ETag)); got != 3 {
		t.Fatalf("parts = %d, want 3", got)
	}

	// public-read 가 CreateMultipartUpload 로 넘어가 AllUsers READ 가 붙는다
	acl, err := s.client.GetObjectAcl(context.Background(), &s3.GetObjectAclInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, grant := range acl.Grants {
		if grant.Grantee != nil && grant.Grantee.Type == types.TypeGroup && aws.ToString(grant.Grantee.URI) == "http://acs.amazonaws.com/groups/global/AllUsers" && grant.Permission == types.PermissionRead {
			found = true
		}
	}
	if !found {
		t.Fatalf("AllUsers READ grant not found: %#v", acl.Grants)
	}
	transferCheckContent(t, anonymousClient(s), bucket, key, data)
}

// SSE-S3 가 멀티파트 업로드에 전달되는지 확인
func TestTransferUploadSseS3(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 12)
	key := "sse-s3"
	data := randomTextToLong(transferMultipartSize)

	out := mustTransferUpload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		ServerSideEncryption: tmtypes.ServerSideEncryptionAes256}, data)
	if got := transferEtagParts(aws.ToString(out.ETag)); got != 3 {
		t.Fatalf("parts = %d, want 3", got)
	}

	if got := transferHead(t, s.client, bucket, key, 0, false).ServerSideEncryption; got != types.ServerSideEncryptionAes256 {
		t.Fatalf("ServerSideEncryption = %q", got)
	}
	transferCheckContent(t, s.client, bucket, key, data)
}

// SSE-C 키가 멀티파트 업로드의 모든 요청에 전달되는지 확인
func TestTransferUploadSseC(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	client := transferHTTPSClient(s)
	bucket := ssecBucket(t, s, 13)
	key := "sse-c"
	data := randomTextToLong(transferMultipartSize)

	// SSE-C 헤더는 CreateMultipartUpload 뿐 아니라 UploadPart·CompleteMultipartUpload 에도 붙어야 한다
	out := mustTransferUpload(t, transferManager(s, true, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		SSECustomerAlgorithm: aws.String(sseCAlgorithm), SSECustomerKey: aws.String(sseCKey), SSECustomerKeyMD5: aws.String(sseCKeyMD5)}, data)
	if got := transferEtagParts(aws.ToString(out.ETag)); got != 3 {
		t.Fatalf("parts = %d, want 3", got)
	}

	got, err := client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		SSECustomerAlgorithm: aws.String(sseCAlgorithm), SSECustomerKey: aws.String(sseCKey), SSECustomerKeyMD5: aws.String(sseCKeyMD5)})
	if err != nil {
		t.Fatalf("GetObject SSE-C: %v", err)
	}
	body, _ := io.ReadAll(got.Body)
	got.Body.Close()
	if aws.ToString(got.SSECustomerAlgorithm) != sseCAlgorithm || !bytes.Equal(body, data) {
		t.Fatalf("GetObject SSE-C algorithm=%q content equal=%v", aws.ToString(got.SSECustomerAlgorithm), bytes.Equal(body, data))
	}

	// 키 없이 받으면 400
	_, err = client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	assertS3Error(t, err, 400, "InvalidRequest")
}

// Object Lock 보존·Legal Hold 가 멀티파트 업로드에 전달되는지 확인
func TestTransferUploadObjectLock(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := lockBucket(t, s, 14)
	defer unlockAllPolicyLock(t, s, bucket)
	key := "lock"
	retainUntil := time.Now().UTC().AddDate(0, 0, 1).Truncate(time.Second)

	out := mustTransferUpload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		ObjectLockMode: tmtypes.ObjectLockModeGovernance, ObjectLockRetainUntilDate: aws.Time(retainUntil), ObjectLockLegalHoldStatus: tmtypes.ObjectLockLegalHoldStatusOn},
		randomTextToLong(transferMultipartSize))
	if got := transferEtagParts(aws.ToString(out.ETag)); got != 3 {
		t.Fatalf("parts = %d, want 3", got)
	}

	ctx := context.Background()
	retention, err := s.client.GetObjectRetention(ctx, &s3.GetObjectRetentionInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if retention.Retention.Mode != types.ObjectLockRetentionModeGovernance || !aws.ToTime(retention.Retention.RetainUntilDate).Equal(retainUntil) {
		t.Fatalf("Retention = %s %v, want GOVERNANCE %v", retention.Retention.Mode, aws.ToTime(retention.Retention.RetainUntilDate), retainUntil)
	}
	hold, err := s.client.GetObjectLegalHold(ctx, &s3.GetObjectLegalHoldInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if hold.LegalHold.Status != types.ObjectLockLegalHoldStatusOn {
		t.Fatalf("LegalHold = %s", hold.LegalHold.Status)
	}
}

// endregion

// region 체크섬

// 알고리즘을 주지 않은 업로드의 기본 체크섬과 타입 확인
func TestTransferUploadChecksumDefault(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 16)
	single := randomTextToLong(transferThreshold - 1)
	multipart := randomTextToLong(transferMultipartSize)
	tm := transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts)

	// 알고리즘을 주지 않아도 CRC32 로 올라간다
	mustTransferUpload(t, tm, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String("single")}, single)
	head := transferHead(t, s.client, bucket, "single", 0, true)
	if aws.ToString(head.ChecksumCRC32) != transferChecksumOf("CRC32", single) || head.ChecksumType != types.ChecksumTypeFullObject {
		t.Fatalf("single CRC32=%q type=%q", aws.ToString(head.ChecksumCRC32), head.ChecksumType)
	}

	// 멀티파트는 파트별 CRC32 를 모아 COMPOSITE 로 완료한다
	mustTransferUpload(t, tm, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String("multipart")}, multipart)
	head = transferHead(t, s.client, bucket, "multipart", 0, true)
	if head.ChecksumType != types.ChecksumTypeComposite {
		t.Fatalf("multipart ChecksumType = %q, want COMPOSITE", head.ChecksumType)
	}
	if want := transferCompositeChecksum("CRC32", multipart, transferPartSize); aws.ToString(head.ChecksumCRC32) != want {
		t.Fatalf("multipart CRC32 = %q, want %q", aws.ToString(head.ChecksumCRC32), want)
	}
}

// 체크섬 알고리즘 5종을 지정한 멀티파트 업로드의 체크섬 타입·값 확인
func TestTransferUploadChecksumAlgorithm(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 17)
	data := randomTextToLong(transferMultipartSize)
	tm := transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts)

	for _, algorithm := range transferAlgorithms {
		key := "multipart/" + algorithm
		out := mustTransferUpload(t, tm, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
			ChecksumAlgorithm: tmtypes.ChecksumAlgorithm(algorithm)}, data)
		if got := transferEtagParts(aws.ToString(out.ETag)); got != 3 {
			t.Fatalf("%s parts = %d, want 3", key, got)
		}

		// COMPOSITE 를 지원하지 않는 CRC64NVME 만 FULL_OBJECT 로 완료한다
		head := transferHead(t, s.client, bucket, key, 0, true)
		wantType, want := types.ChecksumTypeComposite, transferCompositeChecksum(algorithm, data, transferPartSize)
		if algorithm == "CRC64NVME" {
			wantType, want = types.ChecksumTypeFullObject, transferChecksumOf(algorithm, data)
		}
		if head.ChecksumType != wantType {
			t.Fatalf("%s ChecksumType = %q, want %q", key, head.ChecksumType, wantType)
		}
		if got := transferStoredChecksum(head, algorithm); got != want {
			t.Fatalf("%s checksum = %q, want %q", key, got, want)
		}
	}
}

// endregion

// region 다운로드

// 크기별 오브젝트를 파일로 받아 내용이 같은지 확인
func TestTransferDownloadSizes(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 18)
	tm := transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts)

	// 단일 PutObject 로 올린 오브젝트를 크기별로 받는다
	for _, size := range []int{0, 1, transferPartSize - 1, transferPartSize, transferPartSize + 1, transferMultipartSize} {
		key := "size-" + strconv.Itoa(size)
		data := randomTextToLong(size)
		if _, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(data)}); err != nil {
			t.Fatalf("PutObject %s: %v", key, err)
		}
		if got := mustTransferDownload(t, tm, &transfermanager.DownloadFileInput{Bucket: aws.String(bucket), Key: aws.String(key)}); !bytes.Equal(got, data) {
			t.Fatalf("%s content differs (len %d, want %d)", key, len(got), len(data))
		}
	}
}

// 멀티파트 오브젝트를 파일로 받아 내용이 같은지 확인
func TestTransferDownloadMultipartObject(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 19)
	key := "multipart"
	data := randomTextToLong(transferMultipartSize)
	transferPutMultipart(t, s.client, bucket, key, data, false)
	if got := aws.ToInt32(transferHead(t, s.client, bucket, key, 1, false).PartsCount); got != 3 {
		t.Fatalf("PartsCount = %d, want 3", got)
	}

	// 멀티파트 오브젝트는 파트 단위(PART)로 나눠 받는다
	got := mustTransferDownload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.DownloadFileInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if !bytes.Equal(got, data) {
		t.Fatalf("content differs (len %d, want %d)", len(got), len(data))
	}
}

// 단일 오브젝트를 Range 요청으로 나눠 받는지 확인
func TestTransferDownloadRangeParallel(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 20)
	key := "range"
	data := randomTextToLong(transferMultipartSize)
	if _, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(data)}); err != nil {
		t.Fatal(err)
	}

	// 단일 PutObject 로 올린 오브젝트를 파트 크기 단위 Range 요청으로 나눠 받는다
	got := mustTransferDownload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectRanges), &transfermanager.DownloadFileInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if !bytes.Equal(got, data) {
		t.Fatalf("content differs (len %d, want %d)", len(got), len(data))
	}
}

// 없는 키를 받으면 404 NoSuchKey 인지 확인
func TestTransferDownloadNotFound(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 21)

	_, err := transferDownload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.DownloadFileInput{Bucket: aws.String(bucket), Key: aws.String("missing")})
	assertS3Error(t, err, 404, "NoSuchKey")
}

// SSE-C 멀티파트 오브젝트를 키를 붙여 받을 수 있는지 확인
func TestTransferDownloadSseC(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	client := transferHTTPSClient(s)
	bucket := ssecBucket(t, s, 22)
	key := "sse-c"
	data := randomTextToLong(transferMultipartSize)
	transferPutMultipart(t, client, bucket, key, data, true)

	// 파트 요청마다 SSE-C 헤더를 붙여야 받을 수 있다
	got := mustTransferDownload(t, transferManager(s, true, tmtypes.GetObjectParts), &transfermanager.DownloadFileInput{Bucket: aws.String(bucket), Key: aws.String(key),
		SSECustomerAlgorithm: aws.String(sseCAlgorithm), SSECustomerKey: aws.String(sseCKey), SSECustomerKeyMD5: aws.String(sseCKeyMD5)})
	if !bytes.Equal(got, data) {
		t.Fatalf("content differs (len %d, want %d)", len(got), len(data))
	}
}

// endregion

// region 실패 정리

// 업로드 본문이 중간에 실패하면 멀티파트 업로드를 중단해 남기지 않는지 확인
func TestTransferUploadAbortOnFailure(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 23)
	key := "abort"
	data := randomTextToLong(transferMultipartSize)

	// 7 MiB 지점에서 읽기가 실패하는 본문. 두 번째 파트를 만드는 중에 실패한다
	_, err := transferUpload(transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		ContentLength: aws.Int64(int64(len(data)))}, &transferFailingReader{data: data, failAt: 7 * 1024 * 1024})
	if err == nil {
		t.Fatal("UploadObject succeeded, want error")
	}

	// 실패하면 AbortMultipartUpload 로 진행 중인 업로드를 지운다
	uploads, err := s.client.ListMultipartUploads(context.Background(), &s3.ListMultipartUploadsInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if len(uploads.Uploads) != 0 {
		t.Fatalf("multipart uploads left: %d", len(uploads.Uploads))
	}
	_, err = s.client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err == nil {
		t.Fatal("HeadObject succeeded, want 404")
	}
}

// endregion

// region 추가 helpers

// 어떤 오브젝트와도 맞지 않는 ETag
const transferWrongETag = `"00000000000000000000000000000000"`

// transferHookReader 는 정해진 위치를 걸치는 읽기가 처음 올 때 hook 을 실행하고, 그 뒤로는 그대로 읽힌다
type transferHookReader struct {
	data  []byte
	at    int
	hook  func()
	pos   int
	fired bool
}

func (h *transferHookReader) Read(p []byte) (int, error) {
	if h.pos >= len(h.data) {
		return 0, io.EOF
	}
	if !h.fired && h.pos+len(p) > h.at {
		h.fired = true
		h.hook()
	}
	n := copy(p, h.data[h.pos:])
	h.pos += n
	return n, nil
}

// transferWaitUploadID 는 key 의 멀티파트 업로드가 보일 때까지 기다려 업로드 ID 를 돌려준다 (최대 10초)
func transferWaitUploadID(t *testing.T, client *s3.Client, bucket, key string) string {
	for range 100 {
		out, err := client.ListMultipartUploads(context.Background(), &s3.ListMultipartUploadsInput{Bucket: aws.String(bucket), Prefix: aws.String(key)})
		if err == nil && len(out.Uploads) > 0 {
			return aws.ToString(out.Uploads[0].UploadId)
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Errorf("multipart upload not found: %s", key)
	return ""
}

// transferWaitParts 는 업로드에 파트가 count 개 올라갈 때까지 기다린다 (최대 30초)
func transferWaitParts(t *testing.T, client *s3.Client, bucket, key, uploadID string, count int) {
	for range 300 {
		out, err := client.ListParts(context.Background(), &s3.ListPartsInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: aws.String(uploadID)})
		if err == nil && len(out.Parts) >= count {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Errorf("parts not uploaded: %s", key)
}

// transferRemainingUploads 는 남은 멀티파트 업로드 수다. 비동기로 정리하는 SDK 가 있어 기대값이 될 때까지 잠시 기다리며 센다
func transferRemainingUploads(t *testing.T, client *s3.Client, bucket string, expected int) int {
	t.Helper()
	count := -1
	for range 20 {
		out, err := client.ListMultipartUploads(context.Background(), &s3.ListMultipartUploadsInput{Bucket: aws.String(bucket)})
		if err != nil {
			t.Fatal(err)
		}
		count = len(out.Uploads)
		if count == expected {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	return count
}

func transferAssertNoObject(t *testing.T, client *s3.Client, bucket, key string) {
	t.Helper()
	if _, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}); err == nil {
		t.Fatalf("HeadObject %s succeeded, want 404", key)
	}
}

// endregion

// region 조건부 쓰기

// If-None-Match:* 멀티파트 업로드는 없는 키에만 올라가고 있으면 412 인지 확인
func TestTransferUploadIfNoneMatch(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 24)
	key := "if-none-match"
	data := randomTextToLong(transferMultipartSize)
	tm := transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts)

	// 없는 키에는 올라간다
	out := mustTransferUpload(t, tm, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), IfNoneMatch: aws.String("*")}, data)
	if got := transferEtagParts(aws.ToString(out.ETag)); got != 3 {
		t.Fatalf("parts = %d, want 3", got)
	}

	// 같은 키가 있으면 CompleteMultipartUpload 가 412 로 실패하고 기존 내용이 남는다
	_, err := transferUpload(tm, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), IfNoneMatch: aws.String("*")},
		bytes.NewReader(randomTextToLong(transferMultipartSize)))
	assertS3Error(t, err, 412, "PreconditionFailed")
	transferCheckContent(t, s.client, bucket, key, data)
}

// If-Match 멀티파트 업로드는 ETag 가 맞을 때만 덮어쓰고 틀리면 412 인지 확인
func TestTransferUploadIfMatch(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 25)
	key := "if-match"
	put, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader("old")})
	if err != nil {
		t.Fatal(err)
	}
	data := randomTextToLong(transferMultipartSize)
	tm := transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts)

	// ETag 가 맞으면 덮어쓴다
	out := mustTransferUpload(t, tm, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), IfMatch: put.ETag}, data)
	if got := transferEtagParts(aws.ToString(out.ETag)); got != 3 {
		t.Fatalf("parts = %d, want 3", got)
	}
	transferCheckContent(t, s.client, bucket, key, data)

	// 바뀌기 전 ETag 로는 412
	_, err = transferUpload(tm, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), IfMatch: put.ETag},
		bytes.NewReader(randomTextToLong(transferMultipartSize)))
	assertS3Error(t, err, 412, "PreconditionFailed")
	transferCheckContent(t, s.client, bucket, key, data)
}

// 기준값보다 작은 단일 PutObject 에도 If-None-Match 가 적용되는지 확인
func TestTransferUploadIfNoneMatchSingle(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 26)
	key := "if-none-match-single"
	data := randomTextToLong(transferThreshold - 1)
	tm := transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts)

	// 기준값보다 작으면 단일 PutObject 에 If-None-Match 가 붙는다
	out := mustTransferUpload(t, tm, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), IfNoneMatch: aws.String("*")}, data)
	if got := transferEtagParts(aws.ToString(out.ETag)); got != 0 {
		t.Fatalf("parts = %d, want 0", got)
	}

	_, err := transferUpload(tm, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), IfNoneMatch: aws.String("*")},
		bytes.NewReader(randomTextToLong(100)))
	assertS3Error(t, err, 412, "PreconditionFailed")
	transferCheckContent(t, s.client, bucket, key, data)
}

// endregion

// region 전체 객체 체크섬

// 미리 계산한 전체 CRC32 로 멀티파트를 FULL_OBJECT 로 완료하는지 확인
func TestTransferUploadChecksumFullObject(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 27)
	key := "full-object"
	data := randomTextToLong(transferMultipartSize)
	crc := transferChecksumOf("CRC32", data)

	// 미리 계산한 전체 CRC32 를 주면 FULL_OBJECT 로 완료한다 (Go 는 ChecksumType 도 함께 준다)
	out := mustTransferUpload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		ChecksumCRC32: aws.String(crc), ChecksumType: tmtypes.ChecksumTypeFullObject}, data)
	if got := transferEtagParts(aws.ToString(out.ETag)); got != 3 {
		t.Fatalf("parts = %d, want 3", got)
	}

	head := transferHead(t, s.client, bucket, key, 0, true)
	if head.ChecksumType != types.ChecksumTypeFullObject || aws.ToString(head.ChecksumCRC32) != crc {
		t.Fatalf("ChecksumType=%q CRC32=%q, want FULL_OBJECT %q", head.ChecksumType, aws.ToString(head.ChecksumCRC32), crc)
	}
}

// 틀린 전체 CRC32 로 올린 멀티파트가 400 으로 실패하는지 확인
func TestTransferUploadChecksumMismatch(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 28)
	key := "mismatch"
	data := randomTextToLong(transferMultipartSize)
	wrong := transferChecksumOf("CRC32", randomTextToLong(100))

	// 틀린 전체 CRC32 는 CompleteMultipartUpload 에서 400 이고 오브젝트가 생기지 않는다
	_, err := transferUpload(transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		ChecksumCRC32: aws.String(wrong), ChecksumType: tmtypes.ChecksumTypeFullObject}, bytes.NewReader(data))
	var responseErr *smithyhttp.ResponseError
	if !errors.As(err, &responseErr) || responseErr.HTTPStatusCode() != 400 {
		t.Fatalf("UploadObject err = %v, want HTTP 400", err)
	}
	transferAssertNoObject(t, s.client, bucket, key)
}

// endregion

// region 다운로드 옵션

// If-Match 다운로드는 ETag 가 맞을 때만 받고 틀리면 412 인지 확인
func TestTransferDownloadIfMatch(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 29)
	key := "if-match"
	data := randomTextToLong(transferMultipartSize)
	transferPutMultipart(t, s.client, bucket, key, data, false)
	etag := transferHead(t, s.client, bucket, key, 0, false).ETag
	tm := transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts)

	// ETag 가 맞으면 받고, 틀리면 412
	if got := mustTransferDownload(t, tm, &transfermanager.DownloadFileInput{Bucket: aws.String(bucket), Key: aws.String(key), IfMatch: etag}); !bytes.Equal(got, data) {
		t.Fatalf("content differs (len %d, want %d)", len(got), len(data))
	}
	_, err := transferDownload(t, tm, &transfermanager.DownloadFileInput{Bucket: aws.String(bucket), Key: aws.String(key), IfMatch: aws.String(transferWrongETag)})
	assertS3Error(t, err, 412, "PreconditionFailed")
}

// 버전을 지정한 다운로드가 이전 버전을 받는지 확인
func TestTransferDownloadVersion(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 30)
	ctx := context.Background()
	if _, err := s.client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: aws.String(bucket),
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}}); err != nil {
		t.Fatal(err)
	}
	key := "version"
	first := randomTextToLong(transferMultipartSize)
	transferPutMultipart(t, s.client, bucket, key, first, false)
	versionID := transferHead(t, s.client, bucket, key, 0, false).VersionId
	second := randomTextToLong(transferPartSize + 1)
	if _, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(second)}); err != nil {
		t.Fatal(err)
	}
	tm := transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts)

	// 버전을 지정하면 이전 버전(멀티파트)을, 안 하면 최신 버전을 받는다
	if got := mustTransferDownload(t, tm, &transfermanager.DownloadFileInput{Bucket: aws.String(bucket), Key: aws.String(key), VersionID: versionID}); !bytes.Equal(got, first) {
		t.Fatalf("version content differs (len %d, want %d)", len(got), len(first))
	}
	if got := mustTransferDownload(t, tm, &transfermanager.DownloadFileInput{Bucket: aws.String(bucket), Key: aws.String(key)}); !bytes.Equal(got, second) {
		t.Fatalf("latest content differs (len %d, want %d)", len(got), len(second))
	}
}

// 사용자가 지정한 Range 만 받는지 확인
func TestTransferDownloadUserRange(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 31)
	key := "range"
	data := randomTextToLong(transferMultipartSize)
	if _, err := s.client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(data)}); err != nil {
		t.Fatal(err)
	}
	start, end := 4*1024*1024, 6*1024*1024-1

	// 파트 경계(5 MiB)를 걸친 범위만 받는다. transfermanager 는 RANGE 모드에서만 Range 를 쓰고 PART 모드에서는 무시한다
	got := mustTransferDownload(t, transferManager(s, s.cfg.Secure, tmtypes.GetObjectRanges), &transfermanager.DownloadFileInput{Bucket: aws.String(bucket), Key: aws.String(key),
		Range: aws.String("bytes=" + strconv.Itoa(start) + "-" + strconv.Itoa(end))})
	if !bytes.Equal(got, data[start:end+1]) {
		t.Fatalf("range content differs (len %d, want %d)", len(got), end-start+1)
	}
}

// 응답 체크섬 검증을 켜고 단일·멀티파트 오브젝트를 받을 수 있는지 확인
func TestTransferDownloadChecksumValidation(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 32)
	single := randomTextToLong(transferThreshold - 1)
	multipart := randomTextToLong(transferMultipartSize)
	tm := transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts)

	// CRC32 로 올린 단일·멀티파트 오브젝트를 응답 체크섬 검증을 켜고 받는다
	mustTransferUpload(t, tm, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String("single"), ChecksumAlgorithm: tmtypes.ChecksumAlgorithmCrc32}, single)
	mustTransferUpload(t, tm, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String("multipart"), ChecksumAlgorithm: tmtypes.ChecksumAlgorithmCrc32}, multipart)
	for key, data := range map[string][]byte{"single": single, "multipart": multipart} {
		got := mustTransferDownload(t, tm, &transfermanager.DownloadFileInput{Bucket: aws.String(bucket), Key: aws.String(key), ChecksumMode: tmtypes.ChecksumModeEnabled})
		if !bytes.Equal(got, data) {
			t.Fatalf("%s content differs (len %d, want %d)", key, len(got), len(data))
		}
	}
}

// endregion

// region 취소·외부 중단

// 업로드를 취소하면 오브젝트와 멀티파트 업로드가 남지 않는지 확인
func TestTransferUploadCancel(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 33)
	key := "cancel"
	data := randomTextToLong(transferMultipartSize)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 업로드 중에 사용자가 취소한다. transfermanager 는 기준값(8 MiB)까지 먼저 읽은 뒤 CreateMultipartUpload 를 보내므로
	// 다른 언어(7 MiB)와 달리 세 번째 파트를 읽을 때(10 MiB 를 걸친 읽기) 취소한다
	body := &transferHookReader{data: data, at: 2 * transferPartSize, hook: func() {
		transferWaitUploadID(t, s.client, bucket, key)
		cancel()
	}}
	_, err := transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts).UploadObject(ctx, &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		ContentLength: aws.Int64(int64(len(data))), Body: body})
	if err == nil {
		t.Fatal("UploadObject succeeded, want cancel error")
	}

	// 취소하면 오브젝트는 생기지 않고 진행 중인 멀티파트 업로드도 지운다 (FailTimeout 으로 새 컨텍스트에서 Abort)
	if got := transferRemainingUploads(t, s.client, bucket, 0); got != 0 {
		t.Fatalf("multipart uploads left: %d", got)
	}
	transferAssertNoObject(t, s.client, bucket, key)
}

// 진행 중인 업로드를 다른 클라이언트가 중단하면 404 NoSuchUpload 로 실패하는지 확인
func TestTransferUploadAbortedExternally(t *testing.T) {
	t.Parallel()

	s := newSuite(t)
	bucket := s.bucket(t, 34)
	key := "aborted"
	data := randomTextToLong(transferMultipartSize)

	// 세 번째 파트를 읽기 전(10 MiB)에 앞의 두 파트가 다 올라가기를 기다렸다가 다른 클라이언트가 업로드를 중단한다.
	// 보내는 중인 파트가 없어야 연결이 끊기지 않고, 세 번째 UploadPart 가 404 NoSuchUpload 로 실패한다
	body := &transferHookReader{data: data, at: 2 * transferPartSize, hook: func() {
		uploadID := transferWaitUploadID(t, s.client, bucket, key)
		transferWaitParts(t, s.client, bucket, key, uploadID, 2)
		if _, err := s.client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key), UploadId: aws.String(uploadID)}); err != nil {
			t.Errorf("AbortMultipartUpload: %v", err)
		}
	}}
	_, err := transferUpload(transferManager(s, s.cfg.Secure, tmtypes.GetObjectParts), &transfermanager.UploadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key),
		ContentLength: aws.Int64(int64(len(data)))}, body)
	assertS3Error(t, err, 404, "NoSuchUpload")

	if got := transferRemainingUploads(t, s.client, bucket, 0); got != 0 {
		t.Fatalf("multipart uploads left: %d", got)
	}
	transferAssertNoObject(t, s.client, bucket, key)
}

// endregion
