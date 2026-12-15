"""RFC 7231 (RFC 9110 5.6.7) HTTP-date tests: IMF-fixdate, RFC 850, asctime."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Tuple

import pytest
from botocore.exceptions import ClientError

from s3tests.data import main_data as md
from s3tests.test_base import S3TestBase

# 1994-11-06 08:49:37 GMT (일이 한 자리라 asctime 의 공백 채움을 확인할 수 있다)
PAST = datetime(1994, 11, 6, 8, 49, 37, tzinfo=timezone.utc)

_DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
_MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

IMF_FIXDATE_PATTERN = re.compile(
    r"^(Mon|Tue|Wed|Thu|Fri|Sat|Sun), [0-9]{2} (Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) "
    r"[0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} GMT$"
)


def format_imf_fixdate(t: datetime) -> str:
    """Sun, 06 Nov 1994 08:49:37 GMT (로케일과 무관하게 영어)"""
    t = t.astimezone(timezone.utc)
    return f"{_DAYS[t.weekday()][:3]}, {t.day:02d} {_MONTHS[t.month - 1]} {t.year:04d} {t:%H:%M:%S} GMT"


def format_rfc850(t: datetime) -> str:
    """Sunday, 06-Nov-94 08:49:37 GMT"""
    t = t.astimezone(timezone.utc)
    return f"{_DAYS[t.weekday()]}, {t.day:02d}-{_MONTHS[t.month - 1]}-{t.year % 100:02d} {t:%H:%M:%S} GMT"


def format_asctime(t: datetime) -> str:
    """Sun Nov  6 08:49:37 1994 (일은 폭 2 로 공백을 채운다)"""
    t = t.astimezone(timezone.utc)
    return f"{_DAYS[t.weekday()][:3]} {_MONTHS[t.month - 1]} {t.day:2d} {t:%H:%M:%S} {t.year:04d}"


FORMATS: List[Tuple[str, Callable[[datetime], str]]] = [
    ("IMF-fixdate", format_imf_fixdate),
    ("RFC850", format_rfc850),
    ("asctime", format_asctime),
]


def _status(exc: ClientError) -> int:
    return exc.response["ResponseMetadata"]["HTTPStatusCode"]


class TestHttpDate(S3TestBase):
    def _call(self, client: Any, operation: str, headers: Dict[str, str], call: Callable[[], Any]) -> Any:
        """날짜 문자열을 SDK 변환 없이 그대로 보내기 위해 서명 전에 헤더를 직접 넣는다."""
        return self.backend_call_with_headers(client, operation, headers, call)

    def _last_modified(self, client: Any, bucket_name: str, key: str) -> datetime:
        return client.head_object(Bucket=bucket_name, Key=key)["LastModified"].astimezone(timezone.utc)

    def _expect_status(self, status: int, call: Callable[[], Any]) -> None:
        with pytest.raises(ClientError) as exc_info:
            call()
        assert _status(exc_info.value) == status

    @pytest.mark.tag("RFC7231")
    def test_last_modified_imf_fixdate(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 1)
        key = "test_last_modified_imf_fixdate"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")

        for name, response in (
            ("GetObject", client.get_object(Bucket=bucket_name, Key=key)),
            ("HeadObject", client.head_object(Bucket=bucket_name, Key=key)),
        ):
            headers = response["ResponseMetadata"]["HTTPHeaders"]  # 파싱 전 원문
            for header in ("last-modified", "date"):
                value = headers.get(header)
                assert value is not None, f"{name}: {header} 헤더 없음"
                assert IMF_FIXDATE_PATTERN.match(value), f"{name}: {header} 가 IMF-fixdate 가 아님: {value}"

    @pytest.mark.tag("RFC7231")
    def test_get_object_if_modified_since_formats(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 2)
        key = "test_get_object_if_modified_since_formats"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        last_modified = self._last_modified(client, bucket_name, key)

        for name, fmt in FORMATS:
            # 과거 날짜 -> 수정되었으므로 200
            response = self._call(
                client, "GetObject", {"If-Modified-Since": fmt(PAST)},
                lambda: client.get_object(Bucket=bucket_name, Key=key),
            )
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 200, name
            assert self.get_body(response) == "bar", name

            # Last-Modified 와 같은 시각 -> 304 (헤더를 무시했다면 200)
            self._expect_status(304, lambda: self._call(
                client, "GetObject", {"If-Modified-Since": fmt(last_modified)},
                lambda: client.get_object(Bucket=bucket_name, Key=key),
            ))

    @pytest.mark.tag("RFC7231")
    def test_get_object_if_unmodified_since_formats(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 3)
        key = "test_get_object_if_unmodified_since_formats"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        last_modified = self._last_modified(client, bucket_name, key)

        for name, fmt in FORMATS:
            # 과거 날짜 -> 그 뒤에 수정되었으므로 412
            with pytest.raises(ClientError) as exc_info:
                self._call(
                    client, "GetObject", {"If-Unmodified-Since": fmt(PAST)},
                    lambda: client.get_object(Bucket=bucket_name, Key=key),
                )
            assert _status(exc_info.value) == 412, name
            assert exc_info.value.response["Error"]["Code"] == md.PRECONDITION_FAILED, name

            # Last-Modified 와 같은 시각 -> 200
            response = self._call(
                client, "GetObject", {"If-Unmodified-Since": fmt(last_modified)},
                lambda: client.get_object(Bucket=bucket_name, Key=key),
            )
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 200, name
            assert self.get_body(response) == "bar", name

    @pytest.mark.tag("RFC7231")
    def test_head_object_if_modified_since_formats(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 4)
        key = "test_head_object_if_modified_since_formats"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")
        last_modified = self._last_modified(client, bucket_name, key)

        for name, fmt in FORMATS:
            response = self._call(
                client, "HeadObject", {"If-Modified-Since": fmt(PAST)},
                lambda: client.head_object(Bucket=bucket_name, Key=key),
            )
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 200, name

            self._expect_status(304, lambda: self._call(
                client, "HeadObject", {"If-Modified-Since": fmt(last_modified)},
                lambda: client.head_object(Bucket=bucket_name, Key=key),
            ))

            self._expect_status(412, lambda: self._call(
                client, "HeadObject", {"If-Unmodified-Since": fmt(PAST)},
                lambda: client.head_object(Bucket=bucket_name, Key=key),
            ))

    @pytest.mark.tag("RFC7231")
    def test_copy_object_if_source_date_formats(self):
        client = self.get_client()
        bucket_name = self.create_bucket(client, 5)
        source_key = "test_copy_object_if_source_date_formats_src"
        client.put_object(Bucket=bucket_name, Key=source_key, Body=b"bar")
        last_modified = self._last_modified(client, bucket_name, source_key)
        copy_source = {"Bucket": bucket_name, "Key": source_key}

        for i, (name, fmt) in enumerate(FORMATS):
            target_key = f"test_copy_object_if_source_date_formats_dst_{i}"

            def copy() -> Any:
                return client.copy_object(Bucket=bucket_name, Key=target_key, CopySource=copy_source)

            # if-unmodified-since 가 과거 -> 412
            with pytest.raises(ClientError) as exc_info:
                self._call(client, "CopyObject", {"x-amz-copy-source-if-unmodified-since": fmt(PAST)}, copy)
            assert _status(exc_info.value) == 412, name
            assert exc_info.value.response["Error"]["Code"] == md.PRECONDITION_FAILED, name

            # if-modified-since 가 원본 Last-Modified 와 같은 초 -> 412
            with pytest.raises(ClientError) as exc_info:
                self._call(client, "CopyObject", {"x-amz-copy-source-if-modified-since": fmt(last_modified)}, copy)
            assert _status(exc_info.value) == 412, name
            assert exc_info.value.response["Error"]["Code"] == md.PRECONDITION_FAILED, name

            # if-modified-since 가 과거 -> 복사 성공
            response = self._call(client, "CopyObject", {"x-amz-copy-source-if-modified-since": fmt(PAST)}, copy)
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 200, name
            assert self.get_body(client.get_object(Bucket=bucket_name, Key=target_key)) == "bar", name

    @pytest.mark.tag("RFC7231")
    def test_conditional_invalid_date_ignored(self):
        """RFC 9110 13.1.3/13.1.4: 잘못된 날짜는 무시한다 (AWS 도 같다)."""
        client = self.get_client()
        bucket_name = self.create_bucket(client, 6)
        key = "test_conditional_invalid_date_ignored"
        client.put_object(Bucket=bucket_name, Key=key, Body=b"bar")

        for header in ("If-Modified-Since", "If-Unmodified-Since"):
            response = self._call(
                client, "GetObject", {header: "not-a-date"},
                lambda: client.get_object(Bucket=bucket_name, Key=key),
            )
            assert response["ResponseMetadata"]["HTTPStatusCode"] == 200, header
            assert self.get_body(response) == "bar", header
