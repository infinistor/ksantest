/*
* Copyright (c) 2021 PSPACE, inc. KSAN Development Team ksan@pspace.co.kr
* KSAN is a suite of free software: you can redistribute it and/or modify it under the terms of
* the GNU General Public License as published by the Free Software Foundation, either version
* 3 of the License. See LICENSE for details
*
* 본 프로그램 및 관련 소스코드, 문서 등 모든 자료는 있는 그대로 제공이 됩니다.
* KSAN 프로젝트의 개발자 및 개발사는 이 프로그램을 사용한 결과에 따른 어떠한 책임도 지지 않습니다.
* KSAN 개발팀은 사전 공지, 허락, 동의 없이 KSAN 개발에 관련된 모든 결과물에 대한 LICENSE 방식을 변경 할 권리가 있습니다.
*/
package org.example.Utility;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.regex.Pattern;

/** presigned URL 처럼 서명이 이미 들어간 URL 을 그대로 요청하고 상태 코드·헤더·본문을 돌려준다. */
public final class SimpleHttp {
	private SimpleHttp() {
	}

	private static final Pattern ERROR_CODE = Pattern.compile("<Code>(.*?)</Code>");

	/** 요청 결과 */
	public record Result(int status, HttpHeaders headers, String body) {
		public String header(String name) {
			return headers.firstValue(name).orElse(null);
		}

		/** 오류 응답 본문의 &lt;Code&gt; */
		public String errorCode() {
			var matcher = ERROR_CODE.matcher(body);
			return matcher.find() ? matcher.group(1) : null;
		}
	}

	/** url 을 HTTP/1.1 로 GET 한다. */
	public static Result get(String url) {
		try {
			var response = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
					.send(HttpRequest.newBuilder(URI.create(url)).GET().build(), HttpResponse.BodyHandlers.ofString());
			return new Result(response.statusCode(), response.headers(), response.body());
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException(e);
		}
	}
}
