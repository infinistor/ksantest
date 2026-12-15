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
package org.example.Data;

import java.util.Map;

public class BackendHeaders {
	public static final String S3_NOT_ACTIVATED = "This S3 is not active.";

	public static final String HEADER_DATA = "NONE";

	public static final String IFS_ADMIN = "x-ifs-admin";
	public static final String IFS_BACKEND = "x-ifs-backend";
	public static final String IFS_VERSION_ID = "x-ifs-version-id";
	public static final String DELETE_MARKER_VERSION_ID = "x-ifs-delete-marker-version-id";

	public static final String HEADER_REPLICATION = "x-ifs-replication";
	public static final String HEADER_LOGGING = "x-ifs-logging";
	public static final String HEADER_LIFECYCLE = "x-ifs-lifecycle";
	public static final String HEADER_INVENTORY = "x-ifs-inventory";

	public static final String HEADER_USER_AGENT = "User-Agent";
	public static final String HEADER_USER_AGENT_VALUE = "s3tests/1.1.0";
	public static final String HEADER_USER_AGENT_REPLICATION = HEADER_USER_AGENT_VALUE + " replication";
	public static final String HEADER_USER_AGENT_LOGGING = HEADER_USER_AGENT_VALUE + " logging";
	public static final String HEADER_USER_AGENT_LIFECYCLE = HEADER_USER_AGENT_VALUE + " lifecycle";
	public static final String HEADER_USER_AGENT_INVENTORY = HEADER_USER_AGENT_VALUE + " inventory";
	public static final String HEADER_USER_AGENT_NOTIFICATION = HEADER_USER_AGENT_VALUE + " notification";

	public static final String HEADER_REPLICATION_STATUS = "x-amz-replication-status";
	public static final String HEADER_REPLICATION_STATUS_COMPLETED = "COMPLETED";
	public static final String HEADER_REPLICATION_STATUS_PENDING = "PENDING";
	public static final String HEADER_REPLICATION_STATUS_FAILED = "FAILED";
	public static final String HEADER_REPLICATION_STATUS_REPLICA = "REPLICA";

	public static final String S3_VALUE_VERSION_ID = "?versionId=";
	public static final String S3_NULL_VERSION = "null";

	public static final String KSAN_BACKEND = "x-ksan-backend";
	public static final String KSAN_VERSION_ID = "x-ksan-version-id";
	public static final String KSAN_DELETE_MARKER_VERSION_ID = "x-ksan-delete-marker-version-id";
	public static final String KSAN_REPLICATION = "x-ksan-replication";
	public static final String KSAN_ADMIN = "x-ksan-admin";
	public static final String KSAN_LIFECYCLE = "x-ksan-lifecycle";
	public static final String KSAN_LOGGING = "x-ksan-logging";
	/** 복제본에 남길 원본 수정 시각, ifs 모드 (DB 정렬 값: Long.MAX_VALUE - epoch 나노초 + 1) */
	public static final String IFS_TIMESTAMP = "x-ifs-timestamp";
	/** 복제본에 남길 원본 수정 시각, ksan 모드 (epoch 나노초) */
	public static final String KSAN_LAST_MODIFIED = "x-ksan-lastmodified";

	/** 수명주기 송신기가 붙이는 헤더 (복제 헤더가 없다) */
	public static final Map<String, String> LIFECYCLE_HEADERS = Map.of(
			KSAN_BACKEND, HEADER_DATA,
			KSAN_LIFECYCLE, HEADER_DATA,
			HEADER_USER_AGENT, HEADER_USER_AGENT_LIFECYCLE);

	/** 로그 전달 송신기가 붙이는 헤더 (복제 헤더가 없다) */
	public static final Map<String, String> LOGGING_HEADERS = Map.of(
			KSAN_BACKEND, HEADER_DATA,
			KSAN_LOGGING, HEADER_DATA,
			HEADER_USER_AGENT, HEADER_USER_AGENT_LOGGING);
}
