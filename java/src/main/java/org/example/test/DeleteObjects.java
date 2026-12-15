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
package org.example.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.ArrayList;
import java.util.List;

import org.apache.http.HttpStatus;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.amazonaws.AmazonServiceException;
import com.amazonaws.services.s3.model.BucketVersioningConfiguration;
import com.amazonaws.services.s3.model.DeleteObjectsRequest;
import com.amazonaws.services.s3.model.DeleteObjectsRequest.KeyVersion;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.model.MultiObjectDeleteException;
import org.example.Data.MainData;

public class DeleteObjects extends TestBase {
	@Test
	@Tag("ListObject")
	public void testMultiObjectDelete() {
		var keyNames = List.of("testMultiObjectDelete0", "testMultiObjectDelete1", "testMultiObjectDelete2");
		var client = getClient();
		var bucketName = createObjects(client, 1, keyNames);

		var listResponse = client.listObjects(bucketName);
		assertEquals(keyNames.size(), listResponse.getObjectSummaries().size());

		var objectList = getKeyVersions(keyNames);
		var delResponse = client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectList));

		assertEquals(keyNames.size(), delResponse.getDeletedObjects().size());

		listResponse = client.listObjects(bucketName);
		assertEquals(0, listResponse.getObjectSummaries().size());

		delResponse = client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectList));
		assertEquals(keyNames.size(), delResponse.getDeletedObjects().size());

		listResponse = client.listObjects(bucketName);
		assertEquals(0, listResponse.getObjectSummaries().size());
	}

	@Test
	@Tag("ListObjectsV2")
	public void testMultiObjectV2Delete() {
		var keyNames = List.of("testMultiObjectV2Delete0", "testMultiObjectV2Delete1", "testMultiObjectV2Delete2");
		var client = getClient();
		var bucketName = createObjects(client, 2, keyNames);

		var listResponse = client.listObjectsV2(bucketName);
		assertEquals(keyNames.size(), listResponse.getObjectSummaries().size());

		var objectList = getKeyVersions(keyNames);
		var delResponse = client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectList));

		assertEquals(keyNames.size(), delResponse.getDeletedObjects().size());

		listResponse = client.listObjectsV2(bucketName);
		assertEquals(0, listResponse.getObjectSummaries().size());

		delResponse = client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectList));
		assertEquals(keyNames.size(), delResponse.getDeletedObjects().size());

		listResponse = client.listObjectsV2(bucketName);
		assertEquals(0, listResponse.getObjectSummaries().size());
	}

	@Test
	@Tag("Versioning")
	public void testMultiObjectDeleteVersions() {
		var client = getClient();
		var bucketName = createBucket(client, 3);
		var keyNames = List.of("testMultiObjectDeleteVersions0", "testMultiObjectDeleteVersions1",
				"testMultiObjectDeleteVersions2");

		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		for (var Key : keyNames)
			createMultipleVersions(client, bucketName, Key, 3, false);

		var listResponse = client.listObjectsV2(bucketName);
		assertEquals(keyNames.size(), listResponse.getObjectSummaries().size());

		var objectList = getKeyVersions(keyNames);
		var delResponse = client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectList));

		assertEquals(keyNames.size(), delResponse.getDeletedObjects().size());

		listResponse = client.listObjectsV2(bucketName);
		assertEquals(0, listResponse.getObjectSummaries().size());

		delResponse = client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectList));
		assertEquals(keyNames.size(), delResponse.getDeletedObjects().size());

		listResponse = client.listObjectsV2(bucketName);
		assertEquals(0, listResponse.getObjectSummaries().size());
	}

	@Test
	@Tag("quiet")
	public void testMultiObjectDeleteQuiet() {
		var keyNames = List.of("testMultiObjectDeleteQuiet0", "testMultiObjectDeleteQuiet1",
				"testMultiObjectDeleteQuiet2");
		var client = getClient();
		var bucketName = createObjects(client, 4, keyNames);

		var listResponse = client.listObjects(bucketName);
		assertEquals(keyNames.size(), listResponse.getObjectSummaries().size());

		var objectList = getKeyVersions(keyNames);
		var delResponse = client
				.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectList).withQuiet(true));

		assertEquals(0, delResponse.getDeletedObjects().size());

		listResponse = client.listObjects(bucketName);
		assertEquals(0, listResponse.getObjectSummaries().size());
	}

	@Test
	@Tag("Directory")
	public void testDirectoryDelete() {
		var keyNames = List.of("a/b/", "a/b/c/d/testDirectoryDelete1", "a/b/c/d/testDirectoryDelete2", "1/2/",
				"1/2/3/4/testDirectoryDelete1", "q/w/e/r/testDirectoryDelete");
		var client = getClient();
		var bucketName = createObjects(client, 5, keyNames);

		var listResponse = client.listObjects(bucketName);
		assertEquals(keyNames.size(), listResponse.getObjectSummaries().size());

		client.deleteObject(bucketName, "a/b/");
		client.deleteObject(bucketName, "1/2/");
		client.deleteObject(bucketName, "q/w/");

		listResponse = client.listObjects(bucketName);
		assertEquals(4, listResponse.getObjectSummaries().size());

		client.deleteObject(bucketName, "a/b/");
		client.deleteObject(bucketName, "1/2/");
		client.deleteObject(bucketName, "q/w/");

		listResponse = client.listObjects(bucketName);
		assertEquals(4, listResponse.getObjectSummaries().size());
	}

	@Test
	@Tag("versioning")
	public void testDirectoryDeleteVersions() {
		var keyNames = List.of("a/", "a/testDirectoryDeleteVersions1", "a/testDirectoryDeleteVersions2", "b/",
				"b/testDirectoryDeleteVersions1");
		var client = getClient();
		var bucketName = createBucket(client, 6);

		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		for (var Key : keyNames)
			createMultipleVersion(client, bucketName, Key, 3, false, "");

		var listResponse = client.listObjects(bucketName);
		assertEquals(keyNames.size(), listResponse.getObjectSummaries().size());

		var versResponse = client.listVersions(bucketName, "");
		assertEquals(15, versResponse.getVersionSummaries().size());

		client.deleteObject(bucketName, "a/");

		listResponse = client.listObjects(bucketName);
		assertEquals(4, listResponse.getObjectSummaries().size());

		versResponse = client.listVersions(bucketName, "");
		assertEquals(16, versResponse.getVersionSummaries().size());

		var deleteList = List.of("a/testDirectoryDeleteVersions1", "a/testDirectoryDeleteVersions2");
		var objectList = getKeyVersions(deleteList);

		var delResponse = client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectList));
		assertEquals(2, delResponse.getDeletedObjects().size());

		versResponse = client.listVersions(bucketName, "");
		assertEquals(18, versResponse.getVersionSummaries().size());
	}

	@Test
	@Tag("DeleteObjects")
	public void testDeleteObjects() {
		var client = getClient();
		var bucketName = createBucket(client, 7);
		var keyCount = 100;
		var keyNames = new ArrayList<String>();

		for (var i = 0; i < keyCount; i++) {
			// key-001
			var key = String.format("testDeleteObjects-%03d", i);

			keyNames.add(key);
			client.putObject(bucketName, key, key);
		}

		// 100개의 오브젝트가 있는지 확인
		var listResponse = client.listObjects(bucketName);
		assertEquals(keyCount, listResponse.getObjectSummaries().size());

		// 모두 삭제
		var objectList = getKeyVersions(keyNames);
		client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectList));
		client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectList));

		// 0개의 오브젝트가 있는지 확인
		listResponse = client.listObjects(bucketName);
		assertEquals(0, listResponse.getObjectSummaries().size());

		// 모두 올바르게 삭제되었는지 확인
		for (var key : keyNames) {
			var e = assertThrows(AmazonServiceException.class, () -> client.getObjectMetadata(bucketName, key));
			assertEquals(HttpStatus.SC_NOT_FOUND, e.getStatusCode());
		}
	}

	@Test
	@Tag("versioning")
	public void testDeleteObjectsWithVersioning() {
		var client = getClient();
		var bucketName = createBucket(client, 8);
		var prefix = "testDeleteObjectsWithVersioning";
		var keyNames = List.of(
				prefix + "-0",
				prefix + "-1",
				prefix + "-2",
				prefix + "-3",
				prefix + "-4");

		// 1. 버킷 생성 및 버저닝 설정
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);

		// 2. 오브젝트 5개 업로드 * 2개 버전
		for (var key : keyNames) {
			createMultipleVersions(client, bucketName, key, 2, false);
		}

		// 2-1. 각 오브젝트의 nonCurrent version(첫 번째 버전) 수집
		var versResponse = client.listVersions(bucketName, "");
		var allVersions = getVersions(versResponse.getVersionSummaries());
		var nonCurrentVersions = new ArrayList<KeyVersion>();

		// 각 key별로 가장 오래된 버전(nonCurrent) 찾기
		for (var key : keyNames) {
			var keyVersions = new ArrayList<com.amazonaws.services.s3.model.S3VersionSummary>();
			for (var version : allVersions) {
				if (version.getKey().equals(key)) {
					keyVersions.add(version);
				}
			}
			// 가장 오래된 버전(첫 번째 버전) 추가
			if (!keyVersions.isEmpty()) {
				var oldestVersion = keyVersions.get(keyVersions.size() - 1); // 가장 오래된 버전
				nonCurrentVersions.add(new KeyVersion(oldestVersion.getKey(), oldestVersion.getVersionId()));
			}
		}

		// 3. 버전 정보를 추가하지 않고 오브젝트 삭제 + nonCurrent version 삭제 (섞여있는 경우)
		var objectList = getKeyVersions(keyNames);
		var mixedDeleteList = new ArrayList<KeyVersion>();
		mixedDeleteList.addAll(objectList); // 버전 정보 없는 삭제 (deleteMarker 생성)
		mixedDeleteList.addAll(nonCurrentVersions); // 버전 정보 포함 삭제 (nonCurrent version 삭제)

		var delResponse = client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(mixedDeleteList));
		assertEquals(keyNames.size() + nonCurrentVersions.size(), delResponse.getDeletedObjects().size());

		// 4. deleteMarker 갯수가 5개, version object 갯수가 5개인지 확인
		versResponse = client.listVersions(bucketName, "");
		var deleteMarkers = getDeleteMarkers(versResponse.getVersionSummaries());
		var remainingVersions = getVersions(versResponse.getVersionSummaries());
		assertEquals(5, deleteMarkers.size());
		assertEquals(5, remainingVersions.size()); // 10개에서 5개 nonCurrent 삭제되어 5개 남음

		// 5. deleteMarker와 버전정보를 포함한 오브젝트 삭제(DeleteObjects)
		var finalVersions = getVersions(versResponse.getVersionSummaries());
		var finalDeleteMarkers = getDeleteMarkers(versResponse.getVersionSummaries());
		var deleteList = new ArrayList<KeyVersion>();

		// 모든 버전을 삭제 리스트에 추가
		for (var version : finalVersions) {
			deleteList.add(new KeyVersion(version.getKey(), version.getVersionId()));
		}

		// 모든 deleteMarker를 삭제 리스트에 추가
		for (var deleteMarker : finalDeleteMarkers) {
			deleteList.add(new KeyVersion(deleteMarker.getKey(), deleteMarker.getVersionId()));
		}

		delResponse = client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(deleteList));
		assertEquals(finalVersions.size() + finalDeleteMarkers.size(), delResponse.getDeletedObjects().size());

		// 6. listVersions로 완전히 삭제됨을 확인
		versResponse = client.listVersions(bucketName, "");
		assertEquals(0, versResponse.getVersionSummaries().size());
	}

	@Test
	@Tag("versioning")
	public void testDeleteObjectsWithVersioningDeleteMarker() {
		var client = getClient();
		var bucketName = createBucket(client, 9);
		var key = "testDeleteObjectsWithVersioningDeleteMarker";

		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);

		client.putObject(bucketName, key, key);

		client.deleteObject(bucketName, key);

		var versResponse = client.listVersions(bucketName, "");
		var versions = getVersions(versResponse.getVersionSummaries());
		var deleteMarkers = getDeleteMarkers(versResponse.getVersionSummaries());
		assertEquals(1, versions.size());
		assertEquals(1, deleteMarkers.size());
	}

	@Test
	@Tag("versioning")
	public void testVersioningMultiObjectDeleteWithMarker() {
		var client = getClient();
		var bucketName = createBucket(client, 10);
		var keyNames = List.of(
				"testVersioningMultiObjectDeleteWithMarker-0",
				"testVersioningMultiObjectDeleteWithMarker-1",
				"testVersioningMultiObjectDeleteWithMarker-2");

		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);

		for (var key : keyNames) {
			client.putObject(bucketName, key, key);
		}

		var objectList = getKeyVersions(keyNames);
		client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectList));

		var versResponse = client.listVersions(bucketName, "");
		var versions = getVersions(versResponse.getVersionSummaries());
		var deleteMarkers = getDeleteMarkers(versResponse.getVersionSummaries());
		assertEquals(keyNames.size(), versions.size());
		assertEquals(keyNames.size(), deleteMarkers.size());
	}

	@Test
	@Tag("versioning")
	public void testVersioningMultiObjectDeleteWithMarkerCreate() {
		var client = getClient();
		var bucketName = createBucket(client, 11);
		var key = "testVersioningMultiObjectDeleteWithMarkerCreate";

		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);

		for (int i = 0; i < 10; i++) {
			client.deleteObject(bucketName, key);
		}

		var versResponse = client.listVersions(bucketName, "");
		var versions = getVersions(versResponse.getVersionSummaries());
		var deleteMarkers = getDeleteMarkers(versResponse.getVersionSummaries());
		assertEquals(0, versions.size());
		assertEquals(10, deleteMarkers.size());
	}

	@Test
	@Tag("versioning")
	public void testVersioningMultiObjectDeleteWithMarkerCreateObjects() {
		var client = getClient();
		var bucketName = createBucket(client, 12);
		var key = "testVersioningMultiObjectDeleteWithMarkerCreateObjects";

		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);

		for (int i = 0; i < 10; i++) {
			var objectList = getKeyVersions(List.of(key));
			client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectList));
		}

		var versResponse = client.listVersions(bucketName, "");
		var versions = getVersions(versResponse.getVersionSummaries());
		var deleteMarkers = getDeleteMarkers(versResponse.getVersionSummaries());
		assertEquals(0, versions.size());
		assertEquals(10, deleteMarkers.size());
	}

	private static List<KeyVersion> objectIds(int count) {
		var objects = new ArrayList<KeyVersion>();
		for (var i = 0; i < count; i++)
			objects.add(new KeyVersion("key" + i));
		return objects;
	}

	@Test
	@Tag("Check")
	public void testDeleteObjectNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 22);
		// 없는 키를 지워도 성공한다(SDK 가 응답을 돌려주지 않아 오류가 없는 것만 확인한다)
		client.deleteObject(bucketName, "not_exist");
	}

	@Test
	@Tag("ERROR")
	public void testDeleteObjectBucketNotExist() {
		var client = getClient();
		var bucketName = getNewBucketNameOnly(23);
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET, () -> client.deleteObject(bucketName, "key"));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
				() -> client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectIds(1))));
	}

	@Test
	@Tag("Access")
	public void testDeleteObjectAccessDenied() {
		var key = "testDeleteObjectAccessDenied";
		var client = getClient();
		var altClient = getAltClient();
		var bucketName = createObjects(client, 24, key);
		assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED, () -> altClient.deleteObject(bucketName, key));

		// DeleteObjects 는 요청 자체는 200 이고 키마다 AccessDenied 를 돌려준다
		var e = assertThrows(MultiObjectDeleteException.class,
				() -> altClient.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(key)));
		assertEquals(0, e.getDeletedObjects().size());
		assertEquals(1, e.getErrors().size());
		assertEquals(key, e.getErrors().get(0).getKey());
		assertEquals(MainData.ACCESS_DENIED, e.getErrors().get(0).getCode());

		client.getObjectMetadata(bucketName, key);
	}

	@Test
	@Tag("Version")
	public void testDeleteObjectVersionIdUnversioned() {
		var key = "testDeleteObjectVersionIdUnversioned";
		var client = getClient();
		var bucketName = createObjects(client, 25, key);
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT,
				() -> client.deleteVersion(bucketName, key, "invalid"));
		client.getObjectMetadata(bucketName, key);

		// 버저닝을 쓰지 않는 버킷의 오브젝트는 null 버전으로 지울 수 있다
		client.deleteVersion(bucketName, key, "null");
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY, () -> client.getObject(bucketName, key));
	}

	@Test
	@Tag("Check")
	public void testDeleteObjectsNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 26);
		var keys = List.of("not_exist1", "not_exist2");
		// 없는 키도 삭제된 것으로 응답한다
		var response = client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(getKeyVersions(keys)));
		assertEquals(keys, response.getDeletedObjects().stream().map(item -> item.getKey()).sorted().toList());
	}

	@Test
	@Tag("ERROR")
	public void testDeleteObjectsEmpty() {
		var client = getClient();
		var bucketName = createBucket(client, 27);
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.MALFORMED_XML,
				() -> client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(new ArrayList<KeyVersion>())));
	}

	@Test
	@Tag("Max")
	public void testDeleteObjectsMaxKeys() {
		var client = getClient();
		var bucketName = createBucket(client, 28);
		// 한 번에 1000개까지 지울 수 있다
		var response = client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectIds(1000)));
		assertEquals(1000, response.getDeletedObjects().size());
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.MALFORMED_XML,
				() -> client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(objectIds(1001))));
	}

	@Test
	@Tag("Check")
	public void testDeleteObjectsDuplicateKeys() {
		var key = "testDeleteObjectsDuplicateKeys";
		var client = getClient();
		var bucketName = createObjects(client, 29, key);
		// 같은 키를 두 번 넣어도 한 번만 응답한다
		var response = client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys(key, key));
		assertEquals(List.of(key), response.getDeletedObjects().stream().map(item -> item.getKey()).toList());
	}

	/** 요청은 200 이고 키마다 NoSuchVersion 을 돌려준다 */
	private void checkDeleteObjectsNoSuchVersion(AmazonS3 client, String bucketName, String key) {
		var e = assertThrows(MultiObjectDeleteException.class,
				() -> client.deleteObjects(
						new DeleteObjectsRequest(bucketName).withKeys(List.of(new KeyVersion(key, "invalid")))));
		assertEquals(0, e.getDeletedObjects().size());
		assertEquals(1, e.getErrors().size());
		assertEquals(key, e.getErrors().get(0).getKey());
		assertEquals("invalid", e.getErrors().get(0).getVersionId());
		assertEquals(MainData.NO_SUCH_VERSION, e.getErrors().get(0).getCode());
	}

	@Test
	@Tag("Version")
	public void testDeleteObjectsInvalidVersionId() {
		var key = "testDeleteObjectsInvalidVersionId";
		var client = getClient();
		var bucketName = createObjects(client, 30, key);

		checkDeleteObjectsNoSuchVersion(client, bucketName, key);
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		checkDeleteObjectsNoSuchVersion(client, bucketName, key);
		client.getObjectMetadata(bucketName, key);
	}

	@Test
	@Tag("Version")
	public void testDeleteObjectVersioningNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 31);
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		// 버저닝 버킷에서는 없는 키를 지워도 삭제 마커가 생긴다
		client.deleteObject(bucketName, "not_exist");

		var deleteResponse = client.deleteObjects(new DeleteObjectsRequest(bucketName).withKeys("not_exist2"));
		assertEquals(true, deleteResponse.getDeletedObjects().get(0).isDeleteMarker());
		assertNotNull(deleteResponse.getDeletedObjects().get(0).getDeleteMarkerVersionId());

		var markers = getDeleteMarkers(client.listVersions(bucketName, "").getVersionSummaries());
		assertEquals(List.of("not_exist", "not_exist2"),
				markers.stream().map(marker -> marker.getKey()).sorted().toList());
	}

	@Test
	@Tag("Version")
	public void testDeleteObjectVersioningInvalidVersionId() {
		var key = "testDeleteObjectVersioningInvalidVersionId";
		var client = getClient();
		var bucketName = createBucket(client, 32);
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		var versionId = client.putObject(bucketName, key, "content").getVersionId();
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT,
				() -> client.deleteVersion(bucketName, key, "invalid"));

		// 없는 null 버전을 지워도 성공하고 삭제 마커는 생기지 않는다
		client.deleteVersion(bucketName, key, "null");

		var summaries = client.listVersions(bucketName, "").getVersionSummaries();
		assertEquals(1, summaries.size());
		assertEquals(versionId, summaries.get(0).getVersionId());
		assertEquals(false, summaries.get(0).isDeleteMarker());
	}

	@Test
	@Tag("Version")
	public void testDeleteObjectRemoveDeleteMarker() {
		var key = "testDeleteObjectRemoveDeleteMarker";
		var client = getClient();
		var bucketName = createBucket(client, 33);
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		var versionId = client.putObject(bucketName, key, "content").getVersionId();
		client.deleteObject(bucketName, key);
		var markers = getDeleteMarkers(client.listVersions(bucketName, "").getVersionSummaries());
		assertEquals(1, markers.size());
		var markerId = markers.get(0).getVersionId();
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY, () -> client.getObject(bucketName, key));

		// 삭제 마커를 지우면 이전 버전이 다시 보인다
		client.deleteVersion(bucketName, key, markerId);
		var getResponse = client.getObject(bucketName, key);
		assertEquals(versionId, getResponse.getObjectMetadata().getVersionId());
		getBody(getResponse.getObjectContent());
	}

	@Test
	@Tag("Version")
	public void testDeleteObjectsRemoveDeleteMarker() {
		var removed = "removed";
		var created = "created";
		var client = getClient();
		var bucketName = createBucket(client, 34);
		checkConfigureVersioningRetry(bucketName, BucketVersioningConfiguration.ENABLED);
		var versionId = client.putObject(bucketName, removed, "content").getVersionId();
		client.putObject(bucketName, created, "content");
		client.deleteObject(bucketName, removed);
		var markers = getDeleteMarkers(client.listVersions(bucketName, "").getVersionSummaries());
		assertEquals(1, markers.size());
		var markerId = markers.get(0).getVersionId();

		// 마커를 versionId 로 지우면 삭제(VersionId = DeleteMarkerVersionId = 마커 ID), versionId 없는 키는 새 마커 생성
		var response = client.deleteObjects(new DeleteObjectsRequest(bucketName)
				.withKeys(List.of(new KeyVersion(removed, markerId), new KeyVersion(created))));
		assertEquals(2, response.getDeletedObjects().size());
		for (var deleted : response.getDeletedObjects()) {
			assertEquals(true, deleted.isDeleteMarker(), deleted.getKey());
			if (removed.equals(deleted.getKey())) {
				assertEquals(markerId, deleted.getVersionId());
				assertEquals(markerId, deleted.getDeleteMarkerVersionId());
			} else {
				assertEquals(created, deleted.getKey());
				assertNull(deleted.getVersionId());
				assertNotNull(deleted.getDeleteMarkerVersionId());
			}
		}

		// 지운 마커 대신 이전 버전이 다시 보이고, 남은 마커는 새로 만든 하나뿐이다
		var getResponse = client.getObject(bucketName, removed);
		assertEquals(versionId, getResponse.getObjectMetadata().getVersionId());
		getBody(getResponse.getObjectContent());
		markers = getDeleteMarkers(client.listVersions(bucketName, "").getVersionSummaries());
		assertEquals(1, markers.size());
		assertEquals(created, markers.get(0).getKey());
	}
}
