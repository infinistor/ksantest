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
package org.example.testV2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.util.ArrayList;
import java.util.List;

import org.apache.http.HttpStatus;
import org.example.Data.MainData;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.S3Client;

public class DeleteObjects extends TestBase {
	@Test
	@Tag("ListObject")
	public void testMultiObjectDelete() {
		var keyNames = List.of("testMultiObjectDelete0", "testMultiObjectDelete1", "testMultiObjectDelete2");
		var client = getClient();
		var bucketName = createObjects(client, 1, keyNames);

		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(keyNames.size(), listResponse.contents().size());

		var objectList = getKeyVersions(keyNames);
		var delResponse = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList)));

		assertEquals(keyNames.size(), delResponse.deleted().size());

		listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.contents().size());

		delResponse = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList)));
		assertEquals(keyNames.size(), delResponse.deleted().size());

		listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.contents().size());
	}

	@Test
	@Tag("ListObjectsV2")
	public void testMultiObjectV2Delete() {
		var keyNames = List.of("testMultiObjectV2Delete0", "testMultiObjectV2Delete1", "testMultiObjectV2Delete2");
		var client = getClient();
		var bucketName = createObjects(client, 2, keyNames);

		var listResponse = client.listObjectsV2(l -> l.bucket(bucketName));
		assertEquals(keyNames.size(), listResponse.contents().size());

		var objectList = getKeyVersions(keyNames);
		var delResponse = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList)));

		assertEquals(keyNames.size(), delResponse.deleted().size());

		listResponse = client.listObjectsV2(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.contents().size());

		delResponse = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList)));
		assertEquals(keyNames.size(), delResponse.deleted().size());

		listResponse = client.listObjectsV2(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.contents().size());
	}

	@Test
	@Tag("Versioning")
	public void testMultiObjectDeleteVersions() {
		var keyNames = List.of("testMultiObjectDeleteVersions0", "testMultiObjectDeleteVersions1",
				"testMultiObjectDeleteVersions2");
		var client = getClient();
		var bucketName = createBucket(client, 3);

		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		for (var Key : keyNames)
			createMultipleVersions(client, bucketName, Key, 3, false);

		var listResponse = client.listObjectsV2(l -> l.bucket(bucketName));
		assertEquals(keyNames.size(), listResponse.contents().size());

		var objectList = getKeyVersions(keyNames);
		var delResponse = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList)));

		assertEquals(keyNames.size(), delResponse.deleted().size());

		listResponse = client.listObjectsV2(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.contents().size());

		delResponse = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList)));
		assertEquals(keyNames.size(), delResponse.deleted().size());

		listResponse = client.listObjectsV2(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.contents().size());
	}

	@Test
	@Tag("quiet")
	public void testMultiObjectDeleteQuiet() {
		var keyNames = List.of("testMultiObjectDeleteQuiet0", "testMultiObjectDeleteQuiet1",
				"testMultiObjectDeleteQuiet2");
		var client = getClient();
		var bucketName = createObjects(client, 4, keyNames);

		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(keyNames.size(), listResponse.contents().size());

		var objectList = getKeyVersions(keyNames);
		var delResponse = client
				.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList).quiet(true)));

		assertEquals(0, delResponse.deleted().size());

		listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.contents().size());
	}

	@Test
	@Tag("Directory")
	public void testDirectoryDelete() {
		var keyNames = List.of("a/b/", "a/b/c/d/testDirectoryDelete1", "a/b/c/d/testDirectoryDelete2", "1/2/",
				"1/2/3/4/testDirectoryDelete1", "q/w/e/r/testDirectoryDelete");
		var client = getClient();
		var bucketName = createObjects(client, 5, keyNames);

		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(keyNames.size(), listResponse.contents().size());

		client.deleteObject(d -> d.bucket(bucketName).key("a/b/"));
		client.deleteObject(d -> d.bucket(bucketName).key("1/2/"));
		client.deleteObject(d -> d.bucket(bucketName).key("q/w/"));

		listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(4, listResponse.contents().size());

		client.deleteObject(d -> d.bucket(bucketName).key("a/b/"));
		client.deleteObject(d -> d.bucket(bucketName).key("1/2/"));
		client.deleteObject(d -> d.bucket(bucketName).key("q/w/"));

		listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(4, listResponse.contents().size());
	}

	@Test
	@Tag("versioning")
	public void testDirectoryDeleteVersions() {
		var keyNames = List.of("a/", "a/testDirectoryDeleteVersions1", "a/testDirectoryDeleteVersions2", "b/",
				"b/testDirectoryDeleteVersions1");
		var client = getClient();
		var bucketName = createBucket(client, 6);

		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		for (var Key : keyNames)
			createMultipleVersions(client, bucketName, Key, 3, false);

		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(keyNames.size(), listResponse.contents().size());

		var versResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(15, versResponse.versions().size());

		client.deleteObject(d -> d.bucket(bucketName).key("a/"));

		listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(4, listResponse.contents().size());

		versResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(15, versResponse.versions().size());
		assertEquals(1, versResponse.deleteMarkers().size());

		var deleteList = List.of("a/obj1", "a/obj2");
		var objectList = getKeyVersions(deleteList);

		var delResponse = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList)));
		assertEquals(2, delResponse.deleted().size());

		versResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(15, versResponse.versions().size());
		assertEquals(3, versResponse.deleteMarkers().size());
	}

	@Test
	@Tag("DeleteObjects")
	public void testDeleteObjects() {
		var client = getClient();
		var bucketName = createBucket(client, 7);

		var keyCount = 100;
		var keyNames = new ArrayList<String>();

		// 100개의 오브젝트 생성
		for (var i = 0; i < keyCount; i++) {
			var key = String.format("testDeleteObjects-%03d", i);

			keyNames.add(key);
			client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
		}

		// 100개의 오브젝트가 있는지 확인
		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(keyCount, listResponse.contents().size());

		// 모두 삭제
		var objectList = getKeyVersions(keyNames);
		var delResponse = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList)));
		assertEquals(keyCount, delResponse.deleted().size());

		// 0개의 오브젝트가 있는지 확인
		listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.contents().size());

		// 모두 올바르게 삭제되었는지 확인
		for (var key : keyNames) {
			var e = assertThrows(AwsServiceException.class, () -> client.getObject(g -> g.bucket(bucketName).key(key)));
			assertEquals(HttpStatus.SC_NOT_FOUND, e.statusCode());
		}
	}

	@Test
	@Tag("versioning")
	public void testDeleteObjectsWithVersioning() {
		var client = getClient();
		var bucketName = createBucket(client, 8);
		var methodName = "testDeleteObjectsWithVersioning";
		var keyNames = List.of(
				methodName + "-0",
				methodName + "-1",
				methodName + "-2",
				methodName + "-3",
				methodName + "-4");

		// 1. 버킷 생성 및 버저닝 설정
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		// 2. 오브젝트 5개 업로드 * 2개 버전
		for (var key : keyNames) {
			createMultipleVersions(client, bucketName, key, 2, false);
		}

		// 2-1. 각 오브젝트의 nonCurrent version(첫 번째 버전) 수집
		var initialVersResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		var initialVersions = initialVersResponse.versions();
		var nonCurrentVersions = new ArrayList<ObjectIdentifier>();

		// 각 key별로 가장 오래된 버전(nonCurrent) 찾기
		for (var key : keyNames) {
			var keyVersions = new ArrayList<software.amazon.awssdk.services.s3.model.ObjectVersion>();
			for (var version : initialVersions) {
				if (version.key().equals(key)) {
					keyVersions.add(version);
				}
			}
			// 가장 오래된 버전(첫 번째 버전) 추가
			if (!keyVersions.isEmpty()) {
				var oldestVersion = keyVersions.get(keyVersions.size() - 1); // 가장 오래된 버전
				nonCurrentVersions.add(ObjectIdentifier.builder()
						.key(oldestVersion.key())
						.versionId(oldestVersion.versionId())
						.build());
			}
		}

		// 3. 버전 정보를 추가하지 않고 오브젝트 삭제 + nonCurrent version 삭제 (섞여있는 경우)
		var objectList = getKeyVersions(keyNames);
		var mixedDeleteList = new ArrayList<ObjectIdentifier>();
		mixedDeleteList.addAll(objectList); // 버전 정보 없는 삭제 (deleteMarker 생성)
		mixedDeleteList.addAll(nonCurrentVersions); // 버전 정보 포함 삭제 (nonCurrent version 삭제)

		var delResponse = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(mixedDeleteList)));
		assertEquals(keyNames.size() + nonCurrentVersions.size(), delResponse.deleted().size());

		// 4. deleteMarker 갯수가 5개, version object 갯수가 5개인지 확인
		var versResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		var deleteMarkers = versResponse.deleteMarkers();
		var remainingVersions = versResponse.versions();
		assertEquals(5, deleteMarkers.size());
		assertEquals(5, remainingVersions.size()); // 10개에서 5개 nonCurrent 삭제되어 5개 남음

		// 5. deleteMarker와 버전정보를 포함한 오브젝트 삭제(DeleteObjects)
		var finalVersions = versResponse.versions();
		var finalDeleteMarkers = versResponse.deleteMarkers();
		var deleteList = new ArrayList<ObjectIdentifier>();

		// 모든 버전을 삭제 리스트에 추가
		for (var version : finalVersions) {
			deleteList.add(ObjectIdentifier.builder()
					.key(version.key())
					.versionId(version.versionId())
					.build());
		}

		// 모든 deleteMarker를 삭제 리스트에 추가
		for (var deleteMarker : finalDeleteMarkers) {
			deleteList.add(ObjectIdentifier.builder()
					.key(deleteMarker.key())
					.versionId(deleteMarker.versionId())
					.build());
		}

		delResponse = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(deleteList)));
		assertEquals(finalVersions.size() + finalDeleteMarkers.size(), delResponse.deleted().size());

		// 6. listVersions로 완전히 삭제됨을 확인
		versResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(0, versResponse.versions().size());
		assertEquals(0, versResponse.deleteMarkers().size());
	}

	@Test
	@Tag("versioning")
	public void testDeleteObjectsWithVersioningDeleteMarker() {
		var client = getClient();
		var bucketName = createBucket(client, 9);
		var key = "testDeleteObjectsWithVersioningDeleteMarker";

		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		client.deleteObject(d -> d.bucket(bucketName).key(key));

		var versResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(1, versResponse.versions().size());
		assertEquals(1, versResponse.deleteMarkers().size());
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

		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		for (var key : keyNames) {
			client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));
		}

		var objectList = getKeyVersions(keyNames);
		client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList)));

		var versResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(keyNames.size(), versResponse.versions().size());
		assertEquals(keyNames.size(), versResponse.deleteMarkers().size());
	}

	@Test
	@Tag("versioning")
	public void testVersioningMultiObjectDeleteWithMarkerCreate() {
		var client = getClient();
		var bucketName = createBucket(client, 11);
		var key = "testVersioningMultiObjectDeleteWithMarkerCreate";

		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		for (int i = 0; i < 10; i++) {
			client.deleteObject(d -> d.bucket(bucketName).key(key));
		}

		var versResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(0, versResponse.versions().size());
		assertEquals(10, versResponse.deleteMarkers().size());
	}

	@Test
	@Tag("versioning")
	public void testVersioningMultiObjectDeleteWithMarkerCreateObjects() {
		var client = getClient();
		var bucketName = createBucket(client, 12);
		var key = "testVersioningMultiObjectDeleteWithMarkerCreateObjects";

		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);

		for (int i = 0; i < 10; i++) {
			var objectList = getKeyVersions(List.of(key));
			client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList)));
		}

		var versResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(0, versResponse.versions().size());
		assertEquals(10, versResponse.deleteMarkers().size());
	}

	@Test
	@Tag("IfMatch")
	// 일치하는 If-Match 조건으로 오브젝트 삭제 성공 확인
	public void testDeleteObjectIfMatchGood() {
		var client = getClient();
		var bucketName = createBucket(client, 13);
		var key = "testDeleteObjectIfMatchGood";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key)).eTag();

		client.deleteObject(d -> d.bucket(bucketName).key(key).ifMatch(eTag));

		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.contents().size());
	}

	@Test
	@Tag("IfMatch")
	// 일치하지 않는 If-Match 조건으로 오브젝트 삭제 시 412 실패 확인
	public void testDeleteObjectIfMatchFailed() {
		var client = getClient();
		var bucketName = createBucket(client, 14);
		var key = "testDeleteObjectIfMatchFailed";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		var e = assertThrows(AwsServiceException.class,
				() -> client.deleteObject(d -> d.bucket(bucketName).key(key)
						.ifMatch("ABCDEFGHIJKLMNOPQRSTUVWXYZ")));
		assertEquals(HttpStatus.SC_PRECONDITION_FAILED, e.statusCode());
		assertEquals(MainData.PRECONDITION_FAILED, e.awsErrorDetails().errorCode());

		// 삭제되지 않았는지 확인
		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(1, listResponse.contents().size());
	}

	@Test
	@Tag("IfMatch")
	// If-Match: * 조건으로 존재하는 오브젝트 삭제 성공 확인
	public void testDeleteObjectIfMatchAny() {
		var client = getClient();
		var bucketName = createBucket(client, 15);
		var key = "testDeleteObjectIfMatchAny";

		client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key));

		client.deleteObject(d -> d.bucket(bucketName).key(key).ifMatch("*"));

		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.contents().size());
	}

	@Test
	@Tag("IfMatch")
	@Tag("IfNoneMatch")
	// If-Match와 If-None-Match를 함께 지정하면 501로 거부되는지 확인
	public void testDeleteObjectIfMatchAndIfNoneMatch() {
		var client = getClient();
		var bucketName = createBucket(client, 16);
		var key = "testDeleteObjectIfMatchAndIfNoneMatch";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key)).eTag();

		var e = assertThrows(AwsServiceException.class,
				() -> client.deleteObject(d -> d.bucket(bucketName).key(key).ifMatch(eTag)
						.overrideConfiguration(o -> o.putHeader("If-None-Match", eTag))));
		assertEquals(HttpStatus.SC_NOT_IMPLEMENTED, e.statusCode());
		assertEquals(MainData.NOT_IMPLEMENTED, e.awsErrorDetails().errorCode());

		// 삭제되지 않았는지 확인
		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(1, listResponse.contents().size());
	}

	@Test
	@Tag("IfMatch")
	@Tag("IfNoneMatch")
	// If-Match와 If-None-Match: * 를 함께 지정하면 501로 거부되는지 확인
	public void testDeleteObjectIfMatchAndIfNoneMatchAny() {
		var client = getClient();
		var bucketName = createBucket(client, 17);
		var key = "testDeleteObjectIfMatchAndIfNoneMatchAny";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key)).eTag();

		var e = assertThrows(AwsServiceException.class,
				() -> client.deleteObject(d -> d.bucket(bucketName).key(key).ifMatch(eTag)
						.overrideConfiguration(o -> o.putHeader("If-None-Match", "*"))));
		assertEquals(HttpStatus.SC_NOT_IMPLEMENTED, e.statusCode());
		assertEquals(MainData.NOT_IMPLEMENTED, e.awsErrorDetails().errorCode());

		// 삭제되지 않았는지 확인
		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(1, listResponse.contents().size());
	}

	@Test
	@Tag("IfMatch")
	// 모든 오브젝트의 ETag 조건이 일치하는 DeleteObjects 성공 확인
	public void testDeleteObjectsIfMatchGood() {
		var client = getClient();
		var bucketName = createBucket(client, 18);
		var keyNames = List.of("testDeleteObjectsIfMatchGood0", "testDeleteObjectsIfMatchGood1");

		var objectList = new ArrayList<ObjectIdentifier>();
		for (var key : keyNames) {
			var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key)).eTag();
			objectList.add(ObjectIdentifier.builder().key(key).eTag(eTag).build());
		}

		var delResponse = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList)));
		assertEquals(keyNames.size(), delResponse.deleted().size());

		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(0, listResponse.contents().size());
	}

	@Test
	@Tag("IfMatch")
	// ETag 조건이 일치하지 않는 오브젝트만 삭제에 실패(PreconditionFailed)하는지 확인
	public void testDeleteObjectsIfMatchMixed() {
		var client = getClient();
		var bucketName = createBucket(client, 19);
		var goodKey = "testDeleteObjectsIfMatchMixedGood";
		var badKey = "testDeleteObjectsIfMatchMixedBad";

		var goodETag = client.putObject(p -> p.bucket(bucketName).key(goodKey), RequestBody.fromString(goodKey))
				.eTag();
		client.putObject(p -> p.bucket(bucketName).key(badKey), RequestBody.fromString(badKey));

		var objectList = List.of(
				ObjectIdentifier.builder().key(goodKey).eTag(goodETag).build(),
				ObjectIdentifier.builder().key(badKey).eTag("\"ABCDEFGHIJKLMNOPQRSTUVWXYZ\"").build());

		var delResponse = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList)));

		// 일치하는 오브젝트만 삭제되고 일치하지 않는 오브젝트는 PreconditionFailed 에러 반환
		assertEquals(1, delResponse.deleted().size());
		assertEquals(goodKey, delResponse.deleted().get(0).key());
		assertEquals(1, delResponse.errors().size());
		assertEquals(badKey, delResponse.errors().get(0).key());
		assertEquals(MainData.PRECONDITION_FAILED, delResponse.errors().get(0).code());

		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(1, listResponse.contents().size());
		assertEquals(badKey, listResponse.contents().get(0).key());
	}

	@Test
	@Tag("IfMatch")
	@Tag("IfNoneMatch")
	// DeleteObjects 요청에 If-Match와 If-None-Match를 함께 지정하면 501로 거부되는지 확인
	public void testDeleteObjectsIfMatchAndIfNoneMatch() {
		var client = getClient();
		var bucketName = createBucket(client, 20);
		var key = "testDeleteObjectsIfMatchAndIfNoneMatch";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key)).eTag();
		var objectList = List.of(ObjectIdentifier.builder().key(key).build());

		var e = assertThrows(AwsServiceException.class,
				() -> client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList))
						.overrideConfiguration(o -> o.putHeader("If-Match", eTag).putHeader("If-None-Match", eTag))));
		assertEquals(HttpStatus.SC_NOT_IMPLEMENTED, e.statusCode());
		assertEquals(MainData.NOT_IMPLEMENTED, e.awsErrorDetails().errorCode());

		// 삭제되지 않았는지 확인
		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(1, listResponse.contents().size());
	}

	@Test
	@Tag("IfMatch")
	@Tag("IfNoneMatch")
	// DeleteObjects 요청에 If-Match와 If-None-Match: * 를 함께 지정하면 501로 거부되는지 확인
	public void testDeleteObjectsIfMatchAndIfNoneMatchAny() {
		var client = getClient();
		var bucketName = createBucket(client, 21);
		var key = "testDeleteObjectsIfMatchAndIfNoneMatchAny";

		var eTag = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString(key)).eTag();
		var objectList = List.of(ObjectIdentifier.builder().key(key).build());

		var e = assertThrows(AwsServiceException.class,
				() -> client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectList))
						.overrideConfiguration(o -> o.putHeader("If-Match", eTag).putHeader("If-None-Match", "*"))));
		assertEquals(HttpStatus.SC_NOT_IMPLEMENTED, e.statusCode());
		assertEquals(MainData.NOT_IMPLEMENTED, e.awsErrorDetails().errorCode());

		// 삭제되지 않았는지 확인
		var listResponse = client.listObjects(l -> l.bucket(bucketName));
		assertEquals(1, listResponse.contents().size());
	}

	private static List<ObjectIdentifier> objectIds(int count) {
		var objects = new ArrayList<ObjectIdentifier>();
		for (var i = 0; i < count; i++)
			objects.add(ObjectIdentifier.builder().key("key" + i).build());
		return objects;
	}

	@Test
	@Tag("Check")
	public void testDeleteObjectNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 22);
		// 없는 키를 지워도 성공한다
		var response = client.deleteObject(d -> d.bucket(bucketName).key("not_exist"));
		assertEquals(HttpStatus.SC_NO_CONTENT, response.sdkHttpResponse().statusCode());
		assertNull(response.deleteMarker());
		assertNull(response.versionId());
	}

	@Test
	@Tag("ERROR")
	public void testDeleteObjectBucketNotExist() {
		var client = getClient();
		var bucketName = getNewBucketNameOnly(23);
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
				() -> client.deleteObject(d -> d.bucket(bucketName).key("key")));
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_BUCKET,
				() -> client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectIds(1)))));
	}

	@Test
	@Tag("Access")
	public void testDeleteObjectAccessDenied() {
		var key = "testDeleteObjectAccessDenied";
		var client = getClient();
		var altClient = getAltClient();
		var bucketName = createObjects(client, 24, key);
		assertS3Error(HttpStatus.SC_FORBIDDEN, MainData.ACCESS_DENIED,
				() -> altClient.deleteObject(d -> d.bucket(bucketName).key(key)));

		// DeleteObjects 는 요청 자체는 200 이고 키마다 AccessDenied 를 돌려준다
		var response = altClient.deleteObjects(d -> d.bucket(bucketName)
				.delete(o -> o.objects(ObjectIdentifier.builder().key(key).build())));
		assertEquals(0, response.deleted().size());
		assertEquals(1, response.errors().size());
		assertEquals(key, response.errors().get(0).key());
		assertEquals(MainData.ACCESS_DENIED, response.errors().get(0).code());

		client.headObject(h -> h.bucket(bucketName).key(key));
	}

	@Test
	@Tag("Version")
	public void testDeleteObjectVersionIdUnversioned() {
		var key = "testDeleteObjectVersionIdUnversioned";
		var client = getClient();
		var bucketName = createObjects(client, 25, key);
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT,
				() -> client.deleteObject(d -> d.bucket(bucketName).key(key).versionId("invalid")));
		client.headObject(h -> h.bucket(bucketName).key(key));

		// 버저닝을 쓰지 않는 버킷의 오브젝트는 null 버전으로 지울 수 있다
		var response = client.deleteObject(d -> d.bucket(bucketName).key(key).versionId("null"));
		assertEquals("null", response.versionId());
		assertNull(response.deleteMarker());
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> client.getObject(g -> g.bucket(bucketName).key(key)));
	}

	@Test
	@Tag("Check")
	public void testDeleteObjectsNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 26);
		var keys = List.of("not_exist1", "not_exist2");
		// 없는 키도 삭제된 것으로 응답한다
		var response = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(getKeyVersions(keys))));
		assertEquals(keys, response.deleted().stream().map(item -> item.key()).sorted().toList());
		assertEquals(0, response.errors().size());
	}

	@Test
	@Tag("ERROR")
	public void testDeleteObjectsEmpty() {
		var client = getClient();
		var bucketName = createBucket(client, 27);
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.MALFORMED_XML,
				() -> client.deleteObjects(
						d -> d.bucket(bucketName).delete(o -> o.objects(new ArrayList<ObjectIdentifier>()))));
	}

	@Test
	@Tag("Max")
	public void testDeleteObjectsMaxKeys() {
		var client = getClient();
		var bucketName = createBucket(client, 28);
		// 한 번에 1000개까지 지울 수 있다
		var response = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectIds(1000))));
		assertEquals(1000, response.deleted().size());
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.MALFORMED_XML,
				() -> client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objectIds(1001)))));
	}

	@Test
	@Tag("Check")
	public void testDeleteObjectsDuplicateKeys() {
		var key = "testDeleteObjectsDuplicateKeys";
		var client = getClient();
		var bucketName = createObjects(client, 29, key);
		// 같은 키를 두 번 넣어도 한 번만 응답한다
		var response = client
				.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(getKeyVersions(List.of(key, key)))));
		assertEquals(List.of(key), response.deleted().stream().map(item -> item.key()).toList());
		assertEquals(0, response.errors().size());
	}

	/** 요청은 200 이고 키마다 NoSuchVersion 을 돌려준다 */
	private void checkDeleteObjectsNoSuchVersion(S3Client client, String bucketName, String key) {
		var response = client.deleteObjects(d -> d.bucket(bucketName)
				.delete(o -> o.objects(ObjectIdentifier.builder().key(key).versionId("invalid").build())));
		assertEquals(0, response.deleted().size());
		assertEquals(1, response.errors().size());
		assertEquals(key, response.errors().get(0).key());
		assertEquals("invalid", response.errors().get(0).versionId());
		assertEquals(MainData.NO_SUCH_VERSION, response.errors().get(0).code());
	}

	@Test
	@Tag("Version")
	public void testDeleteObjectsInvalidVersionId() {
		var key = "testDeleteObjectsInvalidVersionId";
		var client = getClient();
		var bucketName = createObjects(client, 30, key);

		checkDeleteObjectsNoSuchVersion(client, bucketName, key);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		checkDeleteObjectsNoSuchVersion(client, bucketName, key);
		client.headObject(h -> h.bucket(bucketName).key(key));
	}

	@Test
	@Tag("Version")
	public void testDeleteObjectVersioningNotExist() {
		var client = getClient();
		var bucketName = createBucket(client, 31);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		// 버저닝 버킷에서는 없는 키를 지워도 삭제 마커가 생긴다
		var response = client.deleteObject(d -> d.bucket(bucketName).key("not_exist"));
		assertEquals(true, response.deleteMarker());
		assertNotNull(response.versionId());

		var deleteResponse = client.deleteObjects(d -> d.bucket(bucketName)
				.delete(o -> o.objects(ObjectIdentifier.builder().key("not_exist2").build())));
		assertEquals(true, deleteResponse.deleted().get(0).deleteMarker());
		assertNotNull(deleteResponse.deleted().get(0).deleteMarkerVersionId());

		var markers = client.listObjectVersions(l -> l.bucket(bucketName)).deleteMarkers();
		assertEquals(List.of("not_exist", "not_exist2"),
				markers.stream().map(marker -> marker.key()).sorted().toList());
	}

	@Test
	@Tag("Version")
	public void testDeleteObjectVersioningInvalidVersionId() {
		var key = "testDeleteObjectVersioningInvalidVersionId";
		var client = getClient();
		var bucketName = createBucket(client, 32);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var versionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"))
				.versionId();
		assertS3Error(HttpStatus.SC_BAD_REQUEST, MainData.INVALID_ARGUMENT,
				() -> client.deleteObject(d -> d.bucket(bucketName).key(key).versionId("invalid")));

		// 없는 null 버전을 지워도 성공하고 삭제 마커는 생기지 않는다
		var response = client.deleteObject(d -> d.bucket(bucketName).key(key).versionId("null"));
		assertEquals("null", response.versionId());
		assertNull(response.deleteMarker());

		var listResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(List.of(versionId),
				listResponse.versions().stream().map(version -> version.versionId()).toList());
		assertEquals(0, listResponse.deleteMarkers().size());
	}

	@Test
	@Tag("Version")
	public void testDeleteObjectRemoveDeleteMarker() {
		var key = "testDeleteObjectRemoveDeleteMarker";
		var client = getClient();
		var bucketName = createBucket(client, 33);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var versionId = client.putObject(p -> p.bucket(bucketName).key(key), RequestBody.fromString("content"))
				.versionId();
		var markerId = client.deleteObject(d -> d.bucket(bucketName).key(key)).versionId();
		assertS3Error(HttpStatus.SC_NOT_FOUND, MainData.NO_SUCH_KEY,
				() -> client.getObject(g -> g.bucket(bucketName).key(key)));

		// 삭제 마커를 지우면 x-amz-delete-marker: true 로 응답하고 이전 버전이 다시 보인다
		var response = client.deleteObject(d -> d.bucket(bucketName).key(key).versionId(markerId));
		assertEquals(true, response.deleteMarker());
		assertEquals(markerId, response.versionId());
		var getResponse = client.getObject(g -> g.bucket(bucketName).key(key));
		assertEquals(versionId, getResponse.response().versionId());
		getBody(getResponse);
	}

	@Test
	@Tag("Version")
	public void testDeleteObjectsRemoveDeleteMarker() {
		var removed = "removed";
		var created = "created";
		var client = getClient();
		var bucketName = createBucket(client, 34);
		checkConfigureVersioningRetry(bucketName, BucketVersioningStatus.ENABLED);
		var versionId = client.putObject(p -> p.bucket(bucketName).key(removed), RequestBody.fromString("content"))
				.versionId();
		client.putObject(p -> p.bucket(bucketName).key(created), RequestBody.fromString("content"));
		var markerId = client.deleteObject(d -> d.bucket(bucketName).key(removed)).versionId();

		// 마커를 versionId 로 지우면 삭제(VersionId = DeleteMarkerVersionId = 마커 ID), versionId 없는 키는 새 마커 생성
		var objects = List.of(ObjectIdentifier.builder().key(removed).versionId(markerId).build(),
				ObjectIdentifier.builder().key(created).build());
		var response = client.deleteObjects(d -> d.bucket(bucketName).delete(o -> o.objects(objects)));
		assertEquals(2, response.deleted().size());
		assertEquals(0, response.errors().size());
		for (var deleted : response.deleted()) {
			assertEquals(true, deleted.deleteMarker(), deleted.key());
			if (removed.equals(deleted.key())) {
				assertEquals(markerId, deleted.versionId());
				assertEquals(markerId, deleted.deleteMarkerVersionId());
			} else {
				assertEquals(created, deleted.key());
				assertNull(deleted.versionId());
				assertNotNull(deleted.deleteMarkerVersionId());
			}
		}

		// 지운 마커 대신 이전 버전이 다시 보이고, 남은 마커는 새로 만든 하나뿐이다
		var getResponse = client.getObject(g -> g.bucket(bucketName).key(removed));
		assertEquals(versionId, getResponse.response().versionId());
		getBody(getResponse);
		var listResponse = client.listObjectVersions(l -> l.bucket(bucketName));
		assertEquals(List.of(created), listResponse.deleteMarkers().stream().map(marker -> marker.key()).toList());
	}
}
