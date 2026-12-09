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
namespace s3tests
{
	static public class MainData
	{
		public const string Major = "Major";
		public const string Minor = "Minor";
		public const string Explanation = "Explanation";

		public const string Result = "Result";
		public const string ResultSuccess = "Success";
		public const string ResultFailure = "Failure";


		public const string Different = "Different";

		public const string True = "True";
		public const string False = "False";

		public const string S3TESTS_INI = "S3TESTS_INI";

		public const int KB = 1024;
		public const int MB = 1024 * 1024;

		public const int MAX_KEY_LENGTH = 1024;

		public const string HTTP = "http://";
		public const string HTTPS = "https://";

		public const string PolicyVersion = "Version";
		public const string PolicyVersionDate = "2012-10-17";
		public const string PolicyEffect = "Effect";
		public const string PolicyPrincipal = "Principal";
		public const string PolicyNotPrincipal = "NotPrincipal";
		public const string PolicyAction = "Action";
		public const string PolicyResource = "Resource";
		public const string PolicyEffectAllow = "Allow";
		public const string PolicyEffectDeny = "Deny";
		public const string PolicyStatement = "Statement";
		public const string PolicyCondition = "Condition";
		public const string PolicyResourcePrefix = "arn:aws:s3:::";

		#region ErrorCode
		public const string INVALID_ARGUMENT = "InvalidArgument";
		public const string INVALID_BUCKET_NAME = "InvalidBucketName";
		public const string INVALID_ACCESS_KEY_ID = "InvalidAccessKeyId";
		public const string BAD_REQUEST = "BadRequest";
		public const string NO_SUCH_BUCKET = "NoSuchBucket";
		public const string BUCKET_NOT_EMPTY = "BucketNotEmpty";
		public const string NO_SUCH_KEY = "NoSuchKey";
		public const string NO_SUCH_CORS_CONFIGURATION = "NoSuchCORSConfiguration";
		public const string NO_SUCH_WEBSITE_CONFIGURATION = "NoSuchWebsiteConfiguration";
		public const string ACCESS_DENIED = "AccessDenied";
		public const string PRECONDITION_FAILED = "PreconditionFailed";
		public const string NOT_MODIFIED = "NotModified";
		public const string BUCKET_ALREADY_OWNED_BY_YOU = "BucketAlreadyOwnedByYou";
		public const string BUCKET_ALREADY_EXISTS = "BucketAlreadyExists";
		public const string UNRESOLVABLE_GRANT_BY_EMAIL_ADDRESS = "UnresolvableGrantByEmailAddress";
		public const string MALFORMED_ACL_ERROR = "MalformedACLError";
		public const string INVALID_REQUEST = "InvalidRequest";
		public const string MALFORMED_XML = "MalformedXML";
		public const string INVALID_RANGE = "InvalidRange";
		public const string ENTITY_TOO_SMALL = "EntityTooSmall";
		public const string ENTITY_TOO_LARGE = "EntityTooLarge";
		public const string INVALID_POLICY_DOCUMENT = "InvalidPolicyDocument";
		public const string NO_SUCH_UPLOAD = "NoSuchUpload";
		public const string INVALID_PART = "InvalidPart";
		public const string INVALID_TAG = "InvalidTag";
		public const string INVALID_BUCKET_STATE = "InvalidBucketState";
		public const string INVALID_RETENTION_PERIOD = "InvalidRetentionPeriod";
		public const string OBJECT_LOCK_CONFIGURATION_NOT_FOUND_ERROR = "ObjectLockConfigurationNotFoundError";
		public const string NO_SUCH_TAG_SET = "NoSuchTagSet";
		public const string NOT_IMPLEMENTED = "NotImplemented";
		public const string KEY_TOO_LONG = "KeyTooLongError";
		public const string METHOD_NOT_ALLOWED = "MethodNotAllowed";
		public const string SIGNATURE_DOES_NOT_MATCH = "SignatureDoesNotMatch";
		public const string PERMANENT_REDIRECT = "PermanentRedirect";
		public const string NO_SUCH_PUBLIC_ACCESS_BLOCK_CONFIGURATION = "NoSuchPublicAccessBlockConfiguration";
		public const string AUTHORIZATION_QUERY_PARAMETERS_ERROR = "AuthorizationQueryParametersError";
		public const string INVALID_TARGET_BUCKET_FOR_LOGGING = "InvalidTargetBucketForLogging";
		public const string NO_SUCH_CONFIGURATION = "NoSuchConfiguration";
		public const string INVALID_CONFIGURATION_ID = "InvalidConfigurationId";
		public const string BAD_DIGEST = "BadDigest";
		public const string NO_SUCH_VERSION = "NoSuchVersion";
		public const string ACCESS_CONTROL_LIST_NOT_SUPPORTED = "AccessControlListNotSupported";
		public const string REPLICATION_CONFIGURATION_NOT_FOUND_ERROR = "ReplicationConfigurationNotFoundError";
		public const string NO_SUCH_BUCKET_POLICY = "NoSuchBucketPolicy";
		public const string OWNERSHIP_CONTROLS_NOT_FOUND_ERROR = "OwnershipControlsNotFoundError";
		public const string INVALID_BUCKET_ACL_WITH_OBJECT_OWNERSHIP = "InvalidBucketAclWithObjectOwnership";
		public const string NO_SUCH_LIFECYCLE_CONFIGURATION = "NoSuchLifecycleConfiguration";
		public const string ID_MISMATCH = "IdMismatch";
		public const string INVALID_S3_DESTINATION_BUCKET = "InvalidS3DestinationBucket";
		public const string MALFORMED_CONTINUATION_TOKEN = "MalformedContinuationToken";
		public const string ILLEGAL_LOCATION_CONSTRAINT_EXCEPTION = "IllegalLocationConstraintException";
		public const string INVALID_LOCATION_CONSTRAINT = "InvalidLocationConstraint";
		public const string ILLEGAL_VERSIONING_CONFIGURATION_EXCEPTION = "IllegalVersioningConfigurationException";
		public const string INVALID_DIGEST = "InvalidDigest";
		public const string INVALID_STORAGE_CLASS = "InvalidStorageClass";
		public const string INVALID_REDIRECT_LOCATION = "InvalidRedirectLocation";
		public const string METADATA_TOO_LARGE = "MetadataTooLarge";
		public const string INVALID_PART_NUMBER = "InvalidPartNumber";
		public const string INVALID_PART_ORDER = "InvalidPartOrder";
		public const string MALFORMED_POLICY = "MalformedPolicy";
		public const string INVALID_ENCRYPTION_ALGORITHM_ERROR = "InvalidEncryptionAlgorithmError";
		public const string NO_SUCH_OBJECT_LOCK_CONFIGURATION = "NoSuchObjectLockConfiguration";
		public const string UNEXPECTED_CONTENT = "UnexpectedContent";
		public const string MISSING_SECURITY_HEADER = "MissingSecurityHeader";
		#endregion

		/// <summary>KSAN HeadBucket 응답의 버킷 객체 수</summary>
		public const string KSAN_BUCKET_OBJECT_COUNT = "x-ksan-bucket-object-count";
		/// <summary>KSAN HeadBucket 응답의 버킷 사용량(바이트)</summary>
		public const string KSAN_BUCKET_BYTES_USED = "x-ksan-bucket-bytes-used";
	}
}
