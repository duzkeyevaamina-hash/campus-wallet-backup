"""Thin wrapper around the S3 API (MinIO speaks the same API as Amazon S3).

Bucket and key layout
---------------------
campus-originals/originals/<file_id>/<safe_name>   <- the live copy users download
campus-backups/backups/<file_id>/<sha256>          <- verified backup copy

The backup key contains the SHA-256, so a backup object is "content
addressed": its name says which bytes it must contain.
"""
from __future__ import annotations

try:  # boto3 is only needed when talking to a real MinIO
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError
except ImportError:  # pragma: no cover - unit tests use a fake storage
    boto3 = None
    Config = None
    ClientError = Exception


class ObjectNotFound(Exception):
    """The requested object does not exist in the bucket."""


_MISSING_CODES = {"404", "NoSuchKey", "NotFound", "NoSuchObject"}


class S3Storage:
    def __init__(self, endpoint: str, access_key: str, secret_key: str, region: str = "us-east-1"):
        if boto3 is None:
            raise RuntimeError("boto3 is not installed")
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region,
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        )

    def put_bytes(self, bucket: str, key: str, data: bytes, content_type: str, metadata: dict[str, str]) -> None:
        self.client.put_object(Bucket=bucket, Key=key, Body=data, ContentType=content_type, Metadata=metadata)

    def get_bytes(self, bucket: str, key: str) -> bytes:
        try:
            response = self.client.get_object(Bucket=bucket, Key=key)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") in _MISSING_CODES:
                raise ObjectNotFound(f"{bucket}/{key}") from exc
            raise
        return response["Body"].read()

    def exists(self, bucket: str, key: str) -> bool:
        try:
            self.client.head_object(Bucket=bucket, Key=key)
            return True
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") in _MISSING_CODES:
                return False
            raise

    def delete(self, bucket: str, key: str) -> None:
        self.client.delete_object(Bucket=bucket, Key=key)

    def ping(self, bucket: str) -> bool:
        try:
            self.client.head_bucket(Bucket=bucket)
            return True
        except Exception:
            return False
