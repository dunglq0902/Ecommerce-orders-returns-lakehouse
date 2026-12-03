"""S3 objects with immutable writes, checksums, and explicit missing handling."""

from hashlib import sha256
import json
from pathlib import Path
from urllib.parse import urlsplit

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from shoplake.config import Config
from shoplake.errors import ConflictError, LakehouseError


def json_bytes(value: object) -> bytes:
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode()


def digest(value: bytes) -> str:
    return sha256(value).hexdigest()


def s3_location(uri: str) -> tuple[str, str]:
    parts = urlsplit(uri)
    if parts.scheme != "s3" or not parts.netloc or not parts.path.strip("/") or parts.query or parts.fragment:
        raise LakehouseError("Expected s3://bucket/key without query or fragment")
    return parts.netloc, parts.path.lstrip("/")


class ObjectStore:
    def __init__(self, config: Config):
        self.client = boto3.client(
            "s3", endpoint_url=str(config.s3_endpoint_url),
            region_name=config.s3_region,
            aws_access_key_id=config.s3_access_key_id.get_secret_value(),
            aws_secret_access_key=config.s3_secret_access_key.get_secret_value(),
            config=BotoConfig(s3={"addressing_style": "path"}, retries={"max_attempts": 4, "mode": "standard"},
                              connect_timeout=10, read_timeout=60),
        )

    def get(self, bucket: str, key: str) -> bytes | None:
        try:
            response = self.client.get_object(Bucket=bucket, Key=key)
            try:
                return response["Body"].read()
            finally:
                response["Body"].close()
        except ClientError as exc:
            if exc.response["Error"]["Code"] in {"NoSuchKey", "404", "NotFound"}:
                return None
            raise

    def require(self, bucket: str, key: str) -> bytes:
        result = self.get(bucket, key)
        if result is None:
            raise LakehouseError(f"Object is missing: s3://{bucket}/{key}")
        return result

    def bounded_get(self, bucket, key, limit):
        response = self.client.get_object(Bucket=bucket, Key=key)
        try:
            if response.get("ContentLength", 0) > limit:
                raise LakehouseError("Source object exceeds batch size limit; split upstream")
            data = response["Body"].read(limit + 1)
            if len(data) > limit:
                raise LakehouseError("Source object exceeds batch size limit; split upstream")
            return data
        finally:
            response["Body"].close()

    def immutable_put(self, bucket: str, key: str, data: bytes, content_type: str = "application/octet-stream") -> None:
        old = self.get(bucket, key)
        if old is not None:
            if old != data:
                raise ConflictError(f"Immutable object differs: s3://{bucket}/{key}")
            return
        try:
            self.client.put_object(
                Bucket=bucket, Key=key, Body=data, ContentType=content_type,
                Metadata={"sha256": digest(data)}, IfNoneMatch="*",
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in {"PreconditionFailed", "ConditionalRequestConflict", "412", "409"}:
                raise
            if self.require(bucket, key) != data:
                raise ConflictError(f"Concurrent immutable object conflict: {key}") from None
        if self.require(bucket, key) != data:
            raise LakehouseError(f"Read-after-write verification failed: {key}")

    def replace(self, bucket: str, key: str, data: bytes) -> None:
        """Only for a publication pointer; caller holds the warehouse lock."""
        self.client.put_object(Bucket=bucket, Key=key, Body=data, ContentType="application/json")
        if self.require(bucket, key) != data:
            raise LakehouseError("Publication pointer verification failed")

    def list(self, bucket: str, prefix: str) -> list[str]:
        keys = []
        for page in self.client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            keys.extend(item["Key"] for item in page.get("Contents", []))
        return sorted(keys)


def load_manifest(location: str, store: ObjectStore | None = None):
    from shoplake.contracts import parse_manifest
    if location.startswith("s3://"):
        if store is None:
            raise LakehouseError("S3 manifest requires a configured object store")
        bucket, key = s3_location(location)
        data = store.bounded_get(bucket, key, 65536)
    else:
        with Path(location).open("rb") as stream:
            data = stream.read(65537)
        if len(data) > 65536:
            raise LakehouseError("Manifest exceeds 64 KiB")
    return parse_manifest(data)


def load_batch(location: str, store: ObjectStore | None = None):
    from shoplake.contracts import validate_batch, validate_batch_bytes

    if not location.startswith("s3://"):
        return validate_batch(Path(location))
    if store is None:
        raise LakehouseError("S3 batch validation requires a configured object store")
    from shoplake.contracts import Manifest
    bucket, key = s3_location(location)
    manifest_bytes = store.bounded_get(bucket, key, 65536)
    manifest = Manifest.model_validate_json(manifest_bytes)
    directory = key.rpartition("/")[0]
    data_key = f"{directory}/{manifest.file_name}" if directory else manifest.file_name
    return validate_batch_bytes(manifest_bytes, store.bounded_get(bucket, data_key, 32 * 1024 * 1024), f"s3://{bucket}/{data_key}")
