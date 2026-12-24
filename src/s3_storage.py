from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import datetime
from os import getenv
from pathlib import Path
from typing import TYPE_CHECKING

import boto3
from botocore.config import Config

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

from src.config import S3_ENDPOINT


def create_s3_client() -> S3Client:
    s3: S3Client = boto3.client(
        's3',
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=getenv('AWS_ACCESS_KEY_ID'),
        aws_secret_access_key=getenv('AWS_SECRET_ACCESS_KEY'),
        region_name='us-east-1',
        config=Config(s3={'addressing_style': 'path'}),
    )
    return s3


class S3Storage:
    def __init__(self, client: S3Client, bucket: str):
        self.client = client
        self.bucket = bucket

    def upload_local_file(self, local_path: Path, key: str) -> None:
        with open(local_path, 'rb') as ft:
            self.client.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=ft,
            )

    def list_objects(self, prefix: str) -> Iterator[tuple[str, datetime]]:
        paginator = self.client.get_paginator('list_objects_v2')

        pages = paginator.paginate(Bucket=self.bucket, Prefix=prefix)

        for page in pages:
            for obj in page.get('Contents', []):
                yield obj['Key'], obj['LastModified']

    def delete_object(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=key)

    def read_json(self, key: str) -> dict | None:
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key)
        except self.client.exceptions.NoSuchKey:
            return None
        with response['Body'] as ft:
            content = ft.read().decode('utf-8')
        return json.loads(content)

    def write_json(self, key: str, data: dict) -> None:
        content = json.dumps(data, indent=4)
        self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=content.encode('utf-8'),
            ContentType='application/json',
        )

    def read_text(self, key: str) -> str | None:
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key)
        except self.client.exceptions.NoSuchKey:
            return None
        with response['Body'] as ft:
            content = ft.read().decode('utf-8')
        return content
