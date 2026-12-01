# Copyright 2025 Lincoln Institute of Land Policy
# SPDX-License-Identifier: Apache-2.0

import io
import os

from userCode.lib.classes import RcloneClient, S3
from userCode.lib.env import S3_DEFAULT_BUCKET


def test_get_rclone_bin():
    binary = RcloneClient.get_bin()
    assert binary
    assert os.path.exists(binary)
    assert os.system(f"{binary} --version") == 0


def test_s3_load():
    S3().load(b"test", "key1")
    assert b"test" == S3().read("key1")
    assert S3().object_has_content("key1")
    S3().client.remove_object(S3_DEFAULT_BUCKET, "key1")

    S3().load(b"", "key2")
    assert not S3().object_has_content("key2")
    S3().client.remove_object(S3_DEFAULT_BUCKET, "key2")


def test_s3_read_stream():
    longData = b"test" * 1024 * 1024
    S3().load(longData, "streamKey")
    assert S3().object_has_content("streamKey")

    stream = S3().read_stream("streamKey")
    assert stream is not None
    data = b""
    for chunk in stream:
        data += chunk
    assert data == longData
    S3().client.remove_object(S3_DEFAULT_BUCKET, "streamKey")


def assert_rclone_config_is_accessible():
    location = RcloneClient.get_config_path()
    assert location.parent.exists(), f"{location} does not exist"
    assert os.system(f"{RcloneClient.get_bin()} version") == 0


def test_s3_user_metadata():
    s3 = S3()
    s3.client.put_object(
        S3_DEFAULT_BUCKET,
        "metadataKey",
        io.BytesIO(b"test"),
        4,
        metadata={"geoconnex-content-hash": "v1:abc"},
    )
    assert s3.user_metadata("metadataKey", "geoconnex-content-hash") == "v1:abc"
    assert s3.user_metadata("metadataKey", "missing-key") is None
    s3.client.remove_object(S3_DEFAULT_BUCKET, "metadataKey")

    assert s3.user_metadata("doesNotExist", "geoconnex-content-hash") is None
