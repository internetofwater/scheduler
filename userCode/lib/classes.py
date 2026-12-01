# Copyright 2025 Lincoln Institute of Land Policy
# SPDX-License-Identifier: Apache-2.0

import io
import os
from pathlib import Path
import shlex
import subprocess
import sys
from typing import Any

from dagster import get_dagster_logger
from lakefs.client import Client
import minio
from minio import Minio
from urllib3 import BaseHTTPResponse, PoolManager, Retry

from userCode.lib.env import repositoryRoot
from userCode.lib.lakefs import LakeFSClient

from .env import (
    LAKEFS_ACCESS_KEY_ID,
    LAKEFS_ENDPOINT_URL,
    LAKEFS_SECRET_ACCESS_KEY,
    RUNNING_AS_TEST_OR_DEV,
    S3_ACCESS_KEY,
    S3_ADDRESS,
    S3_DEFAULT_BUCKET,
    S3_PORT,
    S3_SECRET_KEY,
    S3_USE_SSL,
)

EIGHT_MB = 8 * 1024 * 1024


class S3:
    def __init__(self, bucket: str = S3_DEFAULT_BUCKET):
        self.bucket = bucket
        # If we are in a test environment then we want to use localhost
        # since we are outside of the docker network.
        if RUNNING_AS_TEST_OR_DEV() and "googleapis.com" not in S3_ADDRESS:
            self.endpoint = f"localhost:{S3_PORT}"
        else:
            self.endpoint = f"{S3_ADDRESS}:{S3_PORT}"
        self.client = Minio(
            self.endpoint,
            secure=S3_USE_SSL,
            access_key=S3_ACCESS_KEY,
            secret_key=S3_SECRET_KEY,
            http_client=PoolManager(
                num_pools=40,
                maxsize=40,
                retries=Retry(
                    total=3, backoff_factor=2, status_forcelist=[500, 502, 503, 504]
                ),
            ),
        )

        if not self.client.bucket_exists(self.bucket):
            try:
                self.client.make_bucket(self.bucket)
            except minio.error.S3Error as e:
                # there is race condition if two clients try to create the same bucket at the same time
                # if that is the case one will throw an error even though that is fine; as long as the bucket
                # is there that is all that matters
                if e.code == "BucketAlreadyOwnedByYou":
                    get_dagster_logger().warning(
                        f"S3 client requested to create '{self.bucket}' but it already exists; skipping creation"
                    )
                else:
                    raise

    def object_has_content(self, remote_path: str) -> bool:
        """Check if an object has data in it"""
        obj = self.client.stat_object(self.bucket, remote_path)
        return any(
            [
                obj is not None and obj.size is not None and obj.size != 0,
                obj is not None
                and obj.metadata is not None
                and float(obj.metadata.get("x-goog-stored-content-length", 0)) > 0,
            ]
        )

    def user_metadata(self, remote_path: str, key: str) -> str | None:
        """
        Get a piece of user metadata that was set on an object when it was
        uploaded, or None if the object or the metadata key does not exist
        """
        try:
            obj = self.client.stat_object(self.bucket, remote_path)
        except minio.error.S3Error as e:
            if e.code in ("NoSuchKey", "NoSuchObject"):
                return None
            raise
        metadata = obj.metadata or {}
        # minio sends user metadata as x-amz-meta-*; GCS stores it as
        # custom metadata and may return it as x-goog-meta-* instead.
        # The header dict is case insensitive
        for prefix in ("x-amz-meta-", "x-goog-meta-"):
            value = metadata.get(f"{prefix}{key}")
            if value:
                return value
        return None

    def load(self, data: Any, remote_path: str):
        """Load arbitrary data into s3 bucket"""
        f = io.BytesIO()
        length = f.write(data)
        f.seek(0)  # Reset the stream position to the beginning for reading
        self.client.put_object(
            self.bucket,
            remote_path,
            f,
            length,
            content_type="text/plain",
        )
        get_dagster_logger().info(f"Uploaded '{remote_path.split('/')[-1]}'")

    def load_stream(
        self,
        stream,
        remote_path: str,
        content_length: int,
        content_type: str,
        headers: dict,
    ):
        """Stream data into S3 without loading it all into memory"""
        self.client.put_object(
            self.bucket,
            remote_path,
            stream,
            content_length,
            content_type=content_type,
            part_size=EIGHT_MB,
            metadata=headers,
        )
        get_dagster_logger().info(
            f"Uploaded '{remote_path.split('/')[-1]}' via streaming"
        )

    def read(self, remote_path: str) -> bytes:
        """Read an object from S3 and return it as bytes"""
        logger = get_dagster_logger()
        logger.info(f"S3 endpoint that dagster will connect to: {self.endpoint}")
        logger.info(f"S3 Address that gleaner will use: {S3_ADDRESS}")
        logger.info(f"S3 BUCKET : {self.bucket}")
        logger.debug(f"S3 object path : {remote_path}")
        response: BaseHTTPResponse = self.client.get_object(self.bucket, remote_path)
        data = response.read()
        response.close()
        response.release_conn()
        return data

    def read_stream(self, remote_path: str, decode_content: bool = False):
        """Read an object from S3 as a stream"""
        response: BaseHTTPResponse = self.client.get_object(self.bucket, remote_path)
        try:
            yield from response.stream(EIGHT_MB, decode_content=decode_content)
        finally:
            response.close()
            response.release_conn()

    def remove_prefix(self, remote_path: str):
        """Recursively remove a prefix from S3"""
        if remote_path == "" or remote_path == "/":
            raise ValueError(
                "You should remove the bucket itself instead of recursively deleting all objects"
            )

        objects = self.client.list_objects(
            self.bucket, prefix=remote_path, recursive=True
        )
        for obj in objects:
            assert obj.object_name, "object_name should not be empty"
            self.client.remove_object(self.bucket, obj.object_name)


class RcloneClient:
    """Helper class to transfer files from minio to lakefs using rclone"""

    @classmethod
    def get_bin(cls):
        if sys.platform == "darwin":
            return os.path.join(repositoryRoot, "userCode", ".tools", "rclone.macos")
        elif sys.platform == "linux" or sys.platform == "linux2":
            return os.path.join(repositoryRoot, "userCode", ".tools", "rclone.linux")
        else:
            raise ValueError(f"Unsupported platform: {sys.platform}")

    @classmethod
    def get_config_path(cls) -> Path:
        """
        Get the path to the rclone clone config file on the host.
        This is needed since rclone configs can be present in multiple locations
        """

        # Run the command and capture its output
        result = subprocess.run(
            [cls.get_bin(), "config", "file"],
            text=True,  # Ensure output is returned as a string
            capture_output=True,  # Capture stdout and stderr output
            check=True,
        )
        if result.returncode == 0:
            # Parse the output to get the path
            for line in result.stdout.splitlines():
                if line.startswith("/"):  # Configuration paths typically start with '/'
                    return Path(line.strip())

        raise RuntimeError("Error finding rclone config file path:", result.stderr)

    def __init__(self, config_data: str):
        rclone_conf_location = self.get_config_path()
        with open(str(rclone_conf_location), "w") as f:
            f.write(config_data)

        self.lakefs_client = Client(
            host=LAKEFS_ENDPOINT_URL,
            username=LAKEFS_ACCESS_KEY_ID,
            password=LAKEFS_SECRET_ACCESS_KEY,
        )

    def _run_subprocess(self, command: str):
        """Run a shell command and stream the output in realtime"""

        process = subprocess.Popen(
            command,
            shell=True,
            stdout=subprocess.PIPE,
            stderr=sys.stderr,
        )
        stdout, stderr = process.communicate()
        if process.returncode != 0:
            sys.exit(
                f"Error, returned code: {process.returncode} with output: {stderr}"
            )

        return stdout, stderr

    def copy_file_to_lakefs(
        self,
        path_to_file: str,
        destination_filename: str,
        destination_branch: str,
        lakefs_client: LakeFSClient,
    ):
        """
        Copy a file from minio to lakefs

        path_to_file must be a path relative to the bucket name within minio
        i.e. copy(test_dir/test_file.json) will copy from `iow/test_dir/test_file.json`

        destination_branch is the name of the lakefs branch to copy the file to
        """

        get_dagster_logger().info(f"Uploading {path_to_file} to {LAKEFS_ENDPOINT_URL}")

        new_branch = lakefs_client.create_branch_if_not_exists(destination_branch)

        src = (
            f"s3:{S3_DEFAULT_BUCKET}/{path_to_file} "
            if RUNNING_AS_TEST_OR_DEV()
            else f"gs:{S3_DEFAULT_BUCKET}/{path_to_file}"
        )
        dst = f"lakefs:geoconnex/{destination_branch}/{destination_filename} --s3-upload-concurrency 8"
        opts = (
            "-v"
            if destination_filename.endswith(".gz")
            else "-v --s3-decompress --gcs-decompress --s3-use-accept-encoding-gzip=true --s3-might-gzip=true"
        )
        cmd_to_run = f"{self.get_bin()} copyto {src} {dst} {opts}"
        get_dagster_logger().info(f"Running bash command: {cmd_to_run}")
        self._run_subprocess(cmd_to_run)

        if list(new_branch.uncommitted()):
            get_dagster_logger().info(f"Commiting file to: {destination_branch}")
            new_branch.commit(
                message=f"Adding {path_to_file} automatically from the geoconnex scheduler",
                metadata={},
            )
        else:
            get_dagster_logger().warning(
                """"The lakefs client copied a file but no new changes were detected on the remote lakefs cluster. 
                This is a sign that either the file was already present or something may be wrong"""
            )

    def copy_directory_to_lakefs(
        self,
        source_directory: Path,
        destination_branch: str,
        lakefs_client: LakeFSClient,
        destination_prefix: str | None = None,
    ):
        """
        Recursively copy only .nq and .nq.gz files from a local directory
        into lakeFS, preserving relative paths.

        source_directory:
            Local directory containing the nquads (e.g. "assets/geoconnex_graph")

        destination_prefix:
            Path inside the lakeFS branch (e.g. "geoconnex/release_graphs")

        destination_branch:
            lakeFS branch name
        """

        get_dagster_logger().info(
            f"Uploading .nq/.nq.gz files from {source_directory} to lakeFS branch {destination_branch}"
        )

        new_branch = lakefs_client.create_branch_if_not_exists(destination_branch)

        # remove all old / existing files in the lakefs directory in that specific branch; i.e. start fresh on the branch
        # so we don't have old files like large .nq dumps from previous runs or outdated sitemap names that would cause duplicates
        lakefs_client.remove_files_in_directory(
            destination_branch, directory_prefix=destination_prefix
        )

        dst = f"lakefs:geoconnex/{destination_branch}"
        if destination_prefix:
            dst = f"{dst}/{destination_prefix}"

        # rclone include rules:
        # - include *.nq and *.nq.gz
        opts = [
            "-v",
            "--include",
            "'*.nq'",
            "--include",
            "'*.nq.gz'",
            "--s3-upload-concurrency",
            "8",
        ]

        cmd_to_run = f"{self.get_bin()} copy {shlex.quote(str(source_directory))} {dst} {' '.join(opts)}"

        get_dagster_logger().info(f"Running rclone CLI command: {cmd_to_run}")
        self._run_subprocess(cmd_to_run)

        if list(new_branch.uncommitted()):
            get_dagster_logger().info(
                f"Committing .nq/.nq.gz files to branch: {destination_branch}"
            )
            new_branch.commit(
                message=(
                    f"Adding .nq/.nq.gz files from {source_directory.name} "
                    "automatically from the geoconnex scheduler"
                ),
                metadata={},
            )
        else:
            get_dagster_logger().warning(
                "rclone copy completed but no new .nq/.nq.gz files were detected "
                "to commit — files may already exist or none matched the filter"
            )
