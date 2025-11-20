"""S3 operations for workdir upload and download."""

import os
import io
import time
import subprocess
import tempfile
from pathlib import Path
from zipfile import ZipFile, ZipInfo
from zlib import crc32
import fsspec
import boto3


# Default exclusion patterns
DEFAULT_EXCLUDES = {
    "env",
    ".git",
    ".snakemake",
    "__pycache__",
    "*.pyc",
    "*.pyo",
    ".DS_Store",
    "*.egg-info",
    ".pytest_cache",
    ".coverage",
    "*.log",
    "*.zip",  # Don't upload previous workdir/results zip files
    ".last-job-id",  # Don't upload job tracking metadata
}

# Snakemake subdirs to preserve
SNAKEMAKE_PRESERVE = {
    "log",
    "metadata",
    "storage",
}


def should_exclude(path, excludes=None):
    """Check if a path should be excluded from upload.

    Args:
        path: Path to check
        excludes: Set of exclusion patterns

    Returns:
        True if path should be excluded
    """
    if excludes is None:
        excludes = DEFAULT_EXCLUDES
    # Check direct matches
    if path.name in excludes:
        return True

    # Check patterns
    for pattern in excludes:
        if pattern.startswith("*") and path.name.endswith(pattern[1:]):
            return True

    # Special handling for .snakemake subdirectories
    parts = path.parts
    if ".snakemake" in parts:
        snakemake_idx = parts.index(".snakemake")
        if snakemake_idx + 1 < len(parts):
            subdir = parts[snakemake_idx + 1]
            if subdir not in SNAKEMAKE_PRESERVE:
                return True

    return False


def upload_workdir(
    workdir,
    bucket,
    run_id,
    excludes=None,
    region="us-east-1",
):
    """Upload working directory to S3 as a ZIP file.

    Streams directly to S3 without creating a local ZIP file.

    Args:
        workdir: Local directory to upload
        bucket: S3 bucket name
        run_id: Unique run identifier
        excludes: Additional exclusion patterns
        region: AWS region

    Returns:
        S3 URL for the uploaded workdir
    """
    if excludes is None:
        excludes = DEFAULT_EXCLUDES
    else:
        excludes = DEFAULT_EXCLUDES.union(excludes)

    s3_key = f"{run_id}.zip"
    s3_url = f"s3://{bucket}/{s3_key}"

    print(f"Uploading workdir to {s3_url}...")
    start_time = time.time()

    # Count files for progress
    total_files = sum(
        1
        for root, dirs, files in os.walk(workdir)
        for f in files
        if not should_exclude(Path(root) / f, excludes)
    )

    uploaded = 0

    # Stream ZIP directly to S3 using fsspec
    with fsspec.open(s3_url, "wb") as remote_file:
        with ZipFile(remote_file, "w") as zipf:
            for root, dirs, files in os.walk(workdir):
                # Filter directories in place
                dirs[:] = [
                    d for d in dirs if not should_exclude(Path(root) / d, excludes)
                ]

                for file in files:
                    file_path = Path(root) / file
                    if should_exclude(file_path, excludes):
                        continue

                    # Add file to ZIP with relative path
                    arcname = file_path.relative_to(workdir)
                    zipf.write(file_path, arcname)

                    uploaded += 1
                    if uploaded % 100 == 0:
                        print(f"  Uploaded {uploaded}/{total_files} files...")

    elapsed = time.time() - start_time
    print(f"Upload complete: {uploaded} files in {elapsed:.1f}s")

    return s3_url


def download_workdir(
    s3_url,
    workdir,
    overwrite=False,
    check_crc=True,
    region="us-east-1",
):
    """Download and extract workdir from S3.

    Args:
        s3_url: S3 URL of the workdir ZIP
        workdir: Local directory to extract to
        overwrite: Ignored (kept for compatibility)
        check_crc: Ignored (kept for compatibility)
        region: AWS region

    Returns:
        Number of files extracted
    """
    print(f"Downloading workdir from {s3_url}...")
    start_time = time.time()

    # Ensure workdir exists
    workdir.mkdir(parents=True, exist_ok=True)

    # Download to temp file and extract
    with tempfile.NamedTemporaryFile(suffix='.zip', delete=False) as tmp:
        tmp_path = tmp.name

    try:
        subprocess.run(['aws', 's3', 'cp', s3_url, tmp_path], check=True)
        subprocess.run(['unzip', '-o', '-q', tmp_path, '-d', str(workdir)], check=True)
        extracted = len(list(workdir.rglob('*')))
        elapsed = time.time() - start_time
        print(f"Download complete: {extracted} files extracted ({elapsed:.1f}s)")
        return extracted
    finally:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)


def list_bucket_runs(
    bucket,
    prefix=None,
    region="us-east-1",
):
    """List run IDs in an S3 bucket.

    Args:
        bucket: S3 bucket name
        prefix: Optional prefix to filter by
        region: AWS region

    Returns:
        List of run IDs
    """
    s3 = boto3.client("s3", region_name=region)

    params = {"Bucket": bucket}
    if prefix:
        params["Prefix"] = prefix

    run_ids = []

    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(**params):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".zip"):
                run_id = key[:-4]  # Remove .zip extension
                run_ids.append(run_id)

    return run_ids


def delete_run(
    bucket,
    run_id,
    region="us-east-1",
):
    """Delete a run's data from S3.

    Args:
        bucket: S3 bucket name
        run_id: Run ID to delete
        region: AWS region
    """
    s3 = boto3.client("s3", region_name=region)
    s3_key = f"{run_id}.zip"

    try:
        s3.delete_object(Bucket=bucket, Key=s3_key)
        print(f"Deleted {s3_key} from {bucket}")
    except Exception as e:
        print(f"Error deleting {s3_key}: {e}")


def get_run_size(
    bucket,
    run_id,
    region="us-east-1",
):
    """Get the size of a run's ZIP file in S3.

    Args:
        bucket: S3 bucket name
        run_id: Run ID
        region: AWS region

    Returns:
        Size in bytes or None if not found
    """
    s3 = boto3.client("s3", region_name=region)
    s3_key = f"{run_id}.zip"

    try:
        response = s3.head_object(Bucket=bucket, Key=s3_key)
        return response["ContentLength"]
    except Exception:
        return None


def create_rule_input_zip(files, output_path):
    """Create a ZIP file containing only the files needed for a specific rule.

    Args:
        files: List of file paths to include
        output_path: Path to write the ZIP file

    Returns:
        Path to the created ZIP file
    """
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with ZipFile(output_path, 'w') as zipf:
        for file_path in files:
            file_path = Path(file_path)
            if file_path.exists() and file_path.is_file():
                # Preserve relative paths in the archive
                zipf.write(file_path, file_path)

    return str(output_path)


def upload_to_s3(local_path, bucket, s3_key, region="us-east-1"):
    """Upload a file to S3.

    Args:
        local_path: Local file path
        bucket: S3 bucket name
        s3_key: S3 key (path within bucket)
        region: AWS region

    Returns:
        S3 URL
    """
    s3 = boto3.client("s3", region_name=region)
    s3.upload_file(local_path, bucket, s3_key)
    return f"s3://{bucket}/{s3_key}"


def download_from_s3(s3_url, local_path, region="us-east-1"):
    """Download a file from S3.

    Args:
        s3_url: S3 URL (s3://bucket/key)
        local_path: Local path to save file
        region: AWS region

    Returns:
        Local path
    """
    # Parse S3 URL
    if not s3_url.startswith("s3://"):
        raise ValueError(f"Invalid S3 URL: {s3_url}")

    parts = s3_url[5:].split("/", 1)
    bucket = parts[0]
    s3_key = parts[1] if len(parts) > 1 else ""

    # Ensure parent directory exists
    local_path = Path(local_path)
    local_path.parent.mkdir(parents=True, exist_ok=True)

    # Download
    s3 = boto3.client("s3", region_name=region)
    s3.download_file(bucket, s3_key, str(local_path))

    return str(local_path)


def extract_rule_outputs(zip_path, extract_dir):
    """Extract outputs from a rule's output ZIP file.

    Args:
        zip_path: Path to ZIP file
        extract_dir: Directory to extract to

    Returns:
        List of extracted file paths
    """
    extract_dir = Path(extract_dir)
    extract_dir.mkdir(parents=True, exist_ok=True)

    extracted = []
    with ZipFile(zip_path, 'r') as zipf:
        for member in zipf.namelist():
            zipf.extract(member, extract_dir)
            extracted.append(str(extract_dir / member))

    return extracted
