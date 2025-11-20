#!/usr/bin/env python3
"""
Run Snakemake locally with AWS Batch executor.

This script allows you to run the distributed pipeline from your local machine
instead of submitting an orchestrator job to AWS Batch.

Usage:
    python run_local_orchestrator.py [--jobs N] [--dry-run]
"""

import argparse
import os
import sys
import subprocess
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(
        description="Run Snakemake locally with AWS Batch executor"
    )
    parser.add_argument(
        "--jobs",
        "-j",
        type=int,
        default=1000,
        help="Maximum parallel jobs (default: 1000)"
    )
    parser.add_argument(
        "--dry-run",
        "-n",
        action="store_true",
        help="Dry run - don't actually submit jobs"
    )
    parser.add_argument(
        "--target",
        default="all",
        help="Snakemake target (default: all)"
    )
    parser.add_argument(
        "--profile",
        default="profiles/aws-batch",
        help="Snakemake profile directory (default: profiles/aws-batch)"
    )

    args = parser.parse_args()

    # Validate required environment variables
    required_vars = [
        "AWS_BATCH_WORKER_JOB_DEFINITION",
        "AWS_BATCH_JOB_QUEUE",
    ]

    missing = [var for var in required_vars if not os.environ.get(var)]
    if missing:
        print("Error: Missing required environment variables:", file=sys.stderr)
        for var in missing:
            print(f"  - {var}", file=sys.stderr)
        print("\nSet these variables before running:", file=sys.stderr)
        print("  export AWS_BATCH_WORKER_JOB_DEFINITION=treesort-worker", file=sys.stderr)
        print("  export AWS_BATCH_JOB_QUEUE=your-queue", file=sys.stderr)
        return 1

    # Set S3 bucket if not set
    if not os.environ.get("AWS_BATCH_S3_BUCKET"):
        print("Warning: AWS_BATCH_S3_BUCKET not set, using default: nextstrain-ml")
        os.environ["AWS_BATCH_S3_BUCKET"] = "nextstrain-ml"

    # Set RUN_ID if not set
    if not os.environ.get("RUN_ID"):
        import uuid
        run_id = f"local-{uuid.uuid4().hex[:8]}"
        os.environ["RUN_ID"] = run_id
        print(f"Generated RUN_ID: {run_id}")

    # Add aws_batch to PYTHONPATH so executor can be imported
    workdir = Path(__file__).parent.resolve()
    pythonpath = os.environ.get("PYTHONPATH", "")
    os.environ["PYTHONPATH"] = f"{workdir}:{pythonpath}"

    # Build snakemake command
    cmd = [
        "snakemake",
        "--executor", "aws-batch",
        "--jobs", str(args.jobs),
        "--keep-going",
        "--rerun-incomplete",
        "--printshellcmds",
        "--reason",
    ]

    if args.dry_run:
        cmd.append("--dry-run")

    if args.profile and Path(args.profile).exists():
        cmd.extend(["--profile", args.profile])

    cmd.append(args.target)

    # Print configuration
    print("=" * 60)
    print("LOCAL ORCHESTRATOR MODE")
    print("=" * 60)
    print(f"Worker job definition: {os.environ['AWS_BATCH_WORKER_JOB_DEFINITION']}")
    print(f"Job queue: {os.environ['AWS_BATCH_JOB_QUEUE']}")
    print(f"S3 bucket: {os.environ.get('AWS_BATCH_S3_BUCKET')}")
    print(f"Run ID: {os.environ.get('RUN_ID')}")
    print(f"Max parallel jobs: {args.jobs}")
    print(f"Target: {args.target}")
    print()
    print("Command:", " ".join(cmd))
    print("=" * 60)
    print()

    # Run snakemake
    try:
        result = subprocess.run(cmd, cwd=workdir)
        return result.returncode
    except KeyboardInterrupt:
        print("\n\nInterrupted by user")
        print("Note: AWS Batch jobs may still be running!")
        print("Check AWS Batch console to monitor or cancel jobs.")
        return 130


if __name__ == "__main__":
    sys.exit(main())
