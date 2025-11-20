"""Custom Snakemake executor for AWS Batch.

This executor submits individual Snakemake rules as separate AWS Batch jobs,
enabling massive parallelization across the pipeline.
"""

import os
import time
import hashlib
from typing import List, Optional
from snakemake.executors import GenericClusterExecutor
from snakemake.jobs import Job
from snakemake.exceptions import WorkflowError

from aws_batch.jobs import JobManager
from aws_batch.s3 import create_rule_input_zip, upload_to_s3


class AWSBatchExecutor(GenericClusterExecutor):
    """Snakemake executor that submits jobs to AWS Batch."""

    def __init__(
        self,
        workflow,
        dag,
        cores,
        jobname="snakejob.{rulename}.{jobid}",
        printreason=False,
        quiet=False,
        printshellcmds=False,
        **kwargs
    ):
        """Initialize the AWS Batch executor.

        Args:
            workflow: Snakemake workflow object
            dag: Snakemake DAG
            cores: Max parallel jobs
            jobname: Template for job names
            printreason: Print reason for job execution
            quiet: Suppress output
            printshellcmds: Print shell commands
        """
        super().__init__(
            workflow,
            dag,
            cores,
            jobname=jobname,
            printreason=printreason,
            quiet=quiet,
            printshellcmds=printshellcmds,
            **kwargs
        )

        # Initialize AWS Batch client
        self.region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
        self.job_manager = JobManager(region=self.region)

        # Get configuration from environment
        self.worker_job_definition = os.environ.get(
            "AWS_BATCH_WORKER_JOB_DEFINITION",
            os.environ.get("AWS_BATCH_JOB_DEFINITION")  # Fallback to original
        )
        self.job_queue = os.environ.get("AWS_BATCH_JOB_QUEUE")
        self.s3_bucket = os.environ.get("AWS_BATCH_S3_BUCKET", "nextstrain-ml")

        # Generate run_id if not set (for local execution)
        self.run_id = os.environ.get("RUN_ID")
        if not self.run_id:
            import uuid
            self.run_id = f"local-{uuid.uuid4().hex[:8]}"
            os.environ["RUN_ID"] = self.run_id
            print(f"Generated RUN_ID: {self.run_id}")

        if not self.worker_job_definition:
            raise WorkflowError(
                "AWS_BATCH_WORKER_JOB_DEFINITION not set\n"
                "Set environment variable: export AWS_BATCH_WORKER_JOB_DEFINITION=treesort-worker"
            )
        if not self.job_queue:
            raise WorkflowError(
                "AWS_BATCH_JOB_QUEUE not set\n"
                "Set environment variable: export AWS_BATCH_JOB_QUEUE=your-queue"
            )

        # Track submitted jobs
        self.active_jobs = {}  # job_id -> Job
        self.job_attempts = {}  # job_id -> attempt number

        print(f"AWS Batch Executor initialized:")
        print(f"  Worker job definition: {self.worker_job_definition}")
        print(f"  Job queue: {self.job_queue}")
        print(f"  S3 bucket: {self.s3_bucket}")
        print(f"  Run ID: {self.run_id}")
        print(f"  Max parallel jobs: {cores}")
        print()

    def run(self, job: Job, callback=None, error_callback=None):
        """Run a job on AWS Batch.

        Args:
            job: Snakemake job to execute
            callback: Callback for job completion
            error_callback: Callback for job failure
        """
        # Generate unique job name
        job_name = self.format_job_pattern(
            self.jobname,
            job=job,
            jobid=job.jobid
        ).replace("{", "").replace("}", "").replace(" ", "-")

        # Limit job name length (AWS Batch limit is 128)
        if len(job_name) > 120:
            # Hash the full name and use a shorter version
            name_hash = hashlib.md5(job_name.encode()).hexdigest()[:8]
            job_name = f"{job.rule.name}-{job.jobid}-{name_hash}"

        # Get rule name and target output
        rule_name = job.rule.name
        target_output = job.output[0] if job.output else "all"

        # Get attempt number (for retries)
        attempt = job.attempt if hasattr(job, 'attempt') else 1

        # Create input zip for this specific rule
        # This includes all dependencies needed for the rule
        input_files = self._get_job_input_files(job)
        input_zip_path = f"tmp/{self.run_id}/inputs/{rule_name}-{job.jobid}.zip"

        try:
            print(f"Creating input package for {rule_name}...")
            create_rule_input_zip(input_files, input_zip_path)

            # Upload to S3
            s3_key = f"runs/{self.run_id}/inputs/{rule_name}-{job.jobid}.zip"
            input_zip_url = f"s3://{self.s3_bucket}/{s3_key}"
            upload_to_s3(input_zip_path, self.s3_bucket, s3_key)

            print(f"Submitting job: {job_name}")
            print(f"  Rule: {rule_name}")
            print(f"  Target: {target_output}")
            print(f"  Attempt: {attempt}")

            # Get resource requirements
            cpus = self._get_resource(job, "threads", 2)
            memory_mb = self._get_resource(job, "mem_mb", 8000)

            # Submit the job
            job_id = self.job_manager.submit_job(
                job_name=job_name,
                job_definition=self.worker_job_definition,
                job_queue=self.job_queue,
                workdir_url=input_zip_url,
                cpus=cpus,
                memory=memory_mb,
                environment={
                    "RUN_ID": self.run_id,
                    "RULE_NAME": rule_name,
                    "TARGET_OUTPUT": str(target_output),
                    "ATTEMPT": str(attempt),
                    "INPUT_ZIP_URL": input_zip_url,
                }
            )

            print(f"  Job ID: {job_id}")
            print()

            # Track the job
            self.active_jobs[job_id] = job
            self.job_attempts[job_id] = attempt

            # Register job for monitoring
            self.submit_callback(job_id)

        except Exception as e:
            print(f"Error submitting job {job_name}: {e}")
            if error_callback:
                error_callback(job)
            raise

    def _get_job_input_files(self, job: Job) -> List[str]:
        """Get list of input files needed for a job.

        Args:
            job: Snakemake job

        Returns:
            List of file paths to include in input zip
        """
        files = set()

        # Add all input files
        for input_file in job.input:
            files.add(str(input_file))

        # Add the Snakefile
        files.add("Snakefile")

        # Add any scripts directory
        if os.path.exists("scripts"):
            for root, dirs, filenames in os.walk("scripts"):
                for filename in filenames:
                    files.add(os.path.join(root, filename))

        # Add any config files referenced in the rule
        if os.path.exists("config"):
            for root, dirs, filenames in os.walk("config"):
                for filename in filenames:
                    files.add(os.path.join(root, filename))

        # Add descriptor file if it exists
        if os.path.exists("descriptor.csv"):
            files.add("descriptor.csv")

        return list(files)

    def _get_resource(self, job: Job, name: str, default):
        """Get resource requirement for a job.

        Args:
            job: Snakemake job
            name: Resource name
            default: Default value

        Returns:
            Resource value
        """
        if hasattr(job, 'resources') and hasattr(job.resources, name):
            return getattr(job.resources, name)
        return default

    def check_job_status(self, job_id: str) -> str:
        """Check the status of a job.

        Args:
            job_id: AWS Batch job ID

        Returns:
            Job status
        """
        try:
            return self.job_manager.get_job_status(job_id)
        except Exception as e:
            print(f"Error checking job {job_id}: {e}")
            return "UNKNOWN"

    def cancel_job(self, job_id: str):
        """Cancel a job.

        Args:
            job_id: AWS Batch job ID
        """
        print(f"Cancelling job {job_id}...")
        self.job_manager.cancel_job(job_id)

    def handle_job_success(self, job_id: str):
        """Handle successful job completion.

        Args:
            job_id: AWS Batch job ID
        """
        job = self.active_jobs.get(job_id)
        if job:
            print(f"Job {job.rule.name} ({job_id}) completed successfully")

            # Download outputs from S3
            # The worker uploaded them to runs/{run_id}/inputs/{rule}-{jobid}-output.zip
            # We need to extract them to the local results directory
            # For now, we'll rely on Snakemake's native output checking
            # In production, implement actual S3 download here

            del self.active_jobs[job_id]
            if job_id in self.job_attempts:
                del self.job_attempts[job_id]

    def handle_job_error(self, job_id: str):
        """Handle job failure.

        Args:
            job_id: AWS Batch job ID
        """
        job = self.active_jobs.get(job_id)
        if job:
            attempt = self.job_attempts.get(job_id, 1)
            max_retries = getattr(job.rule, 'retries', 0)

            print(f"Job {job.rule.name} ({job_id}) failed (attempt {attempt}/{max_retries + 1})")

            # Check if we should retry
            if attempt <= max_retries:
                print(f"  Retrying job...")
                # Increment attempt
                job.attempt = attempt + 1
                # Resubmit
                self.run(job)
            else:
                print(f"  Max retries exceeded, giving up")
                del self.active_jobs[job_id]
                if job_id in self.job_attempts:
                    del self.job_attempts[job_id]


# Register the executor with Snakemake
def register_executor():
    """Register this executor with Snakemake."""
    from snakemake.executors import EXECUTORS
    EXECUTORS['aws-batch'] = AWSBatchExecutor
