"""AWS Batch integration for Snakemake.

This module provides:
- Job management (submission, monitoring, cancellation)
- S3 file operations
- Custom Snakemake executor for distributed execution
"""

# Import executor for plugin registration
from aws_batch.snakemake_executor import AWSBatchExecutor

__all__ = ['AWSBatchExecutor']

# Register executor with Snakemake if available
try:
    from snakemake.executors import EXECUTORS
    EXECUTORS['aws-batch'] = AWSBatchExecutor
except ImportError:
    # Snakemake not installed, skip registration
    pass
