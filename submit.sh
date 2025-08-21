#!/bin/bash
set -euo pipefail

# --- ORCHESTRATOR: SETUP ---
echo "ORCHESTRATOR: Zipping project directory..."
zip -r ./pipeline.zip .

echo "ORCHESTRATOR: Uploading project to local S3 (MinIO)..."
aws s3 cp ./pipeline.zip s3://test-bucket/pipeline.zip --profile local


# --- ORCHESTRATOR: EXECUTION ---
echo "ORCHESTRATOR: Starting container to run the job..."
docker run --rm \
  --network="host" \
  -e AWS_ACCESS_KEY_ID="minioadmin" \
  -e AWS_SECRET_ACCESS_KEY="minioadmin" \
  -e AWS_ENDPOINT_URL="http://localhost:9000" \
  -e PIPELINE_WORKDIR_URL="s3://test-bucket/pipeline.zip" \
  treesort

# --- ORCHESTRATOR: TEARDOWN ---
echo "ORCHESTRATOR: Downloading final results from local S3..."
aws s3 cp s3://test-bucket/results.zip . --profile local

echo "ORCHESTRATOR: Unzipping results..."
rm -rf results/* # Clear old results before unzipping
unzip -o results.zip -d .

echo "ORCHESTRATOR: Done! Check the 'results' directory."
ls -l results/