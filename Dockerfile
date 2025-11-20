# Start from the official, minimal Micromamba image.
# Docker will automatically select the arm64 or amd64 variant.
FROM mambaorg/micromamba:latest

# Copy your Bioconda environment definition into the container.
COPY env.yml /tmp/env.yml

# Configure Bioconda
RUN micromamba config append channels conda-forge && \ 
  micromamba config append channels bioconda && \
  micromamba config set channel_priority strict

# Create the Conda environment from your file.
# The 'micromamba clean' step helps keep the final image size down.
RUN micromamba install -y -n base -f /tmp/env.yml && \
  micromamba clean --all --yes

# Copy all entrypoint scripts
COPY entrypoint-aws-batch /sbin/
COPY entrypoint-orchestrator /sbin/
COPY entrypoint-worker /sbin/
USER root
RUN chmod a+rx /sbin/entrypoint*

# Copy the Snakemake executor module
COPY aws_batch /opt/aws_batch
ENV PYTHONPATH="/opt:${PYTHONPATH}"

# This is the command that will run when the container starts.
# The default entrypoint is the original monolithic mode for backwards compatibility.
# Override with different entrypoint in job definition:
# - Orchestrator: ["/sbin/entrypoint-orchestrator"]
# - Worker: ["/sbin/entrypoint-worker"]
ENTRYPOINT ["micromamba", "run", "-n", "base", "/sbin/entrypoint-aws-batch"]
