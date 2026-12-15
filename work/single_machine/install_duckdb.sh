#!/usr/bin/env bash
# Install the pinned single-machine engine into work/.pylibs (git-ignored).
# Run once from the project root. Uses the same image as the Pandas baseline, so
# the version of Python and pyarrow is the one the lab already runs.
set -eu
cd "$(dirname "$0")/../.."
docker compose --profile baseline run --rm --entrypoint bash pandas -c \
  'pip install --quiet --target /home/jovyan/work/.pylibs -r /home/jovyan/work/single_machine/requirements.txt && echo installed'
