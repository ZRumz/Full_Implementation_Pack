#!/bin/sh
# Make fresh validator keys for a local Docker network.
#
#   scripts/dev-keys.sh                          # secrets/ with v0 v1 v2, for docker-compose.yml
#   scripts/dev-keys.sh secrets-dag dag0 dag1 dag2 dag3   # for docker-compose.dag.yml
#
# Each NAME gets DIR/NAME.key (mode 0600) and a line in DIR/validators.txt.
# The keys are made inside the node image (build it first with
# `docker compose build`), so they belong to the image's user (uid 10001) and
# the containers can read them. Existing keys are never replaced: delete the
# directory first to start over (the files belong to uid 10001, so use
# `docker run --rm -v "$PWD:/w" alpine rm -rf /w/DIR`).
set -eu

dir=${1:-secrets}
[ $# -gt 0 ] && shift
[ $# -gt 0 ] || set -- v0 v1 v2
image=${AGENTNET_IMAGE:-agentnet-node:dev}

if [ -e "$dir/validators.txt" ]; then
    echo "$dir/validators.txt exists; keeping the keys in $dir" >&2
    exit 0
fi
mkdir -p "$dir"
# the image's user writes the key files into the directory
chmod 0777 "$dir"
docker run --rm --entrypoint agentnet-node -v "$(cd "$dir" && pwd):/out" "$image" \
    keygen --out /out --validators-file validators.txt "$@"
chmod 0700 "$dir"
