#!/usr/bin/env bash
# blob_download.sh — fetch the code tarball from Azure Blob and
# extract it into the pod-side code directory. Assumes azcopy is already
# on PATH (see install_azcopy.sh, which is sourced first).
#
# Arguments: extraction directory, temporary directory, read-only download URL,
# and the expected archive SHA-256. Credentials never enter the ConfigMap.

set -eo pipefail

echo "[aj] preparing code from Azure Blob…"
_aj_code_dir="$1"
_aj_temp_dir="$2"
_aj_url_with_sas="$3"
_aj_expected_sha256="$4"

mkdir -p "$_aj_code_dir" "$_aj_temp_dir"
_aj_tgz="$(mktemp "$_aj_temp_dir/aj-code-XXXXXX.tgz")"

export AZCOPY_LOG_LOCATION="$_aj_temp_dir/aj-azcopy-logs"
mkdir -p "$AZCOPY_LOG_LOCATION"

azcopy copy "$_aj_url_with_sas" "$_aj_tgz" --log-level=INFO

read -r _aj_actual_sha256 _ < <(sha256sum "$_aj_tgz")
if [ "$_aj_actual_sha256" != "$_aj_expected_sha256" ]; then
    echo "[aj] code archive SHA-256 mismatch: expected $_aj_expected_sha256, got $_aj_actual_sha256" >&2
    rm -f "$_aj_tgz"
    exit 1
fi

tar xzf "$_aj_tgz" -C "$_aj_code_dir"
rm -f "$_aj_tgz"

echo "[aj] code extracted to $_aj_code_dir"
