#!/bin/sh
# Creates the Ed25519 key pair used to sign JWTs. Existing keys are kept.
set -eu
dir="${1:-./secrets}"
mkdir -p "$dir"
[ -f "$dir/jwt_private.pem" ] && { echo "keys already exist in $dir"; exit 0; }
umask 077
openssl genpkey -algorithm ed25519 -out "$dir/jwt_private.pem"
openssl pkey -in "$dir/jwt_private.pem" -pubout -out "$dir/jwt_public.pem"
echo "keys written to $dir"
