#!/usr/bin/env bash

# Self-signed localhost certificate helpers shared by the relay and interop
# checks. Callers pass the log file so each script keeps its own diagnostics.

test_tls_generate_key() {
  local key=$1
  local log=$2
  openssl ecparam -name prime256v1 -genkey -noout -out "$key" >"$log" 2>&1
}

test_tls_generate_self_signed_cert() {
  local key=$1
  local cert=$2
  local log=$3
  openssl req -x509 -new -key "$key" -sha256 -days 1 \
    -subj /CN=localhost -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
    -out "$cert" >>"$log" 2>&1
}
