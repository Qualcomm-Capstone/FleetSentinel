#!/usr/bin/env bash
# MinIO 개발용 HTTPS 프록시 인증서. 차량별 MQTT 인증서는 gen-mqtt-certs.sh에서 만든다.
# 사용 예시  PKI_DIR=/tmp/pki scripts/gen-certs.sh
set -euo pipefail
umask 077

PKI_DIR="${PKI_DIR:-./pki}"
DAYS="${DAYS:-825}"
SERVER_DNS="${SERVER_DNS:-localhost}"

mkdir -p "$PKI_DIR"/{ca,server}

# ── 루트 CA ──────────────────────────────────────────────────────────────
if [ -f "$PKI_DIR/ca/ca.crt" ]; then
  echo "  = CA 재사용: $PKI_DIR/ca/ca.crt"
else
  openssl req -x509 -newkey rsa:4096 -sha256 -days $((DAYS * 4)) -nodes \
    -keyout "$PKI_DIR/ca/ca.key" -out "$PKI_DIR/ca/ca.crt" \
    -subj "/O=FleetSentinel/CN=FleetSentinel Dev Root CA" \
    -addext "basicConstraints=critical,CA:TRUE,pathlen:0" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" 2>/dev/null
  chmod 600 "$PKI_DIR/ca/ca.key"
  echo "  + CA 생성: $PKI_DIR/ca/ca.crt"
fi

# ── 서버 인증서 ──────────────────────────────────────────────────────────
openssl req -newkey rsa:2048 -sha256 -nodes \
  -keyout "$PKI_DIR/server/server.key" -out "$PKI_DIR/server/server.csr" \
  -subj "/O=FleetSentinel/CN=${SERVER_DNS}" 2>/dev/null

openssl x509 -req -in "$PKI_DIR/server/server.csr" -days "$DAYS" -sha256 \
  -CA "$PKI_DIR/ca/ca.crt" -CAkey "$PKI_DIR/ca/ca.key" -CAcreateserial \
  -out "$PKI_DIR/server/server.crt" \
  -extfile <(printf '%s\n' \
      "basicConstraints=critical,CA:FALSE" \
      "keyUsage=critical,digitalSignature,keyEncipherment" \
      "extendedKeyUsage=serverAuth" \
      "subjectAltName=DNS:${SERVER_DNS},IP:127.0.0.1") 2>/dev/null

chmod 600 "$PKI_DIR/server/server.key"
rm -f "$PKI_DIR/server/server.csr"
echo "  + 서버 인증서: CN=${SERVER_DNS}"

openssl verify -CAfile "$PKI_DIR/ca/ca.crt" -verify_hostname "$SERVER_DNS" "$PKI_DIR/server/server.crt"
