#!/usr/bin/env bash
# Generates throwaway certificates for the secured lab variants into lab/certs (never commit them).
# Only missing files are created; --force creates all of them again.
set -euo pipefail
cd "$(dirname "$0")"; mkdir -p certs; cd certs
[ "${1:-}" = "--force" ] && rm -f ./*
if [ ! -f ca.crt ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=kbrs lab CA" -keyout ca.key -out ca.crt 2>/dev/null
fi
issue() { # name, subject alternative names
  [ -f "$1.crt" ] && return 0
  openssl req -newkey rsa:2048 -nodes -subj "/CN=$1" -keyout "$1.key" -out "$1.csr" 2>/dev/null
  openssl x509 -req -in "$1.csr" -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 -out "$1.crt" \
    -extfile <(echo "subjectAltName=$2") 2>/dev/null
  rm "$1.csr"
}
issue kafka "DNS:kafka,DNS:localhost"
issue bridge "DNS:localhost,IP:127.0.0.1"
issue client "DNS:client"
issue keycloak "DNS:keycloak"
# Key of the OAuth client that authenticates with signed JWTs, and the certificate Keycloak checks them with.
if [ ! -f oauth-client.crt ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=bridge-jwt" -keyout oauth-client.key \
    -out oauth-client.crt 2>/dev/null
fi
# Java key and trust stores: PKCS#12 written by OpenSSL (AES and, as older JDKs did, RC2), the rest by the JDK's keytool.
if [ ! -f client.jks ]; then
  openssl pkcs12 -export -inkey client.key -in client.crt -certfile ca.crt -name client -passout pass:store-pw \
    -out client.p12
  openssl pkcs12 -export -legacy -inkey client.key -in client.crt -certfile ca.crt -name client \
    -passout pass:store-pw -out client-legacy.p12
  podman run --rm --user 0 --entrypoint sh -v "$PWD:/certs" "${JAVA_IMAGE:-quay.io/strimzi/kafka-bridge:1.3.0}" -c '
    set -e; cd /certs
    for t in JKS PKCS12; do
      keytool -importcert -noprompt -alias ca -file ca.crt -storetype $t -storepass trust-pw \
        -keystore truststore.$(echo $t | tr A-Z a-z | sed s/pkcs12/p12/)
    done
    keytool -importkeystore -noprompt -srckeystore client.p12 -srcstoretype PKCS12 -srcstorepass store-pw \
      -destkeystore client.jks -deststoretype JKS -deststorepass store-pw -destkeypass key-pw' 2>/dev/null
fi
# Kafka reads key and certificate from one PEM file.
cat kafka.key kafka.crt > kafka.pem
cat client.key client.crt > client.pem
chmod 644 ./*  # read by unprivileged container users; lab material only
