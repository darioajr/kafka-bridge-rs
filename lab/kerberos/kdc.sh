#!/bin/sh
# Creates realm KBRS.TEST and writes key tables to /keytabs, then runs the KDC:
#   kafka.keytab   kafka/kafka, the broker
#   bridge.keytab  bridge, whose tickets last two minutes, so that the bridges must renew them
#   stale.keytab   bridge, with keys replaced since
#   other.keytab   other, which no ACL allows
# Also copies krb5.conf there, and a variant whose KDC does not exist.
set -e
kdb5_util create -s -r KBRS.TEST -P lab-master-key >/dev/null
k() { kadmin.local -q "$*" | grep -iE "error|warning|denied" >&2 || true; }
k addprinc -randkey kafka/kafka
k addprinc -randkey -maxlife 2min -maxrenewlife 2min bridge
k addprinc -randkey other
rm -f /keytabs/*.keytab
k ktadd -k /keytabs/kafka.keytab kafka/kafka
k ktadd -k /keytabs/stale.keytab bridge
k ktadd -k /keytabs/bridge.keytab bridge
k ktadd -k /keytabs/other.keytab other
cp /etc/krb5.conf /keytabs/krb5.conf
sed 's/kdc = kdc:88/kdc = kdc-missing:88/' /etc/krb5.conf > /keytabs/krb5-nokdc.conf
chmod 644 /keytabs/*
echo "KDC ready"
exec /usr/sbin/krb5kdc -n
