#!/bin/sh
# Creates the test realm with a random master password (first start of the
# container) and the principals that are missing, writes a new keytab of
# the runner to the shared volume and runs the KDC in the foreground.
# HTTP/runner is the Spark UI in the runner: dbimport-import asks for a
# service ticket for it when it stops Spark, as for the Spark UI on a
# cluster.
set -eu

if [ ! -f /var/lib/krb5kdc/principal ]; then
    kdb5_util create -s -r DBIMPORT.TEST -P "$(head -c 32 /dev/urandom | base64)" >/dev/null
fi
for principal in dbimport@DBIMPORT.TEST HTTP/runner@DBIMPORT.TEST; do
    kadmin.local -q "getprinc $principal" 2>/dev/null | grep -q '^Principal:' \
        || kadmin.local -q "addprinc -randkey $principal" >/dev/null
done
rm -f /keytabs/dbimport.keytab /tmp/ready
kadmin.local -q "ktadd -k /keytabs/dbimport.keytab dbimport@DBIMPORT.TEST" >/dev/null
# The runner reads the keytab as another user; it holds a key of this
# throwaway realm only.
chmod 0444 /keytabs/dbimport.keytab
touch /tmp/ready

exec krb5kdc -n
