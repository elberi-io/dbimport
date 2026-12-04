#!/bin/sh
# Creates the test realm with a random master password (first start of the
# container) and the principal of the runner if it is missing, writes a new
# keytab of the runner to the shared volume and runs the KDC in the
# foreground.
set -eu

if [ ! -f /var/lib/krb5kdc/principal ]; then
    kdb5_util create -s -r DBIMPORT.TEST -P "$(head -c 32 /dev/urandom | base64)" >/dev/null
fi
kadmin.local -q "getprinc dbimport@DBIMPORT.TEST" 2>/dev/null | grep -q '^Principal:' \
    || kadmin.local -q "addprinc -randkey dbimport@DBIMPORT.TEST" >/dev/null
rm -f /keytabs/dbimport.keytab /tmp/ready
kadmin.local -q "ktadd -k /keytabs/dbimport.keytab dbimport@DBIMPORT.TEST" >/dev/null
# The runner reads the keytab as another user; it holds a key of this
# throwaway realm only.
chmod 0444 /keytabs/dbimport.keytab
touch /tmp/ready

exec krb5kdc -n
