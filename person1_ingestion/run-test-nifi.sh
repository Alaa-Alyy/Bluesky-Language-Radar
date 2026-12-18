#!/usr/bin/env bash
set -eu
umask 077
original="$HOME/iss-tools/nifi-1.28.1"
target="$HOME/bsky/person1-nifi-test"
mkdir -p "$target/conf" "$target/logs" "$target/run" /dev/shm/bsky-person1-live
cd "$target"
ln -sfn "$original/lib" lib
cp -a "$original/bin" .
for name in bootstrap.conf nifi.properties logback.xml state-management.xml authorizers.xml login-identity-providers.xml; do
    cp --update=none "$original/conf/$name" conf/
done
sed -i -E '
s|^(nifi.web.http.host)=.*|\1=127.0.0.1|
s|^(nifi.web.http.port)=.*|\1=8089|
s#^(nifi.web.https.(host|port))=.*#\1=#
s#^(nifi.security.(key|trust)store[^=]*)=.*#\1=#
s#^nifi.remote.input.secure=.*#nifi.remote.input.secure=false#
s#^nifi.remote.input.http.enabled=.*#nifi.remote.input.http.enabled=false#
' conf/nifi.properties
exec bin/nifi.sh run
