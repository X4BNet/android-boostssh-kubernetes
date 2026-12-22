#!/bin/sh
set -eu
test ! -e /tmp/boostssh-review-oidc
umask 077
mkdir /tmp/boostssh-review-oidc
cd /tmp/boostssh-review-oidc
cat > ca.conf <<'EOF'
[req]
distinguished_name=dn
x509_extensions=ca
[dn]
[ca]
basicConstraints=critical,CA:TRUE
keyUsage=critical,keyCertSign,cRLSign
subjectKeyIdentifier=hash
EOF
openssl req -x509 -newkey rsa:2048 -nodes -config ca.conf -keyout ca-key.pem -out ca.pem -days 2 -subj '/CN=BoostSSH disposable OIDC fixture CA' 2>/dev/null
openssl req -newkey rsa:2048 -nodes -keyout server-key.pem -out server.csr -subj '/CN=192.168.1.127' 2>/dev/null
cat > extensions <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=IP:192.168.1.127
EOF
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -out server.pem -days 2 -extfile extensions 2>/dev/null
chmod 644 server.pem ca.pem
