#!/bin/sh
# Babelfish for PostgreSQL with TLS offered (not required): a self-signed certificate is
# made after the image's first start initializes the cluster, then the server starts again
# with it. Clients that ask for no encryption still connect.
set -e
DATA=/var/lib/babelfish/data
if [ ! -f "$DATA/server.crt" ]; then
  /start.sh &
  until /opt/babelfish/bin/pg_isready -q -h 127.0.0.1 2>/dev/null && [ -f "$DATA/postgresql.conf" ]; do
    sleep 1
  done
  # The first start's own setup (users, extension) runs before it serves: wait for it.
  until /opt/babelfish/bin/psql -h 127.0.0.1 -U postgres -tAc "SELECT 1 FROM pg_extension WHERE extname = 'babelfishpg_tds'" -d babelfish_db 2>/dev/null | grep -q 1; do
    sleep 1
  done
  openssl req -x509 -newkey rsa:2048 -nodes -keyout "$DATA/server.key" -out "$DATA/server.crt" \
    -days 3650 -subj "/CN=localhost" 2>/dev/null
  chmod 600 "$DATA/server.key"
  printf "ssl = on\nssl_cert_file = 'server.crt'\nssl_key_file = 'server.key'\n" >> "$DATA/postgresql.conf"
  /opt/babelfish/bin/pg_ctl -D "$DATA" stop -m fast
  wait || true
fi
exec /start.sh
