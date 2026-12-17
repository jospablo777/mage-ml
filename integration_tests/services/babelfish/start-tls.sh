#!/bin/sh
# Babelfish for PostgreSQL with TLS offered (not required): a self-signed certificate is
# made after the image's first start initializes the cluster, then the server starts again
# with it. Clients that ask for no encryption still connect.
set -e
BABELFISH=${BABELFISH_HOME:-/opt/babelfish}
DATA=${BABELFISH_DATA:-/var/lib/babelfish/data}
START=${BABELFISH_START:-/start.sh}
if [ ! -f "$DATA/server.crt" ]; then
  "$START" &
  server=$!
  # The image's script sets the cluster up with a server of its own, stops it, and then
  # becomes the final server (exec, so the final server has the script's process id).
  # Only the final server may be stopped here: stopping the setup server raced with the
  # script's own stop, and pg_ctl then waited on the final server's pid file until it
  # gave up and the container exited (I-1102).
  until [ "$(head -n 1 "$DATA/postmaster.pid" 2>/dev/null)" = "$server" ] \
      && "$BABELFISH/bin/pg_isready" -q -h 127.0.0.1 2>/dev/null; do
    if ! kill -0 "$server" 2>/dev/null; then
      echo "Babelfish's first start ended before it served." >&2
      exit 1
    fi
    sleep 1
  done
  openssl req -x509 -newkey rsa:2048 -nodes -keyout "$DATA/server.key" -out "$DATA/server.crt" \
    -days 3650 -subj "/CN=localhost" 2>/dev/null
  chmod 600 "$DATA/server.key"
  printf "ssl = on\nssl_cert_file = 'server.crt'\nssl_key_file = 'server.key'\n" >> "$DATA/postgresql.conf"
  "$BABELFISH/bin/pg_ctl" -D "$DATA" stop -m fast
  wait || true
fi
exec "$START"
