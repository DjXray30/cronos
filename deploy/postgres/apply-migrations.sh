#!/bin/sh
# Postgres init hook: runs only when the data volume is empty, sourced or executed depending on file mode.
# Applies every *_up.sql in byte-wise filename order and stops at the first error; *_down.sql rollbacks never run.
# Writes the marker the health check needs only after all succeed. A restart after a failed init skips this hook, so recover with `docker compose down -v`.
(
  LC_ALL=C
  found=0
  for f in /cronos/migrations/*_up.sql; do
    [ -e "$f" ] || continue
    found=1
    echo "apply-migrations: applying ${f##*/}"
    psql -v ON_ERROR_STOP=1 --no-psqlrc --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --file "$f" || exit 1
  done
  [ "$found" = 1 ] || { echo "apply-migrations: no *_up.sql files found" >&2; exit 1; }
) || exit 1
: > /var/lib/postgresql/cronos-schema-applied || exit 1
echo "apply-migrations: schema applied"
