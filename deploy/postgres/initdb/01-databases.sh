#!/bin/sh
# Runs once, when the Postgres data volume is first created.
# Each service gets its own database and role, so no service can read or
# write another service's tables. Cross-service data moves only through
# APIs and events.
set -eu

create_service_db() {
  name="$1"
  password="$2"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<SQL
CREATE ROLE ${name} LOGIN PASSWORD '${password}';
CREATE DATABASE ${name} OWNER ${name};
REVOKE ALL ON DATABASE ${name} FROM PUBLIC;
SQL
}

create_service_db inventory "$INVENTORY_DB_PASSWORD"
create_service_db checkout "$CHECKOUT_DB_PASSWORD"
create_service_db catalog "$CATALOG_DB_PASSWORD"
create_service_db notification "$NOTIFICATION_DB_PASSWORD"
