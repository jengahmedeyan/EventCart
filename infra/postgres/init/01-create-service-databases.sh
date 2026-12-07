#!/usr/bin/env bash
# Runs ONCE, when the Postgres data volume is empty (official image behaviour).
# To run it again: pnpm infra:reset (deletes all data), then pnpm infra:up.
#
# For every service it creates:
#   - a login role   <service>_service     (password from <SERVICE>_DB_PASSWORD)
#   - a database     <service>_db          owned by that role
#   - a database     <service>_db_shadow   owned by that role (Prisma Migrate needs a scratch
#                                          database to compute migrations; Phase 4)
# and revokes CONNECT from PUBLIC, so a service's role cannot even connect to another service's
# database. "Each service owns its data" is then enforced by Postgres, not only by convention.
set -euo pipefail

create_service_database() {
  local service="$1" password="$2"
  local role="${service}_service"

  echo "Creating role ${role} with databases ${service}_db and ${service}_db_shadow"
  # psql variables (:"name" for identifiers, :'name' for literals) quote values safely.
  psql --set ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
    --set role="$role" --set password="$password" \
    --set db="${service}_db" --set shadow_db="${service}_db_shadow" <<'SQL'
CREATE ROLE :"role" LOGIN PASSWORD :'password';
CREATE DATABASE :"db" OWNER :"role";
CREATE DATABASE :"shadow_db" OWNER :"role";
REVOKE CONNECT, TEMPORARY ON DATABASE :"db" FROM PUBLIC;
REVOKE CONNECT, TEMPORARY ON DATABASE :"shadow_db" FROM PUBLIC;
SQL
}

create_service_database order        "${ORDER_DB_PASSWORD:?ORDER_DB_PASSWORD is required}"
create_service_database inventory    "${INVENTORY_DB_PASSWORD:?INVENTORY_DB_PASSWORD is required}"
create_service_database payment      "${PAYMENT_DB_PASSWORD:?PAYMENT_DB_PASSWORD is required}"
create_service_database provider     "${PROVIDER_DB_PASSWORD:?PROVIDER_DB_PASSWORD is required}"
create_service_database product      "${PRODUCT_DB_PASSWORD:?PRODUCT_DB_PASSWORD is required}"
create_service_database notification "${NOTIFICATION_DB_PASSWORD:?NOTIFICATION_DB_PASSWORD is required}"

# Nobody but the superuser needs the default "postgres" database.
psql --set ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
  -c 'REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;'
