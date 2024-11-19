#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  CREATE TABLE IF NOT EXISTS "$DB_TABLE" (
    hash  varchar(8)  PRIMARY KEY,
    url   text        NOT NULL CHECK (url <> '')
  );
EOSQL
