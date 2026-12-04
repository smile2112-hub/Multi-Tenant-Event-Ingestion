-- Run only during fresh local PostgreSQL initialization as the bootstrap administrator.
-- Keep migrations and runtime separate; the runtime role must never bypass RLS.
\getenv migration_role MIGRATION_DB_USER
\getenv migration_password MIGRATION_DB_PASSWORD
\getenv database_name POSTGRES_DB
\getenv app_role APP_DB_USER
\getenv app_password APP_DB_PASSWORD

CREATE ROLE :"migration_role" LOGIN PASSWORD :'migration_password'
    NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS;
ALTER DATABASE :"database_name" OWNER TO :"migration_role";

CREATE ROLE :"app_role" LOGIN PASSWORD :'app_password'
    NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS;
