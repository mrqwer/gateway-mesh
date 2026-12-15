-- Runs once, automatically, on first boot of the postgres container
-- (mounted into /docker-entrypoint-initdb.d/). Creates one physical
-- database per service - real database-per-service isolation, not just
-- separate tables in a shared schema. Each service's own migrations
-- (migrations/<service>/*.sql) then run against its own database, so
-- their schema_migrations bookkeeping tables never collide.
CREATE DATABASE user_db;
CREATE DATABASE wallet_db;
CREATE DATABASE billing_db;
CREATE DATABASE notification_db;
CREATE DATABASE analytics_db;
CREATE DATABASE risk_db;
CREATE DATABASE audit_db;
CREATE DATABASE payments_db;
CREATE DATABASE fx_db;
