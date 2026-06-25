-- Runs once on first PostgreSQL init (empty data volume).
-- Creates the assignment target database. The cleaned table will live in
-- traindb.public.clean_data_transactions (created by the Spark JDBC writer).
CREATE DATABASE traindb;
