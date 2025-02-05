CREATE DATABASE tests
    WITH
    OWNER = postgres
    ENCODING = 'UTF8'
    LC_COLLATE = 'en_US.utf8'
    LC_CTYPE = 'en_US.utf8'
    TABLESPACE = pg_default
    CONNECTION LIMIT = -1;

CREATE USER name WITH PASSWORD 'password';
GRANT ALL PRIVILEGES ON DATABASE "tests" to name;
\c tests;
GRANT pg_read_all_data TO name;
GRANT pg_write_all_data TO name;
create table test
(
    id   SERIAL PRIMARY KEY,
    bi   BIGINT,
    dp   DOUBLE PRECISION,
    n    NUMERIC(10, 2),
    c20  char(20),
    vc20 varchar(20),
    b    BYTEA,
    t    datetime
)





