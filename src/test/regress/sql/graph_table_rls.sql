--
-- Test RLS with GRAPH_TABLE
-- Migrated from PG19 src/test/regress/sql/graph_table_rls.sql
--
SET client_min_messages = warning;
DROP DATABASE IF EXISTS graph_table_rls_db;
CREATE DATABASE graph_table_rls_db DBCOMPATIBILITY 'PG';
\c graph_table_rls_db
SET client_min_messages = warning;
SET enable_default_ustore_table = on;
SET enable_codegen = off;

DROP USER IF EXISTS graph_rls_alice;
DROP USER IF EXISTS graph_rls_bob;
DROP USER IF EXISTS graph_rls_carol;
DROP USER IF EXISTS graph_rls_dave;
DROP USER IF EXISTS graph_rls_exempt_user;
DROP ROLE IF EXISTS graph_rls_group1;
DROP ROLE IF EXISTS graph_rls_group2;

-- initial setup (openGauss uses SYSADMIN for RLS bypass; password required)
CREATE USER graph_rls_alice PASSWORD 'GraphTest@2026';
CREATE USER graph_rls_bob PASSWORD 'GraphTest@2026';
CREATE USER graph_rls_carol PASSWORD 'GraphTest@2026';
CREATE USER graph_rls_dave PASSWORD 'GraphTest@2026';
CREATE USER graph_rls_exempt_user SYSADMIN PASSWORD 'GraphTest@2026';
CREATE ROLE graph_rls_group1 PASSWORD 'GraphTest@2026';
CREATE ROLE graph_rls_group2 PASSWORD 'GraphTest@2026';

GRANT graph_rls_group1 TO graph_rls_dave;
GRANT graph_rls_group2 TO graph_rls_bob;

CREATE SCHEMA graph_rls_schema;
GRANT ALL ON SCHEMA graph_rls_schema TO public;
SET search_path = graph_rls_schema;

-- setup for leaky-function tests
CREATE FUNCTION f_leak(text) RETURNS bool
    COST 0.0000001 LANGUAGE plpgsql
    AS 'BEGIN RAISE NOTICE ''f_leak => %'', $1; RETURN true; END';

SET SESSION AUTHORIZATION graph_rls_alice PASSWORD 'GraphTest@2026';

CREATE TABLE users (uid int PRIMARY KEY, pguser name, seclv int);
INSERT INTO users VALUES
    (1, 'graph_rls_alice', 99),
    (2, 'graph_rls_bob', 1),
    (3, 'graph_rls_carol', 2),
    (4, 'graph_rls_dave', 3);
GRANT SELECT ON users TO public;

CREATE TABLE document_people (
    did int,
    dlevel int,
    dtitle text);
INSERT INTO document_people VALUES
    ( 1, 2, 'Politicians'),
    ( 2, 3, 'Artists'),
    ( 3, 1, 'Scientists'),
    ( 4, 100, 'Unspeakables');
GRANT SELECT ON document_people TO public;

CREATE TABLE accessed (
    aid int,
    uid int,
    did int);
INSERT INTO accessed VALUES
    (1, 2, 3),
    (2, 3, 1),
    (3, 3, 3),
    (4, 4, 3),
    (5, 1, 1),
    (6, 1, 4),
    (7, 4, 2);
GRANT SELECT ON accessed TO public;

CREATE PROPERTY GRAPH cabinet
    VERTEX TABLES (users KEY (uid),
                   document_people AS document KEY (did))
    EDGE TABLES (accessed KEY (aid)
                 SOURCE KEY (uid) REFERENCES users (uid)
                 DESTINATION KEY (did) REFERENCES document (did));
GRANT SELECT ON cabinet TO public;

-- Restore notice level so f_leak RAISE NOTICE is audited (matching PG19)
RESET client_min_messages;

--
-- Basic RLS tests
--
ALTER TABLE document_people ENABLE ROW LEVEL SECURITY;
-- user's security level must be higher than or equal to document's
CREATE ROW LEVEL SECURITY POLICY p1 ON document_people AS PERMISSIVE
    USING (dlevel <= (SELECT seclv FROM users WHERE pguser = current_user));
-- but Dave isn't allowed to see document titled 'Scientists'
CREATE ROW LEVEL SECURITY POLICY p2 ON document_people AS RESTRICTIVE TO graph_rls_dave
    USING (dtitle <> 'Scientists');
CREATE ROW LEVEL SECURITY POLICY p3 ON document_people AS RESTRICTIVE TO graph_rls_group1
    USING (dlevel < 3);
CREATE ROW LEVEL SECURITY POLICY p4 ON document_people AS PERMISSIVE TO graph_rls_group2
    USING (dlevel < 3);

-- Prepare once and reuse across roles/policy changes
PREPARE graph_rls_query AS
SELECT * FROM GRAPH_TABLE (cabinet
                           MATCH (u IS users)-[a IS accessed]->(d IS document)
                           WHERE f_leak(d.dtitle)
                           COLUMNS (u.pguser, a.aid, d.dtitle, d.dlevel)) gt
         ORDER BY 1, 2, 3, 4;

-- viewpoint from graph_rls_bob
SET SESSION AUTHORIZATION graph_rls_bob PASSWORD 'GraphTest@2026';
EXECUTE graph_rls_query;

-- viewpoint from graph_rls_carol
SET SESSION AUTHORIZATION graph_rls_carol PASSWORD 'GraphTest@2026';
EXECUTE graph_rls_query;

-- viewpoint from graph_rls_dave
SET SESSION AUTHORIZATION graph_rls_dave PASSWORD 'GraphTest@2026';
EXECUTE graph_rls_query;

-- RLS policy does not apply to table owner when RLS enabled (without FORCE)
SET SESSION AUTHORIZATION graph_rls_alice PASSWORD 'GraphTest@2026';
EXECUTE graph_rls_query;

-- database superuser bypasses RLS policy
RESET SESSION AUTHORIZATION;
EXECUTE graph_rls_query;

-- SYSADMIN user bypasses RLS policy
SET SESSION AUTHORIZATION graph_rls_exempt_user PASSWORD 'GraphTest@2026';
EXECUTE graph_rls_query;

SET SESSION AUTHORIZATION graph_rls_alice PASSWORD 'GraphTest@2026';
DROP PROPERTY GRAPH cabinet;

--
-- Partitioned Table RLS (openGauss native PARTITION BY LIST replacing PG19
-- INHERIT / ATTACH PARTITION; child policies stay on document_people and do not
-- apply to partitioned table document)
--
CREATE TABLE document (
    did int,
    dlevel int,
    dtitle text,
    category varchar(20))
    PARTITION BY LIST (category) (
        PARTITION p_people VALUES ('People'),
        PARTITION p_places VALUES ('Places')
    );
INSERT INTO document VALUES
    ( 1, 2, 'Politicians', 'People'),
    ( 2, 3, 'Artists', 'People'),
    ( 3, 1, 'Scientists', 'People'),
    ( 4, 100, 'Unspeakables', 'People'),
    ( 5, 1, 'Paris', 'Places'),
    ( 6, 2, 'Tokyo', 'Places'),
    ( 7, 3, 'New York', 'Places');
GRANT SELECT ON document TO public;

INSERT INTO accessed VALUES
    (11, 2, 5),
    (12, 3, 6),
    (13, 1, 7),
    (14, 4, 5),
    (15, 1, 6);

ALTER TABLE document ENABLE ROW LEVEL SECURITY;
DROP ROW LEVEL SECURITY POLICY p1 ON document_people;
DROP ROW LEVEL SECURITY POLICY p2 ON document_people;
CREATE ROW LEVEL SECURITY POLICY p1 ON document AS PERMISSIVE
    USING (dlevel <= (SELECT seclv FROM users WHERE pguser = current_user));
CREATE ROW LEVEL SECURITY POLICY p2 ON document AS RESTRICTIVE TO graph_rls_dave
    USING (dtitle <> 'Scientists');

CREATE PROPERTY GRAPH cabinet
    VERTEX TABLES (users KEY (uid), document KEY (did))
    EDGE TABLES (accessed KEY (aid)
                 SOURCE KEY (uid) REFERENCES users (uid)
                 DESTINATION KEY (did) REFERENCES document (did));
GRANT SELECT ON cabinet TO public;

-- viewpoint from graph_rls_bob
SET SESSION AUTHORIZATION graph_rls_bob PASSWORD 'GraphTest@2026';
EXECUTE graph_rls_query;

-- viewpoint from graph_rls_carol
SET SESSION AUTHORIZATION graph_rls_carol PASSWORD 'GraphTest@2026';
EXECUTE graph_rls_query;

-- viewpoint from graph_rls_dave
SET SESSION AUTHORIZATION graph_rls_dave PASSWORD 'GraphTest@2026';
EXECUTE graph_rls_query;

-- RLS policy does not apply to table owner when RLS enabled
SET SESSION AUTHORIZATION graph_rls_alice PASSWORD 'GraphTest@2026';
EXECUTE graph_rls_query;

-- database superuser bypasses RLS policy
RESET SESSION AUTHORIZATION;
EXECUTE graph_rls_query;

-- SYSADMIN user bypasses RLS policy
SET SESSION AUTHORIZATION graph_rls_exempt_user PASSWORD 'GraphTest@2026';
EXECUTE graph_rls_query;

--
-- Recursion through GRAPH_TABLE also throws error
--
SET SESSION AUTHORIZATION graph_rls_alice PASSWORD 'GraphTest@2026';
CREATE ROW LEVEL SECURITY POLICY pr ON document TO graph_rls_dave
    USING (EXISTS (SELECT 1 FROM GRAPH_TABLE (cabinet
                           MATCH (u IS users)-[a IS accessed]->(d IS document)
                           WHERE u.pguser = current_user
                           COLUMNS (a.aid)) gt));
SET SESSION AUTHORIZATION graph_rls_dave PASSWORD 'GraphTest@2026';
EXECUTE graph_rls_query; -- error: infinite recursion detected
SET SESSION AUTHORIZATION graph_rls_alice PASSWORD 'GraphTest@2026';
DROP ROW LEVEL SECURITY POLICY pr ON document;

--
-- Command specific policy (FOR SELECT)
--
DROP ROW LEVEL SECURITY POLICY p1 ON document;
DROP ROW LEVEL SECURITY POLICY p2 ON document;
CREATE ROW LEVEL SECURITY POLICY p1 ON document AS PERMISSIVE
    FOR SELECT
    USING (dlevel <= (SELECT seclv FROM users WHERE pguser = current_user));
CREATE ROW LEVEL SECURITY POLICY p2 ON document AS RESTRICTIVE
    FOR SELECT TO graph_rls_dave
    USING (dtitle <> 'Scientists');
SET SESSION AUTHORIZATION graph_rls_dave PASSWORD 'GraphTest@2026';
EXECUTE graph_rls_query;

--
-- FORCE ROW LEVEL SECURITY applies RLS to table owner too
-- (Note: unlike PG default-deny when 0 policies exist, openGauss keeps rows
-- visible with 0 policies; test FORCE RLS with explicit restrictive/permissive policy)
--
SET SESSION AUTHORIZATION graph_rls_alice PASSWORD 'GraphTest@2026';
DROP ROW LEVEL SECURITY POLICY p1 ON document;
DROP ROW LEVEL SECURITY POLICY p2 ON document;
CREATE ROW LEVEL SECURITY POLICY p_owner_limit ON document AS PERMISSIVE
    FOR SELECT
    USING (dlevel < 100);
-- Without FORCE, table owner alice still sees 'Unspeakables' (dlevel=100)
EXECUTE graph_rls_query;
-- With FORCE, RLS policy applies to owner alice too ('Unspeakables' hidden)
ALTER TABLE document FORCE ROW LEVEL SECURITY;
EXECUTE graph_rls_query;
-- Superuser and SYSADMIN still bypass FORCE RLS
RESET SESSION AUTHORIZATION;
EXECUTE graph_rls_query;
SET SESSION AUTHORIZATION graph_rls_exempt_user PASSWORD 'GraphTest@2026';
EXECUTE graph_rls_query;

-- Clean up
RESET SESSION AUTHORIZATION;
DEALLOCATE graph_rls_query;
SET client_min_messages = warning;
DROP ROW LEVEL SECURITY POLICY p3 ON document_people;
DROP ROW LEVEL SECURITY POLICY p4 ON document_people;
\c postgres
DROP DATABASE graph_table_rls_db;
DROP USER graph_rls_alice;
DROP USER graph_rls_bob;
DROP USER graph_rls_carol;
DROP USER graph_rls_dave;
DROP USER graph_rls_exempt_user;
DROP ROLE graph_rls_group1;
DROP ROLE graph_rls_group2;
