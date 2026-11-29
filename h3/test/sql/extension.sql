\pset tuples_only on

--
-- TEST h3_get_extension_version
--

SELECT h3_get_extension_version() ~ '^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:dev|-((?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?(?:\+([0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*))?$'
    OR h3_get_extension_version() = 'unreleased';

SELECT NOT pg_catalog.has_function_privilege(
    'public', 'h3_pg_migrate_pass_by_reference(h3index)', 'EXECUTE'
);

--
-- TEST h3_pg_migrate_pass_by_reference
--
-- Pass-by-value h3index values must be rejected before dereferencing the
-- datum. Pass-by-reference h3index values are returned unchanged. See issue
-- #31, where dereferencing a pass-by-value datum segfaulted during folding.
--
DO $$
DECLARE
    cell h3index := '0x85283473fffffff'::h3index;
    byval boolean;
BEGIN
    SELECT typbyval INTO byval FROM pg_type WHERE oid = 'h3index'::regtype;
    IF byval THEN
        BEGIN
            PERFORM h3_pg_migrate_pass_by_reference(cell);
            RAISE EXCEPTION 'expected pass-by-value h3index to be rejected';
        EXCEPTION WHEN object_not_in_prerequisite_state THEN
            NULL;
        END;
    ELSIF h3_pg_migrate_pass_by_reference(cell) <> cell THEN
        RAISE EXCEPTION 'pass-by-reference h3index changed during migration';
    END IF;
END;
$$;

--
-- TEST upgrading from 4.2.3 with dependent distance objects
--

SET client_min_messages = warning;
DROP EXTENSION h3 CASCADE;
RESET client_min_messages;
CREATE EXTENSION h3 VERSION '4.2.3';
GRANT EXECUTE ON FUNCTION h3_pg_migrate_pass_by_reference(h3index) TO PUBLIC;

-- REINDEX and REFRESH are sandboxed as the dependent object's owner on
-- supported PostgreSQL versions. The generated-column UPDATE would not be.
CREATE ROLE h3_distance_owner;
GRANT CREATE ON SCHEMA public TO h3_distance_owner;
SET ROLE h3_distance_owner;
CREATE FUNCTION h3_distance_owner_guard(h3index) RETURNS bigint
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF current_user <> 'h3_distance_owner' THEN
        RAISE EXCEPTION 'distance expression ran as %', current_user;
    END IF;
    RETURN public.h3index_distance($1, '831c03fffffffff'::public.h3index);
END
$$;
CREATE FUNCTION h3_distance_owner_pred(h3index) RETURNS boolean
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF current_user <> 'h3_distance_owner' THEN
        RAISE EXCEPTION 'distance predicate ran as %', current_user;
    END IF;
    RETURN true;
END
$$;
CREATE FUNCTION h3_generated_update_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'upgrade ran a generated-column UPDATE';
END
$$;
CREATE TABLE h3_distance_owner_tbl (hex h3index);
INSERT INTO h3_distance_owner_tbl VALUES ('831c02fffffffff'::h3index);
CREATE INDEX h3_distance_owner_expr_idx
    ON h3_distance_owner_tbl (((hex <-> '831c03fffffffff'::h3index) + h3_distance_owner_guard(hex)));
CREATE INDEX h3_distance_owner_partial_idx
    ON h3_distance_owner_tbl (hex) WHERE (hex <-> '831c03fffffffff'::h3index) >= 0 AND h3_distance_owner_pred(hex);
CREATE MATERIALIZED VIEW h3_distance_owner_matview AS
SELECT (hex <-> '831c03fffffffff'::h3index) + h3_distance_owner_guard(hex) AS dist FROM h3_distance_owner_tbl;
CREATE TABLE h3_distance_owner_dep_tbl AS
SELECT h3_grid_disk('831c02fffffffff'::h3index, 3) AS hex;
CREATE INDEX h3_distance_owner_dep_idx
    ON h3_distance_owner_dep_tbl
        (h3index_distance(hex, '831c02fffffffff'::h3index));
CREATE MATERIALIZED VIEW h3_distance_owner_dep_matview AS
SELECT hex, h3index_distance(hex, '831c02fffffffff'::h3index) AS dist
FROM h3_distance_owner_dep_tbl;
CREATE VIEW h3_distance_owner_via_view AS
SELECT hex, h3index_distance(hex, '831c02fffffffff'::h3index) AS dist
FROM h3_distance_owner_dep_tbl;
CREATE MATERIALIZED VIEW h3_distance_owner_via_view_mv AS
SELECT hex, dist FROM h3_distance_owner_via_view;
CREATE TEMP TABLE h3_distance_owner_index_before AS
SELECT oid, relfilenode FROM pg_class
WHERE oid = 'h3_distance_owner_dep_idx'::regclass;
CREATE TEMP TABLE h3_distance_owner_matview_before AS
SELECT oid, relfilenode FROM pg_class
WHERE oid = 'h3_distance_owner_dep_matview'::regclass;
CREATE TEMP TABLE h3_distance_owner_via_view_mv_before AS
SELECT oid, relfilenode FROM pg_class
WHERE oid = 'h3_distance_owner_via_view_mv'::regclass;
-- The direct operator keeps the dependency catalog-visible; the guard proves
-- an upgrade-time UPDATE would run this user expression as the upgrader.
CREATE TABLE h3_distance_owner_generated (
    id bigint GENERATED ALWAYS AS IDENTITY,
    hex h3index,
    dist bigint GENERATED ALWAYS AS (
        (hex <-> '831c03fffffffff'::h3index) + h3_distance_owner_guard(hex)
    ) STORED
);
INSERT INTO h3_distance_owner_generated (hex) VALUES ('831c02fffffffff'::h3index);
CREATE MATERIALIZED VIEW h3_distance_owner_generated_matview AS
SELECT dist FROM h3_distance_owner_generated;
CREATE TRIGGER h3_generated_update_guard
BEFORE UPDATE ON h3_distance_owner_generated
FOR EACH ROW EXECUTE FUNCTION h3_generated_update_guard();
RESET ROLE;

ALTER EXTENSION h3 UPDATE;

-- A table owner can run the suggested no-op update to recompute its stored value.
DROP TRIGGER h3_generated_update_guard ON h3_distance_owner_generated;
SET ROLE h3_distance_owner;
UPDATE h3_distance_owner_generated SET hex = hex;
REFRESH MATERIALIZED VIEW h3_distance_owner_generated_matview;
RESET ROLE;

SELECT count(*) = 2
FROM pg_class
WHERE relname IN ('h3_distance_owner_expr_idx', 'h3_distance_owner_partial_idx');
SELECT count(*) = 1 FROM h3_distance_owner_matview;
SELECT count(*) = 1 FROM h3_distance_owner_generated;
SELECT count(*) = 1 FROM h3_distance_owner_generated_matview;
SELECT count(*) = 1 FROM h3_distance_owner_index_before old
JOIN pg_class current ON current.oid = old.oid
WHERE current.relfilenode <> old.relfilenode;
SELECT count(*) = 1 FROM h3_distance_owner_matview_before old
JOIN pg_class current ON current.oid = old.oid
WHERE current.relfilenode <> old.relfilenode;
SELECT count(*) = 1 FROM h3_distance_owner_via_view_mv_before old
JOIN pg_class current ON current.oid = old.oid
WHERE current.relfilenode <> old.relfilenode;
SELECT bool_and(dist = h3index_distance(hex, '831c02fffffffff'::h3index))
FROM h3_distance_owner_dep_matview
JOIN h3_distance_owner_dep_tbl USING (hex);
DROP MATERIALIZED VIEW h3_distance_owner_matview;
DROP MATERIALIZED VIEW h3_distance_owner_dep_matview;
DROP MATERIALIZED VIEW h3_distance_owner_via_view_mv;
DROP VIEW h3_distance_owner_via_view;
DROP MATERIALIZED VIEW h3_distance_owner_generated_matview;
DROP TABLE h3_distance_owner_tbl;
DROP TABLE h3_distance_owner_dep_tbl;
DROP TABLE h3_distance_owner_generated;
DROP TABLE h3_distance_owner_index_before;
DROP TABLE h3_distance_owner_matview_before;
DROP TABLE h3_distance_owner_via_view_mv_before;
DROP FUNCTION h3_distance_owner_guard(h3index);
DROP FUNCTION h3_distance_owner_pred(h3index);
DROP FUNCTION h3_generated_update_guard();
REVOKE CREATE ON SCHEMA public FROM h3_distance_owner;
DROP ROLE h3_distance_owner;

-- Recreate distance fixtures on the upgraded extension for behavior checks.
CREATE VIEW h3_distance_view AS
SELECT
    '831c02fffffffff'::h3index <-> '831c03fffffffff'::h3index AS op_dist,
    h3index_distance('831c02fffffffff'::h3index, '831c03fffffffff'::h3index) AS fn_dist;
CREATE TABLE h3_distance_expr (hex h3index);
INSERT INTO h3_distance_expr VALUES
    ('831c02fffffffff'::h3index), ('831c03fffffffff'::h3index);
CREATE INDEX h3_distance_expr_idx
    ON h3_distance_expr ((hex <-> '831c03fffffffff'::h3index));
CREATE TABLE h3_distance_generated (
    hex h3index,
    dist bigint GENERATED ALWAYS AS (hex <-> '831c03fffffffff'::h3index) STORED
);
INSERT INTO h3_distance_generated (hex) VALUES
    ('831c02fffffffff'::h3index), ('831c03fffffffff'::h3index);
CREATE TABLE h3_distance_expr_fail (hex h3index);
INSERT INTO h3_distance_expr_fail
SELECT h3_grid_disk('831c02fffffffff'::h3index, 3);
CREATE INDEX h3_distance_expr_fail_idx
    ON h3_distance_expr_fail ((hex <-> '831c02fffffffff'::h3index));
CREATE TABLE h3_distance_generated_fail (
    hex h3index,
    dist bigint GENERATED ALWAYS AS (hex <-> '831c02fffffffff'::h3index) STORED
);
INSERT INTO h3_distance_generated_fail
SELECT h3_grid_disk('831c02fffffffff'::h3index, 3);
CREATE TABLE h3_distance_expr_fail_fn (hex h3index);
INSERT INTO h3_distance_expr_fail_fn
SELECT h3_grid_disk('831c02fffffffff'::h3index, 3);
CREATE INDEX h3_distance_expr_fail_fn_idx
    ON h3_distance_expr_fail_fn ((h3index_distance(hex, '831c02fffffffff'::h3index)));
CREATE TABLE h3_distance_generated_fail_fn (
    hex h3index,
    dist bigint GENERATED ALWAYS AS (h3index_distance(hex, '831c02fffffffff'::h3index)) STORED
);
INSERT INTO h3_distance_generated_fail_fn
SELECT h3_grid_disk('831c02fffffffff'::h3index, 3);
CREATE OR REPLACE FUNCTION h3_distance_user_wrapper(hex h3index)
RETURNS bigint LANGUAGE SQL IMMUTABLE AS $$
    SELECT public.h3index_distance(hex, '831c02fffffffff'::public.h3index);
$$;
CREATE TABLE h3_distance_expr_fail_userfn (hex h3index);
INSERT INTO h3_distance_expr_fail_userfn
SELECT h3_grid_disk('831c02fffffffff'::h3index, 3);
CREATE INDEX h3_distance_expr_fail_userfn_idx
    ON h3_distance_expr_fail_userfn ((h3_distance_user_wrapper(hex)));
CREATE TABLE h3_distance_generated_fail_userfn (
    hex h3index,
    dist bigint GENERATED ALWAYS AS (h3_distance_user_wrapper(hex)) STORED
);
INSERT INTO h3_distance_generated_fail_userfn
SELECT h3_grid_disk('831c02fffffffff'::h3index, 3);
CREATE TABLE h3_distance_generated_fail_userfn_identity (
    id bigint GENERATED ALWAYS AS IDENTITY,
    hex h3index,
    dist bigint GENERATED ALWAYS AS (h3_distance_user_wrapper(hex)) STORED
);
INSERT INTO h3_distance_generated_fail_userfn_identity (hex)
SELECT h3_grid_disk('831c02fffffffff'::h3index, 3);
CREATE MATERIALIZED VIEW h3_distance_matview_fail_fn AS
SELECT hex, h3index_distance(hex, '831c02fffffffff'::h3index) AS dist
FROM h3_distance_expr_fail_fn;
CREATE MATERIALIZED VIEW h3_distance_matview_fail_userfn AS
SELECT hex, h3_distance_user_wrapper(hex) AS dist
FROM h3_distance_expr_fail_userfn;

-- Extension upgrade scripts must not evaluate user-controlled expressions.
-- Rebuild/refresh dependent user objects explicitly after the upgrade.
SELECT (current_setting('server_version_num')::int >= 140000) = EXISTS (
    SELECT 1
    FROM pg_amproc ap
    JOIN pg_opfamily f ON f.oid = ap.amprocfamily
    JOIN pg_am am ON am.oid = f.opfmethod
    JOIN pg_proc p ON p.oid = ap.amproc
    WHERE am.amname = 'gist'
      AND f.opfname = 'h3index_gist_ops_experimental'
      AND ap.amprocnum = 11
      AND p.proname = 'h3index_gist_sortsupport'
      AND oidvectortypes(p.proargtypes) = 'internal'
);

SELECT '831c02fffffffff'::h3index = h3_construct_cell(
    h3_get_resolution('831c02fffffffff'::h3index),
    h3_get_base_cell_number('831c02fffffffff'::h3index),
    ARRAY(
        SELECT h3_get_index_digit('831c02fffffffff'::h3index, r)
        FROM generate_series(1, h3_get_resolution('831c02fffffffff'::h3index)) AS r
        ORDER BY r
    )
);

SELECT bool_and(h3_is_valid_index(r)) AND COUNT(*) = 6
FROM h3_grid_ring('831c02fffffffff'::h3index, 1) AS r;

SELECT h3_directed_edge_to_cells(h3_reverse_directed_edge('1180326b885fffff'::h3index))
    = ('880326b887fffff'::h3index, '880326b885fffff'::h3index);

SELECT h3_is_valid_vertex(start_vertex) AND h3_is_valid_vertex(end_vertex)
FROM h3_edge_to_vertexes('1180326b885fffff'::h3index);

SELECT op_dist = 1 AND fn_dist = 1 FROM h3_distance_view;

DROP VIEW h3_distance_view;

SET enable_seqscan = off;
SELECT COUNT(*) = 1
FROM h3_distance_expr
WHERE hex <-> '831c03fffffffff'::h3index = 1;
RESET enable_seqscan;

DROP TABLE h3_distance_expr;

SELECT COUNT(*) = 2
FROM h3_distance_generated
WHERE dist = hex <-> '831c03fffffffff'::h3index;

INSERT INTO h3_distance_generated (hex) VALUES
    ('831c06fffffffff'::h3index);
SELECT COUNT(*) = 3
FROM h3_distance_generated
WHERE dist = hex <-> '831c03fffffffff'::h3index;

DROP TABLE h3_distance_generated;

SELECT COUNT(*) > 0
FROM h3_distance_expr_fail
WHERE hex <-> '831c02fffffffff'::h3index = 9223372036854775807;

SET enable_seqscan = off;
SELECT COUNT(*) > 0
FROM h3_distance_expr_fail
WHERE hex <-> '831c02fffffffff'::h3index = 9223372036854775807;
RESET enable_seqscan;

DROP TABLE h3_distance_expr_fail;

SELECT COUNT(*) > 0
FROM h3_distance_generated_fail
WHERE dist = 9223372036854775807;

SELECT COUNT(*) = (
    SELECT COUNT(*) FROM h3_distance_generated_fail
)
FROM h3_distance_generated_fail
WHERE dist = hex <-> '831c02fffffffff'::h3index;

DROP TABLE h3_distance_generated_fail;

SELECT COUNT(*) > 0
FROM h3_distance_expr_fail_fn
WHERE h3index_distance(hex, '831c02fffffffff'::h3index) = 9223372036854775807;

SET enable_seqscan = off;
SELECT COUNT(*) > 0
FROM h3_distance_expr_fail_fn
WHERE h3index_distance(hex, '831c02fffffffff'::h3index) = 9223372036854775807;
RESET enable_seqscan;

SELECT COUNT(*) > 0
FROM h3_distance_generated_fail_fn
WHERE dist = 9223372036854775807;

SELECT COUNT(*) = (
    SELECT COUNT(*) FROM h3_distance_generated_fail_fn
)
FROM h3_distance_generated_fail_fn
WHERE dist = h3index_distance(hex, '831c02fffffffff'::h3index);

DROP TABLE h3_distance_generated_fail_fn;

SELECT COUNT(*) > 0
FROM h3_distance_expr_fail_userfn
WHERE h3_distance_user_wrapper(hex) = 9223372036854775807;

SET enable_seqscan = off;
SELECT COUNT(*) > 0
FROM h3_distance_expr_fail_userfn
WHERE h3_distance_user_wrapper(hex) = 9223372036854775807;
RESET enable_seqscan;

SELECT COUNT(*) > 0
FROM h3_distance_generated_fail_userfn
WHERE dist = 9223372036854775807;

SELECT COUNT(*) = (
    SELECT COUNT(*) FROM h3_distance_generated_fail_userfn
)
FROM h3_distance_generated_fail_userfn
WHERE dist = h3_distance_user_wrapper(hex);

DROP TABLE h3_distance_generated_fail_userfn;

SELECT COUNT(*) = (
    SELECT COUNT(*) FROM h3_distance_generated_fail_userfn_identity
)
FROM h3_distance_generated_fail_userfn_identity
WHERE dist = h3_distance_user_wrapper(hex);

DROP TABLE h3_distance_generated_fail_userfn_identity;

SELECT COUNT(*) > 0
FROM h3_distance_matview_fail_fn
WHERE dist = 9223372036854775807;

DROP MATERIALIZED VIEW h3_distance_matview_fail_fn;
SELECT COUNT(*) > 0
FROM h3_distance_matview_fail_userfn
WHERE dist = 9223372036854775807;

DROP MATERIALIZED VIEW h3_distance_matview_fail_userfn;
DROP TABLE h3_distance_expr_fail_fn;
DROP TABLE h3_distance_expr_fail_userfn;
DROP FUNCTION h3_distance_user_wrapper(h3index);

--
-- TEST h3_pg_migrate_pass_by_reference privilege and h3--3.6.1--3.6.2 scope
--
SELECT NOT pg_catalog.has_function_privilege(
    'public', 'h3_pg_migrate_pass_by_reference(h3index)', 'EXECUTE'
);

SET client_min_messages = warning;
DROP EXTENSION h3 CASCADE;
RESET client_min_messages;
CREATE SCHEMA sec_h3_scope;
CREATE DOMAIN sec_h3_scope.h3index AS pg_catalog.macaddr8;
CREATE SCHEMA sec_h3_scope_byval;
CREATE DOMAIN sec_h3_scope_byval.h3index AS pg_catalog.int8;
CREATE EXTENSION h3 VERSION '3.6.1';
CREATE TABLE sec_h3_populated(cell h3index);
INSERT INTO sec_h3_populated VALUES (NULL);
DO $$
DECLARE
    int8_byval boolean;
BEGIN
    SELECT typbyval INTO STRICT int8_byval FROM pg_catalog.pg_type WHERE oid = 'pg_catalog.int8'::regtype;
    IF int8_byval THEN
        BEGIN
            ALTER EXTENSION h3 UPDATE TO '3.6.2';
            RAISE EXCEPTION 'expected 3.6.1 -> 3.6.2 with dependent column to be refused';
        EXCEPTION WHEN raise_exception THEN
            IF SQLERRM NOT LIKE '%cannot change h3index to pass-by-value%' THEN
                RAISE;
            END IF;
        END;
    END IF;
END;
$$;
DROP TABLE sec_h3_populated;
ALTER EXTENSION h3 UPDATE TO '3.6.2';
SELECT
    (SELECT t.typbyval FROM pg_catalog.pg_type t WHERE t.oid = 'sec_h3_scope.h3index'::regtype) AS shadow_ref_byval,
    (SELECT t.typbyval FROM pg_catalog.pg_type t WHERE t.oid = 'sec_h3_scope_byval.h3index'::regtype)
        = (SELECT t.typbyval FROM pg_catalog.pg_type t WHERE t.oid = 'pg_catalog.int8'::regtype) AS shadow_val_matches_int8,
    (SELECT t.typbyval FROM pg_catalog.pg_type t WHERE t.oid = 'h3index'::regtype)
        = (SELECT t.typbyval FROM pg_catalog.pg_type t WHERE t.oid = 'pg_catalog.int8'::regtype) AS h3_matches_int8;
ALTER EXTENSION h3 UPDATE;
SELECT
    (SELECT typbyval FROM pg_catalog.pg_type WHERE oid = 'sec_h3_scope.h3index'::regtype) AS shadow_ref_byval,
    (SELECT typbyval FROM pg_catalog.pg_type WHERE oid = 'sec_h3_scope_byval.h3index'::regtype)
        = (SELECT typbyval FROM pg_catalog.pg_type WHERE oid = 'pg_catalog.int8'::regtype) AS shadow_val_matches_int8;
SELECT NOT pg_catalog.has_function_privilege(
    'public', 'h3_pg_migrate_pass_by_reference(h3index)', 'EXECUTE'
);
DROP DOMAIN sec_h3_scope_byval.h3index;
DROP SCHEMA sec_h3_scope_byval;
DROP DOMAIN sec_h3_scope.h3index;
DROP SCHEMA sec_h3_scope;
