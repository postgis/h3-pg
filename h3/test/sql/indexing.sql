\pset tuples_only on

-- neighbouring indexes (one hexagon, one pentagon) at resolution 3
\set geo POINT(-144.52399108028, 49.7165031828995)
\set hexagon '\'831c02fffffffff\'::h3index'
\set pentagon '\'831c00fffffffff\'::h3index'
\set edgecross '\'8003fffffffffff\'::h3index'
\set resolution 3

--
-- TEST h3_cell_to_latlng and h3_latlng_to_cell
--

-- convertion to geo works
SELECT h3_cell_to_latlng(:hexagon) ~= :geo;

-- convertion to h3 index works
SELECT h3_latlng_to_cell(:geo, :resolution) = :hexagon;

-- h3_cell_to_latlng is inverse of h3_latlng_to_cell
SELECT h3_cell_to_latlng(i) ~= :geo AND h3_get_resolution(i) = :resolution FROM (
    SELECT h3_latlng_to_cell(:geo, :resolution) AS i
) AS q;
-- h3_latlng_to_cell is inverse of h3_cell_to_latlng
SELECT h3_latlng_to_cell(g, r) = :hexagon FROM (
    SELECT h3_cell_to_latlng(:hexagon) AS g, h3_get_resolution(:hexagon) AS r
) AS q;
-- same for pentagon
SELECT h3_latlng_to_cell(g, r) = :pentagon FROM (
    SELECT h3_cell_to_latlng(:pentagon) AS g, h3_get_resolution(:pentagon) AS r
) AS q;

-- Cell-only functions preserve H3 behavior unless strict mode is enabled.
SELECT h3_is_valid_cell('1'::h3index);
SELECT h3_cell_to_latlng('1'::h3index) IS NOT NULL;
SELECT h3_cell_to_boundary('1'::h3index) IS NOT NULL;

--
-- TEST h3_cell_to_boundary
--

-- polyfill of geo boundary returns original index
SELECT h3_polygon_to_cells(h3_cell_to_boundary(:hexagon), null, :resolution) = :hexagon;

-- boundary initializes the native PostgreSQL polygon bounding box
SELECT box(h3_cell_to_boundary(:hexagon))
    ~= box '(-143.77201562176984,50.21316388126197),(-145.20900978883313,49.268689394068176)';

-- same for pentagon
SELECT h3_polygon_to_cells(h3_cell_to_boundary(:pentagon), null, :resolution) = :pentagon;

-- the boundary of an edgecrossing index is different with flag set to true
SELECT h3_cell_to_boundary(:hexagon) ~= h3_cell_to_boundary(:hexagon, true)
AND NOT h3_cell_to_boundary(:edgecross) ~= h3_cell_to_boundary(:edgecross, true);

-- Default behavior remains H3's behavior for invalid cell values.
SELECT h3_cell_to_parent('831c08fffffffff'::h3index, 2);
SELECT count(*) FROM h3_cell_to_children('831c08fffffffff'::h3index, 5);
SELECT h3_cell_to_latlng('1'::h3index) IS NOT NULL;

SET h3.strict TO true;
CREATE FUNCTION h3_test_strict_invalid_cell() RETURNS boolean LANGUAGE plpgsql
    AS $$
        BEGIN
            PERFORM h3_cell_to_parent('831c08fffffffff'::h3index, 2);
            RETURN false;
        EXCEPTION WHEN SQLSTATE '22003' THEN
            RETURN true;
        END;
    $$;
SELECT h3_test_strict_invalid_cell();
DROP FUNCTION h3_test_strict_invalid_cell;
CREATE FUNCTION h3_test_strict_invalid_children() RETURNS boolean LANGUAGE plpgsql
    AS $$
        BEGIN
            PERFORM h3_cell_to_children('831c08fffffffff'::h3index, 5);
            RETURN false;
        EXCEPTION WHEN SQLSTATE '22003' THEN
            RETURN true;
        END;
    $$;
SELECT h3_test_strict_invalid_children();
DROP FUNCTION h3_test_strict_invalid_children;
CREATE FUNCTION h3_test_strict_invalid_latlng() RETURNS boolean LANGUAGE plpgsql
    AS $$
        BEGIN
            PERFORM h3_cell_to_latlng('1'::h3index);
            RETURN false;
        EXCEPTION WHEN SQLSTATE '22003' THEN
            RETURN true;
        END;
    $$;
SELECT h3_test_strict_invalid_latlng();
DROP FUNCTION h3_test_strict_invalid_latlng;
SET h3.strict TO false;

-- cell to parent RES_MISMATCH
CREATE FUNCTION h3_fail_indexing_cell_to_parent() RETURNS boolean LANGUAGE PLPGSQL
    AS $$
        BEGIN
            PERFORM h3_cell_to_parent('831c02fffffffff', 10);
            RETURN false;
        EXCEPTION WHEN OTHERS THEN
            RETURN true;
        END;
    $$;
SELECT h3_fail_indexing_cell_to_parent();
DROP FUNCTION h3_fail_indexing_cell_to_parent;
