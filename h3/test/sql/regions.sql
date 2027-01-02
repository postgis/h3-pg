\pset tuples_only on
-- res 0 index
\set res0index '\'8059fffffffffff\''
-- center hex
\set center '\'81583ffffffffff\''
-- 7 child hexes in res 0 index
\set solid 'ARRAY(SELECT h3_cell_to_children(:res0index, 1))'
-- 6 child hexes in rim of res 0 index
\set hollow 'array_remove(:solid, :center)'
-- pentagon
\set pentagon '\'831c00fffffffff\'::h3index'
-- known hexagon
\set hexagon '\'831c02fffffffff\'::h3index'

--
-- TEST h3_polygon_to_cells and h3_cells_to_multi_polygon
--

-- h3_polygon_to_cells is inverse of h3_cells_to_multi_polygon for set without holes
SELECT array_agg(result) is null FROM (
    SELECT h3_polygon_to_cells(exterior, holes, 1) result FROM (
        SELECT exterior, holes FROM h3_cells_to_multi_polygon(:solid)
    ) qq
    EXCEPT SELECT unnest(:solid) result
) q;

-- Classic center polyfill returns the same set as experimental center mode.
WITH classic AS (
    SELECT h3_polygon_to_cells('((-0.3,-0.3),(0.3,-0.3),(0.3,0.3),(-0.3,0.3))'::polygon, NULL, 5) AS cell
), experimental AS (
    SELECT h3_polygon_to_cells_experimental('((-0.3,-0.3),(0.3,-0.3),(0.3,0.3),(-0.3,0.3))'::polygon, NULL, 5, 'center') AS cell
)
SELECT NOT EXISTS (SELECT cell FROM classic EXCEPT SELECT cell FROM experimental)
   AND NOT EXISTS (SELECT cell FROM experimental EXCEPT SELECT cell FROM classic);

-- LIMIT stops a large experimental fill after the requested rows.
SELECT count(*) = 10 FROM (
    SELECT h3_polygon_to_cells_experimental('((-1.5,-1.5),(1.5,-1.5),(1.5,1.5),(-1.5,1.5))'::polygon, NULL, 10, 'center')
    LIMIT 10
) limited;

-- cells_to_multi_polygon initializes the native PostgreSQL polygon bounding box
SELECT box(exterior)
	~= box '(-143.77201562176984,50.21316388126197),(-145.20900978883313,49.268689394068176)'
FROM h3_cells_to_multi_polygon(ARRAY[:hexagon]);

-- h3_cells_to_multi_polygon skips NULL indexes instead of reading NULL Datum
SELECT COUNT(*) = 1
FROM h3_cells_to_multi_polygon(ARRAY[:hexagon, NULL::h3index]);

SELECT COUNT(*) = 0
FROM h3_cells_to_multi_polygon(ARRAY[NULL::h3index]);

-- H3 v4.5.0 rejects ambiguous duplicate-cell outlines instead of producing
-- undefined polygon output.
CREATE FUNCTION h3_test_cells_to_multi_polygon_duplicate() RETURNS boolean LANGUAGE PLPGSQL
    AS $$
        BEGIN
            PERFORM h3_cells_to_multi_polygon(ARRAY['831c02fffffffff'::h3index, '831c02fffffffff'::h3index]);
            RETURN false;
        EXCEPTION WHEN OTHERS THEN
            RETURN true;
        END;
    $$;
SELECT h3_test_cells_to_multi_polygon_duplicate();
DROP FUNCTION h3_test_cells_to_multi_polygon_duplicate;

-- h3_polygon_to_cells is inverse of h3_cells_to_multi_polygon for set with a hole
SELECT array_agg(result) is null FROM (
    SELECT h3_polygon_to_cells(exterior, holes, 1) result FROM (
        SELECT exterior, holes FROM h3_cells_to_multi_polygon(:hollow)
    ) qq
    EXCEPT SELECT unnest(:hollow) result
) q;

-- h3_polyfill doesn't segfault on NULL value in holes
SELECT TRUE FROM (
    SELECT h3_polygon_to_cells(exterior, ARRAY[NULL::POLYGON], 1) result FROM (
        SELECT exterior, holes FROM h3_cells_to_multi_polygon(
            ARRAY[:pentagon]::H3Index[]
        )
    ) qq
) q LIMIT 1;

-- h3_polyfill throws on non-polygons
CREATE FUNCTION h3_test_polyfill_bad1() RETURNS boolean LANGUAGE PLPGSQL
    AS $$
        BEGIN
            PERFORM h3_polyfill(ST_GeomFromText('POINT(-71.160281 42.258729)',4326), 8);
            RETURN false;
        EXCEPTION WHEN OTHERS THEN
            RETURN true;
        END;
    $$;
CREATE FUNCTION h3_test_polyfill_bad2() RETURNS boolean LANGUAGE PLPGSQL
    AS $$
        BEGIN
            PERFORM h3_polyfill(ST_GeomFromText('LINESTRING(-71.160281 42.258729,-71.160837 42.259113,-71.161144 42.25932)',4326), 8);
            RETURN false;
        EXCEPTION WHEN OTHERS THEN
            RETURN true;
        END;
    $$;
SELECT h3_test_polyfill_bad1();
SELECT h3_test_polyfill_bad2();
DROP FUNCTION h3_test_polyfill_bad1;
DROP FUNCTION h3_test_polyfill_bad2;

--
-- TEST h3_polygon_to_cells_experimental
--

-- h3_polygon_to_cells is inverse of h3_cells_to_multi_polygon for set without holes
SELECT array_agg(result) is null FROM (
    SELECT h3_polygon_to_cells_experimental(exterior, holes, 1, 'overlapping') result FROM (
        SELECT exterior, holes FROM h3_cells_to_multi_polygon(:solid)
    ) qq
    EXCEPT SELECT h3_grid_disk(h3_cell_to_center_child(:res0index), 2) result
) q;
