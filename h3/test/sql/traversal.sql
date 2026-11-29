\pset tuples_only on
\set hexagon '\'880326b88dfffff\''
\set origin '\'880326b887fffff\''
\set pentagon '\'831c00fffffffff\''

--
-- TEST h3_grid_disk and h3_grid_ring_unsafe
--

-- gridDisk 0 is input index

SELECT h3_grid_disk(:hexagon, 0) = :hexagon;

-- grid traversal requires a valid H3 cell
SELECT h3_grid_disk('1'::h3index, 1);

-- gridDisk 2 is same as sum of gridRing 0, 1 and 2

SELECT array_agg(r) is null FROM (
    SELECT h3_grid_disk(:hexagon, 2) r
    EXCEPT (
        SELECT h3_grid_ring_unsafe(:hexagon, 0) r
        UNION SELECT h3_grid_ring_unsafe(:hexagon, 1) r
        UNION SELECT h3_grid_ring_unsafe(:hexagon, 2) r
    )
) q;

-- gridRing matches gridRingUnsafe away from pentagons
SELECT array_agg(r) is null FROM (
    SELECT h3_grid_ring(:hexagon, 2) r
    EXCEPT
    SELECT h3_grid_ring_unsafe(:hexagon, 2) r
) q;

-- gridRing handles pentagon distortion without throwing
SELECT COUNT(*) = 5 AND bool_and(h3_grid_distance(:pentagon, r) = 1)
FROM h3_grid_ring(:pentagon, 1) AS r;

-- gridRingUnsafe fails on pentagon distortion
CREATE FUNCTION h3_test_grid_ring_unsafe_pentagon() RETURNS boolean LANGUAGE PLPGSQL
    AS $$
        BEGIN
            PERFORM h3_grid_ring_unsafe('831c00fffffffff'::h3index, 1);
            RETURN false;
        EXCEPTION WHEN OTHERS THEN
            RETURN true;
        END;
    $$;
SELECT h3_test_grid_ring_unsafe_pentagon();

-- negative k is rejected before calling into H3 traversal buffers
CREATE FUNCTION h3_test_grid_traversal_negative_k() RETURNS boolean LANGUAGE PLPGSQL
    AS $$
        DECLARE
            ok boolean := true;
        BEGIN
            BEGIN
                PERFORM h3_grid_disk('880326b88dfffff'::h3index, -1);
                ok := false;
            EXCEPTION WHEN OTHERS THEN
                ok := ok AND SQLERRM = 'grid traversal distance k must be non-negative';
            END;

            BEGIN
                PERFORM h3_grid_disk_distances('880326b88dfffff'::h3index, -1);
                ok := false;
            EXCEPTION WHEN OTHERS THEN
                ok := ok AND SQLERRM = 'grid traversal distance k must be non-negative';
            END;

            BEGIN
                PERFORM h3_grid_ring('880326b88dfffff'::h3index, -1);
                ok := false;
            EXCEPTION WHEN OTHERS THEN
                ok := ok AND SQLERRM = 'grid traversal distance k must be non-negative';
            END;

            BEGIN
                PERFORM h3_grid_ring_unsafe('880326b88dfffff'::h3index, -1);
                ok := false;
            EXCEPTION WHEN OTHERS THEN
                ok := ok AND SQLERRM = 'grid traversal distance k must be non-negative';
            END;

            RETURN ok;
        END;
    $$;
SELECT h3_test_grid_traversal_negative_k();

--
-- TEST h3_grid_disk_distances
--

-- correct number of indexes at distances 0, 1 and 2 for k=2
SELECT COUNT(index) filter (WHERE distance = 0) = 1
AND COUNT(index) filter (WHERE distance = 1) = 6
AND COUNT(index) filter (WHERE distance = 2) = 12
FROM (
    SELECT index, distance FROM h3_grid_disk_distances(:hexagon, 2)
) q;

-- same for pentagon
SELECT COUNT(index) filter (WHERE distance = 0) = 1
AND COUNT(index) filter (WHERE distance = 1) = 5
AND COUNT(index) filter (WHERE distance = 2) = 10
FROM (
    SELECT index, distance FROM h3_grid_disk_distances(:pentagon, 2)
) q;

-- pentagon traversal skips zero H3 holes without reading past the buffer
SELECT COUNT(*) = 16
FROM h3_grid_disk_distances(:pentagon, 2);

--
-- TEST h3_grid_path_cells
--

SELECT ARRAY(SELECT h3_grid_path_cells('841c023ffffffff', '841c025ffffffff'))
    = ARRAY['841c023ffffffff','841c027ffffffff','841c025ffffffff']::h3index[];

-- H3 v4.5.0 can find paths in both directions for cases that previously only
-- worked from one side.
SELECT ARRAY(SELECT h3_grid_path_cells('841c025ffffffff', '841c023ffffffff'))
    = ARRAY['841c025ffffffff','841c027ffffffff','841c023ffffffff']::h3index[];

--
-- TEST h3_grid_distance
--

-- returns 1 for indexes with one index between them
SELECT h3_grid_distance('880326b881fffff', '880326b885fffff') = 1;

-- throws for invalid inputs
CREATE FUNCTION h3_test_grid_distance_invalid() RETURNS boolean LANGUAGE PLPGSQL
    AS $$
        BEGIN
            PERFORM h3_grid_distance('880326b881fffff', h3_cell_to_parent('880326b885fffff')) = -1;
            RETURN false;
        EXCEPTION WHEN OTHERS THEN
            RETURN true;
        END;
    $$;
SELECT h3_test_grid_distance_invalid();

--
-- TEST h3_cell_to_local_ij and h3_local_ij_to_cell
--

-- they are inverse of each others
SELECT :hexagon = h3_local_ij_to_cell(:origin, h3_cell_to_local_ij(:origin, :hexagon));
