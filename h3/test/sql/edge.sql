\pset tuples_only on

\set hexagon '\'880326b885fffff\'::h3index'
\set neighbor '\'880326b887fffff\'::h3index'
\set pentagon '\'831c00fffffffff\'::h3index'
\set edge '\'1180326b885fffff\'::h3index'

--
-- TEST h3_are_neighbor_cells
--

SELECT h3_are_neighbor_cells(:hexagon, :neighbor);
SELECT NOT h3_are_neighbor_cells(:hexagon, :hexagon);

--
-- TEST h3_cells_to_directed_edge
--

SELECT h3_cells_to_directed_edge(:hexagon, :neighbor) = :edge;

--
-- TEST h3_is_valid_directed_edge
--

SELECT h3_is_valid_directed_edge(:edge);
SELECT NOT h3_is_valid_directed_edge(:hexagon);

--
-- TEST h3_get_directed_edge_origin and
--      h3_get_directed_edge_destination
--

SELECT h3_get_directed_edge_origin(:edge) = :hexagon
AND h3_get_directed_edge_destination(:edge) = :neighbor;

--
-- TEST h3_directed_edge_to_cells
--

SELECT h3_directed_edge_to_cells(:edge) = (:hexagon, :neighbor);

--
-- TEST h3_origin_to_directed_edges
--

SELECT array_length(array_agg(edge), 1) = 6 FROM (
	SELECT h3_origin_to_directed_edges(:hexagon) edge
) q;
SELECT array_length(array_agg(edge), 1) = 5 expected FROM (
	SELECT h3_origin_to_directed_edges(:pentagon) edge
) q;

--
-- TEST h3_directed_edge_to_boundary
--

SELECT h3_directed_edge_to_boundary(:edge)
	~= polygon '((89.5830164946548,64.7146398954916),(89.5790678021742,64.2872231517217))'
;
SELECT box(h3_directed_edge_to_boundary(:edge))
	~= box '(89.58301649465479,64.7146398954916),(89.57906780217422,64.28722315172165)'
;

--
-- TEST h3_reverse_directed_edge
--

SELECT h3_directed_edge_to_cells(h3_reverse_directed_edge(:edge)) = (:neighbor, :hexagon);
SELECT h3_reverse_directed_edge(h3_reverse_directed_edge(:edge)) = :edge;

CREATE FUNCTION h3_test_reverse_directed_edge_invalid() RETURNS boolean LANGUAGE PLPGSQL
    AS $$
        BEGIN
            PERFORM h3_reverse_directed_edge('880326b885fffff'::h3index);
            RETURN false;
        EXCEPTION WHEN OTHERS THEN
            RETURN true;
        END;
    $$;
SELECT h3_test_reverse_directed_edge_invalid();
DROP FUNCTION h3_test_reverse_directed_edge_invalid;

--
-- TEST h3_edge_to_vertexes
--

SELECT h3_is_valid_vertex(start_vertex) AND h3_is_valid_vertex(end_vertex)
    AND start_vertex = '2480326b885fffff'::h3index
    AND end_vertex = '2380326b881fffff'::h3index
    AND h3_edge_to_vertexes(h3_reverse_directed_edge(:edge)) = (end_vertex, start_vertex)
FROM h3_edge_to_vertexes(:edge);

SELECT count(*) = 5 AND bool_and(start_vertex <> end_vertex
    AND start_vertex IN (SELECT h3_cell_to_vertexes(:pentagon))
    AND end_vertex IN (SELECT h3_cell_to_vertexes(:pentagon)))
FROM h3_origin_to_directed_edges(:pentagon) AS e
CROSS JOIN LATERAL h3_edge_to_vertexes(e);

SELECT h3_edge_to_vertexes(NULL::h3index) IS NULL;
SELECT h3_edge_to_vertexes(:hexagon);
