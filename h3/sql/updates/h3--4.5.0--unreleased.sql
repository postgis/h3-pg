/*
 * Copyright 2025 Zacharias Knudsen
 * Copyright 2026 Darafei Praliaskouski
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "ALTER EXTENSION h3 UPDATE TO 'unreleased'" to load this file. \quit

--@ availability: unreleased
CREATE OR REPLACE FUNCTION
    h3_edge_to_vertexes(edge h3index, OUT start_vertex h3index, OUT end_vertex h3index) RETURNS record
AS 'h3' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE; COMMENT ON FUNCTION
    h3_edge_to_vertexes(edge h3index)
IS 'Returns the H3 indexes of the start and end vertices in directed-edge order.';

-- Restrict the legacy migration helper to privileged roles.
REVOKE ALL ON FUNCTION h3_pg_migrate_pass_by_reference(h3index) FROM PUBLIC;

-- Add equalimage support function for btree opclass
CREATE OR REPLACE FUNCTION h3index_btequalimage(oid) RETURNS boolean
    AS 'h3', 'h3index_btequalimage' LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

ALTER OPERATOR FAMILY h3index_ops USING btree ADD
    FUNCTION  4  (h3index, h3index) h3index_btequalimage(oid);
