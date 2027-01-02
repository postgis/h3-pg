/*
 * Copyright 2020-2024 Zacharias Knudsen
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
\echo Use "ALTER EXTENSION h3 UPDATE TO '3.6.2'" to load this file. \quit

-- add sort support (see #24)
CREATE OR REPLACE FUNCTION h3index_sortsupport(internal)
	RETURNS void
	AS 'h3', 'h3index_sortsupport'
	LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;
ALTER OPERATOR family btree_h3index_ops USING btree ADD FUNCTION 2 (h3index) h3index_sortsupport(internal);

-- pass-by-value on supported systems (see #26)
DO $$
DECLARE
	h3_type_oid oid;
	int8_byval boolean;
	updated_rows integer;
BEGIN
	SELECT t.oid
	INTO STRICT h3_type_oid
	FROM pg_catalog.pg_extension e
	JOIN pg_catalog.pg_depend d
		ON d.classid OPERATOR(pg_catalog.=) 'pg_catalog.pg_type'::pg_catalog.regclass
		AND d.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_extension'::pg_catalog.regclass
		AND d.refobjid OPERATOR(pg_catalog.=) e.oid
		AND d.deptype OPERATOR(pg_catalog.=) 'e'::pg_catalog."char"
	JOIN pg_catalog.pg_type t
		ON t.oid OPERATOR(pg_catalog.=) d.objid
		AND t.typnamespace OPERATOR(pg_catalog.=) e.extnamespace
	WHERE e.extname OPERATOR(pg_catalog.=) 'h3'::pg_catalog.name
		AND t.typname OPERATOR(pg_catalog.=) 'h3index'::pg_catalog.name
		AND t.typtype OPERATOR(pg_catalog.=) 'b'::pg_catalog."char"
		AND t.typisdefined
		AND NOT t.typbyval
		AND t.typlen OPERATOR(pg_catalog.=) 8
		AND t.typalign OPERATOR(pg_catalog.=) 'd'::pg_catalog."char"
		AND t.typstorage OPERATOR(pg_catalog.=) 'p'::pg_catalog."char";

	SELECT t.typbyval
	INTO STRICT int8_byval
	FROM pg_catalog.pg_type t
	WHERE t.oid OPERATOR(pg_catalog.=) 'pg_catalog.int8'::pg_catalog.regtype::pg_catalog.oid;

	IF int8_byval IS DISTINCT FROM false THEN
		IF pg_catalog.current_setting('transaction_isolation') OPERATOR(pg_catalog.<>) 'read committed' THEN
			RAISE EXCEPTION 'h3 3.6.1 -> 3.6.2 pass-by-value conversion must run under READ COMMITTED isolation without concurrent DDL on h3index';
		END IF;

		IF EXISTS (
			WITH RECURSIVE h3_types(oid) AS (
				SELECT h3_type_oid
				UNION
				SELECT t.oid
				FROM pg_catalog.pg_type t
				JOIN h3_types h
					ON t.typbasetype OPERATOR(pg_catalog.=) h.oid
				WHERE t.typtype OPERATOR(pg_catalog.=) 'd'::pg_catalog."char"
			)
			SELECT 1
			FROM pg_catalog.pg_attribute a
			JOIN h3_types h
				ON h.oid OPERATOR(pg_catalog.=) a.atttypid
			WHERE a.attnum OPERATOR(pg_catalog.>) 0
				AND NOT a.attisdropped
				AND a.attbyval IS DISTINCT FROM int8_byval
		) OR EXISTS (
			WITH RECURSIVE h3_types(oid) AS (
				SELECT h3_type_oid
				UNION
				SELECT t.oid
				FROM pg_catalog.pg_type t
				JOIN h3_types h
					ON t.typbasetype OPERATOR(pg_catalog.=) h.oid
				WHERE t.typtype OPERATOR(pg_catalog.=) 'd'::pg_catalog."char"
			)
			SELECT 1
			FROM pg_catalog.pg_type t
			JOIN h3_types h
				ON h.oid OPERATOR(pg_catalog.=) t.oid
			WHERE t.oid OPERATOR(pg_catalog.<>) h3_type_oid
				AND t.typbyval IS DISTINCT FROM int8_byval
		) THEN
			RAISE EXCEPTION 'cannot change h3index to pass-by-value while dependent columns or domains still use pass-by-reference storage; migrate or drop them before updating from 3.6.1 to 3.6.2';
		END IF;
	END IF;

	UPDATE pg_catalog.pg_type
	SET typbyval = int8_byval
	WHERE oid OPERATOR(pg_catalog.=) h3_type_oid;

	GET DIAGNOSTICS updated_rows = ROW_COUNT;
	IF updated_rows OPERATOR(pg_catalog.<>) 1 THEN
		RAISE EXCEPTION 'expected to update 1 h3index type row, updated %', updated_rows;
	END IF;
END;
$$;
