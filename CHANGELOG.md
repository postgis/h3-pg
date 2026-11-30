# Changelog

All notable changes to this project will be documented in this file.

Critical bugfixes or breaking changes are marked using a warning symbol: ⚠️

_The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)._

## Versioning

The H3 core library adheres to [Semantic Versioning](http://semver.org/).
H3-pg has a `major.minor.patch` version scheme. The major and minor version
numbers of H3-pg are the major and minor version of the bound core library,
respectively. The patch version is incremented independently of the core
library.

Because H3-pg is versioned in lockstep with the H3 core library, please
avoid adding features or APIs which do not map onto the
[H3 core API](https://uber.github.io/h3/#/documentation/api-reference/).

## [Unreleased]

- Scope `h3--3.6.1--3.6.2.sql`'s `pg_type.typbyval` update to the extension-owned `h3index` base type (checking `typisdefined`, `NOT typbyval`, `typlen = 8`, `typalign = 'd'`, and `typstorage = 'p'`), refuse that conversion when dependent table columns or domains still use mismatched pass-by-reference storage, and revoke `PUBLIC` execute on `h3_pg_migrate_pass_by_reference(h3index)` across install, explicit upgrade scripts, and the generated `4.6.0dev -> 4.6.0` transition (reported by Ilyes Abbas; fixed by Darafei Praliaskouski). Existing same-version `4.6.0dev` installations should run `REVOKE ALL ON FUNCTION h3_pg_migrate_pass_by_reference(h3index) FROM PUBLIC;` manually. Databases that previously traversed the historical `3.6.1 -> 3.6.2` upgrade with non-extension types or domains named `h3index` can inspect affected types and columns with:
  ```sql
  WITH RECURSIVE shadowed(oid, typname, nspname, typtype, typbyval) AS (
      SELECT t.oid, t.typname, n.nspname, t.typtype, t.typbyval
      FROM pg_catalog.pg_type t
      JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
      WHERE t.typname = 'h3index'
        AND NOT EXISTS (
            SELECT 1 FROM pg_catalog.pg_depend d
            JOIN pg_catalog.pg_extension e ON e.oid = d.refobjid AND e.extname = 'h3'
            WHERE d.classid = 'pg_catalog.pg_type'::pg_catalog.regclass
              AND d.objid = t.oid
              AND d.deptype = 'e'
        )
      UNION
      SELECT t.oid, t.typname, n.nspname, t.typtype, t.typbyval
      FROM pg_catalog.pg_type t
      JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
      JOIN shadowed s ON t.typbasetype = s.oid
      WHERE t.typtype = 'd'
  )
  SELECT s.nspname, s.typname, s.typtype, s.typbyval,
         c.relname, a.attname, a.attbyval
  FROM shadowed s
  LEFT JOIN pg_catalog.pg_attribute a
         ON a.atttypid = s.oid AND a.attnum > 0 AND NOT a.attisdropped
  LEFT JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
  ORDER BY 1, 2, 5, 6;
  ```
  Restore matching `typbyval`/`attbyval` under superuser review or drop and recreate those user types.
- Use `PG_MODULE_MAGIC_EXT` macro in PostgreSQL 18 and later ([#203], [Andreas Karlsson])
- [#218], Bundle H3 4.6.0 ([Darafei Praliaskouski]):
  - new `h3_edge_to_vertexes(edge)` returns the start and end vertex of a directed edge;
  - `h3_cell_area` no longer loses precision for cells that cross the antimeridian;
  - `h3_cell_to_latlng` and `h3_cell_to_boundary` keep their latitude precision near the poles;
  - `h3_polygon_to_cells_experimental` no longer takes unbounded time on very thin or degenerate polygons.
- [#216], [#217], [#219], `h3_pg_migrate_pass_by_reference` no longer crashes the backend where `h3index` is already pass-by-value: it reads the type's `typbyval` and raises an error ([Bilal Kahraman], [Darafei Praliaskouski])
- [#220], Enable `h3.strict` to reject invalid H3 cell arguments in cell-only functions ([Darafei Praliaskouski])
- [#205], Check WKB capacity when antimeridian splits add synthetic vertices; no known H3 boundary reaches the limit ([Darafei Praliaskouski])
- [#204], Refresh catalog-visible distance-dependent indexes and materialized views during upgrade, and warn owners to recompute stored generated columns and refresh their dependent materialized views ([Darafei Praliaskouski])
- [#209], [#206], Attach `h3-X.tar.gz` with pinned H3 sources for offline builds; packagers should use it instead of GitHub's tag archive (reported by [Christoph Berg / Debian]; fixed by [Darafei Praliaskouski])
- [#223], Stream `h3_polygon_to_cells_experimental` results from H3's iterator instead of retaining an estimate-sized output array ([Darafei Praliaskouski])

## [4.5.0] - 2026-06-08

### Project

- `h3-pg` now lives under the PostGIS umbrella. Use https://github.com/postgis/h3-pg/ for releases, issues, and pull requests.

### New Features

- [#188], Add experimental GiST operator class for `h3index`; initial work in [#42] ([Zacharias Knudsen], [Eric Schoffstall], [Darafei Praliaskouski], [Abel Vázquez Montoro], [@mattiZed])
- Add `h3_grid_ring` as the preferred ring traversal API: it returns cells exactly `k` grid steps from the origin and handles pentagon distortion internally ([Darafei Praliaskouski])
- Add `h3_get_index_digit` and `h3_construct_cell` for inspecting and rebuilding cell indexes from explicit resolution, base-cell, and digit components ([Darafei Praliaskouski])
- Add `h3_is_valid_index` for validating any H3 index mode, including cells, directed edges, and vertices ([Darafei Praliaskouski])
- Add `h3_reverse_directed_edge` to reverse a directed edge without manually unpacking its origin and destination cells ([Darafei Praliaskouski])
- Improve `h3_grid_path_cells` with upstream bidirectional path generation from bundled H3 `v4.5.0` ([Darafei Praliaskouski])

### Breaking Changes

- [#190], ⚠️ Fix btree comparator returning wrong sign, causing reversed `ORDER BY` and incorrect range scans; upgrade auto-reindexes affected indexes. If you prefer to handle that manually, drop the affected indexes before upgrade and recreate them afterwards ([Eric Schoffstall])

### Bug Fixes

- Harden core H3 SQL bindings around null, array, polygon, and error handling; negative traversal distances now report a clear PostgreSQL parameter error ([#192], [Darafei Praliaskouski])
- Fix distance-result upgrade refresh to follow transitive dependencies through user wrapper functions ([Darafei Praliaskouski])
- [#165], [#168], Fix PostgreSQL 17+ maintenance-operation failures for `h3_postgis` SQL wrappers by schema-qualifying extension object references ([Darafei Praliaskouski])
- [#168], Fix pg_dump/restore-style `search_path=''` expression-index replay on `h3_lat_lng_to_cell` ([Darafei Praliaskouski])
- Fix extension upgrade validation drift for placeholder-qualified SQL, including the PostgreSQL 14 raster class summary helper ([Darafei Praliaskouski])
- [#181], Fix deprecated alias warnings so each wrapper warns once per backend while preserving parallel-safe behavior ([Darafei Praliaskouski])
- Fix GiST union summaries to ignore the unused entry-vector slot, keeping internal bounds stable on deeper trees ([Darafei Praliaskouski])
- Reject invalid cell-to-multipolygon input more strictly with bundled H3 `v4.5.0` ([Darafei Praliaskouski])
- [#189], Fix SP-GiST picksplit using wrong prefix when batch has mixed parents, silently dropping containment query results ([Eric Schoffstall])
- [#187], Fix SP-GiST picksplit crash when tree depth exceeds cell resolution ([Eric Schoffstall])
- [#191], Fix `<@` operator and SP-GiST returning false for self-containment ([Eric Schoffstall])
- [#194], Fix `h3_postgis` geometry output and polygonization for low-zoom and buffered tile covers, polar seams, exact whole-world covers, disjoint polygon segments, vertex graph sizing, and polygon allocation state ([Paul Ramsey], [Darafei Praliaskouski])
- Fix Windows builds when PostgreSQL installations do not report include flags through `pg_config --cppflags` ([Darafei Praliaskouski])

### Documentation

- [#183], Add the packaged h3-pg skill for agent-assisted maintenance workflows ([Darafei Praliaskouski])
- Update README and package metadata links for the PostGIS repository move ([Regina Obe], [Darafei Praliaskouski])
- [#157], Document invalid polygon inputs to `h3_polygon_to_cells*` and add guidance for `ST_IsValid()` / `ST_MakeValid()` workflows ([Darafei Praliaskouski])
- [#165], [#168], Add a maintainer note in migration SQL: avoid function-level `SET search_path` in these wrappers to preserve SQL-function inlining ([Darafei Praliaskouski])
- Generate and validate GUC documentation from source comments, and teach the SQL documentation parser the operator-class syntax used by the new GiST docs ([Darafei Praliaskouski], [Eric Schoffstall])

### Tooling

- [#197], Release managers can prepare releases with `scripts/release` and `scripts/postrelease`, including metadata, API-doc, changelog, next-cycle update-file, duplicate-version, and argument checks ([Darafei Praliaskouski])
- [#184], Contributors and packagers get more reliable validation: build-tree extension-upgrade tests, explicit missing-`pg_validate_extupgrade` reporting, metadata checks, non-Intel PostGIS regression tolerance, and sturdier PGXN, Windows, and macOS CI ([Zacharias Knudsen], [@esiaero], [Darafei Praliaskouski])


## [4.2.3] - 2025-06-24

- Add `h3_get_resolution_from_tile_zoom` (see [#176], thanks [@sleeping-h])
- Alter function names containing `lat_lng` to `latlng` in order to align with other SQL bindings (see [#177])
- Add support for PostgreSQL 18 (see [#179], thanks [@devrimgunduz])

## [4.2.2] - 2025-02-10

- More upstream copy/paste in support of Debian package (see [#169], thanks [@df7cb])

## [4.2.1] - 2025-02-04

- Copy `h3Index.h` from upstream in support of Debian package (see [#169], thanks [@df7cb])

## [4.2.0] - 2025-01-17

- Bump `h3` to `v4.2.0`
- Add `h3_polygon_to_cells_experimental` (see [#159], thanks [@jmealo])
- Add experimental SP-GIST operator class (see [#43], thanks [@BielStela])
- Fix for MacOS in nixpkgs / NixOS (see [#141], thanks [@wolfgangwalther])

## [4.1.4] - 2024-11-06

- Fix library extension on macOS for PostgreSQL >= 16 (see [#140], thanks [@bayandin])
- Add support for binary I/O (see [#160], thanks [@robertozimek])

## [4.1.3] - 2023-07-26

- Add `geometry @ int` and `geography @ int` operators, as shortcuts for `h3_lat_lng_to_cell`.
- Explain PostGIS SRID expectations (see [#131], thanks [@rustprooflabs])

## [4.1.2] - 2023-02-08

- *Actually* fix `h3_postgis` upgrade path (see [#117], thanks [@mngr777])

## [4.1.1] - 2023-02-07

- Add `postgis_raster` integration (see [#112], thanks [@mngr777])
- Fix `h3_postgis` upgrade path (see [#117], thanks [@mngr777])

## [4.1.0] - 2023-01-18

- Bump `h3` to `v4.1.0`
- Add bindings for `h3_cell_to_child_pos` and `h3_child_pos_to_cell`.
- Use CMake for entire build (see [#70])
- Add helper to fix pass-by-value migration (see [#111])
- Allow distance operator `<->` to work for cells at different resolutions (using center child).

## [4.0.3] - 2022-11-04

- Add BRIN operator class (see [#97], thanks [@mngr777])
- Split PostGIS multipolygons by 180th meridian (see [#90], thanks [@mngr777])
- Add aggregate functions for `h3_postgis` (see [#91], thanks [@mngr777])
- Add recursive `h3_grid_path_cells` (see [#93], thanks [@mngr777])

## [4.0.2] - 2022-09-19

- Fix broken function renames (see [#87], thanks [@Komzpa], [@mngr777])

## [4.0.1] - 2022-09-19

- Bump `h3` to `v4.0.1` (was locked on `rc5` for the previous release)
- Add compile flag support check (see [#78], thanks [@mngr777])
- Split polygons by 180th meridian (see [#76], thanks [@mngr777])

## [4.0.0] - 2022-08-24

- ⚠️ Update `h3` core library to `v4.0.0`. Almost all functions have been renamed to align with `h3` core `v4`. Please take care when updating. You can see a [list of changed function names](https://h3geo.org/docs/library/migration-3.x/functions) in the core library documentation.
- ⚠️ The PostGIS functions has been extracted into a separate extension `h3_postgis`. Install using `CREATE EXTENSION h3_postgis;`.
- Enable link time optimization (see [#75], thanks [@mngr777])
- Handle non-polygons for `h3_polyfill` (see [#55], thanks [@Lokks])
- Take advantage of the new v4 error codes (fixes [#71], thanks [@kalenikaliaksandr])

## [3.7.2] - 2022-04-13

- Allow `NULL` in `holes` array for `h3_polyfill` (see [#64], thanks [@mngr777])
- Allow >1Gb memory allocations for `h3_polyfill` (see [#65], thanks [@mngr777])

## [3.7.1] - 2021-06-23

- Update `h3` core library to `v3.7.1`

## [3.7.0] - 2020-09-30

- ⚠️ Default unit for `h3_hex_area` and `h3_edge_length` changed to kilometers
- Update `h3` core library to `v3.7.0`
- Add `h3_point_dist` and `h3_exact_edge_length` bindings
- Add distance operator `<->`
- Fix `h3_to_geography` and `h3_to_geometry` refering to removed functions if extension was upgraded from pre-1.0
- Add optional input validation in geoToH3 (see [#41], thanks [@trylinka])
- Support unit as string argument in `h3_hex_area` and `h3_edge_length` (and flag previous version for deprecation)

## [3.6.5] - 2020-08-14

- Add support for partitioning by hash (see [#37], thanks [@AbelVM])
- Fix difference in function flags between fresh install and upgrades (see [#38], thanks [@AbelVM])

## [3.6.4] - 2020-06-29

- Update `h3` core library to `v3.6.4`

## [3.6.3] - 2020-04-08

- Build `h3` core using release flag for 2x/3x performance (see [#23], thanks [@Komzpa])

## [3.6.2] - 2020-04-07

**This historical update changed `pg_type.typbyval` without updating existing `pg_attribute.attbyval` values on 64-bit platforms (see [#31]). Starting in the unreleased follow-up, `h3--3.6.1--3.6.2.sql` refuses to convert `h3index` when dependent columns or domains still have pass-by-reference storage. `h3_pg_migrate_pass_by_reference(h3index)` only accepts values whose type is still pass-by-reference (it rejects already-converted pass-by-value types) and is restricted to privileged roles. See [#111].**

- Add parallel safety flags to PostGIS functions (see [#19], thanks [@Komzpa])
- Add B-Tree sort support (see [#24], thanks [@Komzpa])
- ⚠️ Make type `h3index` pass-by-value on supported systems (see [#22], [#26], thanks [@Komzpa])
- Update `h3` core library to `v3.6.3`

## [3.6.1] - 2019-12-09

- Add `&&`, `@>` and `<@` operators for overlaps, contains and contained by respectively
- Fix PostgreSQL 12 build (see [#18], thanks [@Komzpa])
- Update `h3` core library to `v3.6.1`

## [3.6.0] - 2019-10-07

- Add support for `bigint` cast (see [#9], thanks [@kmacdough])
- Add `h3_to_center_child` binding
- Add `h3_get_pentagon_indexes` binding
- Update `h3` core library to `v3.6.0`

## [3.5.0] - 2019-08-01

- Add `h3_get_faces` binding
- ⚠️ Replace `h3_hex_area_m2` and `h3_hex_area_km2` with `h3_hex_area`
- ⚠️ Replace `h3_edge_length_m` and `h3_edge_length_km` with `h3_edge_length`
- ⚠️ Remove `hex_range`, `hex_ranges` and `hex_range_distances`
- Remove `h3` core library version check, since we know which version we are linking
- Fix PostgreSQL 12 build (see [#4], thanks [@Komzpa])
- Update `h3` core library to `v3.5.0`

## [3.4.1] - 2019-06-14

- Fix `abs` warning

## [3.4.0] - 2019-06-13

- ⚠️ Remove degree/radian conversion helpers (in favor of built-in RADIANS/DEGREES)

## [1.0.6] - 2019-06-03

- Update `h3` core library to `v3.4.4`

## [1.0.5] - 2019-02-15

- Fix update path

## [1.0.4] - 2019-02-15

- Fix `polyfill` for polygon with multiple holes

## [1.0.3] - 2019-01-27

- Fix update path

## [1.0.2] - 2019-01-27

- Remove git tag check in `distribute` makefile target, since it causes error on pgxn install

## [1.0.1] - 2019-01-27

- Remove usage of `FALSE` instead of 0 in conditional in `ASSERT` macro

## [1.0.0] - 2019-01-27

- Add `h3_get_extension_version()`
- Add hash operator class, now `WHERE IN` works
- ⚠️ Replace `h3_basecells` with `h3_get_res_0_indexes`
- ⚠️ Rename all functions with double `h3_h3_` prefix to use single `h3_` prefix
- ⚠️ Remove `h3_haversine_distance` function
- ⚠️ Change Makefile such that the `h3` core library is cloned, built and statically linked
- Test that upgrade path has same result as fresh install

## [0.4.0] - 2019-01-12

- Add `h3_line` binding
- Fix `h3_h3_to_children_slow`

## [0.3.2] - 2019-01-08

- ⚠️ Fix `btree` operator class indexing

## [0.3.1] - 2018-12-17

- Add `extend` flag to `h3_h3_to_geo_boundary` such that polygons are not wrapped at antimeridian

## [0.3.0] - 2018-12-11

- Initial public release

[unreleased]: https://github.com/postgis/h3-pg/compare/v4.5.0...HEAD
[4.5.0]: https://github.com/postgis/h3-pg/compare/v4.2.3...v4.5.0
[4.2.3]: https://github.com/postgis/h3-pg/compare/v4.2.2...v4.2.3
[4.2.2]: https://github.com/postgis/h3-pg/compare/v4.2.1...v4.2.2
[4.2.1]: https://github.com/postgis/h3-pg/compare/v4.2.0...v4.2.1
[4.2.0]: https://github.com/postgis/h3-pg/compare/v4.1.4...v4.2.0
[4.1.4]: https://github.com/postgis/h3-pg/compare/v4.1.3...v4.1.4
[4.1.3]: https://github.com/postgis/h3-pg/compare/v4.1.2...v4.1.3
[4.1.2]: https://github.com/postgis/h3-pg/compare/v4.1.1...v4.1.2
[4.1.1]: https://github.com/postgis/h3-pg/compare/v4.1.0...v4.1.1
[4.1.0]: https://github.com/postgis/h3-pg/compare/v4.0.3...v4.1.0
[4.0.3]: https://github.com/postgis/h3-pg/compare/v4.0.2...v4.0.3
[4.0.2]: https://github.com/postgis/h3-pg/compare/v4.0.1...v4.0.2
[4.0.1]: https://github.com/postgis/h3-pg/compare/v4.0.0...v4.0.1
[4.0.0]: https://github.com/postgis/h3-pg/compare/v3.7.2...v4.0.0
[3.7.2]: https://github.com/postgis/h3-pg/compare/v3.7.1...v3.7.2
[3.7.1]: https://github.com/postgis/h3-pg/compare/v3.7.0...v3.7.1
[3.7.0]: https://github.com/postgis/h3-pg/compare/v3.6.5...v3.7.0
[3.6.5]: https://github.com/postgis/h3-pg/compare/v3.6.4...v3.6.5
[3.6.4]: https://github.com/postgis/h3-pg/compare/v3.6.3...v3.6.4
[3.6.3]: https://github.com/postgis/h3-pg/compare/v3.6.2...v3.6.3
[3.6.2]: https://github.com/postgis/h3-pg/compare/v3.6.1...v3.6.2
[3.6.1]: https://github.com/postgis/h3-pg/compare/v3.6.0...v3.6.1
[3.6.0]: https://github.com/postgis/h3-pg/compare/v3.5.0...v3.6.0
[3.5.0]: https://github.com/postgis/h3-pg/compare/v3.4.1...v3.5.0
[3.4.1]: https://github.com/postgis/h3-pg/compare/v3.4.0...v3.4.1
[3.4.0]: https://github.com/postgis/h3-pg/compare/v1.0.6...v3.4.0
[1.0.6]: https://github.com/postgis/h3-pg/compare/v1.0.5...v1.0.6
[1.0.5]: https://github.com/postgis/h3-pg/compare/v1.0.4...v1.0.5
[1.0.4]: https://github.com/postgis/h3-pg/compare/v1.0.3...v1.0.4
[1.0.3]: https://github.com/postgis/h3-pg/compare/v1.0.2...v1.0.3
[1.0.2]: https://github.com/postgis/h3-pg/compare/v1.0.1...v1.0.2
[1.0.1]: https://github.com/postgis/h3-pg/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/postgis/h3-pg/compare/v0.4.0...v1.0.0
[0.4.0]: https://github.com/postgis/h3-pg/compare/v0.3.2...v0.4.0
[0.3.2]: https://github.com/postgis/h3-pg/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/postgis/h3-pg/compare/v0.3.0...v0.3.1
[#4]: https://github.com/postgis/h3-pg/pull/4
[#9]: https://github.com/postgis/h3-pg/pull/9
[#18]: https://github.com/postgis/h3-pg/pull/18
[#19]: https://github.com/postgis/h3-pg/pull/19
[#22]: https://github.com/postgis/h3-pg/pull/22
[#23]: https://github.com/postgis/h3-pg/issues/23
[#24]: https://github.com/postgis/h3-pg/pull/24
[#26]: https://github.com/postgis/h3-pg/pull/26
[#31]: https://github.com/postgis/h3-pg/pull/31
[#37]: https://github.com/postgis/h3-pg/issues/37
[#38]: https://github.com/postgis/h3-pg/issues/38
[#41]: https://github.com/postgis/h3-pg/issues/41
[#42]: https://github.com/postgis/h3-pg/pull/42
[#43]: https://github.com/postgis/h3-pg/issues/43
[#55]: https://github.com/postgis/h3-pg/issues/55
[#64]: https://github.com/postgis/h3-pg/issues/64
[#65]: https://github.com/postgis/h3-pg/pull/65
[#70]: https://github.com/postgis/h3-pg/pull/70
[#71]: https://github.com/postgis/h3-pg/issues/71
[#75]: https://github.com/postgis/h3-pg/pull/75
[#76]: https://github.com/postgis/h3-pg/pull/76
[#78]: https://github.com/postgis/h3-pg/pull/78
[#87]: https://github.com/postgis/h3-pg/pull/87
[#90]: https://github.com/postgis/h3-pg/pull/90
[#91]: https://github.com/postgis/h3-pg/pull/91
[#93]: https://github.com/postgis/h3-pg/pull/93
[#97]: https://github.com/postgis/h3-pg/pull/97
[#111]: https://github.com/postgis/h3-pg/pull/111
[#112]: https://github.com/postgis/h3-pg/pull/112
[#117]: https://github.com/postgis/h3-pg/issues/117
[#131]: https://github.com/postgis/h3-pg/pull/131
[#140]: https://github.com/postgis/h3-pg/pull/140
[#141]: https://github.com/postgis/h3-pg/pull/141
[#157]: https://github.com/postgis/h3-pg/issues/157
[#159]: https://github.com/postgis/h3-pg/pull/159
[#160]: https://github.com/postgis/h3-pg/pull/160
[#165]: https://github.com/postgis/h3-pg/issues/165
[#168]: https://github.com/postgis/h3-pg/issues/168
[#169]: https://github.com/postgis/h3-pg/issues/169
[#176]: https://github.com/postgis/h3-pg/pull/176
[#177]: https://github.com/postgis/h3-pg/pull/177
[#179]: https://github.com/postgis/h3-pg/issues/179
[#181]: https://github.com/postgis/h3-pg/issues/181
[#183]: https://github.com/postgis/h3-pg/pull/183
[#184]: https://github.com/postgis/h3-pg/pull/184
[#187]: https://github.com/postgis/h3-pg/pull/187
[#188]: https://github.com/postgis/h3-pg/pull/188
[#189]: https://github.com/postgis/h3-pg/pull/189
[#190]: https://github.com/postgis/h3-pg/pull/190
[#191]: https://github.com/postgis/h3-pg/pull/191
[#192]: https://github.com/postgis/h3-pg/issues/192
[#194]: https://github.com/postgis/h3-pg/pull/194
[#197]: https://github.com/postgis/h3-pg/pull/197
[#221]: https://github.com/postgis/h3-pg/pull/221
[#220]: https://github.com/postgis/h3-pg/pull/220
[#203]: https://github.com/postgis/h3-pg/pull/203
[#204]: https://github.com/postgis/h3-pg/pull/204
[#206]: https://github.com/postgis/h3-pg/issues/206
[#209]: https://github.com/postgis/h3-pg/pull/209
[#216]: https://github.com/postgis/h3-pg/issues/216
[#217]: https://github.com/postgis/h3-pg/pull/217
[#219]: https://github.com/postgis/h3-pg/pull/219
[#223]: https://github.com/postgis/h3-pg/pull/223
[#205]: https://github.com/postgis/h3-pg/pull/205
[Abel Vázquez Montoro]: https://github.com/AbelVM
[Andreas Karlsson]: https://github.com/jeltz
[Bilal Kahraman]: https://github.com/BilalKam
[Christoph Berg / Debian]: https://github.com/df7cb
[Darafei Praliaskouski]: https://github.com/Komzpa
[Eric Schoffstall]: https://github.com/yocontra
[Paul Ramsey]: https://github.com/pramsey
[Regina Obe]: https://github.com/robe2
[Zacharias Knudsen]: https://github.com/zachasme
[@AbelVM]: https://github.com/AbelVM
[@bayandin]: https://github.com/bayandin
[@BielStela]: https://github.com/BielStela
[@devrimgunduz]: https://github.com/devrimgunduz
[@df7cb]: https://github.com/df7cb
[@esiaero]: https://github.com/esiaero
[@jmealo]: https://github.com/jmealo
[@kalenikaliaksandr]: https://github.com/kalenikaliaksandr
[@kmacdough]: https://github.com/kmacdough
[@Komzpa]: https://github.com/Komzpa
[@Lokks]: https://github.com/Lokks
[@mngr777]: https://github.com/mngr777
[@robertozimek]: https://github.com/robertozimek
[@rustprooflabs]: https://github.com/rustprooflabs
[@sleeping-h]: https://github.com/sleeping-h
[@trylinka]: https://github.com/trylinka
[@mattiZed]: https://github.com/mattiZed
[@wolfgangwalther]: https://github.com/wolfgangwalther
[@yocontra]: https://github.com/yocontra
[@zachasme]: https://github.com/zachasme
[0.3.0]: https://github.com/postgis/h3-pg/releases/tag/v0.3.0
[#218]: https://github.com/postgis/h3-pg/issues/218
