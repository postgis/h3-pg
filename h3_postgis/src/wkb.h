/*
 * Copyright 2022-2024 Zacharias Knudsen
 * Copyright 2026 Darafei Praliaskouski <me@komzpa.net>
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *	   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef PGH3_WKB_H
#define PGH3_WKB_H

#include <postgres.h>
#include <h3api.h>

#include <fmgr.h>

#if POSTGRESQL_VERSION_MAJOR >= 16
#include "varatt.h" //VAR_SIZE and friends moved to here from postgres.h
#endif
/*
 * WKB boundaries may include synthetic seam vertices in addition to an H3
 * cell boundary. A regular split adds at most one vertex per crossed edge to
 * each part; the polar split adds four vertices at its single crossing.
 * The larger buffer guards the synthetic appends; sampled supported cells
 * need at most the original CellBoundary capacity.
 */
#define MAX_WKB_BNDRY_VERTS (MAX_CELL_BNDRY_VERTS * 2)

typedef struct
{
	int			numVerts;
	LatLng		verts[MAX_WKB_BNDRY_VERTS];
} WkbBoundary;

bytea *
			boundary_array_to_wkb(const WkbBoundary * boundaries, size_t num);

bytea *
			boundary_to_wkb(const WkbBoundary * boundary);

bytea *
			linked_geo_polygon_to_wkb(const LinkedGeoPolygon * multiPolygon);

#endif
