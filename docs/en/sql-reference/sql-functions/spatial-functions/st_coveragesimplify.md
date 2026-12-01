---
displayed_sidebar: docs
sidebar_position: 53
description: "Jointly simplifies a window partition of native planar polygons while preserving coverage topology."
products: [oss, enterprise, cloud, anywhere]
---

# ST_CoverageSimplify

Jointly simplifies an entire window partition of edge-matched native Cartesian XY polygons. Shared edges are simplified together, so adjacent rows retain the same boundary. Each output stays with its original row and CRS. This differs from the scalar [ST_SimplifyPreserveTopology](st_simplifypreservetopology.md), which processes each geometry independently.

## Syntax

```SQL
ST_CoverageSimplify(GEOMETRY geom, DOUBLE tolerance)
    OVER (PARTITION BY coverage_id)
ST_CoverageSimplify(GEOMETRY geom, DOUBLE tolerance, BOOLEAN simplify_boundary)
    OVER (PARTITION BY coverage_id)
```

`OVER ()` treats all input rows as one partition. The whole partition is processed across chunk boundaries. `ORDER BY` inside `OVER`, explicit window frames, DISTINCT, IGNORE NULLS, RESPECT NULLS and analytic execution hints are unsupported. An outer query `ORDER BY` is allowed. There are no scalar, array or ordinary aggregate overloads.

## Parameters and input

`tolerance` and `simplify_boundary` must be foldable plan constants. Tolerance must be finite and nonnegative, and its square must be representable as a finite DOUBLE. The two-argument form defaults to `simplify_boundary = true`; an explicit NULL does not use the default.

Tolerance is an area-based Visvalingam–Whyatt parameter related to the square root of effective triangle area, in input coordinate units. EPSG:4326 uses Cartesian degrees and EPSG:3857 uses projected metres, not geodesic ground distance. No reprojection, snapping or coordinate clamping is performed. This is not a Hausdorff or maximum-distance guarantee and does not promise unchanged area, maximal vertex reduction or identical PostGIS output.

With `true`, both shared and exterior boundaries may simplify. With `false`, only shared internal edges simplify; exterior boundaries, gaps and unfilled hole boundaries retain their original edges. A hole filled by another coverage member is a shared internal boundary.

Inputs must be POLYGON or MULTIPOLYGON with the same planar GEOMETRY CRS descriptor. Nonempty polygon interiors must not overlap, and shared edges must have matching vertices. Gaps are allowed (`gapWidth = 0`). The function does not check that the input is a valid coverage. For invalid input, the output may contain artifacts and is not guaranteed to be a valid coverage. No repair, union or automatic noding is performed. GEOGRAPHY, POINT, LINESTRING, GEOMETRYCOLLECTION and Z/M are unsupported. UNKNOWN/MIXED storage dimension metadata is accepted only when the actual computed values pass XY validation.

## Result and errors

Returns native XY WKB GEOMETRY with the input CRS and one output per input row. For valid coverages, POLYGON/MULTIPOLYGON family, component order, holes, ring winding, contacts, junctions and shared boundaries are preserved. A single-member MULTIPOLYGON remains MULTIPOLYGON. Row mapping is positional; identical inputs are not deduplicated.

- NULL geometry returns NULL at its original position and is excluded from the coverage.
- Typed POLYGON/MULTIPOLYGON EMPTY preserves its family and position.
- NULL tolerance or explicit NULL boundary returns NULL for every row without running the coverage kernel. Type and plan-constant checks still apply.
- Zero tolerance retains structural input checks and returns the original WKB bytes, including repeated closing coordinates.
- Invalid parameters are rejected even for all-NULL/all-EMPTY or empty input. Malformed WKB, structurally invalid rings, unsupported descriptors/dimensions and exceeded limits fail the partition before its output is published.

## Resource management

Memory used by the window operator and the coverage kernel is tracked through StarRocks query memory accounting. There is no per-partition size cap. The coverage kernel does not check query cancellation or the query memory limit itself; these checks happen in the window operator outside the kernel, so a partition is not interrupted while its kernel is running. A partition evaluated while input is still arriving fails with a memory-limit error if an allocation exceeds the query memory limit. The last partition, evaluated after all input has arrived, is not checked against the query memory limit while its kernel runs. Native WKB structural bounds and integer-range checks still apply. Errors do not publish partial partition results. No fixed cancellation latency or execution time is promised.

## Examples

```SQL
WITH districts AS (
    SELECT 1 AS district_id, 7 AS coverage_id,
           'POLYGON ((0 0,0 8,4 8,4.1 6,3.8 4,4.2 2,4 0,0 0))' AS wkt
    UNION ALL
    SELECT 2, 7, 'POLYGON ((4 0,4.2 2,3.8 4,4.1 6,4 8,8 8,8 0,4 0))'
)
SELECT district_id,
       ST_AsText(ST_CoverageSimplify(ST_GeomFromText(wkt, 'EPSG:3857'), 1, false)
                 OVER (PARTITION BY coverage_id)) AS simplified
FROM districts ORDER BY district_id;
-- 1  POLYGON ((0 0, 0 8, 4 8, 4 0, 0 0))
-- 2  POLYGON ((4 0, 4 8, 8 8, 8 0, 4 0))

SELECT ST_AsText(ST_CoverageSimplify(
    ST_GeomFromText('MULTIPOLYGON EMPTY', 'EPSG:4326'), 1) OVER ());
-- MULTIPOLYGON EMPTY

SELECT ST_AsText(ST_CoverageSimplify(
    ST_GeomFromText('POLYGON EMPTY', 'EPSG:3857'), 0, NULL) OVER ());
-- NULL
```
