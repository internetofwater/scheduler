# Copyright 2026 Lincoln Institute of Land Policy
# SPDX-License-Identifier: Apache-2.0

import configparser
import json
from pathlib import Path
import shutil
import subprocess
from typing import cast

from dagster import AssetCheckResult
import geopandas as gpd
import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

import userCode.assetGroups.export as export
from userCode.assetGroups.export import ParquetConfig, move_geoparquet_to_postgis
from userCode.lib.utils import new_sqlalchemy_engine_from_env


def _qlever_image_from_real_qleverfile() -> str:
    real_qleverfile = Path(__file__).parents[2] / "assets" / "Qleverfile"
    parser = configparser.ConfigParser()
    read_files = parser.read(real_qleverfile)
    assert read_files == [str(real_qleverfile)], (
        f"Expected to read QLever config from {real_qleverfile}"
    )

    image = parser.get("runtime", "IMAGE", fallback=None)
    assert image, f"Expected {real_qleverfile} to define runtime IMAGE"
    return image


def test_qlever_index_and_geoconnex_sparql_query_check(tmp_path, monkeypatch):
    assets_directory = tmp_path / "assets"
    geoconnex_index_directory = assets_directory / "geoconnex_index"
    assets_directory.mkdir()

    test_ttl = assets_directory / "test.ttl"
    test_ttl.write_text(
        # the fixture goes first since qlever's parallel parser needs every @prefix at the top
        (Path(__file__).parent / "testdata" / "explorer_fixture.ttl").read_text()
        + "\n<http://example.com/subject> <http://example.com/predicate> <http://example.com/object> .\n"
    )
    shutil.copy(
        Path(__file__).parents[2] / "assets" / export.MATERIALIZED_VIEWS_FILE,
        assets_directory,
    )
    qleverfile = assets_directory / "Qleverfile"
    qlever_image = _qlever_image_from_real_qleverfile()
    qleverfile.write_text(
        f"""
        [data]
        NAME = geoconnex
        DESCRIPTION = test graph
        FORMAT = ttl

        [index]
        INPUT_FILES = ./test.ttl
        CAT_INPUT_FILES = cat ./test.ttl
        SETTINGS_JSON = {{ "num-triples-per-batch": 1000 }}
        PARSER_BUFFER_SIZE = 10MB

        [server]
        PORT = 8888
        ACCESS_TOKEN = ChangeMe

        [runtime]
        SYSTEM = docker
        IMAGE  = {qlever_image}
        """.strip()
    )

    monkeypatch.setattr(export, "ASSETS_DIRECTORY", assets_directory)
    monkeypatch.setattr(export, "GEOCONNEX_INDEX_DIRECTORY", geoconnex_index_directory)

    try:
        export.qlever_index()

        index_files = list(geoconnex_index_directory.glob("geoconnex.*"))
        assert index_files, "Expected qlever_index to build geoconnex index files"

        test_ttl.unlink()
        assert not test_ttl.exists()

        # have to cast this since dagster doesn't type properly
        check_result = cast(
            AssetCheckResult,
            export.geoconnex_sparql_query_check(),
        )
        assert check_result.passed, check_result.description
    finally:
        subprocess.run(
            ["qlever", "--qleverfile", str(qleverfile), "stop"],
            cwd=geoconnex_index_directory
            if geoconnex_index_directory.exists()
            else assets_directory,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
            timeout=120,
        )


def test_explorer_queries_are_loaded_as_checks():
    """Every query pulled from the explorer UI must be run by the sparql check"""
    explorer_queries = sorted(export.EXPLORER_QUERIES_DIRECTORY.glob("*.sparql"))
    assert explorer_queries, "Run `make pullQueries` to fetch the explorer queries"

    checks = {query.name: query for query in export.load_check_queries()}
    for path in explorer_queries:
        assert checks[f"explorer/{path.name}"].text == path.read_text()

    # every explorer query has a rewrite that reads the materialized views
    view_queries = sorted(export.EXPLORER_VIEW_QUERIES_DIRECTORY.glob("*.sparql"))
    assert [path.name for path in view_queries] == [
        path.name for path in explorer_queries
    ]
    for path in view_queries:
        assert f"explorer_views/{path.name}" in checks


def test_mismatched_view_queries():
    def rows(*values):
        return {"results": {"bindings": [{"n": {"value": v}} for v in values]}}

    responses = {
        "explorer/a.sparql": rows("1", "2"),
        "explorer_views/a.sparql": rows("2", "1"),
        "explorer/b.sparql": rows("1"),
        "explorer_views/b.sparql": rows("3"),
        "explorer_views/c.sparql": rows("1"),
    }
    assert export.mismatched_view_queries(responses) == [
        "explorer_views/b.sparql",
        "explorer_views/c.sparql",
    ]


def test_check_query_validation():
    ask = export.CheckQuery("ask", "ASK { ?s ?p ?o }")
    assert ask.validate({"boolean": True}) is None
    assert ask.validate({"boolean": False})
    assert ask.validate({"head": {}})

    select = export.CheckQuery("select", "SELECT ?s WHERE { ?s ?p ?o }")
    assert select.validate({"results": {"bindings": [{"s": {"value": "a"}}]}}) is None
    assert select.validate({"results": {"bindings": []}})
    count = {"results": {"bindings": [{"count": {"value": "0"}}]}}
    assert select.validate(count)
    count["results"]["bindings"][0]["count"]["value"] = "3"
    assert select.validate(count) is None


def test_move_geoparquet_to_postgis(tmp_path):
    engine = new_sqlalchemy_engine_from_env()

    # drop tables if they exist so we ensure we start fresh
    with engine.connect() as conn:
        conn.execute(text("DROP TABLE IF EXISTS geoconnex_features"))

    # convert the subset into one parquet file per sitemap with the
    # same columns as the parquet files harvested by nabu
    test_file = Path(__file__).parent / "testdata" / "geoconnex_features_subset.parquet"
    subset = gpd.read_parquet(test_file).rename(columns={"id": "@id"})
    for sitemap_id, features in subset.groupby("geoconnex_sitemap"):
        features.drop(columns=["geoconnex_sitemap", "bbox"]).to_parquet(
            tmp_path / f"{sitemap_id}.parquet"
        )

    move_geoparquet_to_postgis(ParquetConfig(harvested_parquet_directory=str(tmp_path)))

    with engine.connect() as conn:
        # row count check
        result = conn.execute(text("SELECT count(*) FROM geoconnex_features"))
        first_row = result.fetchone()
        assert first_row is not None, "Expected first row to contain info on the count"
        ROWS_IN_SUBSET = 5
        assert first_row[0] == ROWS_IN_SUBSET

        # SRID check
        srid_result = conn.execute(
            text("""
            SELECT ST_SRID(geometry)
            FROM geoconnex_features
            WHERE geometry IS NOT NULL
            LIMIT 1
        """)
        )
        srid = srid_result.scalar()
        assert srid is not None and srid != 0, (
            "Geometry column should have a valid SRID but none was found"
        )
        assert srid == 4326, f"Expected SRID to be 4326 but got {srid}"

        # index on id
        id_index = conn.execute(
            text("""
            SELECT indexname
            FROM pg_indexes
            WHERE tablename = 'geoconnex_features'
              AND indexdef ILIKE '%(id)%'
        """)
        ).fetchone()
        assert id_index is not None, "Expected an index on id column"

        # spatial index on geometry
        geom_index = conn.execute(
            text("""
            SELECT indexname
            FROM pg_indexes
            WHERE tablename = 'geoconnex_features'
              AND indexdef ILIKE '%geom%'
              AND indexdef ILIKE '%gist%'
        """)
        ).fetchone()
        assert geom_index is not None, "Expected a GiST index on geometry column"

        # trigram index for fuzzy searches on feature_name
        feature_name_index = conn.execute(
            text("""
            SELECT indexname
            FROM pg_indexes
            WHERE tablename = 'geoconnex_features'
              AND indexdef ILIKE '%feature_name gin_trgm_ops%'
              AND indexdef ILIKE '%gin%'
        """)
        ).fetchone()
        assert feature_name_index is not None, (
            "Expected a GIN trigram index on feature_name column"
        )

        cols_result = conn.execute(
            text("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_name = 'geoconnex_features'
            """)
        )
        columns = {row[0] for row in cols_result.fetchall()}

        expected_columns = {
            "geometry",
            "id",
            "geoconnex_sitemap",
            "feature_name",
            "feature_description",
        }

        for column in expected_columns:
            assert column in columns, f"Expected column {column} to be present"


def assert_geometry_column_is_generic_4326(conn):
    """
    The geometry column must accept any geometry type and only EPSG:4326.
    The SRID is checked on the rows and the check constraint rather than
    geometry_columns since PostGIS 3.5 reports 0 there for constraint based SRIDs
    """
    column_type = conn.execute(
        text("""
        SELECT type
        FROM geometry_columns
        WHERE f_table_name = 'geoconnex_features'
    """)
    ).scalar()
    assert column_type == "GEOMETRY"

    srids = {
        row[0]
        for row in conn.execute(
            text("SELECT DISTINCT ST_SRID(geometry) FROM geoconnex_features")
        )
    }
    assert srids == {4326}

    with pytest.raises(IntegrityError):
        with conn.begin_nested():
            conn.execute(
                text(
                    "INSERT INTO geoconnex_features (geometry) "
                    "VALUES (ST_SetSRID(ST_MakePoint(0, 0), 3857))"
                )
            )


def test_move_geoparquet_to_postgis_with_mixed_geometry_types(tmp_path):
    """
    The table's geometry column must accept every geometry type even when
    the first sitemap loaded only contains a single type like points
    """
    from shapely.geometry import Point, Polygon

    engine = new_sqlalchemy_engine_from_env()

    with engine.connect() as conn:
        conn.execute(text("DROP TABLE IF EXISTS geoconnex_features"))

    def write_sitemap(sitemap_id: str, geometries: list):
        gpd.GeoDataFrame(
            {
                "@id": [
                    f"https://geoconnex.us/{sitemap_id}/{i}"
                    for i in range(len(geometries))
                ],
                "feature_name": [f"{sitemap_id} {i}" for i in range(len(geometries))],
                "feature_description": ["test"] * len(geometries),
                "mainstem_uri": [None] * len(geometries),
            },
            geometry=geometries,
            crs="EPSG:4326",
        ).to_parquet(tmp_path / f"{sitemap_id}.parquet")

    # files are loaded in sorted order so the points sitemap creates the table
    write_sitemap("a_points", [Point(0, 0), Point(1, 1)])
    write_sitemap("b_polygons", [Polygon([(0, 0), (1, 0), (1, 1), (0, 0)])])

    move_geoparquet_to_postgis(ParquetConfig(harvested_parquet_directory=str(tmp_path)))

    with engine.connect() as conn:
        geometry_types = {
            row[0]
            for row in conn.execute(
                text("SELECT DISTINCT GeometryType(geometry) FROM geoconnex_features")
            )
        }
        assert geometry_types == {"POINT", "POLYGON"}

        assert_geometry_column_is_generic_4326(conn)


def test_move_geoparquet_to_postgis_skips_sitemaps_without_geometry(tmp_path):
    """
    A sitemap whose features have no geometry (like epa:hmw) must be skipped
    instead of creating the table without a usable geometry column
    """
    import pyarrow as pa
    import pyarrow.parquet as pq
    from shapely.geometry import Point

    engine = new_sqlalchemy_engine_from_env()

    with engine.connect() as conn:
        conn.execute(text("DROP TABLE IF EXISTS geoconnex_features"))

    # mirror the parquet nabu harvests for a sitemap without geometry: an entirely
    # null WKB column with geo metadata that has no crs or geometry types;
    # it sorts first so it would otherwise be the one to create the table
    pq.write_table(
        pa.table(
            {
                "@id": ["https://geoconnex.us/no_geometry/0"],
                "feature_name": ["no geometry"],
                "feature_description": ["test"],
                "geometry": pa.array([None], type=pa.binary()),
                "mainstem_uri": pa.array([None], type=pa.string()),
            },
            metadata={
                "geo": '{"columns":{"geometry":{"encoding":"WKB","geometry_types":[]}},'
                '"primary_column":"geometry","version":"1.1.0"}'
            },
        ),
        tmp_path / "c_no_geometry.parquet",
    )
    gpd.GeoDataFrame(
        {
            "@id": ["https://geoconnex.us/b_points/0"],
            "feature_name": ["point"],
            "feature_description": ["test"],
            "mainstem_uri": [None],
        },
        geometry=[Point(0, 0)],
        crs="EPSG:4326",
    ).to_parquet(tmp_path / "b_points.parquet")

    move_geoparquet_to_postgis(ParquetConfig(harvested_parquet_directory=str(tmp_path)))

    with engine.connect() as conn:
        sitemaps = {
            row[0]
            for row in conn.execute(
                text("SELECT DISTINCT geoconnex_sitemap FROM geoconnex_features")
            )
        }
        assert sitemaps == {"b_points"}

        assert_geometry_column_is_generic_4326(conn)


# the geoparquet metadata nabu writes for the structured parquet; it has no crs and
# no geometry types, and declares the bbox column as the covering
NABU_GEO_METADATA = (
    '{"columns":{"geometry":{"encoding":"WKB","geometry_types":[],'
    '"covering":{"bbox":{"xmin":["bbox","xmin"],"ymin":["bbox","ymin"],'
    '"xmax":["bbox","xmax"],"ymax":["bbox","ymax"]}}}},'
    '"primary_column":"geometry","version":"1.1.0"}'
)


def write_nabu_parquet(path: Path, ids: list[str], geometries: list) -> None:
    """Write a parquet file with the same schema and metadata as the structured file harvested by nabu"""
    import pyarrow as pa
    import pyarrow.parquet as pq
    import shapely

    bbox_names = ("xmin", "ymin", "xmax", "ymax")
    bbox_type = pa.struct([(name, pa.float64()) for name in bbox_names])
    pq.write_table(
        pa.table(
            {
                "@id": ids,
                "feature_name": [f"name {id}" for id in ids],
                "feature_description": ["test"] * len(ids),
                "geometry": pa.array(
                    [None if g is None else shapely.to_wkb(g) for g in geometries],
                    type=pa.binary(),
                ),
                "mainstem_uri": pa.array([None] * len(ids), type=pa.string()),
                "bbox": pa.array(
                    [
                        None
                        if g is None
                        else dict(
                            zip(bbox_names, shapely.bounds(g).tolist(), strict=True)
                        )
                        for g in geometries
                    ],
                    type=bbox_type,
                ),
            },
            schema=pa.schema(
                [
                    ("@id", pa.string()),
                    ("feature_name", pa.string()),
                    ("feature_description", pa.string()),
                    ("geometry", pa.binary()),
                    ("mainstem_uri", pa.string()),
                    ("bbox", bbox_type),
                ],
                metadata={"geo": NABU_GEO_METADATA},
            ),
        ),
        path,
        compression="zstd",
    )


def assert_bbox_matches_geometry(rows: dict[str, dict]) -> None:
    """The bbox covering of every row has to be the bounds of its geometry"""
    import shapely

    for row in rows.values():
        if row["geometry"] is None:
            # gpio writes a struct of nulls where nabu wrote a null struct
            assert not row["bbox"] or set(row["bbox"].values()) == {None}
        else:
            bounds = shapely.bounds(shapely.from_wkb(row["geometry"]))
            assert list(row["bbox"].values()) == pytest.approx(bounds.tolist())


def test_optimize_harvested_parquet_file(tmp_path):
    """
    Optimizing must wrap out of range longitudes (like the usgs:gnis points in the
    Aleutians), sort the rows spatially, and keep everything else nabu wrote as is,
    including the bbox covering
    """

    import pyarrow.parquet as pq
    import shapely
    from shapely.geometry import MultiPoint, Point

    harvested_parquet = tmp_path / "test.parquet"
    # alternate between two far apart areas so the sort has to move rows around
    ids = ["near_0", "far_0", "near_1", "far_1", "no_geometry", "too_far_west"]
    geometries = [
        Point(0, 0),
        Point(100, 60),
        Point(0.1, 0.1),
        MultiPoint([(181, 60), (100.1, 60.1)]),
        None,
        Point(-182.63438, 51.94777, 5),
    ]
    write_nabu_parquet(harvested_parquet, ids, geometries)
    original = pq.read_table(harvested_parquet)

    export.optimize_harvested_parquet_file(harvested_parquet, "test")

    optimized = pq.read_table(harvested_parquet)
    assert optimized.schema.remove_metadata().equals(original.schema.remove_metadata())
    geo = json.loads(pq.read_metadata(harvested_parquet).metadata[b"geo"])
    assert (
        geo["columns"]["geometry"]["covering"]
        == (json.loads(NABU_GEO_METADATA)["columns"]["geometry"]["covering"])
    )
    assert sorted(optimized.column("@id").to_pylist()) == sorted(ids)

    rows = {row["@id"]: row for row in optimized.to_pylist()}
    for id in ids:
        assert rows[id]["feature_name"] == f"name {id}"
    assert rows["no_geometry"]["geometry"] is None

    wrapped = shapely.from_wkb(rows["too_far_west"]["geometry"])
    assert wrapped.x == pytest.approx(177.36562)
    assert wrapped.y == pytest.approx(51.94777)
    assert wrapped.z == 5
    assert shapely.from_wkb(rows["far_1"]["geometry"]).equals(
        MultiPoint([(-179, 60), (100.1, 60.1)])
    )
    # the bbox of the wrapped rows was recomputed and the rest still match
    assert_bbox_matches_geometry(rows)
    assert rows["far_1"]["bbox"]["xmin"] == -179

    # spatially close features end up next to each other
    order = optimized.column("@id").to_pylist()
    assert abs(order.index("near_0") - order.index("near_1")) == 1
    # null geometries can't be placed on the curve so they go at the end
    assert order[-1] == "no_geometry"

    gdf = export.features_from_harvested_parquet(harvested_parquet, "test")
    minx, _, maxx, _ = gdf.total_bounds
    assert -180 <= minx and maxx <= 180


def test_optimize_harvested_parquet_file_keeps_the_bbox_column(tmp_path):
    """Without any wrapped longitudes the bbox column is carried through and sorted with its rows"""

    import pyarrow.parquet as pq
    from shapely.geometry import Point

    harvested_parquet = tmp_path / "test.parquet"
    ids = ["far", "near", "far_2", "near_2"]
    geometries = [Point(100, 60), Point(0, 0), Point(100.1, 60.1), Point(0.1, 0.1)]
    write_nabu_parquet(harvested_parquet, ids, geometries)

    export.optimize_harvested_parquet_file(harvested_parquet, "test")

    optimized = pq.read_table(harvested_parquet)
    assert optimized.column("@id").to_pylist() != ids
    assert_bbox_matches_geometry({row["@id"]: row for row in optimized.to_pylist()})
    geo = json.loads(pq.read_metadata(harvested_parquet).metadata[b"geo"])
    assert "bbox" in geo["columns"]["geometry"]["covering"]


def test_optimize_harvested_parquet_file_without_geometry(tmp_path):
    """A sitemap without any geometry (like epa:hmw) can still be optimized"""
    import pyarrow.parquet as pq

    harvested_parquet = tmp_path / "test.parquet"
    write_nabu_parquet(harvested_parquet, ["a", "b"], [None, None])
    original = pq.read_table(harvested_parquet)

    export.optimize_harvested_parquet_file(harvested_parquet, "test")

    optimized = pq.read_table(harvested_parquet)
    assert optimized.equals(original)


# DuckDB, which gpio writes with, does not make row groups smaller than its vector
# size so the row group tests need more rows than that
DUCKDB_VECTOR_SIZE = 2048


def row_group_sizes(path: Path) -> list[int]:
    import pyarrow.parquet as pq

    metadata = pq.read_metadata(path)
    return [metadata.row_group(i).num_rows for i in range(metadata.num_row_groups)]


def test_optimize_harvested_parquet_file_row_groups(tmp_path, monkeypatch):
    """Row groups are sized to the target number of compressed bytes"""
    from shapely.geometry import Point

    harvested_parquet = tmp_path / "test.parquet"
    num_rows = DUCKDB_VECTOR_SIZE * 3
    write_nabu_parquet(
        harvested_parquet,
        [str(i) for i in range(num_rows)],
        [Point(i % 360 - 180, i % 180 - 90) for i in range(num_rows)],
    )

    # target a third of the current file per row group
    file_size = harvested_parquet.stat().st_size
    monkeypatch.setattr(
        export, "HARVESTED_PARQUET_ROW_GROUP_TARGET_BYTES", file_size / 3
    )

    export.optimize_harvested_parquet_file(harvested_parquet, "test")

    assert row_group_sizes(harvested_parquet) == [DUCKDB_VECTOR_SIZE] * 3


def test_optimize_harvested_parquet_file_row_group_max_rows(tmp_path, monkeypatch):
    """Row groups never go over the row limit even when they are under the size target"""
    from shapely.geometry import Point

    harvested_parquet = tmp_path / "test.parquet"
    num_rows = DUCKDB_VECTOR_SIZE * 3
    write_nabu_parquet(
        harvested_parquet,
        [str(i) for i in range(num_rows)],
        [Point(i % 360 - 180, i % 180 - 90) for i in range(num_rows)],
    )

    monkeypatch.setattr(
        export, "HARVESTED_PARQUET_ROW_GROUP_MAX_ROWS", DUCKDB_VECTOR_SIZE
    )

    export.optimize_harvested_parquet_file(harvested_parquet, "test")

    assert row_group_sizes(harvested_parquet) == [DUCKDB_VECTOR_SIZE] * 3


class FakeS3:
    """Stands in for the S3 client so the export caching can be tested without uploads"""

    bucket = "test"

    def __init__(self):
        # remote path -> user metadata
        self.objects: dict[str, dict[str, str]] = {}
        self.uploads: list[str] = []
        self.client = self

    def user_metadata(self, remote_path: str, key: str) -> str | None:
        return self.objects.get(remote_path, {}).get(key)

    def fput_object(self, bucket, remote_path, file_path, metadata):
        self.objects[remote_path] = dict(metadata)
        self.uploads.append(remote_path)
        return FakeListedObject(remote_path, f"etag-{len(self.uploads)}")

    def load_stream(self, stream, remote_path, content_length, content_type, headers):
        self.objects[remote_path] = dict(headers)
        self.uploads.append(remote_path)


def test_optimize_harvested_parquet_skips_already_optimized(tmp_path, monkeypatch):
    """Only parquet which was harvested again since the last optimization is optimized and uploaded"""
    from shapely.geometry import Point

    fake_s3 = FakeS3()
    monkeypatch.setattr(export, "S3", lambda: fake_s3)
    monkeypatch.setattr(export, "HARVESTED_PARQUET_DIRECTORY", tmp_path)
    optimized_calls = []
    monkeypatch.setattr(
        export,
        "optimize_harvested_parquet_file",
        lambda path, sitemap_id: optimized_calls.append(sitemap_id),
    )
    for sitemap_id in ["a", "b"]:
        write_nabu_parquet(tmp_path / f"{sitemap_id}.parquet", ["1"], [Point(0, 0)])

    export.optimize_harvested_parquet(export.ExportCacheConfig())
    assert optimized_calls == ["a", "b"]
    hash_a = fake_s3.user_metadata(
        export.harvested_parquet_remote_path("a"),
        export.PARQUET_CONTENT_HASH_METADATA_KEY,
    )
    assert export.is_optimized(hash_a)
    # the optimized file matches what is now in s3 so the next pull keeps it
    assert export.etag_file(tmp_path / "a.parquet").read_text() == "etag-1"

    # a harvest of 'b' overwrites it in s3 which drops the metadata
    del fake_s3.objects[export.harvested_parquet_remote_path("b")]
    optimized_calls.clear()
    export.optimize_harvested_parquet(export.ExportCacheConfig())
    assert optimized_calls == ["b"]

    # bumping the version reoptimizes everything
    monkeypatch.setattr(export, "OPTIMIZED_PARQUET_VERSION", "2")
    optimized_calls.clear()
    export.optimize_harvested_parquet(export.ExportCacheConfig())
    assert optimized_calls == ["a", "b"]

    # the run config can force a rebuild of one or all sitemaps
    optimized_calls.clear()
    export.optimize_harvested_parquet(
        export.ExportCacheConfig(force_rebuild_sitemaps=["a"])
    )
    assert optimized_calls == ["a"]
    optimized_calls.clear()
    export.optimize_harvested_parquet(export.ExportCacheConfig(force_rebuild=True))
    assert optimized_calls == ["a", "b"]


def test_pmtiles_from_harvested_parquet_skips_unchanged(tmp_path, monkeypatch):
    """Pmtiles are only regenerated for parquet whose content hash changed"""
    from shapely.geometry import Point

    fake_s3 = FakeS3()
    monkeypatch.setattr(export, "S3", lambda: fake_s3)
    monkeypatch.setattr(export, "RUNNING_AS_TEST_OR_DEV", lambda: False)
    parquet_dir = tmp_path / "parquet"
    parquet_dir.mkdir()
    monkeypatch.setattr(export, "HARVESTED_PARQUET_DIRECTORY", parquet_dir)
    monkeypatch.setattr(export, "ASSETS_DIRECTORY", tmp_path / "assets")
    generated_calls = []

    def fake_generate(harvested_parquet, sitemap_id, pmtiles_dir, features_dir):
        generated_calls.append(sitemap_id)
        pmtiles_file = pmtiles_dir / f"{sitemap_id}.pmtiles"
        pmtiles_file.write_bytes(b"tiles")
        return pmtiles_file

    monkeypatch.setattr(export, "generate_pmtiles", fake_generate)
    for sitemap_id in ["a", "b"]:
        write_nabu_parquet(parquet_dir / f"{sitemap_id}.parquet", ["1"], [Point(0, 0)])
        fake_s3.objects[export.harvested_parquet_remote_path(sitemap_id)] = {
            export.PARQUET_CONTENT_HASH_METADATA_KEY: f"v1:{sitemap_id}-hash-1"
        }

    export.pmtiles_from_harvested_parquet(export.ExportCacheConfig())
    assert generated_calls == ["a", "b"]
    assert fake_s3.user_metadata(
        export.pmtiles_remote_path("a"), export.PMTILES_SOURCE_HASH_METADATA_KEY
    ) == export.pmtiles_source_hash("v1:a-hash-1")

    # nothing changed so nothing is regenerated
    generated_calls.clear()
    export.pmtiles_from_harvested_parquet(export.ExportCacheConfig())
    assert generated_calls == []

    # 'b' was reharvested and optimized with new content
    fake_s3.objects[export.harvested_parquet_remote_path("b")] = {
        export.PARQUET_CONTENT_HASH_METADATA_KEY: "v1:b-hash-2"
    }
    export.pmtiles_from_harvested_parquet(export.ExportCacheConfig())
    assert generated_calls == ["b"]

    # the run config can force a rebuild of one or all sitemaps
    generated_calls.clear()
    export.pmtiles_from_harvested_parquet(
        export.ExportCacheConfig(force_rebuild_sitemaps=["a"])
    )
    assert generated_calls == ["a"]
    generated_calls.clear()
    export.pmtiles_from_harvested_parquet(export.ExportCacheConfig(force_rebuild=True))
    assert generated_calls == ["a", "b"]


class FakeListedObject:
    def __init__(self, object_name: str, etag: str):
        self.object_name = object_name
        self.etag = etag


class FakeDownloadS3:
    """Stands in for the S3 client so the harvested parquet download cache can be tested"""

    bucket = "test"

    def __init__(self, etags: dict[str, str]):
        # sitemap id -> etag of its parquet in s3
        self.etags = etags
        self.downloads: list[str] = []
        self.client = self

    def list_objects(self, bucket, prefix, recursive):
        return [
            FakeListedObject(export.harvested_parquet_remote_path(id), f'"{etag}"')
            for id, etag in self.etags.items()
        ]

    def fget_object(self, bucket, remote_path, file_path):
        sitemap_id = Path(remote_path).stem
        self.downloads.append(sitemap_id)
        Path(file_path).write_text(f"contents {self.etags[sitemap_id]}")
        return FakeListedObject(remote_path, self.etags[sitemap_id])


def test_pull_harvested_parquet_only_downloads_changed_files(tmp_path, monkeypatch):
    fake_s3 = FakeDownloadS3({"a": "etag-a-1", "b": "etag-b-1"})
    monkeypatch.setattr(export, "S3", lambda: fake_s3)
    monkeypatch.setattr(export, "HARVESTED_PARQUET_DIRECTORY", tmp_path)

    export.pull_harvested_parquet()
    assert sorted(fake_s3.downloads) == ["a", "b"]
    assert export.etag_file(tmp_path / "a.parquet").read_text() == "etag-a-1"

    # nothing changed so nothing is downloaded
    fake_s3.downloads.clear()
    export.pull_harvested_parquet()
    assert fake_s3.downloads == []

    # 'b' was harvested again, 'a' was removed from the sitemap index, and a
    # partial download was left behind by an interrupted run
    fake_s3.etags = {"b": "etag-b-2"}
    (tmp_path / "b.parquet.etag-b-2.part.minio").write_text("partial")
    export.pull_harvested_parquet()
    assert fake_s3.downloads == ["b"]
    assert (tmp_path / "b.parquet").read_text() == "contents etag-b-2"
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "b.parquet",
        "b.parquet.etag",
    ]

    # a local file without its etag, e.g. one that failed part way through
    # being optimized, is downloaded again
    export.etag_file(tmp_path / "b.parquet").unlink()
    fake_s3.downloads.clear()
    export.pull_harvested_parquet()
    assert fake_s3.downloads == ["b"]


def test_nquads_for_all_sources_runs_sitemaps_concurrently(tmp_path, monkeypatch):
    """Every sitemap is converted even if one fails, and the failure is still raised"""
    import threading

    monkeypatch.setattr(export, "GEOCONNEX_GRAPH_DIRECTORY", tmp_path / "graph")
    monkeypatch.setattr(export, "harvested_sitemap_ids", lambda: ["a", "b", "c"])
    # every container waits until the others have started, which
    # only finishes if they all run at the same time
    all_started = threading.Barrier(3, timeout=10)

    class FakeNquadsContainer:
        def __init__(self, sitemap_id):
            self.sitemap_id = sitemap_id

        def run(self, output_file, config):
            all_started.wait()
            if self.sitemap_id == "b":
                raise Exception("nabu failed")
            output_file.write_text("nquads")

    monkeypatch.setattr(export, "NquadsContainer", FakeNquadsContainer)

    with pytest.raises(Exception, match=r"failed for 1 sitemaps: \['b'\]"):
        export.nquads_for_all_sources(
            export.NquadsGenerationConfig(concurrent_nquad_conversions=3)
        )
    assert sorted(p.name for p in (tmp_path / "graph").iterdir()) == [
        "a.nq.gz",
        "c.nq.gz",
    ]
