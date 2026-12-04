# pylint: disable=missing-module-docstring, missing-class-docstring, missing-function-docstring
import logging
import types
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest
import yaml

from dynamicio.config import IOConfig
from dynamicio.engines import EngineSetting
from dynamicio.errors import ColumnsDataTypeError, EngineResourceError, NoObjectsFoundError, ObjectNotFoundError, S3KeyNotFoundError
from tests import constants

pl = pytest.importorskip("polars")
pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
polars_files = pytest.importorskip("tests.test_engines.test_polars_files")
PolarsScans = pytest.importorskip("dynamicio.engines.polars.scans").PolarsScans
PolarsS3 = pytest.importorskip("dynamicio.engines.polars.s3").PolarsS3
Files, FilesIO, Pair = polars_files.Files, polars_files.FilesIO, polars_files.Pair


@pytest.fixture(autouse=True)
def default_engine():
    EngineSetting.reset()
    yield
    EngineSetting.reset()


class TestScanOfLocalFiles:
    @pytest.mark.unit
    @pytest.mark.parametrize("file_type, options", Files.CASES)
    def test_a_scan_collects_to_the_frame_of_a_read(self, tmp_path, file_type, options):
        # Given
        config = Files.config(tmp_path, file_type, options)
        Files.polars(config).write(Files.frame())

        # When
        scanned = Files.polars(config).scan()

        # Then
        assert isinstance(scanned, pl.LazyFrame)
        assert scanned.collect().equals(Files.polars(config).read())
        assert scanned.collect().schema == Files.frame().schema

    @pytest.mark.unit
    @pytest.mark.parametrize("file_type, options", Files.CASES)
    def test_a_scan_of_a_file_of_the_pandas_engine_collects_to_the_frame_of_the_model(self, tmp_path, file_type, options):
        # Given
        config = Files.config(tmp_path, file_type, options)
        Files.write_with_pandas(config)

        # When
        result = Files.polars(config).scan().collect()

        # Then
        assert result.equals(Files.frame())

    @pytest.mark.unit
    @pytest.mark.parametrize("file_type", ["parquet", "csv"])
    def test_a_scan_has_the_columns_of_the_schema_only(self, tmp_path, file_type):
        # Given
        config = Files.config(tmp_path, file_type)
        getattr(pd.DataFrame({"extra": [9], "b": ["x"], "a": [1]}), f"to_{file_type}")(tmp_path / f"data.{file_type}", index=False)

        # When
        scanned = Files.polars(config, Pair).scan()

        # Then: parquet gives the order of the schema, and CSV the order of the file, as the eager read and `usecols` on pandas
        expected = {"a": pl.Int64, "b": pl.String} if file_type == "parquet" else {"b": pl.String, "a": pl.Int64}
        assert scanned.collect_schema() == pl.Schema(expected)
        assert scanned.collect().equals(Files.polars(config, Pair).read())

    @pytest.mark.unit
    def test_a_filter_and_a_selection_reach_the_parquet_scan(self, tmp_path):
        # Given
        config = Files.config(tmp_path, "parquet")
        Files.polars(config, Pair).write(pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]}))

        # When
        plan = Files.polars(config, Pair).scan().filter(pl.col("a") > 1).select("b").explain()

        # Then
        scan_node = plan[plan.index("Parquet SCAN") :]
        assert "SELECTION" in scan_node and "PROJECT" in scan_node

    @pytest.mark.unit
    def test_the_cast_of_the_model_is_in_the_plan(self, tmp_path):
        # Given
        pq.write_table(pa.table({"a": pa.array([1, 2], pa.int32()), "b": ["x", None]}), tmp_path / "data.parquet")

        # When
        scanned = Files.polars(Files.config(tmp_path, "parquet"), Pair).scan()

        # Then
        assert scanned.collect_schema() == pl.Schema({"a": pl.Int64, "b": pl.String})
        assert scanned.collect().to_dicts() == [{"a": 1, "b": "x"}, {"a": 2, "b": None}]

    @pytest.mark.unit
    def test_a_failed_cast_raises_when_the_frame_is_collected(self, tmp_path):
        # Given
        pd.DataFrame({"a": ["one"], "b": ["x"]}).to_parquet(tmp_path / "data.parquet")
        scanned = Files.polars(Files.config(tmp_path, "parquet"), Pair).scan()

        # When / Then
        with pytest.raises(pl.exceptions.InvalidOperationError):
            scanned.collect()

    @pytest.mark.unit
    def test_a_scan_without_a_schema_column_raises_at_the_scan(self, tmp_path):
        # Given
        pd.DataFrame({"a": [1]}).to_parquet(tmp_path / "data.parquet")

        # When / Then
        with pytest.raises(ColumnsDataTypeError):
            Files.polars(Files.config(tmp_path, "parquet"), Pair).scan()

    @pytest.mark.unit
    def test_a_csv_scan_keeps_the_text_of_a_string_that_looks_like_a_number(self, tmp_path):
        # Given
        (tmp_path / "data.csv").write_text("a,b\n1,007\n2,NA\n")

        # When
        result = Files.polars(Files.config(tmp_path, "csv"), Pair).scan().collect()

        # Then
        assert result.to_dicts() == [{"a": 1, "b": "007"}, {"a": 2, "b": None}]

    @pytest.mark.unit
    def test_the_csv_read_options_reach_the_scan(self, tmp_path):
        # Given
        (tmp_path / "data.csv").write_text("a;b\n1;x\n2;MISSING\n")

        # When
        result = Files.polars(Files.config(tmp_path, "csv", {"sep": ";", "na_values": "MISSING"}), Pair).scan().collect()

        # Then
        assert result.to_dicts() == [{"a": 1, "b": "x"}, {"a": 2, "b": None}]

    @pytest.mark.unit
    def test_quote_none_reaches_the_scan(self, tmp_path):
        # Given
        (tmp_path / "data.csv").write_text('a,b\n1,"literal"\n')

        # When
        result = Files.polars(Files.config(tmp_path, "csv", {"quoting": 3}), Pair).scan().collect()

        # Then
        assert result.to_dicts() == [{"a": 1, "b": '"literal"'}]

    @pytest.mark.unit
    @pytest.mark.parametrize("options", [{"escapechar": "\\"}, {"doublequote": False}])
    def test_the_escape_options_that_polars_cannot_read_are_refused_before_a_scan(self, tmp_path, options):
        # Given
        (tmp_path / "data.csv").write_text("a,b\n1,x\n")

        # When / Then
        with pytest.raises(EngineResourceError, match="the polars engine reads"):
            Files.polars(Files.config(tmp_path, "csv", options), Pair).scan()

    @pytest.mark.unit
    def test_a_json_epoch_reads_as_a_utc_instant_in_a_scan(self, tmp_path):
        # Given
        (tmp_path / "data.json").write_text('[{"id": 1, "flag": true, "created_at": 1704067200000}]')
        annotations = {"id": int, "flag": bool, "created_at": polars_files.Annotated[pl.Datetime, "ns", "UTC"]}
        model = type("Epochs", (polars_files.DataModel,), {"__annotations__": annotations}, dataset="epochs")

        # When
        result = Files.polars(Files.config(tmp_path, "json", {"orient": "records"}), model).scan().collect()

        # Then
        assert result["created_at"].to_list() == [datetime(2024, 1, 1, tzinfo=timezone.utc)]


class TestScanOfLocalBatch:
    @pytest.mark.unit
    @pytest.mark.parametrize("file_type", ["parquet", "csv"])
    def test_the_files_scan_as_one_lazy_frame_in_sorted_order(self, tmp_path, file_type):
        # Given
        (tmp_path / "batch").mkdir()
        for name, rows in (("2", {"a": [3], "b": ["z"]}), ("1", {"a": [1, 2], "b": ["x", None]})):
            getattr(pd.DataFrame(rows), f"to_{file_type}")(tmp_path / "batch" / f"{name}.{file_type}", index=False)
        config = Files.config(tmp_path, file_type, source="local_batch", path_prefix=f"{tmp_path}/batch/")

        # When
        scanned = Files.polars(config, Pair).scan()

        # Then
        assert isinstance(scanned, pl.LazyFrame)
        assert scanned.collect().to_dicts() == [{"a": 1, "b": "x"}, {"a": 2, "b": None}, {"a": 3, "b": "z"}]
        assert scanned.collect().equals(Files.polars(config, Pair).read())

    @pytest.mark.unit
    def test_a_file_that_misses_a_column_has_nulls_in_it(self, tmp_path):
        # Given
        (tmp_path / "batch").mkdir()
        pd.DataFrame({"a": [2]}).to_parquet(tmp_path / "batch" / "1.parquet")
        pd.DataFrame({"a": [1], "b": ["x"]}).to_parquet(tmp_path / "batch" / "2.parquet")
        config = Files.config(tmp_path, "parquet", source="local_batch", path_prefix=f"{tmp_path}/batch/")

        # When
        result = Files.polars(config, Pair).scan().collect()

        # Then
        assert result.to_dicts() == [{"a": 2, "b": None}, {"a": 1, "b": "x"}]

    @pytest.mark.unit
    def test_json_files_scan_as_one_lazy_frame(self, tmp_path):
        # Given
        (tmp_path / "batch").mkdir()
        (tmp_path / "batch" / "1.json").write_text('[{"a": 1, "b": "x"}]')
        (tmp_path / "batch" / "2.json").write_text('[{"a": 2, "b": null}]')
        config = Files.config(tmp_path, "json", {"orient": "records"}, source="local_batch", path_prefix=f"{tmp_path}/batch/")

        # When
        result = Files.polars(config, Pair).scan().collect()

        # Then
        assert result.to_dicts() == [{"a": 1, "b": "x"}, {"a": 2, "b": None}]

    @pytest.mark.unit
    def test_a_prefix_without_files_returns_none_with_missing_ok(self, tmp_path):
        # Given
        (tmp_path / "batch").mkdir()
        config = Files.config(tmp_path, "csv", source="local_batch", path_prefix=f"{tmp_path}/batch/")

        # When / Then
        with pytest.raises(NoObjectsFoundError):
            Files.polars(config, Pair).scan()
        assert Files.polars(config, Pair, missing_ok=True).scan() is None


class TestScanOfMissingFiles:
    @pytest.mark.unit
    @pytest.mark.parametrize("file_type, options", Files.CASES)
    def test_a_missing_file_raises_file_not_found_at_the_scan(self, tmp_path, file_type, options):
        with pytest.raises(FileNotFoundError):
            Files.polars(Files.config(tmp_path, file_type, options)).scan()

    @pytest.mark.unit
    @pytest.mark.parametrize("file_type, options", Files.CASES)
    def test_a_missing_file_returns_none_with_missing_ok(self, tmp_path, file_type, options, caplog):
        # When
        with caplog.at_level(logging.WARNING):
            result = Files.polars(Files.config(tmp_path, file_type, options), missing_ok=True).scan()

        # Then
        assert result is None
        assert "does not exist and missing_ok is set" in caplog.text


class TestScanSteps:
    @pytest.mark.unit
    @pytest.mark.parametrize("flag", ["apply_schema_validations", "log_schema_metrics"])
    def test_a_scan_with_validations_or_metrics_logs_that_it_does_not_run_them(self, tmp_path, flag, caplog):
        # Given
        config = Files.config(tmp_path, "parquet")
        Files.polars(config, Pair).write(pl.DataFrame({"a": [1], "b": ["x"]}))

        # When
        with caplog.at_level(logging.WARNING):
            scanned = Files.polars(config, Pair, **{flag: True}).scan()

        # Then
        assert isinstance(scanned, pl.LazyFrame)
        assert "does not validate or log metrics" in caplog.text

    @pytest.mark.unit
    def test_a_scan_without_validations_or_metrics_logs_no_warning(self, tmp_path, caplog):
        # Given
        config = Files.config(tmp_path, "parquet")
        Files.polars(config, Pair).write(pl.DataFrame({"a": [1], "b": ["x"]}))

        # When
        with caplog.at_level(logging.WARNING):
            Files.polars(config, Pair).scan()

        # Then
        assert "does not validate" not in caplog.text

    @pytest.mark.unit
    def test_a_resource_that_is_not_a_file_is_not_scanned_yet(self, tmp_path):
        # Given
        definition = {"X": {"LOCAL": {"type": "postgres", "postgres": {"db_host": "h", "db_port": "5432", "db_name": "d", "db_user": "u", "db_password": "p"}}}}
        (tmp_path / "pg.yaml").write_text(yaml.safe_dump(definition))
        config = IOConfig(str(tmp_path / "pg.yaml"), env_identifier="LOCAL", dynamic_vars=FilesIO).get(source_key="X")

        # When / Then
        with pytest.raises(NotImplementedError, match="does not scan postgres resources yet"):
            Files.polars(config, Pair, sql_query="select 1").scan()

    @pytest.mark.unit
    def test_an_option_that_changes_after_the_build_is_refused_at_a_scan(self, tmp_path):
        # Given
        io = Files.polars(Files.config(tmp_path, "csv"), Pair)
        io.options["dtype"] = {"a": str}

        # When / Then
        with pytest.raises(EngineResourceError, match="no csv option dtype"):
            io.scan()


class TestWidestType:
    @pytest.mark.unit
    @pytest.mark.parametrize(
        "dtypes, expected",
        [
            ([pl.Int32, pl.Int64], pl.Int64),
            ([pl.Int8, pl.UInt8], pl.Int16),
            ([pl.Int32, pl.Float32], pl.Float64),
            ([pl.Float32, pl.Float64], pl.Float64),
            ([pl.Null, pl.String], pl.String),
            ([pl.Null, pl.Null], pl.Null),
            ([pl.Categorical(), pl.String], pl.String),
            ([pl.Categorical(), pl.Categorical()], pl.Categorical()),
            ([pl.Datetime("us"), pl.Datetime("ns")], pl.Datetime("ns")),
            ([pl.Datetime("ms", "UTC"), pl.Datetime("us", "UTC")], pl.Datetime("us", "UTC")),
            ([pl.Boolean, pl.Null, pl.Boolean], pl.Boolean),
            ([pl.Duration("ms"), pl.Duration("ns")], pl.Duration("ns")),
            ([pl.Duration("us"), pl.Null, pl.Duration("ms")], pl.Duration("us")),
            ([pl.List(pl.Null), pl.List(pl.String)], pl.List(pl.String)),
            ([pl.List(pl.Int32), pl.List(pl.Int64)], pl.List(pl.Int64)),
            ([pl.Null, pl.List(pl.String)], pl.List(pl.String)),
        ],
    )
    def test_the_footer_types_give_the_type_of_pd_concat(self, dtypes, expected):
        assert PolarsScans.widest(types.SimpleNamespace(name="x"), "c", dtypes) == expected

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "dtypes",
        [
            [pl.String, pl.Int64],
            [pl.Int64, pl.UInt64],
            [pl.Boolean, pl.Int64],
            [pl.Datetime("us", "UTC"), pl.Datetime("us")],
            [pl.Datetime("us"), pl.Date],
            [pl.Duration("us"), pl.Int64],
            [pl.List(pl.String), pl.List(pl.Int64)],
            [pl.List(pl.String), pl.String],
        ],
    )
    def test_types_that_do_not_upcast_raise_a_columns_data_type_error(self, dtypes, caplog):
        # When
        with pytest.raises(ColumnsDataTypeError):
            PolarsScans.widest(types.SimpleNamespace(name="x"), "c", dtypes)

        # Then
        assert "for the column 'c', which do not upcast to one type" in caplog.text


class TestScanObjects:
    """``scan_objects`` over local parquet files. The S3 arguments are empty, so the code of a prefix scan reads local paths."""

    @staticmethod
    def write(tmp_path, tables):
        paths = []
        for number, table in enumerate(tables):
            path = tmp_path / f"{number}.parquet"
            pq.write_table(table, path)
            paths.append(str(path))
        return paths

    @staticmethod
    def pandas_concat(paths):
        return pd.concat([frame for frame in (pd.read_parquet(path) for path in paths) if len(frame)], ignore_index=True)

    @pytest.fixture(autouse=True)
    def local_arguments(self, monkeypatch):
        monkeypatch.setattr(PolarsS3, "arguments", classmethod(lambda cls, bucket: {}))
        monkeypatch.setattr(PolarsS3, "footer", classmethod(lambda cls, path: PolarsS3.footer_of(pq.ParquetFile(path))))

    @pytest.mark.unit
    def test_an_empty_object_with_another_type_is_left_out_as_pd_concat_does(self, tmp_path):
        # Given
        paths = self.write(
            tmp_path,
            [pa.table({"a": pa.array([], pa.string()), "b": pa.array([], pa.string())}), pa.table({"a": pa.array([1, 2], pa.int64()), "b": ["x", "y"]})],
        )

        # When
        result = PolarsScans.scan_objects(types.SimpleNamespace(name="x"), "b", paths, "here", {"columns": ["a", "b"]}).collect()

        # Then
        assert result.schema == pl.Schema({"a": pl.Int64, "b": pl.String})
        assert result.to_dicts() == [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}]
        assert result.to_pandas().equals(self.pandas_concat(paths))

    @pytest.mark.unit
    def test_each_footer_is_read_once(self, tmp_path, monkeypatch):
        # Given
        paths = self.write(tmp_path, [pa.table({"a": pa.array([], pa.string())}), pa.table({"a": pa.array([1, 2], pa.int64())})])
        read = []
        monkeypatch.setattr(PolarsS3, "footer", classmethod(lambda cls, path: read.append(path) or PolarsS3.footer_of(pq.ParquetFile(path))))

        # When
        result = PolarsScans.scan_objects(types.SimpleNamespace(name="x"), "b", paths, "here", {"columns": ["a"]}).collect()

        # Then
        assert read == paths
        assert result["a"].to_list() == [1, 2]

    @pytest.mark.unit
    def test_the_footer_schema_is_the_schema_of_a_polars_scan(self, tmp_path):
        # Given
        table = pa.table(
            {
                "i8": pa.array([1], pa.int8()),
                "u64": pa.array([1], pa.uint64()),
                "f32": pa.array([1.5], pa.float32()),
                "s": pa.array(["x"], pa.string()),
                "ls": pa.array(["x"], pa.large_string()),
                "cat": pa.array(["x"]).dictionary_encode(),
                "null": pa.array([None], pa.null()),
                "at": pa.array([1], pa.timestamp("ns", "UTC")),
                "took": pa.array([1], pa.duration("us")),
                "day": pa.array([1], pa.date32()),
                "items": pa.array([[1]], pa.list_(pa.int64())),
                "empty_items": pa.array([[]], pa.list_(pa.null())),
                "struct": pa.array([{"k": 1}]),
                "flag": pa.array([True]),
                "price": pa.array([1], pa.decimal128(10, 2)),
            }
        )
        path = self.write(tmp_path, [table])[0]

        # When
        schema, rows = PolarsS3.footer_of(pq.ParquetFile(path))

        # Then
        assert schema == pl.scan_parquet(path).collect_schema()
        assert rows == 1

    @pytest.mark.unit
    @pytest.mark.parametrize("columns", ["a", None])
    def test_a_columns_option_that_is_not_a_list_gives_the_schema_columns_as_a_file_scan_does(self, tmp_path, columns):
        # Given
        paths = self.write(tmp_path, [pa.table({"a": [1], "b": ["x"], "c": [True]}), pa.table({"a": [2], "b": ["y"], "c": [False]})])
        io = types.SimpleNamespace(name="x", schema=types.SimpleNamespace(column_names=["a", "b"]))

        # When
        result = PolarsScans.scan_objects(io, "b", paths, "here", {"columns": columns}).collect()

        # Then
        assert result.to_dicts() == [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}]
        assert result.equals(pl.concat([PolarsScans.scan_file("parquet", path, io, {"columns": columns}) for path in paths]).collect())

    @pytest.mark.unit
    def test_an_empty_columns_list_gives_the_model_columns(self, tmp_path):
        # Given
        paths = self.write(tmp_path, [pa.table({"a": [1], "b": ["x"], "c": [True]})])
        io = types.SimpleNamespace(name="x", schema=types.SimpleNamespace(column_names=["a", "b"]))

        # When
        result = PolarsScans.scan_objects(io, "b", paths, "here", {"columns": []}).collect()

        # Then
        assert result.to_dicts() == [{"a": 1, "b": "x"}]

    @pytest.mark.unit
    def test_empty_objects_only_keep_the_type_error(self, tmp_path, caplog):
        # Given
        paths = self.write(tmp_path, [pa.table({"a": pa.array([], pa.string())}), pa.table({"a": pa.array([], pa.int64())})])

        # When / Then
        with pytest.raises(ColumnsDataTypeError):
            PolarsScans.scan_objects(types.SimpleNamespace(name="x"), "b", paths, "here", {"columns": ["a"]})
        assert "which do not upcast to one type" in caplog.text

    @pytest.mark.unit
    def test_a_non_empty_object_with_another_type_still_raises(self, tmp_path):
        # Given
        paths = self.write(tmp_path, [pa.table({"a": pa.array([], pa.int64())}), pa.table({"a": ["x"]}), pa.table({"a": pa.array([1], pa.int64())})])

        # When / Then
        with pytest.raises(ColumnsDataTypeError):
            PolarsScans.scan_objects(types.SimpleNamespace(name="x"), "b", paths, "here", {"columns": ["a"]})

    @pytest.mark.unit
    def test_an_empty_object_that_upcasts_still_counts(self, tmp_path):
        # Given
        paths = self.write(tmp_path, [pa.table({"a": pa.array([], pa.float64())}), pa.table({"a": pa.array([1], pa.int64())})])

        # When
        result = PolarsScans.scan_objects(types.SimpleNamespace(name="x"), "b", paths, "here", {"columns": ["a"]}).collect()

        # Then
        assert result.schema == pl.Schema({"a": pl.Float64})
        assert result["a"].to_list() == [1.0]

    @pytest.mark.unit
    def test_durations_of_several_units_read_in_the_finest_unit_in_the_listing_order(self, tmp_path):
        # Given
        units = ["ms", "ms", "ns", "us", "ms"]
        paths = self.write(
            tmp_path,
            [pa.table({"n": [number], "d": pa.array([timedelta(milliseconds=number + 1)], pa.duration(unit))}) for number, unit in enumerate(units)],
        )

        # When
        result = PolarsScans.scan_objects(types.SimpleNamespace(name="x"), "b", paths, "here", {"columns": ["n", "d"]}).collect()

        # Then
        assert result.schema == pl.Schema({"n": pl.Int64, "d": pl.Duration("ns")})
        assert result["n"].to_list() == [0, 1, 2, 3, 4]
        assert result["d"].to_list() == [timedelta(milliseconds=number + 1) for number in range(5)]
        assert result.to_pandas().equals(self.pandas_concat(paths))

    @pytest.mark.unit
    def test_a_filter_and_a_selection_reach_each_scan_of_the_duration_units(self, tmp_path):
        # Given
        paths = self.write(
            tmp_path,
            [pa.table({"n": [1, 2], "d": pa.array([timedelta(1), timedelta(2)], pa.duration("ms"))}), pa.table({"n": [3], "d": pa.array([timedelta(3)], pa.duration("ns"))})],
        )

        # When
        result = PolarsScans.scan_objects(types.SimpleNamespace(name="x"), "b", paths, "here", {"columns": ["n", "d"]}).filter(pl.col("n") > 1).select("d").collect()

        # Then
        assert result["d"].to_list() == [timedelta(2), timedelta(3)]

    @pytest.mark.unit
    def test_an_object_that_lacks_a_duration_column_gets_nulls_of_the_finest_unit(self, tmp_path):
        # Given
        paths = self.write(
            tmp_path, [pa.table({"n": [1], "d": pa.array([timedelta(1)], pa.duration("ms"))}), pa.table({"n": [2]}), pa.table({"n": [3], "d": pa.array([None], pa.null())})]
        )

        # When
        result = PolarsScans.scan_objects(types.SimpleNamespace(name="x"), "b", paths, "here", {"columns": ["n", "d"]}).collect()

        # Then
        assert result.schema == pl.Schema({"n": pl.Int64, "d": pl.Duration("ms")})
        assert result["d"].to_list() == [timedelta(1), None, None]


class Sessions:
    @staticmethod
    def patch(monkeypatch, credentials, region="eu-west-1", endpoint="https://s3.eu-west-1.amazonaws.com", head_bucket=None):
        """Patch the shared boto3 session and client. ``head_bucket`` answers ``HeadBucket``, by default with the region of the client."""
        session = types.SimpleNamespace(get_credentials=lambda: credentials)
        head_bucket = head_bucket or (lambda Bucket: {"ResponseMetadata": {"HTTPHeaders": {"x-amz-bucket-region": region}}})
        client = types.SimpleNamespace(meta=types.SimpleNamespace(region_name=region, endpoint_url=endpoint), head_bucket=head_bucket)
        # A new cache of the bucket regions for each test, which the monkeypatch removes after the test
        monkeypatch.setattr(PolarsS3, "_bucket_regions", {})
        monkeypatch.setattr("dynamicio.mixins.with_s3._shared_boto3_session", lambda: session)
        monkeypatch.setattr("dynamicio.mixins.with_s3._shared_s3_client", lambda: client)

    @staticmethod
    def credentials(token=None, expiry=None):
        frozen = types.SimpleNamespace(access_key="AK", secret_key="SK", token=token)
        credentials = types.SimpleNamespace(get_frozen_credentials=lambda: frozen)
        if expiry:
            credentials._expiry_time = expiry  # pylint: disable=protected-access
        return credentials


class TestPrefixReadOfJson:
    """A JSON object under an S3 prefix comes to the reader without its key, so it reads plain or with the ``compression`` option."""

    @pytest.mark.unit
    @pytest.mark.parametrize("compression", [None, "bz2"])
    @pytest.mark.parametrize("orient", [None, "records"], ids=["default orient", "orient records"])
    def test_the_json_objects_of_a_prefix_read_as_one_frame(self, moto_s3_bucket, tmp_path, compression, orient):
        # Given
        for name, rows in (("1", {"a": [1, 2], "b": ["x", None]}), ("2", {"a": [3], "b": ["z"]})):
            pd.DataFrame(rows).to_json(tmp_path / f"{name}.json", orient="records", compression=compression)
            moto_s3_bucket.put_object(Bucket=constants.MOCK_BUCKET, Key=f"data/{name}.json", Body=(tmp_path / f"{name}.json").read_bytes())
        options = {**({"orient": orient} if orient else {}), **({"compression": compression} if compression else {})}
        config = Files.config(tmp_path, "json", options, "s3_path_prefix", bucket=constants.MOCK_BUCKET, path_prefix="data/")

        # When
        result = Files.polars(config, Pair).read()

        # Then
        assert result.to_dicts() == [{"a": 1, "b": "x"}, {"a": 2, "b": None}, {"a": 3, "b": "z"}]

    @pytest.mark.unit
    def test_a_dynamic_file_path_without_the_double_star_is_refused(self, tmp_path):
        # Given
        config = Files.config(tmp_path, "parquet", source="s3_path_prefix", bucket=constants.MOCK_BUCKET, dynamic_file_path="data/{run}.parquet")

        # When / Then
        with pytest.raises(EngineResourceError, match="the dynamic_file_path 'data/{run}.parquet' of .* has no '/\\*\\*/'"):
            Files.polars(config, Pair, run="a")


class TestS3Credentials:
    @pytest.mark.unit
    def test_the_credentials_of_the_boto3_session_reach_polars(self, monkeypatch):
        # Given
        Sessions.patch(monkeypatch, Sessions.credentials())

        # When / Then
        assert PolarsS3.credentials() == ({"aws_access_key_id": "AK", "aws_secret_access_key": "SK"}, None)

    @pytest.mark.unit
    def test_a_session_token_and_an_expiry_reach_polars(self, monkeypatch):
        # Given
        expiry = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1)
        Sessions.patch(monkeypatch, Sessions.credentials(token="T", expiry=expiry))

        # When
        values, expires = PolarsS3.credentials()

        # Then
        assert values["aws_session_token"] == "T"
        assert expires == int(expiry.timestamp())

    @pytest.mark.unit
    def test_a_session_without_credentials_raises_the_error_of_botocore(self, monkeypatch):
        # Given
        from botocore.exceptions import NoCredentialsError  # pylint: disable=import-outside-toplevel

        Sessions.patch(monkeypatch, None)

        # When / Then
        with pytest.raises(NoCredentialsError):
            PolarsS3.credentials()

    @pytest.mark.unit
    @pytest.mark.parametrize("endpoint", ["https://s3.eu-west-1.amazonaws.com", "https://s3.amazonaws.com"])
    def test_an_aws_endpoint_is_left_to_polars(self, monkeypatch, endpoint):
        # Given
        Sessions.patch(monkeypatch, Sessions.credentials(), endpoint=endpoint)

        # When
        arguments = PolarsS3.arguments("b")

        # Then
        assert arguments["storage_options"] == {"aws_region": "eu-west-1"}
        assert arguments["credential_provider"] is PolarsS3.credentials

    @pytest.mark.unit
    @pytest.mark.parametrize("endpoint, allow_http", [("http://localhost:4566", True), ("https://minio.example.org", False)])
    def test_another_endpoint_of_the_boto3_client_reaches_polars(self, monkeypatch, endpoint, allow_http):
        # Given
        Sessions.patch(monkeypatch, Sessions.credentials(), region="", endpoint=endpoint)

        # When
        options = PolarsS3.arguments("b")["storage_options"]

        # Then
        assert options["aws_endpoint_url"] == endpoint
        assert ("aws_allow_http" in options) is allow_http
        assert "aws_region" not in options

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "endpoint",
        [
            "https://bucket.vpce-0a1b2c3d-e4f5g6h7.s3.eu-west-1.vpce.amazonaws.com",
            "https://s3-fips.us-east-1.amazonaws.com",
            "https://s3.dualstack.eu-west-1.amazonaws.com",
        ],
    )
    def test_a_private_fips_or_dual_stack_aws_endpoint_reaches_polars(self, monkeypatch, endpoint):
        # Given
        Sessions.patch(monkeypatch, Sessions.credentials(), endpoint=endpoint)

        # When
        options = PolarsS3.arguments("b")["storage_options"]

        # Then
        assert options == {"aws_region": "eu-west-1", "aws_endpoint_url": endpoint}


class TestBucketRegion:
    @staticmethod
    def redirect(region):
        """A ``HeadBucket`` of a bucket in another region: S3 answers 301 with the region of the bucket in a header."""
        from botocore.exceptions import ClientError  # pylint: disable=import-outside-toplevel

        def head_bucket(Bucket):  # pylint: disable=invalid-name, unused-argument
            raise ClientError({"Error": {"Code": "301"}, "ResponseMetadata": {"HTTPStatusCode": 301, "HTTPHeaders": {"x-amz-bucket-region": region}}}, "HeadBucket")

        return head_bucket

    @pytest.mark.unit
    def test_a_bucket_in_another_region_gives_its_region_to_polars(self, monkeypatch):
        # Given
        Sessions.patch(monkeypatch, Sessions.credentials(), head_bucket=self.redirect("us-east-1"))

        # When
        options = PolarsS3.arguments("b")["storage_options"]

        # Then
        assert options == {"aws_region": "us-east-1"}

    @pytest.mark.unit
    def test_a_bucket_without_a_region_header_takes_the_region_of_the_client(self, monkeypatch):
        # Given
        Sessions.patch(monkeypatch, Sessions.credentials(), head_bucket=lambda Bucket: {"ResponseMetadata": {"HTTPHeaders": {}}})

        # When
        options = PolarsS3.arguments("b")["storage_options"]

        # Then
        assert options == {"aws_region": "eu-west-1"}

    @pytest.mark.unit
    def test_the_region_of_a_bucket_is_asked_once(self, monkeypatch):
        # Given
        calls = []
        answer = {"ResponseMetadata": {"HTTPHeaders": {"x-amz-bucket-region": "eu-west-2"}}}
        Sessions.patch(monkeypatch, Sessions.credentials(), head_bucket=lambda Bucket: calls.append(Bucket) or answer)

        # When
        regions = [PolarsS3.arguments(bucket)["storage_options"]["aws_region"] for bucket in ("b", "b", "c")]

        # Then
        assert regions == ["eu-west-2"] * 3
        assert calls == ["b", "c"]

    @pytest.mark.unit
    def test_a_response_without_the_region_is_asked_again(self, monkeypatch):
        # Given: a first HeadBucket without the region header, for example a throttled request
        answers = [{"ResponseMetadata": {"HTTPHeaders": {}}}, {"ResponseMetadata": {"HTTPHeaders": {"x-amz-bucket-region": "us-east-1"}}}]
        calls = []
        Sessions.patch(monkeypatch, Sessions.credentials(), head_bucket=lambda Bucket: calls.append(Bucket) or answers[len(calls) - 1])

        # When
        regions = [PolarsS3.arguments("b")["storage_options"]["aws_region"] for _ in range(3)]

        # Then
        assert regions == ["eu-west-1", "us-east-1", "us-east-1"]
        assert calls == ["b", "b"]

    @pytest.mark.unit
    def test_another_endpoint_does_not_ask_the_region_of_the_bucket(self, monkeypatch):
        # Given
        Sessions.patch(monkeypatch, Sessions.credentials(), endpoint="http://localhost:4566", head_bucket=self.redirect("us-east-1"))

        # When
        options = PolarsS3.arguments("b")["storage_options"]

        # Then
        assert options["aws_region"] == "eu-west-1"


class TestPrefixOptions:
    @pytest.mark.unit
    @pytest.mark.parametrize("option", [{"no_disk_space": True}, {"partition_cols": ["a"]}, {"mode": "overwrite"}, {"allow_delete": True}])
    def test_the_options_of_a_prefix_are_accepted_on_a_prefix(self, tmp_path, option):
        # Given
        definition = {"X": {"LOCAL": {"type": "s3_path_prefix", "s3": {"bucket": "b", "path_prefix": "p/", "file_type": "parquet"}, "options": option}}}
        (tmp_path / "prefix.yaml").write_text(yaml.safe_dump(definition))
        config = IOConfig(str(tmp_path / "prefix.yaml"), env_identifier="LOCAL", dynamic_vars=FilesIO).get(source_key="X")

        # When / Then
        Files.polars(config, Pair)

    @pytest.mark.unit
    def test_the_options_of_a_prefix_are_refused_on_a_file(self, tmp_path):
        with pytest.raises(EngineResourceError, match="no parquet option no_disk_space"):
            Files.polars(Files.config(tmp_path, "parquet", {"no_disk_space": True}), Pair)

    @pytest.mark.unit
    def test_an_hdf_prefix_is_refused_when_the_resource_is_built(self, tmp_path):
        # Given
        definition = {"X": {"LOCAL": {"type": "s3_path_prefix", "s3": {"bucket": "b", "path_prefix": "p/", "file_type": "hdf"}}}}
        (tmp_path / "prefix.yaml").write_text(yaml.safe_dump(definition))
        config = IOConfig(str(tmp_path / "prefix.yaml"), env_identifier="LOCAL", dynamic_vars=FilesIO).get(source_key="X")

        # When / Then
        with pytest.raises(EngineResourceError, match="not hdf files"):
            Files.polars(config, Pair)


class TestCheckKey:
    @pytest.mark.unit
    @pytest.mark.parametrize("file_type", ["parquet", "csv"])
    def test_an_empty_object_passes_the_check(self, moto_s3_bucket, file_type):
        # Given an object without a first byte to get
        moto_s3_bucket.put_object(Bucket=constants.MOCK_BUCKET, Key="empty", Body=b"")

        # When / Then
        assert PolarsS3.check_key(constants.MOCK_BUCKET, "empty", file_type) is None

    @pytest.mark.unit
    @pytest.mark.usefixtures("moto_s3_bucket")
    @pytest.mark.parametrize("file_type, error", [("parquet", S3KeyNotFoundError), ("csv", ObjectNotFoundError)])
    def test_a_missing_key_raises_the_error_of_the_pandas_engine(self, file_type, error):
        # When / Then
        with pytest.raises(error):
            PolarsS3.check_key(constants.MOCK_BUCKET, "missing", file_type)
