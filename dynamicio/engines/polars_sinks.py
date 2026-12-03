"""The lazy writes of the polars engine: ``sink()`` of a ``LazyFrame`` to a ``local``, an ``s3_file`` or an ``s3_path_prefix`` resource.

A sink runs the write, the validations and the metrics of the model in one ``pl.collect_all``. The caller still sees the order of ``write()``
(select the columns, cast, validate, then compute the metrics):

- The write goes to a temporary file first. The destination changes only after the validations pass, so a failed validation leaves the old file.
- The metrics are logged only after the validations pass, as ``write()`` logs them.

A parquet file on a ``local`` or ``s3_file`` resource streams: polars writes the rows to a temporary file, and pyarrow then copies its row groups to a
file with the arrow types, the pandas metadata and the write options of ``write()``. The file then gives the same frame to the pandas engine. A CSV or
JSON file and an ``s3_path_prefix`` resource collect the frame and go to the writer of ``write()``, so the bytes and the objects are the same.
"""

import base64
import os
import stat
import tempfile
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, MutableMapping, Optional, Tuple

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from dynamicio.engines.engine import Engine
from dynamicio.engines.polars_checks import PolarsChecks
from dynamicio.engines.polars_files import PolarsFiles
from dynamicio.engines.polars_parquet import PolarsParquet
from dynamicio.mixins.utils import get_file_type_value

if TYPE_CHECKING:  # pragma: no cover
    from dynamicio.core import DynamicDataIO
    from dynamicio.engines.polars_engine import PolarsEngine


class PolarsSinks:
    """The ``sink()`` of the file resources that the polars engine writes."""

    SOURCES = ("local", "s3_file", "s3_path_prefix")
    # The row group size of `pyarrow.parquet.write_table` when the resource sets none, and its largest row group size
    ROW_GROUP_ROWS = 1024 * 1024
    MAX_ROW_GROUP_ROWS = 64 * 1024 * 1024
    # The temporary file is read once, on the same host, so a fast codec is enough
    STAGE_COMPRESSION = "lz4"
    # The write options that `write_once` passes to `sink_parquet`
    ONE_PASS_OPTIONS = {"compression", "row_group_size", "coerce_timestamps", "allow_truncated_timestamps", "use_deprecated_int96_timestamps"}
    # The `compression` names of `write()` (case-insensitive in pyarrow) that `sink_parquet` writes with the same codec. Other values, for example
    # `lz4` or a codec for each column, go to the staged rewrite, which writes with pyarrow
    ONE_PASS_CODECS = {None: "uncompressed", "none": "uncompressed", "uncompressed": "uncompressed", "snappy": "snappy", "gzip": "gzip", "brotli": "brotli", "zstd": "zstd"}
    STAGE_PREFIX = ".dynamicio-sink-"

    @classmethod
    def sink(cls, engine: "PolarsEngine", io: "DynamicDataIO", frame: Any) -> None:
        """Write a frame, or the parts of a frame, with the casts, the validations and the metrics of the model in one ``collect_all``.

        A list or a tuple of frames is the parts of one frame, in their order. Each part gets the schema columns and the casts of the model, and the
        sink then concatenates them. The parts can thus have other types of a column, for example ``Int32`` and ``Int64``, or a column of nulls only.
        The pandas metadata of the file comes from the model, so it has the types of the model and a ``RangeIndex`` of all the rows.

        A local parquet sink writes in a temporary directory ``.dynamicio-sink-*`` beside the destination, and deletes it at the end. A process that
        stops without a cleanup, for example after ``SIGKILL``, leaves the directory, and it can hold a file as large as the output.

        Raises:
            ColumnsDataTypeError: A schema column is not in a part, or a cast in the plan failed when the sink collected it.
            SchemaValidationError: A validation failed. The destination does not change.
            ValueError: The S3 key of a parquet file ends in ``/``, as on ``write()``, or a list of parts is empty.
        """
        parts = cls.cast_parts(engine, io, frame)
        lazy = cls.combined(parts)
        source, section = Engine.source_of(io), PolarsFiles.section_of(io)
        options = dict(io.options)
        if get_file_type_value(section.file_type) != "parquet" or source == "s3_path_prefix":
            collected = cls.collect(engine, io, lazy, [lazy])
            PolarsFiles.write(io, collected[0])
            return
        cls.sink_parquet(engine, io, lazy, options, parts)

    @classmethod
    def cast_parts(cls, engine: "PolarsEngine", io: "DynamicDataIO", frame: Any) -> List[pl.LazyFrame]:
        """The parts of a frame, or the frame as one part, each with the schema columns and the casts of the model. The parts have the column order of the first part."""
        parts = list(frame) if isinstance(frame, (list, tuple)) else [frame]
        if not parts:
            raise ValueError(f"sink() of {io.name!r} got no parts")
        cast = [engine.cast(io, engine.schema_columns(io, part.lazy())) for part in parts]
        # A vertical concat needs the columns in the same positions, and each part keeps the column order of its input
        order = cast[0].collect_schema().names()
        return [cast[0], *(part.select(order) for part in cast[1:])]

    @staticmethod
    def combined(parts: List[pl.LazyFrame]) -> pl.LazyFrame:
        """The concatenation of the parts of a frame."""
        return parts[0] if len(parts) == 1 else pl.concat(parts, how="vertical")

    @classmethod
    def sink_parquet(cls, engine: "PolarsEngine", io: "DynamicDataIO", lazy: pl.LazyFrame, options: MutableMapping[str, Any], parts: List[pl.LazyFrame]) -> None:
        """Sink a parquet file of a ``local`` or ``s3_file`` resource to a temporary file, then move it into place or upload it."""
        source, target = Engine.source_of(io), PolarsFiles.target_of(io, options)
        # A local file is moved into place, so its temporary file is in the same directory, on the same file system
        directory = os.path.dirname(os.path.abspath(target)) if source == "local" else None
        with tempfile.TemporaryDirectory(prefix=cls.STAGE_PREFIX, dir=directory) as stage:
            staged, final = os.path.join(stage, "staged.parquet"), os.path.join(stage, "final.parquet")
            schema, height = cls.checked_schema(engine, io, lazy, options, parts)
            if cls.one_pass(schema, height, options):
                cls.write_once(lazy, final, schema, options)
            else:
                cls.stage(lazy, staged)
                cls.rewrite(staged, final, schema, options)
            if source == "local":
                cls.keep_mode(final, target)
                os.replace(final, target)
                return
            PolarsFiles.upload(final, PolarsFiles.section_of(io).bucket, target)

    @staticmethod
    def keep_mode(final: str, target: str) -> None:
        """Give the new file the mode of the file that it replaces. ``write()`` opens the old file and keeps its mode, so a file of the owner only stays so.
        A new file has the mode of the umask, as a file of ``write()``."""
        try:
            mode = stat.S_IMODE(os.stat(target).st_mode)
        except FileNotFoundError:
            return
        os.chmod(final, mode)

    @classmethod
    def checked_schema(cls, engine: "PolarsEngine", io: "DynamicDataIO", lazy: pl.LazyFrame, options: MutableMapping[str, Any], parts: List[pl.LazyFrame]) -> Tuple[pa.Schema, int]:
        """Run the validations and the metrics of the model, with the count of the rows, and return the arrow schema of the file and its number of rows.

        The count of the rows is for the ``RangeIndex`` of the pandas metadata, the categories of each ``Categorical`` column, and the nulls of each
        column are for the nullable pandas dtype of an integer or a boolean column and the ``null`` type of an ``object`` column of nulls.
        For the parts of a frame, each part counts its rows and its nulls on its own, one after the other. One query of the concatenated parts
        reads all the parts at the same time, and it held 16 GiB for 17 parquet parts on S3 of 72M rows, against 1.9 GiB part by part.
        """
        schema = lazy.collect_schema()
        categorical = [column for column, dtype in schema.items() if dtype == pl.Categorical]
        # The nulls of an integer or a boolean column give its pandas dtype, and a column of nulls only has the `null` type if its pandas dtype is `object`
        nullable = schema.names()
        # Each aggregate has its own alias, so a column of the model cannot have the name of another aggregate
        categories = [pl.col(column).drop_nulls().n_unique().alias(f"categories_{number}") for number, column in enumerate(categorical)]
        counts = [pl.len().alias("rows"), *[pl.col(column).null_count().alias(f"nulls_{number}") for number, column in enumerate(nullable)]]
        height, category_counts, nulls = cls.counted(engine, io, lazy, parts=parts, categories=categories, counts=counts)
        return PolarsParquet.arrow_schema(io, schema, height, dict(zip(categorical, category_counts)), options, null_counts=dict(zip(nullable, nulls))), height

    @classmethod
    def counted(
        cls, engine: "PolarsEngine", io: "DynamicDataIO", lazy: pl.LazyFrame, *, parts: List[pl.LazyFrame], categories: List[pl.Expr], counts: List[pl.Expr]
    ) -> Tuple[int, Tuple[Any, ...], List[int]]:
        """Collect the validations, the metrics, the ``categories`` and the ``counts`` (the rows, then the nulls of each column).

        Returns the number of rows, the categories of each ``Categorical`` column and the null count of each column. The parts of a frame count one after the other.
        """
        if len(parts) == 1:
            height, *aggregates = cls.collect(engine, io, lazy, [lazy.select(*counts[:1], *categories, *counts[1:])])[0].row(0)
            return height, tuple(aggregates[: len(categories)]), aggregates[len(categories) :]
        collected = cls.collect(engine, io, lazy, [lazy.select(*categories)] if categories else [])
        with PolarsChecks.failed_casts(io, "sink"):
            rows = [part.select(*counts).collect().row(0) for part in parts]
        return sum(row[0] for row in rows), collected[0].row(0) if categories else (), [sum(row[number] for row in rows) for number in range(1, len(counts))]

    @classmethod
    def one_pass(cls, schema: pa.Schema, height: int, options: MutableMapping[str, Any]) -> bool:
        """Whether polars can write the final file itself: the file has rows, its arrow types and the write options are all ones that ``sink_parquet`` writes as ``write()`` does.

        A frame without rows gives no row group in polars, and one row group without rows in ``write()``. With ``coerce_timestamps`` and without
        ``allow_truncated_timestamps``, ``write()`` raises ``ArrowInvalid`` for a timestamp that loses digits, so only the staged rewrite, which
        writes with pyarrow, gives the same result."""
        arguments = PolarsParquet.parquet_arguments(options)
        plain = all(not (pa.types.is_null(field.type) or pa.types.is_dictionary(field.type)) for field in schema)
        unit = arguments.get("coerce_timestamps")
        coerced = (unit is None or (unit in ("ms", "us") and bool(arguments.get("allow_truncated_timestamps")))) and not arguments.get("use_deprecated_int96_timestamps")
        return bool(height) and plain and coerced and cls.codec(arguments) is not None and set(arguments) <= cls.ONE_PASS_OPTIONS

    @classmethod
    def codec(cls, arguments: Mapping[str, Any]) -> Optional[str]:
        """The ``sink_parquet`` name of the ``compression`` of ``write()`` (``snappy`` if the resource sets none), or None if polars cannot write it as pyarrow does."""
        compression = arguments.get("compression", "snappy")
        if compression is not None and not isinstance(compression, str):
            return None
        return cls.ONE_PASS_CODECS.get(compression.lower() if compression is not None else None)

    @classmethod
    def write_once(cls, lazy: pl.LazyFrame, final: str, schema: pa.Schema, options: MutableMapping[str, Any]) -> None:
        """Sink the rows to the final file in one pass. The ``ARROW:schema`` and the pandas metadata of ``schema`` replace the ones that polars writes.

        Polars writes the arrow type ``large_string`` for a string column. The key value ``ARROW:schema`` gives a reader the arrow types of ``schema``
        (``string``), and the pages of the 2 types are the same.

        Without a ``row_group_size`` option, the row groups have the default size of polars. polars holds a whole row group in memory, and a 20M-row
        sink of an integer and a string column peaked at 2.41 GB with the 1Mi-row groups of ``write()``, against 0.94 GB with the default of polars.
        """
        arguments = PolarsParquet.parquet_arguments(options)
        size = arguments.get("row_group_size")
        rows = {"row_group_size": min(size, cls.MAX_ROW_GROUP_ROWS)} if size else {}
        metadata = {key.decode(): value.decode() for key, value in (schema.metadata or {}).items()}
        metadata["ARROW:schema"] = base64.b64encode(schema.serialize().to_pybytes()).decode()
        unit = arguments.get("coerce_timestamps")
        if unit:
            # `one_pass` takes a unit only with `allow_truncated_timestamps`, so `write()` also drops the finer digits
            lazy = lazy.with_columns(pl.col(pl.Datetime).dt.cast_time_unit(unit))
        lazy.sink_parquet(final, compression=cls.codec(arguments), metadata=metadata, **rows)

    @classmethod
    def stage(cls, lazy: pl.LazyFrame, staged: str) -> None:
        """Sink the rows to the staged file, for ``rewrite`` to copy to the final file."""
        lazy.sink_parquet(staged, compression=cls.STAGE_COMPRESSION)

    @classmethod
    def collect(cls, engine: "PolarsEngine", io: "DynamicDataIO", lazy: pl.LazyFrame, queries: List[pl.LazyFrame]) -> List[pl.DataFrame]:
        """Collect the queries of a sink with the validations and the metrics of the model, then raise the failed validations and log the metrics.

        Returns:
            The collected frames of ``queries``, in their order.

        Raises:
            ColumnsDataTypeError: A cast in the plan failed.
            SchemaValidationError: A validation failed. The metrics are then not logged.
        """
        with PolarsChecks.failed_casts(io, "sink"):
            pending = engine.pending_validations(io, lazy) if io.apply_schema_validations else []
            validations = PolarsChecks.validation_queries(pending)
            metrics = engine.metrics_query(io, lazy) if io.log_schema_metrics else None
            collected = pl.collect_all([*queries, *validations, *([metrics[1]] if metrics else [])])
        PolarsChecks.raise_failed_validations(pending, collected[len(queries) : len(queries) + len(validations)])
        if metrics:
            PolarsChecks.log_metric_values(io, metrics[0], collected[-1].row(0), lazy.collect_schema())
        return collected[: len(queries)]

    @classmethod
    def rewrite(cls, staged: str, final: str, schema: pa.Schema, options: MutableMapping[str, Any]) -> None:
        """Copy the rows of the staged file to a parquet file with the arrow types, the pandas metadata and the write options of ``write()``.

        The rows go in row groups of ``row_group_size`` rows, as ``pyarrow.parquet.write_table`` cuts a table, so only one row group is in memory at a time.
        A frame without rows gives one row group without rows, as ``write_table`` writes it.

        The staged file is read without ``pre_buffer``. With it, ``iter_batches`` kept the compressed column chunks of the row groups that it had read, so
        the memory grew with the size of the file: 2.8 GiB of arrow memory for a staged file of 12M rows, against 0.9 GiB without it (pyarrow 25.0.1).
        """
        arguments: Dict[str, Any] = PolarsParquet.parquet_arguments(options)
        rows = min(arguments.pop("row_group_size", None) or cls.ROW_GROUP_ROWS, cls.MAX_ROW_GROUP_ROWS)
        with pq.ParquetWriter(final, schema, **arguments) as writer:
            batches: List[pa.RecordBatch] = []
            buffered, written = 0, False
            for batch in pq.ParquetFile(staged, pre_buffer=False).iter_batches(batch_size=rows):
                batches.append(batch)
                buffered += batch.num_rows
                if buffered >= rows:
                    table = pa.Table.from_batches(batches)
                    full = buffered - buffered % rows
                    writer.write_table(PolarsParquet.to_schema(table.slice(0, full), schema), row_group_size=rows)
                    written = True
                    batches, buffered = table.slice(full).to_batches(), buffered - full
            if buffered or not written:
                rest = pa.Table.from_batches(batches, schema=pq.read_schema(staged)) if batches else schema.empty_table()
                writer.write_table(PolarsParquet.to_schema(rest, schema), row_group_size=rows)
