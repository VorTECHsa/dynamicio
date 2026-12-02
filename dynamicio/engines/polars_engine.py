"""The polars engine. It checks frames, models and resources, reads, scans and writes files, casts, validates and logs metrics."""

from typing import TYPE_CHECKING, Any, Dict, List, NoReturn, Optional, Tuple

from dynamicio.engines.engine import Engine
from dynamicio.engines.polars_checks import PolarsChecks
from dynamicio.engines.registry import Registry
from dynamicio.errors import ColumnsDataTypeError, EngineResourceError

if TYPE_CHECKING:  # pragma: no cover
    from dynamicio.core import DynamicDataIO


class PolarsEngine(Engine):
    """The engine of polars frames. This module does not import polars, so dynamicio imports without it: the engine imports polars when it starts."""

    name = "polars"
    FOREIGN_FRAME_MODULES = ("pandas",)

    def __init__(self):
        """Hold the registries of the polars validators and metrics."""
        # pylint: disable=import-outside-toplevel
        from dynamicio.schema.polars_metrics import PolarsMetrics
        from dynamicio.schema.polars_validations import PolarsValidations

        self._registry = Registry(PolarsValidations.ALL, PolarsMetrics.ALL)

    @property
    def registry(self) -> Registry:
        """The polars validators and metrics, by the names of the pandas ones."""
        return self._registry

    @staticmethod
    def logger() -> Any:
        """The ``dynamicio.core.logger`` of now: a consumer that patches it gets the messages of the polars cast, as of the pandas cast."""
        from dynamicio import core  # pylint: disable=import-outside-toplevel

        return core.logger

    def not_yet(self, operation: str) -> NoReturn:
        """Refuse an operation that the polars engine does not have yet."""
        raise NotImplementedError(f"the polars engine does not {operation} yet")

    def check_resource(self, io: "DynamicDataIO") -> None:
        """Refuse a resource with a file type or an option that the polars engine cannot read or write (decision 6 of ADR 0010).

        Raises:
            EngineResourceError: The file type or an option has no polars reader and writer, a Postgres option has no polars equivalent,
                a Kafka resource has no ``key_column`` of its model, or a validation or a metric to apply has no polars implementation.
        """
        # pylint: disable=import-outside-toplevel
        from dynamicio.engines.polars_files import PolarsFiles
        from dynamicio.engines.polars_kafka import PolarsKafka
        from dynamicio.engines.polars_postgres import PolarsPostgres

        source = self.source_of(io)
        if source in PolarsPostgres.SOURCES:
            PolarsPostgres.check(io)
        elif source in PolarsKafka.SOURCES:
            PolarsKafka.check(io)
        else:
            PolarsFiles.check(io)
        self._check_registered(io, validations=io.apply_schema_validations, metrics=io.log_schema_metrics)

    def _check_registered(self, io: "DynamicDataIO", *, validations: bool, metrics: bool) -> None:
        """Refuse a validation (if ``validations``) or a metric (if ``metrics``) of the model that has no polars implementation.

        The IO object checks the ones of its flags when it is built, before a read loads the data. ``validate`` and ``log_metrics`` check theirs
        again, because ``validate_from_schema`` and ``log_metrics_from_schema`` run them whatever the flags are.

        The pandas engine reads the live registries of ``@validator`` and ``Metric``. A consumer validator or metric needs a polars
        counterpart: ``PolarsValidations.validator`` or ``PolarsMetrics.metric``.

        Raises:
            EngineResourceError: A validation or a metric of the model has no polars implementation.
        """
        missing = []
        if validations:
            names = {validation.name for validations in io.schema_validations.values() for validation in validations if validation.apply and "pandera_check" not in validation.options}
            missing += [f"validation {name!r} (register it with PolarsValidations.validator)" for name in sorted(names - set(self.registry.validators))]
        if metrics:
            names = {getattr(metric, "value", metric) for metrics in io.schema_metrics.values() for metric in metrics}
            missing += [f"metric {name!r} (register it with PolarsMetrics.metric)" for name in sorted(names - set(self.registry.metrics))]
        if missing:
            raise EngineResourceError(f"{io.name}: the polars engine has no {', '.join(missing)}")

    def read(self, io: "DynamicDataIO") -> Any:
        """Read a ``local``, ``local_batch``, ``s3_file``, ``s3_path_prefix``, ``postgres`` or ``athena`` resource into a polars frame.

        A prefix read collects the scan of the prefix, so that the eager and the lazy reads of a prefix give the same frame. A Kafka read raises the
        ``NotImplementedError`` of the pandas engine.
        """
        # pylint: disable=import-outside-toplevel
        from dynamicio.engines.polars_athena import PolarsAthena
        from dynamicio.engines.polars_files import PolarsFiles
        from dynamicio.engines.polars_postgres import PolarsPostgres
        from dynamicio.engines.polars_scans import PolarsScans

        source = self.source_of(io)
        if source in PolarsPostgres.SOURCES:
            return PolarsPostgres.read(io)
        if source in PolarsAthena.SOURCES:
            return PolarsAthena.read(io)
        if source == "kafka":
            return io._read_from_kafka()  # pylint: disable=protected-access
        if source == "s3_path_prefix":
            return PolarsScans.scan(io).collect()
        return PolarsFiles.read(io)

    def write(self, io: "DynamicDataIO", frame: Any) -> None:
        """Write a polars frame to a ``local``, ``s3_file``, ``s3_path_prefix``, ``postgres`` or ``kafka`` resource.

        An Athena write raises the ``NotImplementedError`` of the pandas engine.
        """
        # pylint: disable=import-outside-toplevel
        from dynamicio.engines.polars_files import PolarsFiles
        from dynamicio.engines.polars_kafka import PolarsKafka
        from dynamicio.engines.polars_postgres import PolarsPostgres

        source = self.source_of(io)
        if source in PolarsPostgres.SOURCES:
            PolarsPostgres.write(io, frame)
            return
        if source in PolarsKafka.SOURCES:
            PolarsKafka.write(io, frame)
            return
        if source == "athena":
            io._write_to_athena(frame)  # pylint: disable=protected-access
            return
        PolarsFiles.write(io, frame)

    def check_operation(self, io: "DynamicDataIO", operation: str) -> None:
        """Refuse a ``scan`` or a ``sink`` of a resource that the polars engine does not scan or sink yet."""
        # pylint: disable=import-outside-toplevel
        from dynamicio.engines.polars_scans import PolarsScans
        from dynamicio.engines.polars_sinks import PolarsSinks

        sources = {"scan": PolarsScans.SOURCES, "sink": PolarsSinks.SOURCES}.get(operation)
        source = self.source_of(io)
        if sources is not None and source not in sources:
            self.not_yet(f"{operation} {source} resources")

    def scan(self, io: "DynamicDataIO") -> Any:
        """The ``LazyFrame`` of a ``local``, ``local_batch``, ``s3_file`` or ``s3_path_prefix`` resource. Other resources are not scanned yet."""
        from dynamicio.engines.polars_scans import PolarsScans  # pylint: disable=import-outside-toplevel

        self.check_operation(io, "scan")
        return PolarsScans.scan(io)

    def sink(self, io: "DynamicDataIO", frame: Any) -> None:
        """Write a lazy frame to a ``local``, ``s3_file`` or ``s3_path_prefix`` resource, in one ``collect_all`` with its validations and metrics.

        The destination changes only after the validations pass. Other resources are not sunk yet.
        """
        from dynamicio.engines.polars_sinks import PolarsSinks  # pylint: disable=import-outside-toplevel

        self.check_operation(io, "sink")
        PolarsSinks.sink(self, io, frame)

    def select_columns(self, io: "DynamicDataIO", frame: Any) -> Any:
        """The schema columns of a frame, as ``schema_columns`` gives them. ``write()`` collects a ``LazyFrame`` here, once, before the cast.

        The cast then names the column that does not cast, and the validations, the metrics and the writer read the same rows.
        """
        import polars as pl  # pylint: disable=import-outside-toplevel

        selected = self.schema_columns(io, frame)
        return selected.collect() if isinstance(selected, pl.LazyFrame) else selected

    @staticmethod
    def schema_columns(io: "DynamicDataIO", frame: Any) -> Any:
        """The schema columns of a frame, in the order of the frame, with float NaN changed to null as the cast changes it.

        The write validations and metrics then see a NaN as a null, as the pandas engine sees it. A polars frame does not change in place, so the caller's
        frame does not change. A ``LazyFrame`` stays lazy.
        """
        import polars.selectors as cs  # pylint: disable=import-outside-toplevel

        selected = frame.select([column for column in frame.collect_schema().names() if column in io.schema.column_names])
        return selected.with_columns(cs.float().fill_nan(None))

    def cast(self, io: "DynamicDataIO", frame: Any) -> Any:
        """A frame with the polars dtypes of the model, and float NaN changed to null (decision 3 of ADR 0010).

        A ``DataFrame`` casts column by column, so a failed cast names its column. A ``LazyFrame`` gets the casts in its plan, and a failed cast raises
        when the frame is collected. A string column casts to a ``Datetime`` with ``str.to_datetime``, as ``astype`` parses strings in pandas.

        Raises:
            ColumnsDataTypeError: A column is not in the schema, a schema column is not in the frame, or a column does not cast.
        """
        import polars as pl  # pylint: disable=import-outside-toplevel

        found = frame.collect_schema()
        casts = self.casts(io, found)
        if isinstance(frame, pl.LazyFrame):
            return frame.with_columns([expression for _, _, expression in casts])
        for column, expected, expression in casts:
            try:
                frame = frame.with_columns(expression)
            except (pl.exceptions.InvalidOperationError, pl.exceptions.ComputeError):
                self.logger().exception(f"Tried casting column {io.name}['{column}'] to '{expected}' from '{found[column]}', but failed")
                raise ColumnsDataTypeError() from None
        return frame

    def casts(self, io: "DynamicDataIO", found: Any) -> List[Tuple[str, Any, Any]]:
        """The cast expression of each column to validate: ``(column, polars dtype, expression)``. A column with the dtype of the model only gets the null rule."""
        import polars as pl  # pylint: disable=import-outside-toplevel

        from dynamicio.schema.polars_dtypes import DtypeMap  # pylint: disable=import-outside-toplevel

        columns, not_allowed = io._split_columns_to_validate_between_allowed_and_not(columns_to_validate=io._columns_to_validate())  # pylint: disable=protected-access
        if not_allowed:
            self.logger().error(f"The columns passed: {not_allowed} do not belong to the schema")
            raise ColumnsDataTypeError()
        missing = [column.name for column in columns if column.name not in found]
        if missing:
            self.logger().error(f"The columns {missing} of the schema of {io.name} are not in the frame")
            raise ColumnsDataTypeError()

        dtypes: Dict[str, Any] = DtypeMap.of_model(io._model)  # pylint: disable=protected-access
        casts = []
        for column in columns:
            expected, current = dtypes[column.name], found[column.name]
            expression = pl.col(column.name)
            if current != expected or getattr(current, "time_zone", None) != getattr(expected, "time_zone", None):
                if io.show_casting_warnings:
                    self.logger().info(f"Expected: '{expected}' dtype for {io.name}['{column.name}'], found '{current}'")
                expression = self.cast_expression(expression, current, expected)
            if expected.is_float():
                expression = expression.fill_nan(None)
            casts.append((column.name, expected, expression))
        return casts

    @staticmethod
    def cast_expression(expression: Any, current: Any, expected: Any) -> Any:
        """The strict cast of an expression from a polars dtype to another. polars 2 does not cast a string to a datetime: it parses it."""
        import polars as pl  # pylint: disable=import-outside-toplevel

        if current == pl.String:
            if isinstance(expected, pl.Datetime):
                return expression.str.to_datetime(time_unit=expected.time_unit, time_zone=expected.time_zone, strict=True)
            if isinstance(expected, pl.Duration):
                # The text of a pandas timedelta, for example "0 days 00:00:01", as a CSV file of the pandas engine has it
                return expression.map_batches(lambda series: PolarsEngine.parse_durations(series, expected), return_dtype=expected)
            if expected == pl.Boolean:
                return expression.map_batches(PolarsEngine.parse_booleans, return_dtype=pl.Boolean)
        if current.is_float():
            # NaN is the null of a float column: pandas casts it to <NA> of a nullable dtype, a strict polars cast refuses it
            expression = expression.fill_nan(None)
        return expression.cast(expected, strict=True)

    # The strings of a Boolean column in a CSV file: pandas writes True and False, and `read_csv` in pandas also reads true and false
    BOOLEANS = {"True": True, "False": False, "true": True, "false": False, "TRUE": True, "FALSE": False}

    @classmethod
    def parse_booleans(cls, series: Any) -> Any:
        """The Boolean series of a string series. A string that is not a Boolean fails, as a strict cast does.

        Raises:
            InvalidOperationError: A string is not a Boolean.
        """
        import polars as pl  # pylint: disable=import-outside-toplevel

        unknown = series.drop_nulls().filter(~series.drop_nulls().is_in(list(cls.BOOLEANS)))
        if unknown.len():
            raise pl.exceptions.InvalidOperationError(f"conversion from `str` to `bool` failed for the values {unknown.head(5).to_list()}")
        return series.replace_strict(cls.BOOLEANS, default=None, return_dtype=pl.Boolean)

    @staticmethod
    def parse_durations(series: Any, expected: Any) -> Any:
        """The ``Duration`` series of a string series, with the parser of ``pd.to_timedelta``. A string that is not a duration fails, as a strict cast does.

        Raises:
            InvalidOperationError: A string is not a duration.
        """
        import pandas as pd  # pylint: disable=import-outside-toplevel
        import polars as pl  # pylint: disable=import-outside-toplevel

        try:
            parsed = pd.to_timedelta(series.to_pandas())
        except ValueError as error:
            raise pl.exceptions.InvalidOperationError(f"conversion from `str` to `{expected}` failed: {error}") from error
        return pl.from_pandas(parsed).cast(expected, strict=True)

    def validate(self, io: "DynamicDataIO", frame: Any) -> None:
        """Run the column validations and the dataframe-level Pandera checks in one ``collect_all``, and raise one ``SchemaValidationError`` for all failures.

        Raises:
            SchemaValidationError: One or more validations failed. The messages of each validation name are joined with ``"; "``, as on the pandas engine.
            ColumnsDataTypeError: A cast in the plan of a ``LazyFrame`` failed when the validations collected it.
        """
        import polars as pl  # pylint: disable=import-outside-toplevel

        with PolarsChecks.failed_casts(io, "validations"):
            # A check can collect a part of the plan when it is made, for example the schema of a column or a Pandera dataframe check
            pending = self.pending_validations(io, frame.lazy())
            queries = PolarsChecks.validation_queries(pending)
            collected = pl.collect_all(queries) if queries else []
        PolarsChecks.raise_failed_validations(pending, collected)

    def pending_validations(self, io: "DynamicDataIO", lazy: Any) -> List[Tuple[str, Any]]:
        """The ``(validation name, PolarsValidations.Pending)`` of each column validation to apply, then of each dataframe-level Pandera check."""
        from dynamicio.schema.polars_validations import PolarsValidations  # pylint: disable=import-outside-toplevel

        self._check_registered(io, validations=True, metrics=False)
        pending: List[Tuple[str, Any]] = []
        for column, column_validations in io.schema_validations.items():
            for validation in column_validations:
                if validation.apply:
                    validator = PolarsValidations.pandera_check if "pandera_check" in validation.options else self.registry.validator(validation.name)
                    pending.append((validation.name, validator(io.name, lazy, column, **validation.options)))
        dataframe_validator = getattr(io, "_dataframe_validator", None)
        if dataframe_validator is not None:
            pending += PolarsValidations.dataframe_checks(io.name, lazy, lazy.collect_schema().names(), dataframe_validator)
        return pending

    def log_metrics(self, io: "DynamicDataIO", frame: Any) -> None:
        """Compute the metrics of all columns in one ``select``, then log each, in the order of the schema, as the pandas engine does."""
        plan = self.metrics_query(io, frame.lazy())
        if plan is None:
            return
        wanted, query = plan
        with PolarsChecks.failed_casts(io, "metrics"):
            values = query.collect().row(0)
        PolarsChecks.log_metric_values(io, wanted, values, frame.lazy().collect_schema())

    def metrics_query(self, io: "DynamicDataIO", lazy: Any) -> Optional[Tuple[List[Tuple[str, str]], Any]]:
        """The ``(column, metric)`` pairs of the schema and the one ``select`` that computes them, or None if the schema has no metrics."""
        self._check_registered(io, validations=False, metrics=True)
        wanted = [(column, getattr(metric, "value", metric)) for column, column_metrics in io.schema_metrics.items() for metric in column_metrics]
        if not wanted:
            return None
        expressions = [self.registry.metric(metric)(column).alias(f"_dynamicio_metric_{index}") for index, (column, metric) in enumerate(wanted)]
        return wanted, lazy.select(expressions)
