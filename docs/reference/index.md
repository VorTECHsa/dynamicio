# API reference

Generated from the docstrings of the `dynamicio` package by [`mkdocstrings`](https://mkdocstrings.github.io/). The
reference documents the public classes and functions; names beginning with an underscore are left out.

## Core

::: dynamicio
    options:
      members:
        - UnifiedIO

::: dynamicio.core

## Resource definitions

::: dynamicio.config.io_config

## Formats

::: dynamicio.formats.parquet.footer

::: dynamicio.formats.parquet.footers

::: dynamicio.formats.parquet.index

::: dynamicio.formats.json.index

## Transport

::: dynamicio.transport.s3.tail

::: dynamicio.transport.s3.upload

::: dynamicio.transport.s3.kept_open

## Backends

### S3

::: dynamicio.mixins.with_s3

### Postgres

::: dynamicio.mixins.with_postgres

### Athena

::: dynamicio.mixins.with_athena

### Kafka

::: dynamicio.mixins.with_kafka

### Local filesystem

::: dynamicio.mixins.with_local

### Utilities

::: dynamicio.mixins.utils

## Engines

::: dynamicio.engines.engine

::: dynamicio.engines.engine_setting

::: dynamicio.engines.registry

::: dynamicio.engines.pandas.engine

::: dynamicio.engines.polars.engine

::: dynamicio.engines.polars.sinks

::: dynamicio.engines.polars.postgres

::: dynamicio.engines.polars.kafka

::: dynamicio.engines.polars.athena

## Schemas

::: dynamicio.schema.data_model

::: dynamicio.schema.field

::: dynamicio.schema.metadata

::: dynamicio.schema.models

::: dynamicio.schema.validations

::: dynamicio.schema.metrics

## Polars schemas

::: dynamicio.schema.polars

::: dynamicio.schema.polars_dtypes

::: dynamicio.schema.polars_validations

::: dynamicio.schema.polars_metrics

## Errors

::: dynamicio.errors

## Command line

::: dynamicio.cli

## Test harness

::: dynamicio.testharness

::: dynamicio.testharness.polars_frame_comparison

::: dynamicio.testharness.pytest_plugin
