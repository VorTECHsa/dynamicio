"""This module provides mixins that are providing Kafka I/O support."""

# pylint: disable=no-member, protected-access, too-few-public-methods, broad-exception-raised

import logging
import math
import time
from typing import Any, Callable, Iterable, Mapping, MutableMapping, Optional, Union

import pandas as pd  # type: ignore
import simplejson
from confluent_kafka import KafkaError, Producer

# Application Imports
from dynamicio.config.pydantic import DataframeSchema, KafkaDataEnvironment
from dynamicio.mixins import utils

logger = logging.getLogger(__name__)


class WithKafka:
    """Handles I/O operations for Kafka.

    Options (keyword arguments of `write`, or `options` in the resource definition):

    - Standard: keyword arguments passed to the producer constructor (see `KafkaProducer.DEFAULT_CONFIG.keys()`).
    - `key_column: str`: the column that gives the message keys. The column is not in the message values, so the bytes are those of a frame with
      `set_index(key_column)`. Without it, the index of the dataframe gives the keys. The polars engine requires it, because a polars frame has no index.
      It must be a column of the model: otherwise the IO object raises `EngineResourceError` when it is built.
    - `key_generator: Callable[[Any, Mapping], T]`: defines the keying policy to be used for sending keyed-messages to Kafka. It is a `Callable` that takes a
      `tuple(idx, row)` and returns a string that will serve as the message's key, invoked prior to serialising the key. It defaults to the dataframe's index
      (which may not be composed of unique values or string type keys). It goes hand in hand with the default `key-serialiser`, which assumes that the keys
      are strings and encodes them as such.
    - `key_serializer: Callable[T, bytes]`: Custom key serialiser; if not provided, a default key-serializer will be used, applied on a string-key (unless key is None).
      A custom key-generator that generates a non-string key is best provided alongside a custom key-serializer suited to the custom key type.
    - `document_transformer: Callable[[Mapping[Any, Any]], Mapping[Any, Any]]`: Manipulates the messages/rows sent to Kafka as values. It is a `Callable` taking a
      `Mapping` as its only argument and returning a `Mapping`, invoked prior to serializing each document. This can be used, for example, to add metadata to each
      document that will be written to the target Kafka topic.
    - `value_serializer: Callable[Mapping, bytes]`: Custom value serialiser; if not provided, a default value-serializer will be used, applied on a Mapping.
    - `flush_timeout: float`: The most seconds that a write waits for Kafka with no progress. A write raises `TimeoutError` if a full local queue has no room
      for a message in that time, or if the final `flush()` delivers no message in that time. Progress is a smaller local queue: an error event of the producer,
      such as a refused connection, is not progress. If not provided, a write waits until every message is delivered. It is not a deadline for the whole write:
      a write that keeps delivering messages can take longer.

    Example:
        >>> # Given
        >>> keyed_test_df = pd.DataFrame.from_records(
        >>>     [
        >>>         ["key-01", "cm_1", "id_1", 1000, "ABC"],
        >>>         ["key-02", "cm_2", "id_2", 1000, "ABC"],
        >>>         ["key-03", "cm_3", "id_3", 1000, "ABC"],
        >>>     ],
        >>>     columns=["key", "id", "foo", "bar", "baz"],
        >>> ).set_index("key")
        >>>
        >>> kafka_cloud_config = IOConfig(
        >>>     path_to_source_yaml=(os.path.join(constants.TEST_RESOURCES, "processed.yaml")),
        >>>     env_identifier="CLOUD",
        >>>     dynamic_vars=constants,
        >>> ).get(source_key="WRITE_TO_KAFKA_JSON")
        >>>
        >>> write_kafka_io = WriteKafkaIO(kafka_cloud_config, key_generator=lambda key, _: key, document_transformer=lambda doc: doc["new_field"]="new_value")
        >>>
        >>> # When
        >>> with patch.object(mixins, "KafkaProducer") as mock__kafka_producer:
        >>>     mock__kafka_producer.DEFAULT_CONFIG = KafkaProducer.DEFAULT_CONFIG
        >>>     mock_producer = MockKafkaProducer()
        >>>     mock__kafka_producer.return_value = mock_producer
        >>>     write_kafka_io.write(keyed_test_df)
        >>>
        >>> # Then
        >>> assert mock_producer.my_stream == [
        >>>     {"key": "key-01", "value": {"bar": 1000, "baz": "ABC", "foo": "id_1", "id": "cm_1", "new_field": "new_value"}},
        >>>     {"key": "key-02", "value": {"bar": 1000, "baz": "ABC", "foo": "id_2", "id": "cm_2", "new_field": "new_value"}},
        >>>     {"key": "key-03", "value": {"bar": 1000, "baz": "ABC", "foo": "id_3", "id": "cm_3", "new_field": "new_value"}},
        >>> ]

        The polars engine needs `key_column`, because a polars frame has no index. The column gives the keys, and is not in the values:

        ```yaml
        WRITE_TO_KAFKA:
          CLOUD:
            type: "kafka"
            kafka:
              kafka_server: "[[ KAFKA_SERVER ]]"
              kafka_topic: "[[ KAFKA_TOPIC ]]"
            options:
              key_column: "key"
        ```

    Note:
        The `__abstractmethods__ = frozenset()` is used to silence false positives from pylint,
        which might wrongly assume this class has abstract methods due to NotImplementedError.
        This class is *not* an abstract base class and does not use `abc.ABC`.
    """

    __abstractmethods__ = frozenset()

    sources_config: KafkaDataEnvironment
    schema: DataframeSchema
    options: MutableMapping[str, Any]
    __kafka_config: Optional[Mapping] = None
    __producer: Optional[Producer] = None
    __key_generator: Optional[Callable[[Any, Mapping[Any, Any]], Optional[str]]] = None
    __document_transformer: Optional[Callable[[Mapping[Any, Any]], Mapping[Any, Any]]] = None
    __key_serializer: Optional[Callable[[Optional[str]], Optional[bytes]]] = None
    __value_serializer: Optional[Callable[[Mapping[Any, Any]], bytes]] = None

    # N.B.: Please refer to https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md and update this config in case of a major release change.
    PURGE_ERRORS = frozenset({KafkaError._PURGE_QUEUE, KafkaError._PURGE_INFLIGHT})  # pylint: disable=protected-access
    DYNAMICIO_OPTIONS = {"key_column", "key_generator", "document_transformer", "key_serializer", "value_serializer", "flush_timeout"}  # options of the write, not of the producer

    VALID_CONFIG_KEYS = {
        "acks",
        "allow.auto.create.topics",
        "api.version.fallback.ms",
        "api.version.request.timeout.ms",
        "api.version.request",
        "auto.commit.enable",
        "auto.commit.interval.ms",
        "auto.offset.reset",
        "background_event_cb",
        "batch.size",
        "batch.num.messages",
        "bootstrap.servers",
        "broker.address.family",
        "broker.address.ttl",
        "broker.version.fallback",
        "builtin.features",
        "check.crcs",
        "client.dns.lookup",
        "client.id",
        "client.rack",
        "closesocket_cb",
        "compression.codec",
        "compression.level",
        "compression.type",
        "connect_cb",
        "connections.max.idle.ms",
        "consume_cb",
        "consume.callback.max.messages",
        "coordinator.query.interval.ms",
        "debug",
        "default_topic_conf",
        "delivery.report.only.error",
        "dr_cb",
        "dr_msg_cb",
        "enable.auto.commit",
        "enable.auto.offset.store",
        "enable.gapless.guarantee",
        "enable.idempotence",
        "enable.partition.eof",
        "enable.random.seed",
        "enable.sasl.oauthbearer.unsecure.jwt",
        "enable.ssl.certificate.verification",
        "enabled_events",
        "error_cb",
        "fetch.error.backoff.ms",
        "fetch.max.bytes",
        "fetch.message.max.bytes",
        "fetch.min.bytes",
        "fetch.queue.backoff.ms",
        "fetch.wait.max.ms",
        "group.id",
        "group.instance.id",
        "group.protocol.type",
        "group.protocol",
        "group.remote.assignor",
        "heartbeat.interval.ms",
        "interceptors",
        "internal.termination.signal",
        "isolation.level",
        "linger.ms",
        "log_cb",
        "log_level",
        "log.connection.close",
        "log.queue",
        "log.thread.name",
        "max.block.ms",
        "max.in.flight.requests.per.connection",
        "max.in.flight",
        "max.partition.fetch.bytes",
        "max.poll.interval.ms",
        "max.request.size",
        "message.copy.max.bytes",
        "message.max.bytes",
        "message.send.max.retries",
        "metadata.broker.list",
        "metadata.max.age.ms",
        "msg_order_cmp",
        "oauth_cb",
        "oauthbearer_token_refresh_cb",
        "offset_commit_cb",
        "offset.store.method",
        "offset.store.path",
        "offset.store.sync.interval.ms",
        "on_delivery",
        "opaque",
        "open_cb",
        "partition.assignment.strategy",
        "partitioner_cb",
        "partitioner",
        "plugin.library.paths",
        "produce.offset.report",
        "queue.buffering.backpressure.threshold",
        "queue.buffering.max.kbytes",
        "queue.buffering.max.messages",
        "queue.buffering.max.ms",
        "queued.max.messages.kbytes",
        "queued.min.messages",
        "rebalance_cb",
        "receive.buffer.bytes",
        "receive.message.max.bytes",
        "reconnect.backoff.jitter.ms",
        "reconnect.backoff.max.ms",
        "reconnect.backoff.ms",
        "request.timeout.ms",
        "resolve_cb",
        "retry.backoff.ms",
        "sasl.kerberos.keytab",
        "sasl.kerberos.kinit.cmd",
        "sasl.kerberos.min.time.before.relogin",
        "sasl.kerberos.principal",
        "sasl.kerberos.service.name",
        "sasl.mechanisms",
        "sasl.oauthbearer.client.id",
        "sasl.oauthbearer.client.secret",
        "sasl.oauthbearer.config",
        "sasl.oauthbearer.extensions",
        "sasl.oauthbearer.method",
        "sasl.oauthbearer.scope",
        "sasl.oauthbearer.token.endpoint.url",
        "sasl.password",
        "sasl.username",
        "security.protocol",
        "send.buffer.bytes",
        "session.timeout.ms",
        "socket_cb",
        "socket.blocking.max.ms",
        "socket.connection.setup.timeout.ms",
        "socket.keepalive.enable",
        "socket.max.fails",
        "socket.nagle.disable",
        "socket.timeout.ms",
        "ssl_engine_callback_data",
        "ssl.ca.certificate.stores",
        "ssl.ca.location",
        "ssl.certificate.location",
        "ssl.certificate.verify_cb",
        "ssl.cipher.suites",
        "ssl.crl.location",
        "ssl.curves.list",
        "ssl.endpoint.identification.algorithm",
        "ssl.engine.id",
        "ssl.engine.location",
        "ssl.key.location",
        "ssl.key.password",
        "ssl.keystore.location",
        "ssl.keystore.password",
        "ssl.providers",
        "ssl.sigalgs.list",
        "statistics.interval.ms",
        "sticky.partitioning.linger.ms",
        "throttle_cb",
        "topic.blacklist",
        "topic.metadata.propagation.max.ms",
        "topic.metadata.refresh.fast.cnt",
        "topic.metadata.refresh.fast.interval.ms",
        "topic.metadata.refresh.interval.ms",
        "topic.metadata.refresh.sparse",
        "transaction.timeout.ms",
        "transactional.id",
    }

    def _read_from_kafka(self):
        """Kafka is not ideal for reading files as part of batch ETL jobs. Raise NotImplementedError."""
        raise NotImplementedError("Dynamicio does not support reading from Kafka Topics.")

    def _write_to_kafka(self, df: Union[pd.DataFrame, Iterable[pd.DataFrame]]) -> None:
        """Given a dataframe where each row is a message to be sent to a Kafka Topic, iterate through all rows and send them to a Kafka topic.

         The topic is defined in `self.sources_config["kafka"]` and using a kafka producer, which is flushed at the
         end of this process.

        Args:
            df: A dataframe where each row is a message to be sent to a Kafka Topic, or the chunks of one. The producer flushes once, after the last chunk.
        """
        self.populate_cls_attributes()

        if self.__producer is None:
            producer_options = {name: value for name, value in self.options.items() if name not in self.DYNAMICIO_OPTIONS}
            self.__producer = self._get_producer(self.sources_config.kafka.kafka_server, **producer_options)

        self._send_messages(df=df, topic=self.sources_config.kafka.kafka_topic)

    def populate_cls_attributes(self):
        """Set the dynamicio options (key_generator, document_transformer, key_serializer, value_serializer) from the options, or their defaults.

        The options stay in `self.options`: `_write_to_kafka` keeps them out of the producer configuration.
        """
        if self.__key_generator is None:
            key_generator = self.options.get("key_generator")
            self.__key_generator = (lambda idx, __: idx) if key_generator is None else key_generator  # default key generator uses the dataframe's index
        if self.__document_transformer is None:
            document_transformer = self.options.get("document_transformer")
            self.__document_transformer = (lambda value: value) if document_transformer is None else document_transformer
        if self.__key_serializer is None:
            key_serializer = self.options.get("key_serializer")
            self.__key_serializer = self._default_key_serializer if key_serializer is None else key_serializer
        if self.__value_serializer is None:
            value_serializer = self.options.get("value_serializer")
            self.__value_serializer = self._default_value_serializer if value_serializer is None else value_serializer

    @utils.allow_options(VALID_CONFIG_KEYS)
    def _get_producer(self, server: str, **options: MutableMapping[str, Any]) -> Producer:
        """Generate and return a Kafka Producer.

        Default options are used to generate the producer. Specifically:
            - `bootstrap.servers`: Passed on through the source_config
            - `compression.type`: Uses snappy compression

        More options can be added to the producer by passing them as keyword arguments, through valid options.

        These can also override the default options.

        Args:
            server: The host name.
            **options: Keyword arguments to pass to the KafkaProducer.

        Returns:
            A Kafka producer instance.
        """
        self.__kafka_config = {
            "bootstrap.servers": server,
            "compression.type": "snappy",
            **options,
        }
        return Producer(**self.__kafka_config)

    def _send_messages(self, df: Union[pd.DataFrame, Iterable[pd.DataFrame]], topic: str) -> None:
        flush_timeout = self.options.get("flush_timeout")
        # checked before the first message: a TypeError after the queue holds messages would leave them to the cached producer, and a retry would send them twice
        if flush_timeout is not None and (isinstance(flush_timeout, bool) or not isinstance(flush_timeout, (int, float)) or flush_timeout < 0 or math.isnan(flush_timeout)):
            raise ValueError(f"`flush_timeout` must be a number of seconds of 0 or more, got {flush_timeout!r}")  # confluent-kafka takes a negative timeout as no timeout
        key_column = self.options.get("key_column")
        if key_column is not None and not isinstance(key_column, str):
            raise ValueError(f"`key_column` must be the name of a column, got {key_column!r}")

        try:
            for frame in [df] if isinstance(df, pd.DataFrame) else df:
                self._send_frame(frame, topic, key_column, flush_timeout)
            self._flush(topic, flush_timeout)
        except BaseException:
            self._purge(topic)
            raise

    def _purge(self, topic: str) -> None:
        """Drop the messages of a failed write that the producer has not delivered.

        The producer stays with the IO object. Without the purge, a retry of the write, or the next write of the same IO object, sends the
        queued messages of the failed write a second time: for example, a frame whose third chunk fails to convert leaves the messages of the
        first 2 chunks in the queue. A purged message that was in flight can still reach the broker: only the messages of the local queue are
        sure to be dropped.
        """
        queued = len(self.__producer)
        self.__producer.purge()
        try:
            self.__producer.poll(0)  # serve the delivery reports of the purged messages (see `_on_delivery`)
        except Exception as error:  # pylint: disable=broad-except
            logger.warning(f"A delivery report of Kafka topic {topic} failed while the producer purged a failed write: {error}")  # the write error is raised next
        logger.warning(f"Purged {queued} undelivered messages to Kafka topic {topic} after a failed write")

    def _send_frame(self, df: pd.DataFrame, topic: str, key_column: Optional[str], flush_timeout: Optional[float]) -> None:
        """Queue one message for each row of a frame. The keys come from `key_column`, or from the index without it."""
        logger.debug(f"Sending {len(df)} messages to Kafka topic: {topic}.")
        if key_column is None:
            keys, values = df.index.values, df
        elif key_column in df.columns:
            keys, values = df[key_column].values, df.drop(columns=key_column)  # the values of `set_index(key_column)`, so the keys have the same types
        else:
            raise ValueError(f"The `key_column` {key_column!r} is not a column of the frame: the columns are {list(df.columns)}")
        messages = values.reset_index(drop=True).to_dict("records")

        for idx, message in zip(keys, messages):
            key = self.__key_generator(idx, message)
            transformed_message = self.__document_transformer(message)
            self._produce(topic, key, self.__key_serializer(key), self.__value_serializer(transformed_message), flush_timeout)
            self.__producer.poll(0)  # serve the delivery callbacks, so a failed delivery raises during the write and not only at the flush

    def _produce(self, topic: str, key: Any, serialized_key: Optional[bytes], serialized_value: bytes, flush_timeout: Optional[float]) -> None:
        """Queue one message, and wait for room in a full local queue. Raise `TimeoutError` after `flush_timeout` seconds with no delivery."""
        waiting_since, fewest_queued = None, None
        while True:
            try:
                self.__producer.produce(topic=topic, key=serialized_key, value=serialized_value, on_delivery=self._on_delivery)
                break
            except BufferError as error:  # the local queue is full: wait for deliveries to make room, then send the message again
                queued = len(self.__producer)
                if queued == 0:
                    raise BufferError(
                        f"The message with key {key!r} does not fit in the empty local queue of the producer: increase `queue.buffering.max.kbytes` or make the message smaller"
                    ) from error
                # progress is a smaller queue: `poll` also counts error events, and a broker that refuses connections gives one on each retry
                if waiting_since is None or queued < fewest_queued:
                    waiting_since, fewest_queued = time.monotonic(), queued
                if flush_timeout is not None and time.monotonic() - waiting_since >= flush_timeout:
                    raise TimeoutError(f"The local queue of the producer for Kafka topic {topic} had no room for {flush_timeout}s: no message was delivered") from error
                self.__producer.poll(1 if flush_timeout is None else min(1, flush_timeout))

    def _flush(self, topic: str, flush_timeout: Optional[float]) -> None:
        """Wait for the delivery of the queued messages, and raise `TimeoutError` after `flush_timeout` seconds with no delivery.

        A single `flush(flush_timeout)` would be a deadline for the whole queue, and a slow queue that still delivers would raise.
        """
        if flush_timeout is None:
            undelivered = self.__producer.flush()
        else:
            undelivered, waiting_since = len(self.__producer), time.monotonic()
            while undelivered:
                left = self.__producer.flush(min(1, flush_timeout))
                if left < undelivered:
                    undelivered, waiting_since = left, time.monotonic()
                elif time.monotonic() - waiting_since >= flush_timeout:
                    break
        if undelivered:
            raise TimeoutError(f"{undelivered} messages to Kafka topic {topic} were not delivered: no message was delivered for flush_timeout={flush_timeout}s")

    @staticmethod
    def _on_delivery(err, msg):
        """Callback for message delivery. The messages that `_purge` dropped have a purge error, and raise nothing."""
        if err is not None and err.code() in WithKafka.PURGE_ERRORS:
            return
        if err is not None:
            raise Exception(f"Message delivery failed: {err}, for message: {msg}")

    @staticmethod
    def _default_key_serializer(key: Optional[Any]) -> Optional[bytes]:
        if key is not None:
            return str(key).encode("utf-8")
        return None

    @staticmethod
    def _default_value_serializer(value: Mapping) -> bytes:
        return simplejson.dumps(value, ignore_nan=True).encode("utf-8")
