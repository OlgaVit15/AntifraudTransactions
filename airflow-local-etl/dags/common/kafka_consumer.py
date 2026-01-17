import logging
from typing import List, Set

from confluent_kafka import Consumer, KafkaException, KafkaError, TopicPartition
import json
import time
from datetime import datetime, timezone


log = logging.getLogger(__name__)


class KafkaMessageProcessor:

    def __init__(self, bootstrap_servers, topic, group_id="transaction_source",
                 auto_offset_reset="latest", enable_auto_commit=False,
                 key_deserializer=None, value_deserializer=None):

        self.config = {
            'bootstrap.servers': bootstrap_servers,
            'group.id': group_id,
            'auto.offset.reset': auto_offset_reset,
            'enable.auto.commit': enable_auto_commit,
        }
        self.consumer = Consumer(self.config)
        self.topic = topic
        self.consumer.subscribe([topic])
        log.info(f"KafkaConsumer инициализирован для топика: '{topic}' в группе: '{group_id}'")
        print(f"KafkaConsumer инициализирован для топика: '{topic}' в группе: '{group_id}'")

        # Десериализаторы по умолчанию
        self._key_deserializer = key_deserializer if key_deserializer else lambda k: k.decode('utf-8') if k else None
        self._value_deserializer = value_deserializer if value_deserializer else lambda v: v.decode(
            'utf-8') if v else None

    def _process_message(self, msg):
        """
        Вспомогательный метод для десериализации и форматирования сообщения.
        """
        if msg is None:
            return None
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                log.info(f"Reached end of partition {msg.partition()} at offset {msg.offset()}")
                return None
            else:
                raise KafkaException(msg.error())
        else:
            # Десериализуем ключ и значение
            key = self._key_deserializer(msg.key())
            value = self._value_deserializer(msg.value())

            timestamp_ms = msg.timestamp()[1]
            timestamp_dt = datetime.fromtimestamp(timestamp_ms / 1000) if timestamp_ms else None

            return {
                "key": key,
                "value": value,
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "timestamp_ms": timestamp_ms,
                "timestamp_dt": timestamp_dt,  # Добавлено для удобства
                "raw_message": msg  # Сохраняем оригинальное сообщение для коммита
            }

    def read_messages(self, poll_timeout, end_timestamp_ms, max_duration_sec=60) -> List[dict]:
        collected_messages = []
        log.info(
            f"Начало чтения всех текущих сообщений из топика '{self.topic}'. Завершение после прочтения всех доступных сообщений.")
        # Получаем информацию о партициях топика
        metadata = self.consumer.list_topics(topic=self.topic, timeout=10)
        if self.topic not in metadata.topics:
            log.error(f"Топик '{self.topic}' не найден.")
            return []

        # Получаем все партиции для данного топика
        partitions_info = metadata.topics[self.topic].partitions
        all_partitions = set(partitions_info.keys())

        if not all_partitions:
            log.warning(f"Топик '{self.topic}' не имеет партиций. Завершение.")
            return []

        log.info(f"Топик '{self.topic}' имеет партиции: {all_partitions}")

        start_time = time.time()

        try:
            while True:
                elapsed_time = time.time() - start_time
                if elapsed_time > max_duration_sec:
                    log.info(f"Лимит времени ({max_duration_sec}с) исчерпан. Прекращаем сбор.")
                    break

                msg = self.consumer.poll(poll_timeout)

                if msg is None:
                    # Нет новых сообщений в течение poll_timeout, выходим из цикла
                    log.debug(f"Нет новых сообщений в течение {poll_timeout}s. Завершение чтения.")
                    break

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        # Достигнут конец конкретной партиции
                        log.info(f"Достигнут конец партиции {msg.topic()}[{msg.partition()}] "
                                 f"при смещении {msg.offset()}")
                        continue  # Продолжаем ждать другие сообщения
                    else:
                        log.error(f"Ошибка при получении сообщения: {msg.error()}")
                        break  # Выходим при других ошибках
                #
                # ts_type, ts_value = msg.timestamp()
                #
                # if ts_value > end_timestamp_ms:
                #     log.info(f"Достигнут временной предел: {ts_value} > {end_timestamp_ms}. Прекращаем чтение.")
                #     break

                processed_msg = self._process_message(msg)
                if processed_msg:
                    collected_messages.append(processed_msg)
                    # log.info(f"Получено: offset={processed_msg['offset']}, timestamp={processed_msg['timestamp_dt']}")
                    # print(f"Получено: offset={processed_msg['offset']}, timestamp={processed_msg['timestamp_dt']}")

        except Exception as e:
            log.error(f"Произошла ошибка при чтении сообщений: {e}", exc_info=True)

        return collected_messages

    # def read_n_messages(self, count, poll_timeout=1.0, max_total_wait_time=60.0) -> List[dict]:
    #     """
    #     Читает указанное количество сообщений из топика.
    #     """
    #     collected_messages = []
    #     start_time = time.time()
    #     log.info(f"Попытка прочитать {count} сообщений из топика '{self.topic}'...")
    #     print(f"Попытка прочитать {count} сообщений из топика '{self.topic}'...")
    #
    #     while len(collected_messages) < count:
    #         if time.time() - start_time > max_total_wait_time:
    #             log.info(f"Внимание: Превышено максимальное время ожидания ({max_total_wait_time}s). "
    #                      f"Возвращено {len(collected_messages)} из {count} сообщений.")
    #             print(f"Внимание: Превышено максимальное время ожидания ({max_total_wait_time}s). "
    #                   f"Возвращено {len(collected_messages)} из {count} сообщений.")
    #             break
    #
    #         msg = self.consumer.poll(poll_timeout)  # poll() возвращает один ConsumerRecord или None
    #
    #         processed_msg = self._process_message(msg)
    #         if processed_msg:
    #             collected_messages.append(processed_msg)
    #             log.info(f"Получено: offset={processed_msg['offset']}, timestamp={processed_msg['timestamp_dt']}")
    #             print(f"Получено: offset={processed_msg['offset']}, timestamp={processed_msg['timestamp_dt']}")
    #         elif msg is not None and msg.error() is None:
    #             log.info(f"Нет новых сообщений в течение {poll_timeout}s, ожидаем...")
    #             pass  # Просто нет новых сообщений в этот интервал
    #
    #     if collected_messages and not self.config['enable.auto.commit']:
    #         self.consumer.commit(asynchronous=False)
    #         log.info(f"Коммиты смещений выполнены для {len(collected_messages)} сообщений.")
    #     elif not collected_messages:
    #         log.info("Сообщений для коммита не было.")
    #
    #     return collected_messages

    def seek_to_timestamp(self, target_timestamp_ms: int) -> int:
        attempts = 5
        partitions = []
        while attempts > 0:
            partitions = self.consumer.assignment()
            if partitions:
                break
            self.consumer.poll(1.0)
            attempts -= 1

        if not partitions:
            log.error("Не удалось получить назначения партиций за отведенное время.")
            return -1

        search_partitions = []
        for p in partitions:
            search_partitions.append(TopicPartition(p.topic, p.partition, target_timestamp_ms))

        offsets = self.consumer.offsets_for_times(search_partitions, timeout=5.0)

        if not offsets:
            log.warning("Офсеты для указанного времени не найдены (возможно, данные слишком старые или из будущего).")
            return -1

        for p in offsets:
            if p.offset != -1:
                log.info(f"Партиция {p.partition}: найдено смещение {p.offset}")
                self.consumer.seek(p)
                return 1
            else:
                log.warning(f"Партиция {p.partition}: сообщения не найдены, seek не выполнен.")
                return -1

    def read_from_timestamp(self, start_dttm: int, poll_timeout, end_timestamp_ms, max_total_wait_time=60.0):
        log.info(f"Позиционирование потребителя на время: {datetime.fromtimestamp(start_dttm/1000)} {start_dttm} ms")
        flg = self.seek_to_timestamp(start_dttm)
        log.info(f"Начинаем читать сообщения после позиционирования.")
        # consumer будет читать с новых смещений
        if flg > -1:
            return self.read_messages(poll_timeout, end_timestamp_ms)
        else:
            return None

    def close(self):
        """Закрывает KafkaConsumer."""
        self.consumer.close()
        print("KafkaConsumer закрыт.")


def json_deserializer(v):
    if v is None:
        return None
    try:
        return json.loads(v.decode('utf-8'))
    except json.JSONDecodeError:
        print(f"Предупреждение: Не удалось десериализовать JSON: {v}")
        return v.decode('utf-8')  # Вернуть как обычную строку, если не JSON


def process_kafka_messsages(kafka_srvrs: str, topic: str, poll_timeout: int, last_loaded_dttm, end_timestamp_ms) -> List[dict]:
    KAFKA_BOOTSTRAP_SERVERS = kafka_srvrs
    KAFKA_TOPIC = topic  # Измените на имя вашего топика

    processor = None
    try:
        processor = KafkaMessageProcessor(
            KAFKA_BOOTSTRAP_SERVERS,
            KAFKA_TOPIC,
            value_deserializer=json_deserializer
        )

        log.info("\n--- Чтение 5 сообщений ---")

        messages = processor.read_from_timestamp(last_loaded_dttm+1, poll_timeout, end_timestamp_ms)
        log.info(messages)

        return messages

    except KafkaException as e:
        print(f"Критическая ошибка Kafka: {e}")
    except Exception as e:
        print(f"Неизвестная ошибка: {e}")
    finally:
        if processor:
            processor.close()
