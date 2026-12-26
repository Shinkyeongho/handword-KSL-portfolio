"""Kafka 토픽 만들기, 발행, 처음부터 끝까지 읽기입니다."""
from contextlib import closing
import json

from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import NewTopic


def create_topic(broker, topic, partitions=1):
    with closing(KafkaAdminClient(bootstrap_servers=broker)) as admin:
        admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])


def open_producer(broker, **options):
    """모든 복제본이 받은 뒤에 발행 확인을 받는 발행기입니다."""
    return KafkaProducer(bootstrap_servers=broker, acks="all", **options)


class TopicReader:
    """토픽의 끝 위치를 확인하고, 그 위치까지의 기록을 읽습니다. 소비 위치를 저장하지 않습니다."""

    def __init__(self, broker, topic, partitions):
        self.broker = broker
        self.partitions = [TopicPartition(topic, number) for number in range(partitions)]

    def end_offsets(self):
        with closing(KafkaConsumer(bootstrap_servers=self.broker)) as consumer:
            ends = consumer.end_offsets(self.partitions)
        return {part.partition: ends[part] for part in self.partitions}

    def read_all(self):
        """(파티션, 오프셋, 이벤트)를 모두 돌려줍니다. 끝까지 읽지 못하면 오류입니다."""
        expected = sum(self.end_offsets().values())
        records = []
        with closing(KafkaConsumer(bootstrap_servers=self.broker, enable_auto_commit=False,
                                   consumer_timeout_ms=5000)) as consumer:
            consumer.assign(self.partitions)
            consumer.seek_to_beginning(*self.partitions)
            while len(records) < expected:
                polled = consumer.poll(timeout_ms=2000)
                if not polled:
                    break
                records += [(message.partition, message.offset, json.loads(message.value.decode("utf-8")))
                            for messages in polled.values() for message in messages]
        if len(records) != expected:
            raise AssertionError("Kafka scan did not reach the end offsets")
        return records
