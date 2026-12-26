"""MongoDB 연결과 복제 세트 준비입니다."""
import time

from pymongo import MongoClient
from pymongo.errors import OperationFailure
from pymongo.write_concern import WriteConcern

from ..settings import MONGO_HOST, REPLICA_SET

ALREADY_INITIALIZED = 23
# 과반수 멤버의 저널에 적힌 뒤에 쓰기 확인을 받습니다.
DURABLE = WriteConcern(w="majority", j=True)


def connect(address, timeout_ms=10000):
    return MongoClient(address, serverSelectionTimeoutMS=timeout_ms)


def initiate_replica_set(timeout_seconds=60):
    """단일 멤버 복제 세트를 만들고, 쓸 수 있을 때까지 기다립니다. 이미 만들었으면 기다리기만 합니다."""
    with connect(f"mongodb://{MONGO_HOST}/?directConnection=true", timeout_ms=5000) as client:
        try:
            client.admin.command("replSetInitiate", {
                "_id": REPLICA_SET, "members": [{"_id": 0, "host": MONGO_HOST}]})
        except OperationFailure as error:
            if error.code != ALREADY_INITIALIZED:
                raise
        deadline = time.monotonic() + timeout_seconds
        while not client.admin.command("hello").get("isWritablePrimary"):
            if time.monotonic() >= deadline:
                raise TimeoutError("Local MongoDB did not elect a primary")
            time.sleep(0.5)
