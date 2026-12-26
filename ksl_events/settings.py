"""실습이 쓰는 서비스 주소와 폴더입니다. Compose 안에서 쓰는 이름이 기본값입니다."""
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUNTIME = ROOT / "runtime"
FIXTURE_BATCH = ROOT / "fixtures/mobile_v1_batch.json"

REPLICA_SET = "rsAdvanced"
MONGO_HOST = "mongo-rs:27017"


@dataclass(frozen=True)
class Endpoints:
    """실험에 넣어 주는 연결 주소입니다. 다른 환경에서 실행할 때는 이 값만 바꿔 넣습니다."""
    broker: str = "kafka:9092"
    mongo: str = f"mongodb://{MONGO_HOST}/?replicaSet={REPLICA_SET}"


COMPOSE = Endpoints()
