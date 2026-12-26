"""대사 실험을 한 번 실행합니다. 실행마다 새 토픽, 새 DB, 새 결과 폴더를 만듭니다."""
from datetime import datetime, timedelta, timezone
import json
import os
from uuid import uuid4

from ..services.kafka import TopicReader, create_topic, open_producer
from ..services.mongo import connect
from ..settings import COMPOSE, ROOT, RUNTIME
from .accept import AcceptStandIn
from .drill import ReconcileDrill
from .ledger_view import LedgerView
from .loader_process import LoaderProcess

PARTITIONS = 3
KOREA = timezone(timedelta(hours=9))
SCOPE = "synthetic input on one host; stand-in for the accept API; not the team server, app or AWS"


class ResultFolder:
    def __init__(self, path):
        self.path = path
        (path / "plans").mkdir(parents=True)

    def save(self, name, value):
        text = json.dumps(value, ensure_ascii=False, indent=2) + "\n"
        (self.path / name).write_text(text, encoding="utf-8")


def run(endpoints=COMPOSE):
    """모든 검사가 맞으면 0, 하나라도 어긋나면 1을 돌려줍니다."""
    session = f"{datetime.now(KOREA):%Y%m%d_%H%M%S}_{uuid4().hex[:8]}"
    topic = "ksl.reconcile." + session
    database = "sign_personal_reconcile_" + session.replace("_", "")
    results = ResultFolder(RUNTIME / ("reconcile_" + session))
    with connect(endpoints.mongo) as client:
        ledger = LedgerView(client[database])
        ledger.create_collections()
        create_topic(endpoints.broker, topic, PARTITIONS)
        loader = LoaderProcess(endpoints, topic, database, results.path)
        with open_producer(endpoints.broker, linger_ms=5) as producer:
            drill = ReconcileDrill(AcceptStandIn(producer, topic), TopicReader(endpoints.broker, topic, PARTITIONS),
                                   ledger, loader, results)
            outcome = drill.run()
    names = dict(session=session, topic=topic, partitions=PARTITIONS, database=database)
    return save_summary(results, names, outcome, drill.checks, loader.commands)


def save_summary(results, names, outcome, checks, commands):
    failed = checks.failed()
    results.save("summary.json", dict(
        created_at=datetime.now(timezone.utc).isoformat(),
        executed_by=os.environ.get("RECONCILE_EXECUTED_BY", "local_cli"),
        **names, **outcome, checks=checks.rows, passed=not failed, commands=commands, scope=SCOPE))
    print(json.dumps(dict(passed=not failed, checks=len(checks.rows), failed=failed,
                          output=str(results.path.relative_to(ROOT))), ensure_ascii=False, indent=2))
    return int(bool(failed))
