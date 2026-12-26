"""적재기를 별도 프로세스로 실행합니다. 실제 적재 작업처럼 매번 새 Spark로 시작합니다."""
import json
import subprocess
import sys
import time

from ..settings import ROOT
from .loader import LoadPlan

LEDGER = "ledger"
STAGING = "ledger_staging"
TIMEOUT_SECONDS = 900
ERROR_TAIL = 2000


class LoaderProcess:
    """계획과 로그는 plans 폴더에, 건수는 결과 폴더에 남깁니다."""

    def __init__(self, endpoints, topic, database, folder):
        self.target = dict(topic=topic, broker=endpoints.broker, mongo=endpoints.mongo, database=database,
                           ledger=LEDGER, wrong_collection=STAGING)
        self.folder = folder
        self.commands = []

    def load(self, label, **positions):
        output = self.folder / f"loader-{label}.json"
        plan = LoadPlan(label=label, output=str(output), **self.target, **positions)
        plan_path = self.folder / "plans" / f"plan-{label}.json"
        plan_path.write_text(json.dumps(plan.to_json(), indent=2) + "\n", encoding="utf-8")
        self._run(label, [sys.executable, "-B", str(ROOT / "reconcile_loader.py"), "--plan", str(plan_path)])
        return json.loads(output.read_text(encoding="utf-8"))

    def _run(self, label, arguments):
        start = time.perf_counter()
        result = subprocess.run(arguments, capture_output=True, text=True, encoding="utf-8", errors="replace",
                                timeout=TIMEOUT_SECONDS)
        self.commands.append(dict(label=label, arguments=arguments, exit_code=result.returncode,
                                  elapsed_seconds=time.perf_counter() - start))
        log = self.folder / "plans" / f"loader-{label}.log"
        log.write_text(result.stdout + result.stderr, encoding="utf-8")
        if result.returncode:
            raise RuntimeError(f"loader {label} exited {result.returncode}: {result.stderr[-ERROR_TAIL:]}")
