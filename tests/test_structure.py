"""코드 구조의 약속과, 여러 파일에 적힌 값이 서로 맞는지 확인합니다. 규칙은 docs/refactoring.md에 있습니다."""
import ast
import re
import subprocess
import sys
import unittest

from .support import ROOT

PACKAGE = ROOT / "ksl_events"
COMMANDS = {"init_mongo", "load_lab", "mobile_batch", "reconcile_lab", "reconcile_loader", "recovery_lab"}
EXPERIMENTS = {"recovery", "load", "reconcile"}
MAX_COLUMNS, MAX_FUNCTION_LINES = 120, 40


def read(path):
    return path.read_text(encoding="utf-8")


def sources():
    return [*sorted(ROOT.glob("*.py")), *sorted(PACKAGE.rglob("*.py")), *sorted((ROOT / "tests").glob("*.py"))]


def imported_parts(path):
    """같은 패키지에서 불러온 모듈의 첫 이름입니다. ..services.kafka는 services입니다."""
    for node in ast.walk(ast.parse(read(path))):
        if isinstance(node, ast.ImportFrom) and node.level == 2:
            yield node.module.split(".")[0]


class Structure(unittest.TestCase):
    def test_line_and_function_length(self):
        for path in sources():
            text = read(path)
            for number, line in enumerate(text.splitlines(), 1):
                self.assertLessEqual(len(line), MAX_COLUMNS, f"{path}:{number}")
            for node in ast.walk(ast.parse(text)):
                if isinstance(node, ast.FunctionDef):
                    self.assertLessEqual(node.end_lineno - node.lineno + 1, MAX_FUNCTION_LINES, f"{path} {node.name}")

    def test_every_module_is_described(self):
        for path in sources():
            self.assertTrue(ast.get_docstring(ast.parse(read(path))), path)

    def test_only_commands_are_at_the_root(self):
        self.assertEqual({path.stem for path in ROOT.glob("*.py")}, COMMANDS)

    def test_parts_depend_in_one_direction(self):
        """계약은 다른 폴더를 모르고, 실험끼리는 서로 불러 쓰지 않습니다."""
        allowed = {"contract": set(), "services": {"settings"},
                   **{name: {"contract", "services", "settings", "checks"} for name in EXPERIMENTS}}
        for part, others in allowed.items():
            for path in (PACKAGE / part).glob("*.py"):
                self.assertLessEqual(set(imported_parts(path)), others, path)

    def test_addresses_are_written_once(self):
        for path in PACKAGE.rglob("*.py"):
            if path.name != "settings.py":
                self.assertNotRegex(read(path), r"kafka:9092|mongo-rs|rsAdvanced", path)

    def test_usage_needs_no_extra_library(self):
        """Kafka나 Spark가 없는 컴퓨터에서도 사용법을 볼 수 있습니다. -S는 설치한 라이브러리를 숨깁니다."""
        for name in ("load_lab", "mobile_batch", "reconcile_loader"):
            result = subprocess.run([sys.executable, "-S", "-B", f"{name}.py", "--help"], cwd=ROOT,
                                    capture_output=True, text=True, encoding="utf-8", timeout=30)
            self.assertEqual((result.returncode, result.stderr), (0, ""), name)
            self.assertIn(f"usage: {name}.py", result.stdout)


class SameValuesEverywhere(unittest.TestCase):
    def test_versions(self):
        """Spark 커넥터는 Spark와, 시험용 라이브러리는 컨테이너와 같은 버전이어야 합니다."""
        dockerfile, spark = read(ROOT / "Dockerfile"), read(PACKAGE / "services/spark.py")
        self.assertEqual(re.search(r"spark-sql-kafka\S+:([\d.]+)", spark)[1],
                         re.search(r"FROM apache/spark:([\d.]+)", dockerfile)[1])
        for line in read(ROOT / "requirements-test.txt").splitlines():
            if not line.startswith("#"):
                self.assertIn(line, dockerfile)

    def test_compose_names(self):
        compose = read(ROOT / "compose.yaml")
        settings, spark = read(PACKAGE / "settings.py"), read(PACKAGE / "services/spark.py")
        self.assertIn(re.search(r'broker: str = "(\S+)"', settings)[1], compose)
        self.assertIn(re.search(r'REPLICA_SET = "(\S+)"', settings)[1], compose)
        self.assertIn(re.search(r'SPARK_PYTHONPATH = "(\S+)"', spark)[1], compose)
        self.assertIn(re.search(r'"spark.driver.host": "(advanced\S+)"', spark)[1], compose)

    def test_links_in_documents(self):
        for path in [ROOT / "README.md", *(ROOT / "docs").glob("*.md"), *(ROOT / "evidence").glob("*.md")]:
            for link in re.findall(r"\]\((?!https?://|#)([^)#]+)", read(path)):
                self.assertTrue((path.parent / link).exists(), f"{path.name}: {link}")

    def test_commands_in_the_guide_exist(self):
        for name in re.findall(r"/portfolio/(\w+)\.py", read(ROOT / "docs/runbook.md")):
            self.assertIn(name, COMMANDS)


if __name__ == "__main__":
    unittest.main()
