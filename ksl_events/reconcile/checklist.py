"""예상값과 실제값을 하나씩 비교해 모두 남깁니다. 어긋나도 멈추지 않아 한 번에 전체를 볼 수 있습니다."""


class Checklist:
    def __init__(self):
        self.rows = []

    def expect(self, name, actual, wanted):
        self.rows.append(dict(check=name, expected=wanted, actual=actual, passed=actual == wanted))

    def expect_all(self, stage, report, wanted):
        for key, value in wanted.items():
            self.expect(f"{stage}: {key}", report[key], value)

    def failed(self):
        return [row for row in self.rows if not row["passed"]]
