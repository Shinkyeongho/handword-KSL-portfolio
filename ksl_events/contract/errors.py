"""계약에 맞지 않는 입력을 알리는 오류입니다."""


class Invalid(ValueError):
    """code는 어긴 규칙, field는 그 규칙을 어긴 위치입니다."""

    def __init__(self, code, field):
        self.code = code
        self.field = field
        super().__init__(f"{code}: {field}")
