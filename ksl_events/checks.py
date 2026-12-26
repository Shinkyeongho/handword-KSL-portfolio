"""실험이 끝까지 맞게 진행됐는지 확인하는 코드입니다."""


def require(condition, message):
    """assert와 달리 python -O로 실행해도 확인을 건너뛰지 않습니다."""
    if not condition:
        raise AssertionError(message)
