"""배치 파일을 보낸 순서대로 검사합니다."""
from .batch import MAX_BYTES, validate_batch
from .errors import Invalid


def check_files(paths):
    """파일마다 결과를 하나씩 돌려줍니다. event_id는 이번 실행 안에서만 기억합니다."""
    seen = {}
    for path in paths:
        yield dict(file=path.name, **_check_file(path, seen))


def _check_file(path, seen):
    try:
        with path.open("rb") as handle:
            return validate_batch(handle.read(MAX_BYTES + 1), seen)
    except Invalid as error:
        return dict(passed=False, code=error.code, field=error.field)
    except OSError:
        return dict(passed=False, code="FILE_READ")
