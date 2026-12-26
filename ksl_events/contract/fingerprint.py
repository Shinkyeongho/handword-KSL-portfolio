"""이벤트 내용의 해시입니다. 같은 event_id가 다시 왔을 때 같은 내용인지 비교합니다."""
import hashlib
import json


def fingerprint(event):
    """필드 순서와 띄어쓰기가 달라도 내용이 같으면 같은 값입니다."""
    data = json.dumps(event, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(data.encode("ascii")).hexdigest()
