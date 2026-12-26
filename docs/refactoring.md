# 리팩토링 기록

이 저장소의 실습 코드(`a0160ef`까지)를 2026-12-27에 다시 정리한 기록입니다. 실험의 순서와 판정, 명령 이름과 인자, 화면 출력, 저장 형식은 그대로 두고 먼저 구조만 바꿨습니다. 그 뒤 원래 코드에서 찾은 [문제 2가지](#고친-문제)를 따로 고쳤습니다. README와 [실험 상세](experiments.md)의 측정값은 정리하기 전 코드로 얻은 값이고, 새로 재지 않았습니다. 코드 작성과 시험 실행에는 Claude를 사용했습니다.

| 항목 | 이전 (`a0160ef`) | 이후 |
| --- | --- | --- |
| 구성 | 최상위 폴더에 파일 11개 | 명령 6개와 패키지 `ksl_events/` |
| 가장 긴 함수 | 115줄 (`reconcile_lab.py`의 `run`) | 26줄 |
| 40줄이 넘는 함수 | 6개 | 없음 |
| MongoDB 주소를 적은 곳 | 파일 4개, 5곳 | 1곳 |
| Kafka 주소를 적은 곳 | 파일 3개 | 1곳 |
| Spark 세션 설정 | 파일 2개 | 1곳 |
| 이벤트 내용 해시 함수 | 2개 (같은 값인지 시험으로 확인) | 1개 |
| 실행 코드의 파일과 줄 수 | 9개, 1,137줄 | 41개, 1,768줄 |
| 자동 시험 | 16개 | 65개 |

파일을 역할별로 나누고 설명을 붙여서 줄 수는 늘었습니다.

## 정리한 기준

1. 여러 곳에 적힌 값은 한 곳에 이름을 붙여 둔다.
2. 같은 일을 하는 코드는 함수 하나로 모은다.
3. 폴더는 역할로 나눈다.
4. 바뀔 부분은 표나 밖에서 넣어 주는 값으로 빼서, 늘어나거나 바뀌어도 나머지 코드는 고치지 않게 한다.

## 구조

최상위의 파일은 명령을 받는 짧은 파일이고, 실제 일은 [`ksl_events/`](../ksl_events)가 합니다.

```text
├── init_mongo.py, mobile_batch.py, recovery_lab.py      # 명령 (이름과 인자는 이전과 같음)
├── load_lab.py, reconcile_lab.py, reconcile_loader.py
├── ksl_events/
│   ├── settings.py   # 서비스 주소와 폴더
│   ├── contract/     # 이벤트 7종의 필드 표, 배치 검사, 재전송과 충돌 판정
│   ├── services/     # Kafka, MongoDB, Spark 연결
│   ├── recovery/     # DB 확정 뒤 실패시키고 다시 처리하는 실험
│   ├── load/         # 지연과 대기량을 재는 실험
│   └── reconcile/    # 수락 기록, Kafka, 원장을 맞대는 실험
└── tests/
```

`contract`는 다른 폴더를 불러 쓰지 않고, 세 실험은 서로를 불러 쓰지 않습니다. 이 방향은 [시험](../tests/test_structure.py)으로 지킵니다.

| 이전 파일 | 지금 위치 |
| --- | --- |
| `mobile_batch.py`의 검사 규칙 | [`contract/fields.py`](../ksl_events/contract/fields.py)(필드 표), [`contract/event.py`](../ksl_events/contract/event.py), [`contract/batch.py`](../ksl_events/contract/batch.py) |
| `recovery_lab.py`의 실험 순서 | [`recovery/drill.py`](../ksl_events/recovery/drill.py), 트랜잭션은 [`recovery/ledger.py`](../ksl_events/recovery/ledger.py) |
| `load_lab.py`의 계측 | [`load/drill.py`](../ksl_events/load/drill.py), [`load/tracker.py`](../ksl_events/load/tracker.py), [`load/latency.py`](../ksl_events/load/latency.py) |
| `reconcile_core.py` | [`reconcile/classify.py`](../ksl_events/reconcile/classify.py), [`reconcile/accept_log.py`](../ksl_events/reconcile/accept_log.py), [`reconcile/metrics.py`](../ksl_events/reconcile/metrics.py) |
| `reconcile_fixtures.py` | [`reconcile/fixtures.py`](../ksl_events/reconcile/fixtures.py) |
| `reconcile_lab.py`의 실험 순서 | [`reconcile/drill.py`](../ksl_events/reconcile/drill.py), 문제 고르기는 [`reconcile/injection.py`](../ksl_events/reconcile/injection.py) |
| `spark_lab.py` | [`services/spark.py`](../ksl_events/services/spark.py) |

## 바뀌는 부분을 밖으로 뺀 곳

- **이벤트 필드 표**: 이벤트 종류와 화면마다 필요한 필드를 `if`로 더하고 빼던 것을 [`SHAPES`](../ksl_events/contract/fields.py) 표로 바꿨습니다. 이벤트나 필드가 늘어나면 표만 고칩니다.
- **대사 실험의 구성 요소**: [`ReconcileDrill`](../ksl_events/reconcile/drill.py)은 수락, 토픽, 원장, 적재기, 결과 폴더를 밖에서 받습니다. 실제 실행에서는 Kafka, MongoDB, Spark를 넣고, 시험에서는 메모리에 만든 것을 넣어 같은 순서를 1초 안에 실행합니다.
- **실패시킬 지점**: [`RecoveryDrill`](../ksl_events/recovery/drill.py)은 DB 확정 뒤에 할 일을 `after_commit`으로 받습니다. 첫 실행에는 오류를 내는 함수를, 다시 실행할 때는 아무것도 하지 않는 함수를 넣습니다.
- **접속 주소**: 세 실험의 `run`은 [`Endpoints`](../ksl_events/settings.py)를 받습니다. 기본값은 Compose 안에서 쓰는 이름입니다.

## 전후 비교

문제를 고치기 전에, 정리하기 전 코드와 구조만 바꾼 코드(`7c7cc9f`)를 같은 환경에서 실행해 비교했습니다. 결과는 [results.json](../evidence/refactoring-20261227/results.json)에 있습니다.

| 비교한 것 | 결과 |
| --- | --- |
| 명령 17가지의 종료 코드, 화면 출력, 결과 파일, MongoDB 문서와 인덱스, Kafka 기록 (기록 40개) | 모두 같음. 실행할 때마다 달라지는 이름과 시각, 부하 실험의 측정값은 빼고 비교 |
| 대사 실험의 요약과 [2026-12-21에 공개한 요약](../evidence/reconcile-summary.json) | 실행 이름과 시각을 뺀 12개 항목이 같음 (검사 38개 포함) |
| 무작위로 만든 배치 20,010개의 검사 결과와 오류 코드 | 모두 같음 |
| 무작위로 만든 대사 분류 20,000개, 지표 2,000개 | 모두 같음 |

이 비교는 Kafka 4.1.2, MongoDB 8.3 복제 세트, Spark 4.0.1과 worker 2개를 Docker 없이 한 컴퓨터에 켜서 실행했습니다. `compose.yaml`의 컨테이너로 실행하는 것은 GitHub의 [자동 검사](../.github/workflows/tests.yml)가 맡습니다.

달라진 점은 세 가지입니다.

- 실험의 판정이 어긋나면 이전에는 설명 없이 `AssertionError`로 끝났고, 지금은 무엇이 어긋났는지 함께 알려 줍니다.
- 대사 실험 안에서 파티션별 끝 위치를 비교할 때, 실행마다 바뀌던 순서를 파티션 번호순으로 맞췄습니다. 값은 같습니다.
- `reconcile_core.py`처럼 명령이 아닌 파일을 직접 불러 쓰던 코드는 새 위치에서 불러야 합니다.

## 자동 시험

```sh
python -m pip install -r requirements-test.txt
python -m unittest discover -v
```

`requirements-test.txt`를 설치하지 않으면 Kafka나 MongoDB 라이브러리가 필요한 시험 23개를 건너뛰고, 나머지는 표준 라이브러리만으로 실행합니다. 서비스는 켜지 않아도 됩니다.

- [`test_original_answers.py`](../tests/test_original_answers.py): 정리하기 전 코드의 답 9,040개를 기록해 두고 지금 코드의 답과 비교합니다. 기록은 [make_golden.py](../evidence/refactoring-20261227/make_golden.py)로 git에 남은 원래 코드에서 다시 만들 수 있습니다.
- [`test_reconcile_drill.py`](../tests/test_reconcile_drill.py): 대사 실험 전체를 메모리에서 실행해 공개한 요약과 비교합니다.
- [`test_recovery.py`](../tests/test_recovery.py), [`test_load.py`](../tests/test_load.py): 재처리, 되돌리기, 발행 간격, 대기량을 확인합니다. Spark 대신 간단한 대체 코드를 씁니다.

시험이 실수를 찾는지도 확인했습니다. 충돌 판정, 트랜잭션, 체크포인트 확인, p95 계산, 재적재 위치 등 71곳에 실수를 일부러 넣었습니다. 처음에는 12가지를 놓쳐 시험을 보강했고, 지금은 모두 찾습니다.

GitHub 자동 검사는 이 시험을 Ubuntu와 Windows, Python 3.10과 3.13에서 실행합니다. 따로 [재현 가이드](runbook.md)의 명령으로 Kafka, MongoDB, Spark를 켜서 세 실험을 실행하고, 대사 실험의 요약을 공개한 요약과 비교합니다.

## 고친 문제

구조를 정리하면서 원래 코드에도 있던 문제 2가지를 찾았습니다. 앱이 보내는 시각은 UTC 밀리초 형식이라 지금의 자료에서는 생기지 않지만, 입력 검사가 허용하는 형식에서는 결과가 달라졌습니다. 원래 코드에서 먼저 재현하고 커밋을 나눠 고쳤습니다. 시험은 고치기 전 코드에서 실패하고 고친 뒤 통과합니다.

| 문제 | 원인 | 고친 방법 | 시험 |
| --- | --- | --- | --- |
| `09:00:00.1Z`처럼 소수점 아래가 1, 2, 4, 5자리인 시각을 Python 3.11 이상은 받고 3.10(실습 컨테이너)은 거부 | Python 3.10의 `fromisoformat`은 3자리와 6자리만 읽음 | [`to_utc`](../ksl_events/contract/values.py)가 6자리로 맞춰 읽음 | [`test_mobile_batch.py`](../tests/test_mobile_batch.py)의 `test_every_fraction_length_is_read_the_same` |
| 같은 순간의 이벤트가 `Z`와 `+09:00`으로 적히면 지표에서 다른 분, 다른 5분 구간으로 셈 | 시각의 글자를 그대로 잘라 묶었음 | [지표](../ksl_events/reconcile/metrics.py)를 계산할 때 UTC로 바꾼 뒤 묶음 | [`test_reconcile.py`](../tests/test_reconcile.py)의 `test_same_moment_in_another_time_zone` |

고친 지표는 `Z`로 적힌 무작위 자료 1,000개에서 원래 지표와 같고, 여러 시간대가 섞인 1,000개에서는 시각을 모두 `Z`로 바꿔 원래 코드에 넣은 결과와 같습니다. 공개한 대사 실험의 결과도 그대로입니다.

## 확인하지 못한 것

- 처리 속도는 비교하지 않았습니다. README의 p95는 정리하기 전 코드의 값입니다.
- [실험 상세](experiments.md)에 있는 MongoDB 운영과 복구 검증, 워터마크, 스키마 변화 실습은 코드가 이 저장소에 없어 다시 실행하지 않았습니다.
- 팀의 AWS 서버와 앱에는 연결하지 않았습니다. 입력은 모두 합성 데이터입니다.
- 이전 측정 기록(`evidence/`의 2026-12-02, 2026-12-21 파일)은 고치지 않았습니다.
