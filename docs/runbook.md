# 재현 가이드

## 환경

스택은 Apache Spark 4.0.1, Kafka 4.1.2, MongoDB 8.0 계열, PyMongo 4.18.3 및 kafka-python 3.0.13입니다. Docker Compose에서 Linux 컨테이너를 실행할 수 있어야 합니다. Compose는 Kafka 브로커 한 개, 단일 멤버 MongoDB replica set, 동일 물리 호스트 위의 Spark worker 두 개를 구성합니다. 포트를 호스트에 공개하지 않습니다.

최초 이미지 빌드는 이미지 레지스트리와 Python 패키지 저장소를, Spark 최초 실행은 Maven 저장소를 사용합니다. Spark의 Ivy 캐시와 체크포인트는 이 폴더의 `runtime/`에 저장됩니다. Docker 컨테이너가 이 폴더에 쓸 수 있어야 합니다.

## 실행

명령은 이 저장소의 루트에서 실행합니다. `ksl-portfolio`는 실습 전용 Compose 프로젝트 이름입니다.

```sh
docker compose -p ksl-portfolio --profile manual build driver
docker compose -p ksl-portfolio up -d --wait kafka mongo-rs spark-master spark-worker-a spark-worker-b
docker compose -p ksl-portfolio run --rm -T --no-deps driver /portfolio/init_mongo.py
```

MongoDB가 초기화되면 `PASS: isolated MongoDB primary ready`가 표시됩니다. 초기화 명령은 같은 프로젝트에서 다시 실행해도 됩니다.

```sh
docker compose -p ksl-portfolio run --rm -T --no-deps --use-aliases driver /portfolio/recovery_lab.py
docker compose -p ksl-portfolio run --rm -T --no-deps --use-aliases driver /portfolio/load_lab.py --total 600 --rate 60 --trigger-ms 500
docker compose -p ksl-portfolio run --rm -T --no-deps driver /portfolio/reconcile_lab.py
```

- 복구 실험은 `LAB_FAILURE_AFTER_DB_COMMIT` 예외를 의도적으로 일으킵니다. 이 로그 다음에 `db_committed=True checkpoint_commit=False`, 재처리 `read=10 applied=0`, 최종 `PASS`가 이어져야 합니다.
- 부하 실험은 워밍업 한 건을 지표에서 제외합니다. 마지막 `sent=600 stored=600 backlog=0` 및 `PASS`가 정합성 검사 기준입니다. p95와 대기량은 PC 및 실행 조건에 따라 달라집니다.
- 대사 실험은 Spark 배치 적재를 세 번(최초, 오프셋 재생, 누락분 재적재) 실행하며 Kafka와 MongoDB만 사용합니다. 마지막 출력의 `"passed": true`와 `"checks": 38`이 기준이고, 결과 파일은 `runtime/reconcile_<실행 시각>/`에 남습니다.
- 각 실행은 새 토픽, 새 DB, 새 체크포인트를 사용합니다. 경고나 오류를 조사할 때 stdout의 토픽·DB 이름을 함께 기록합니다.

기존 결과를 유지하면서 서비스를 중지합니다.

```sh
docker compose -p ksl-portfolio stop kafka mongo-rs spark-worker-a spark-worker-b spark-master
```
