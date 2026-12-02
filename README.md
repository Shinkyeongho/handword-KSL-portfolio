# KSL Event Pipeline Lab

수어 학습 앱에서 나온 이벤트를 **검증하고, 장애 뒤 중복 없이 복구하고, 처리 지연을 계측**하는 개인 데이터 엔지니어링 프로젝트입니다. 모바일 앱과 AWS 연동을 구축한 팀 프로젝트의 이벤트 계약을 출발점으로 삼았습니다. 이 저장소의 코드는 합성 데이터로 실행할 수 있는 개인 실습입니다. [공식 팀 제출본](https://github.com/encore-ai-campus/mlo-02-p3-team2/tree/98de9883940b9f605fee0da169c54ff2a211ed83)

## 팀 프로젝트에서 개인 심화로

```mermaid
flowchart LR
    subgraph TEAM["팀 프로젝트 · 실제 서비스 연동"]
        direction TB
        A["iOS·Android 학습 이벤트"] --> B["API · Kafka · Spark"]
        B --> C["AWS MongoDB 원장"]
        C --> D["DB 담당 기여: 원장 대조·조회 인덱스"]
    end
    subgraph LAB["개인 심화 · 독립 Docker 환경"]
        direction TB
        E["입력 품질: 모바일 이벤트 7종·스키마 변화"] --> F["복구: DB 확정 후 체크포인트 전 오류 주입"]
        F --> G["집계: 지연 이벤트 보정·학습 단위 모델링"]
        G --> H["성능: 배치 실행 간격에 따른 p95·대기량 측정"]
    end
    B -.->|공개 이벤트 계약을 기반으로 재현| E
    classDef team fill:#dbeafe,stroke:#2563eb,color:#172554;
    classDef lab fill:#dcfce7,stroke:#15803d,color:#052e16;
    class A,B,C,D team;
    class E,F,G,H lab;
```

| 사례 | 문제와 설계 판단 | 검증 결과 |
|---|---|---|
| 팀 기여 · AWS 조회 | 토픽별 최근·범위 조회에 `topic`과 `offset` 복합 인덱스를 적용했습니다. | 조사 문서 **73 → 10건**, 반환 내용과 순서 유지. [팀 검증 기록](https://github.com/encore-ai-campus/mlo-02-p3-team2/blob/98de9883940b9f605fee0da169c54ff2a211ed83/docs/verification.md) |
| 개인 · 재처리 정합성 | DB 트랜잭션 확정 뒤 Spark 배치 완료 기록 전에 오류를 주입했습니다. 같은 체크포인트로 재시작하고 원장과 집계를 대조했습니다. | **10건 재처리·추가 반영 0건**, 7종 집계 일치. [복구 실험 코드](recovery_lab.py) · [검증 조건](docs/experiments.md) |
| 개인 · 처리 지연 | 초당 약 60건을 유지하고 Spark 실행 간격만 1초에서 0.5초로 바꿨습니다. | 약 10초·조건별 3회에서 전체 p95 중앙값 **1,278.5 → 891.8ms (−30.2%)**, 매회 600건 적재. [전체 측정표](docs/experiments.md) · [사용자 재현 로그](evidence/load-600-user.txt) |

## 로컬에서 검증하기

소스 폴더에서 Python 3.10 이상으로 입력 검증기를 실행합니다. 이벤트 검증과 테스트는 표준 라이브러리만 사용합니다.

```sh
python -m unittest discover -v
python mobile_batch.py fixtures/mobile_v1_batch.json fixtures/mobile_v1_batch.json
```

두 번째 명령의 요약은 신규 10건, 동일 입력 재전송 10건입니다. Kafka·Spark·MongoDB 통합 실습에는 Docker Compose와 처음 실행할 때 이미지 및 Spark Kafka 커넥터를 내려받을 수 있는 환경이 필요합니다. 의존성 버전과 명령은 [재현 가이드](docs/runbook.md)에 있습니다.

## 무엇을 설명할 수 있는가

- **왜 고유 키만으로 집계 중복을 막기 어려운가.** 같은 이벤트를 건너뛰는 판단과 원장·집계의 트랜잭션이 어떤 장애 경계를 보호하는지 설명할 수 있습니다.
- **늦게 도착한 이벤트를 어떻게 다룰 것인가.** 스트리밍의 워터마크 기준과 Kafka 원문으로 특정 시간 창을 재계산하는 보정 경로를 비교했습니다.
- **왜 지연과 대기량을 함께 보는가.** 대기량은 한 시점의 미완료 건수, p95는 이벤트별 지연 분포의 95번째 백분위수입니다.

[설계·실험 상세와 미검증 범위](docs/experiments.md) · [실행 재현 가이드](docs/runbook.md)
