"""입력 속도와 Spark 실행 간격을 정해 Kafka → Spark → MongoDB의 지연을 잽니다."""
import argparse


def main():
    parser = argparse.ArgumentParser(description="Measure Kafka to Spark to MongoDB latency.")
    parser.add_argument("--total", type=int, default=600)
    parser.add_argument("--rate", type=int, default=60)
    parser.add_argument("--trigger-ms", type=int, default=1000)
    args = parser.parse_args()
    if min(args.total, args.rate, args.trigger_ms) < 1:
        parser.error("--total, --rate and --trigger-ms must be positive")
    # 사용법과 인자 확인은 Kafka와 Spark 라이브러리가 없는 환경에서도 됩니다.
    from ksl_events.load.drill import LoadPlan, run
    run(LoadPlan(args.total, args.rate, args.trigger_ms))


if __name__ == "__main__":
    main()
