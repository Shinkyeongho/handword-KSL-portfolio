"""Compose 프로젝트의 MongoDB를 단일 멤버 복제 세트로 준비합니다. 다시 실행해도 됩니다."""
from ksl_events.services.mongo import initiate_replica_set


def main():
    initiate_replica_set()
    print("PASS: isolated MongoDB primary ready")


if __name__ == "__main__":
    main()
