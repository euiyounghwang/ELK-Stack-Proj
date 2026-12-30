import time
import urllib3
from elasticsearch import Elasticsearch
import warnings

warnings.filterwarnings("ignore")
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


def collect_exporter_gc_metrics(es: Elasticsearch) -> list[dict]:
    """
    elasticsearch_exporter의
    - elasticsearch_jvm_gc_collection_seconds_count
    - elasticsearch_jvm_gc_collection_seconds_sum
    와 동일한 구조 및 값을 반환합니다.
    """
    stats = es.nodes.stats(metric="jvm")
    metrics = []

    for node_id, node in stats.get("nodes", {}).items():
        node_name = node.get("name", node_id)
        collectors = node.get("jvm", {}).get("gc", {}).get("collectors", {})

        for gc_name, gc_data in collectors.items():
            gc_count = gc_data.get("collection_count", 0)
            gc_time_sec = gc_data.get("collection_time_in_millis", 0) / 1000.0

            metrics.append({
                # Exporter 라벨 (name, gc)
                "name": node_name,
                "gc": gc_name,
                # Exporter 메트릭 값
                "elasticsearch_jvm_gc_collection_seconds_count": gc_count,
                "elasticsearch_jvm_gc_collection_seconds_sum": gc_time_sec,
            })

    return metrics


def calculate_gc_rate(prev_metrics: list[dict], curr_metrics: list[dict], elapsed_sec: float) -> list[dict]:
    """
    Prometheus의 rate(...[interval])와 동일한 초당 증가량 계산
    """
    prev_map = {(m["name"], m["gc"]): m for m in prev_metrics}
    rates = []

    for curr in curr_metrics:
        key = (curr["name"], curr["gc"])
        prev = prev_map.get(key)
        if not prev or elapsed_sec <= 0:
            continue

        d_count = curr["elasticsearch_jvm_gc_collection_seconds_count"] - prev["elasticsearch_jvm_gc_collection_seconds_count"]
        d_sum = curr["elasticsearch_jvm_gc_collection_seconds_sum"] - prev["elasticsearch_jvm_gc_collection_seconds_sum"]

        # 노드 재시작(카운터 리셋) 방어
        if d_count < 0 or d_sum < 0:
            continue

        rates.append({
            "name": curr["name"],
            "gc": curr["gc"],
            # rate(elasticsearch_jvm_gc_collection_seconds_count)
            "gc_count_rate_per_sec": round(d_count / elapsed_sec, 6),
            # rate(elasticsearch_jvm_gc_collection_seconds_sum) -> 0.05면 GC 점유율 5%
            "gc_time_rate_sec_per_sec": round(d_sum / elapsed_sec, 6),
            # 평균 GC 소요 시간 (ms)
            "avg_gc_pause_ms": round((d_sum / d_count) * 1000.0, 2) if d_count > 0 else 0.0,
        })

    return rates


if __name__ == "__main__":
    
    ''' Legacy versions (< 8.0). Older client releases use http_auth=("elastic", "your_password") instead of basic_auth '''
    es = Elasticsearch("https://localhost:9200", http_auth=("test", "test"), verify_certs=False)

    try:
        while True:
            # 1) Exporter 원본 누적 값 출력 (Prometheus /metrics 엔드포인트와 동일)
            t0 = time.monotonic()
            prev = collect_exporter_gc_metrics(es)
            # print("=== Raw Cumulative Metrics (Exporter 동일) ===")
            # for row in prev:
            #     print(row)

            # 2) 일정 시간 후 rate() 계산 출력
            time.sleep(15)
            t1 = time.monotonic()
            curr = collect_exporter_gc_metrics(es)

            # print("\n=== Rate Metrics (PromQL rate() 동일) ===")
            for row in calculate_gc_rate(prev, curr, t1 - t0):
                print(row)
    finally:
        es.close()
