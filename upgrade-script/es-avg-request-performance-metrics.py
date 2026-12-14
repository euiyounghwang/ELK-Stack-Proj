import time
from datetime import datetime
import urllib3
import matplotlib.pyplot as plt
from elasticsearch import Elasticsearch

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

''' Legacy versions (< 8.0). Older client releases use http_auth=("elastic", "your_password") instead of basic_auth '''
es = Elasticsearch("https://localhost:9200", http_auth=("test", "test"), verify_certs=False)


'''
Search Rate (req/s): (현재 query_total - 이전 query_total) / 경과 시간(초)
Search Latency (ms): (현재 query_time_in_millis - 이전 query_time_in_millis) / (현재 query_total - 이전 query_total)
'''

def get_search_counters():
    # X-Pack 노드 모니터링과 동일한 nodes.stats의 indices.search 메트릭 조회
    stats = es.nodes.stats(metric="indices", index_metric="search")
    total_query = 0
    total_time_ms = 0

    for node_data in stats["nodes"].values():
        search_stats = node_data["indices"]["search"]
        total_query += search_stats["query_total"]
        total_time_ms += search_stats["query_time_in_millis"]

    return total_query, total_time_ms


# 수집 설정 (예: 2초 간격으로 15회 샘플링 = 총 30초)
INTERVAL_SEC = 2
SAMPLES = 15

timestamps = []
search_rates = []      # req/s
search_latencies = []  # ms

prev_query, prev_time_ms = get_search_counters()
prev_ts = time.perf_counter()

print("X-Pack Search Request 메트릭 수집 시작...")

for i in range(SAMPLES):
    time.sleep(INTERVAL_SEC)

    curr_query, curr_time_ms = get_search_counters()
    curr_ts = time.perf_counter()

    dt = curr_ts - prev_ts
    delta_query = curr_query - prev_query
    delta_time_ms = curr_time_ms - prev_time_ms

    # 초당 요청 수 (QPS) 및 구간 평균 지연 시간 (ms) 계산
    rate = delta_query / dt if dt > 0 else 0.0
    latency = (delta_time_ms / delta_query) if delta_query > 0 else 0.0

    now_str = datetime.now().strftime("%H:%M:%S")
    timestamps.append(now_str)
    search_rates.append(rate)
    search_latencies.append(latency)

    print(f"[{now_str}] Search Rate: {rate:.2f} /s | Search Latency: {latency:.2f} ms")

    prev_query, prev_time_ms, prev_ts = curr_query, curr_time_ms, curr_ts

# X-Pack Stack Monitoring 스타일 그래프 그리기
fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(10, 6), sharex=True)
fig.suptitle("Elasticsearch Search Request Metrics (X-Pack Style)", fontsize=13, fontweight="bold")

# 상단: Search Request Rate (/s)
ax1.plot(timestamps, search_rates, color="#00BFB3", marker="o", linewidth=2, label="Search Rate (/s)")
ax1.fill_between(timestamps, search_rates, color="#00BFB3", alpha=0.15)
ax1.set_ylabel("Requests / sec")
ax1.set_title("Search Rate", loc="left", fontsize=10)
ax1.grid(True, linestyle="--", alpha=0.5)
ax1.legend(loc="upper right")

# 하단: Search Latency (ms)
ax2.plot(timestamps, search_latencies, color="#F04E98", marker="o", linewidth=2, label="Search Latency (ms)")
ax2.fill_between(timestamps, search_latencies, color="#F04E98", alpha=0.15)
ax2.set_ylabel("Latency (ms)")
ax2.set_xlabel("Time")
ax2.set_title("Search Latency", loc="left", fontsize=10)
ax2.grid(True, linestyle="--", alpha=0.5)
ax2.legend(loc="upper right")

plt.xticks(rotation=45)
plt.tight_layout()
plt.savefig("es_xpack_search_metrics.png", dpi=150)
plt.show()
