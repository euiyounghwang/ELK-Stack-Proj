
import time
import urllib3
from elasticsearch import Elasticsearch
import warnings
warnings.filterwarnings("ignore")


# 자체 서명 인증서(Self-signed cert) 사용 시 발생하는 SSL 경고 메시지 비활성화
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

''' Legacy versions (>= 8.0). Recent client releases use http_auth=("elastic", "your_password") instead of basic_auth'''
# es = Elasticsearch("https://localhost:9200", basic_auth=("test", "test"), verify_certs=False)
''' Legacy versions (< 8.0). Older client releases use http_auth=("elastic", "your_password") instead of basic_auth '''
es = Elasticsearch("https://localhost:9200", http_auth=("test", "test"), verify_certs=False)


# 특정 인덱스(또는 "_all")의 검색 메트릭만 필터링하여 조회
stats = es.indices.stats(index="_all", metric="search")

search_metrics = stats["_all"]["total"]["search"]

query_total = search_metrics["query_total"]
query_time_ms = search_metrics["query_time_in_millis"]
query_current = search_metrics["query_current"]
fetch_total = search_metrics["fetch_total"]
fetch_time_ms = search_metrics["fetch_time_in_millis"]

avg_query_latency = (query_time_ms / query_total) if query_total > 0 else 0

print(f"누적 Query 요청 수: {query_total}")
print(f"누적 Query 소요 시간: {query_time_ms} ms")
print(f"평균 Query 지연 시간: {avg_query_latency:.3f} ms")
print(f"현재 진행 중인 Query 수: {query_current}")
print(f"누적 Fetch 요청 수 / 시간: {fetch_total}회 / {fetch_time_ms} ms")