import time
from elasticsearch import Elasticsearch
import urllib3
import warnings

warnings.filterwarnings("ignore")
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


def get_indexing_perfomrance(es):
    ''' Indexing Performance with latency'''

    def get_node_indexing_stats():
        stats = es.nodes.stats(metric="indices")
        results = {}
        
        for node_id, node_data in stats.get("nodes", {}).items():
            indexing = node_data.get("indices", {}).get("indexing", {})
            results[node_data["name"]] = {
                "index_total": indexing.get("index_total", 0),
                "index_time_in_millis": indexing.get("index_time_in_millis", 0),
                "index_current": indexing.get("index_current", 0),
            }
        return results

    try:
        while True:
            # Example: Calculate rate and average latency over a 5-second interval
            prev = get_node_indexing_stats()
            time.sleep(15)
            curr = get_node_indexing_stats()

            for node_name, metrics in curr.items():
                delta_docs = metrics["index_total"] - prev[node_name]["index_total"]
                delta_time_ms = metrics["index_time_in_millis"] - prev[node_name]["index_time_in_millis"]
                
                docs_per_sec = delta_docs / 5.0
                avg_latency_ms = (delta_time_ms / delta_docs) if delta_docs > 0 else 0.0

                '''
                [supplychain-logging-test-3] Rate: 83.00 docs/s | Avg Latency: 1.44 ms
                [supplychain-logging-test-1] Rate: 93.00 docs/s | Avg Latency: 1.14 ms
                [supplychain-logging-test-2] Rate: 78.80 docs/s | Avg Latency: 1.08 ms
                '''
                
                print(f"[{node_name}] Rate: {docs_per_sec:.2f} docs/s | Avg Latency: {avg_latency_ms:.2f} ms")

            time.sleep(30)

    finally:
        es.close()


if __name__ == "__main__":
    
    '''
    Use this script to monitor overall indexing throughput and latency per node.
    (.venv) ➜  python ./upgrade-script/es-http-connectiions.py
    '''
    ''' Legacy versions (< 8.0). Older client releases use http_auth=("elastic", "your_password") instead of basic_auth '''
    es = Elasticsearch("https://localhost:9200", http_auth=("test", "test"), verify_certs=False)
    
    get_indexing_perfomrance(es)