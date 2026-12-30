

import urllib3
import time
from elasticsearch import Elasticsearch
import warnings

warnings.filterwarnings("ignore")
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


def get_http_connection(es):

    try:
        while True:
            stats = es.nodes.stats(metric="http")
            nodes = stats.get("nodes", {})

            total_current_open = 0
            total_opened = 0

            for node_id, node_data in nodes.items():
                http_stats = node_data.get("http", {})
                current_open = http_stats.get("current_open", 0)
                opened = http_stats.get("total_opened", 0)

                total_current_open += current_open
                total_opened += opened

                print(
                    f"{node_data.get('name', node_id)} ({node_id}): "
                    f"current_open={current_open}, total_opened={opened}"
                )

            '''
            supplychain-logging-test-1 (twql6587QKigF-h5IwDKmA): current_open=27, total_opened=5565794
            supplychain-logging-test-3 (XsJyIxzPSQmdvCj-5SvOYw): current_open=26, total_opened=2416553
            supplychain-logging-test-2 (3vF9B4rrSeKb9hifJABJOA): current_open=26, total_opened=2234985
            Cluster total -> current_open=79, total_opened=10217332
            '''
            print(f"Cluster total -> current_open={total_current_open}, total_opened={total_opened}")

            time.sleep(10)

    finally:
        es.close()


if __name__ == "__main__":
    
    '''
    (.venv) ➜  python ./upgrade-script/es-http-connectiions.py
    '''
    ''' Legacy versions (< 8.0). Older client releases use http_auth=("elastic", "your_password") instead of basic_auth '''
    es = Elasticsearch("https://localhost:9200", http_auth=("test", "test"), verify_certs=False)
    
    get_http_connection(es)
    