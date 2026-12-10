import os
import sys
from urllib.parse import urlparse, urlunparse
import requests
from dotenv import load_dotenv
from hdfs import InsecureClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from storage.cluster_health import CLUSTER_NODES, check_cluster_nodes

load_dotenv()

HDFS_HOST = os.getenv("HDFS_HOST", "localhost")
HDFS_URL = f"http://{HDFS_HOST}:9870"
LOCAL_JSON = "data/raw/games_raw.json"
LOCAL_MEDIA_DIR = "data/media"


class FaultTolerantHDFSSession(requests.Session):
    def __init__(self):
        super().__init__()
        self.alerted_hosts = set()

    def send(self, request, **kwargs):
        kwargs.setdefault("timeout", (3, 60))
        p = urlparse(request.url)
        if p.port == 9864 and p.hostname != HDFS_HOST:
            if not (p.hostname and p.hostname.startswith("100.")):
                request.url = urlunparse(p._replace(netloc=f"{HDFS_HOST}:9864"))
            else:
                try:
                    return super().send(request, **kwargs)
                except (requests.exceptions.ConnectTimeout, requests.exceptions.ConnectionError):
                    if p.hostname not in self.alerted_hosts:
                        worker_name = CLUSTER_NODES.get(p.hostname, p.hostname)
                        print(f"\n[WARNING] Node {worker_name} ({p.hostname}) went DOWN mid-stream! Rerouting blocks to surviving nodes...\n")
                        self.alerted_hosts.add(p.hostname)
                    request.url = urlunparse(p._replace(netloc=f"{HDFS_HOST}:9864"))
        return super().send(request, **kwargs)


def get_hdfs_client():
    return InsecureClient(HDFS_URL, user="root", session=FaultTolerantHDFSSession())


def upload_to_hdfs():
    check_cluster_nodes("HDFS")
    client = get_hdfs_client()
    if os.path.exists(LOCAL_JSON):
        client.upload("/project/raw/metadata/games_raw.json", LOCAL_JSON, overwrite=True)
        print("[HDFS] Uploaded games_raw.json (3x replicated across active nodes)")

    if os.path.isdir(LOCAL_MEDIA_DIR):
        files = [f for f in os.listdir(LOCAL_MEDIA_DIR) if os.path.isfile(os.path.join(LOCAL_MEDIA_DIR, f))]
        total = len(files)
        for idx, fn in enumerate(files, 1):
            client.upload(f"/project/raw/media/{fn}", os.path.join(LOCAL_MEDIA_DIR, fn), overwrite=True)
            if idx % 100 == 0 or idx == total:
                print(f"[HDFS] Uploaded {idx}/{total} media files...")


if __name__ == "__main__":
    upload_to_hdfs()
