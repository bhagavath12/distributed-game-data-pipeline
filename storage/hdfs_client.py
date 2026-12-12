import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import os
import re
import socket
import sys
import threading
import time
from urllib.parse import urlparse, urlunparse
import requests
from requests.adapters import HTTPAdapter
from dotenv import load_dotenv
from hdfs import InsecureClient
from hdfs.util import HdfsError

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from storage.cluster_health import CLUSTER_NODES, MASTER_IP, check_cluster_nodes

load_dotenv()

HDFS_HOST = os.getenv("HDFS_HOST", MASTER_IP)
HDFS_URL = f"http://{HDFS_HOST}:9870"
LOCAL_JSON = "data/raw/games_raw.json"
LOCAL_MEDIA_DIR = "data/media"
HDFS_MEDIA_DIR = "/project/raw/media"
COOLDOWN_SECONDS = 60
REPLICATION_FACTOR = 4
MAX_UPLOAD_WORKERS = 15
ALL_DATANODE_IPS = list(CLUSTER_NODES.keys())


def check_replication_ports():
    print("\n[HDFS] Checking WebHDFS (9864) & Replication Transfer (9866) ports on all 4 DataNodes:")
    for ip in ALL_DATANODE_IPS:
        name = CLUSTER_NODES[ip]
        p9864 = False
        p9866 = False
        try:
            with socket.create_connection((ip, 9864), timeout=1.5):
                p9864 = True
        except OSError:
            pass
        try:
            with socket.create_connection((ip, 9866), timeout=1.5):
                p9866 = True
        except OSError:
            pass

        if p9864 and p9866:
            print(f"  [ONLINE]   {name} ({ip}) - ports 9864 & 9866 open")
        elif p9864 and not p9866:
            print(f"  [WARNING]  {name} ({ip}) - port 9864 open, but 9866 BLOCKED (run: sudo ufw allow in on tailscale0)")
        else:
            print(f"  [OFFLINE]  {name} ({ip}) - unreachable, will bypass on error")
    print()


class FaultTolerantHDFSSession(requests.Session):
    def __init__(self, datanode_ips: list[str] = None):
        super().__init__()
        self.datanode_ips = datanode_ips or list(ALL_DATANODE_IPS)
        self.bad_hosts = {}
        self._lock = threading.Lock()
        adapter = HTTPAdapter(pool_connections=MAX_UPLOAD_WORKERS * 2, pool_maxsize=MAX_UPLOAD_WORKERS * 2)
        self.mount("http://", adapter)

    def mark_host_bad(self, host: str, reason: str = "connection error"):
        if not host:
            return
        now = time.time()
        with self._lock:
            already_alerted = host in self.bad_hosts and (now - self.bad_hosts[host]) < COOLDOWN_SECONDS
            self.bad_hosts[host] = now
        if not already_alerted:
            node_name = CLUSTER_NODES.get(host, host)
            print(f"\n[WARNING] Node {node_name} ({host}) hit a {reason}! Rerouting to surviving nodes...\n")

    def is_host_in_cooldown(self, host: str) -> bool:
        with self._lock:
            if host not in self.bad_hosts:
                return False
            if (time.time() - self.bad_hosts[host]) >= COOLDOWN_SECONDS:
                del self.bad_hosts[host]
                return False
            return True

    def get_healthy_datanode(self) -> str:
        for ip in self.datanode_ips:
            if not self.is_host_in_cooldown(ip):
                return ip
        return self.datanode_ips[0]

    def send(self, request, **kwargs):
        kwargs.setdefault("timeout", (3, 60))
        p = urlparse(request.url)
        if p.port == 9864:
            target_host = p.hostname
            if not (target_host and target_host in self.datanode_ips) or self.is_host_in_cooldown(target_host):
                target_host = self.get_healthy_datanode()
                request.url = urlunparse(p._replace(netloc=f"{target_host}:9864"))
            try:
                return super().send(request, **kwargs)
            except (requests.exceptions.ConnectTimeout, requests.exceptions.ConnectionError):
                self.mark_host_bad(target_host, "connection timeout on port 9864")
                fallback = self.get_healthy_datanode()
                request.url = urlunparse(p._replace(netloc=f"{fallback}:9864"))
        return super().send(request, **kwargs)


def upload_file_resilient(client: InsecureClient, session: FaultTolerantHDFSSession, hdfs_path: str, local_path: str, retries: int = 5):
    for attempt in range(retries):
        try:
            client.upload(hdfs_path, local_path, overwrite=True, replication=REPLICATION_FACTOR)
            return
        except (HdfsError, requests.RequestException, OSError) as exc:
            err_msg = str(exc)
            for ip in re.findall(r"100\.\d+\.\d+\.\d+", err_msg):
                session.mark_host_bad(ip, "block transfer failure on port 9866")
            if attempt < retries - 1:
                time.sleep(1.5)
            else:
                raise


def get_existing_hdfs_media(client: InsecureClient) -> dict:
    try:
        client.makedirs(HDFS_MEDIA_DIR)
        entries = client.list(HDFS_MEDIA_DIR, status=True)
        return {
            name: (meta.get("length", -1), meta.get("replication", 0))
            for name, meta in entries
            if meta.get("type") == "FILE"
        }
    except Exception:
        return {}


def get_hdfs_client() -> InsecureClient:
    session = FaultTolerantHDFSSession(ALL_DATANODE_IPS)
    return InsecureClient(HDFS_URL, user="root", session=session)


def upload_to_hdfs(force: bool = False, workers: int = MAX_UPLOAD_WORKERS):
    check_cluster_nodes("HDFS Pre-Flight")
    check_replication_ports()

    session = FaultTolerantHDFSSession(ALL_DATANODE_IPS)
    client = InsecureClient(HDFS_URL, user="root", session=session)

    if os.path.exists(LOCAL_JSON):
        upload_file_resilient(client, session, "/project/raw/metadata/games_raw.json", LOCAL_JSON)
        print(f"[HDFS] Uploaded games_raw.json (replication={REPLICATION_FACTOR} across all 4 laptops)")

    if os.path.isdir(LOCAL_MEDIA_DIR):
        all_files = sorted(
            f for f in os.listdir(LOCAL_MEDIA_DIR)
            if os.path.isfile(os.path.join(LOCAL_MEDIA_DIR, f))
        )
        existing = {} if force else get_existing_hdfs_media(client)

        to_upload = []
        to_upgrade_rep = []
        skipped = 0
        for fn in all_files:
            local_path = os.path.join(LOCAL_MEDIA_DIR, fn)
            local_size = os.path.getsize(local_path)
            if local_size == 0:
                continue
            hdfs_info = existing.get(fn)
            if hdfs_info and hdfs_info[0] == local_size:
                skipped += 1
                if hdfs_info[1] < REPLICATION_FACTOR:
                    to_upgrade_rep.append(f"{HDFS_MEDIA_DIR}/{fn}")
            else:
                to_upload.append((fn, local_path))

        if to_upgrade_rep:
            print(f"[HDFS] Upgrading {len(to_upgrade_rep)} existing media files to replication={REPLICATION_FACTOR}...")
            with ThreadPoolExecutor(max_workers=workers) as pool:
                list(pool.map(lambda p: client.set_replication(p, REPLICATION_FACTOR), to_upgrade_rep))

        total = len(to_upload)
        print(f"[HDFS] Media sync: {skipped} already in HDFS (skipped), {total} missing/new to upload (lanes={workers}, replication={REPLICATION_FACTOR}).")

        if total > 0:
            start = time.time()
            completed = 0
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = {
                    pool.submit(upload_file_resilient, client, session, f"{HDFS_MEDIA_DIR}/{fn}", local_path): fn
                    for fn, local_path in to_upload
                }
                for fut in as_completed(futures):
                    fut.result()
                    completed += 1
                    if completed % 100 == 0 or completed == total:
                        elapsed = time.time() - start
                        print(f"[HDFS] Uploaded {completed}/{total} media files ({elapsed:.1f}s)...")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Fault-tolerant parallel incremental HDFS uploader")
    parser.add_argument("--force", action="store_true", help="Re-upload and overwrite all media files")
    parser.add_argument("--workers", type=int, default=MAX_UPLOAD_WORKERS, help="Parallel upload lanes (default: 15)")
    args = parser.parse_args()
    upload_to_hdfs(force=args.force, workers=args.workers)
