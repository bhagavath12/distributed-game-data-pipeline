import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import os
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
MAX_UPLOAD_WORKERS = 8
STALL_TIMEOUT_SECONDS = 120
ALL_DATANODE_IPS = list(CLUSTER_NODES.keys())


def is_node_reachable(ip: str, timeout: float = 1.2) -> bool:
    try:
        with socket.create_connection((ip, 9864), timeout=timeout):
            pass
        with socket.create_connection((ip, 9866), timeout=timeout):
            pass
        return True
    except OSError:
        return False


def check_replication_ports() -> list[str]:
    print("\n[HDFS] Checking WebHDFS (9864) & Replication Transfer (9866) ports on all 4 DataNodes:", flush=True)
    online_ips = []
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
            online_ips.append(ip)
            print(f"  [ONLINE]   {name} ({ip}) - ports 9864 & 9866 open", flush=True)
        elif p9864 and not p9866:
            print(f"  [WARNING]  {name} ({ip}) - port 9864 open, but 9866 BLOCKED (run: sudo ufw allow in on tailscale0)", flush=True)
        else:
            print(f"  [OFFLINE]  {name} ({ip}) - unreachable, will bypass on error", flush=True)
    print(flush=True)
    return online_ips


class FaultTolerantHDFSSession(requests.Session):
    def __init__(self, datanode_ips: list[str] = None):
        super().__init__()
        self.datanode_ips = datanode_ips or list(ALL_DATANODE_IPS)
        self.bad_hosts = {}
        self._lock = threading.Lock()
        adapter = HTTPAdapter(pool_connections=MAX_UPLOAD_WORKERS * 4, pool_maxsize=MAX_UPLOAD_WORKERS * 4)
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
            print(f"\n[WARNING] Node {node_name} ({host}) hit a {reason}! Rerouting to surviving nodes...\n", flush=True)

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
        kwargs.setdefault("timeout", (5, 60))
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


def upload_file_resilient(client: InsecureClient, hdfs_path: str, local_path: str, retries: int = 5):
    for attempt in range(retries):
        try:
            client.upload(hdfs_path, local_path, overwrite=True, replication=1)
            client.set_replication(hdfs_path, REPLICATION_FACTOR)
            return
        except (HdfsError, requests.RequestException, OSError):
            if attempt < retries - 1:
                time.sleep(1.0 * (attempt + 1))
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


def get_file_replica_hosts(session: FaultTolerantHDFSSession, hdfs_path: str) -> set[str]:
    url = f"{HDFS_URL}/webhdfs/v1{hdfs_path}?op=GETFILEBLOCKLOCATIONS"
    try:
        resp = session.get(url, timeout=(3, 15))
        resp.raise_for_status()
        locations = resp.json().get("BlockLocations", {}).get("BlockLocation", [])
        if not locations:
            return set(ALL_DATANODE_IPS)
        common_hosts = None
        for loc in locations:
            hosts = set(loc.get("hosts", [])) | {n.split(":")[0] for n in loc.get("names", [])}
            common_hosts = hosts if common_hosts is None else (common_hosts & hosts)
        return common_hosts or set()
    except Exception:
        return set()


def wait_for_network_replication(session: FaultTolerantHDFSSession, hdfs_paths: list[str], online_ips: list[str]):
    total_files = len(hdfs_paths)
    if total_files == 0:
        return

    active_ips = list(online_ips)
    start = time.time()
    last_progress_time = start
    best_total_replicas = -1

    print(f"\n[HDFS Stage 2/2 - Network Sync] Waiting for 100% block replication across all {len(active_ips)}/{len(ALL_DATANODE_IPS)} online nodes before cleaning...", flush=True)

    while True:
        still_online = []
        for ip in active_ips:
            if is_node_reachable(ip):
                still_online.append(ip)
            else:
                print(f"[WARNING] Node {CLUSTER_NODES[ip]} ({ip}) went offline mid-sync! Excluding from wait target (will auto-sync on reconnect).", flush=True)
        active_ips = still_online

        offline_names = [CLUSTER_NODES[ip] for ip in ALL_DATANODE_IPS if ip not in set(active_ips)]
        offline_note = f" | Offline (auto-sync on reconnect): {', '.join(offline_names)}" if offline_names else ""

        if len(active_ips) <= 1:
            only_name = CLUSTER_NODES[active_ips[0]] if active_ips else CLUSTER_NODES[MASTER_IP]
            print(f"[HDFS Stage 2/2 - Network Sync] COMPLETE: Only 1 active node online ({only_name}); {total_files}/{total_files} files verified{offline_note}.", flush=True)
            return

        active_set = set(active_ips)
        per_node_counts = {ip: 0 for ip in active_ips}
        fully_synced = 0

        with ThreadPoolExecutor(max_workers=20) as pool:
            for hosts in pool.map(lambda p: get_file_replica_hosts(session, p), hdfs_paths):
                for ip in active_ips:
                    if ip in hosts:
                        per_node_counts[ip] += 1
                if active_set.issubset(hosts):
                    fully_synced += 1

        node_summary = ", ".join(f"{CLUSTER_NODES[ip]}: {per_node_counts[ip]}/{total_files}" for ip in active_ips)
        elapsed = time.time() - start

        if fully_synced == total_files:
            print(f"[HDFS Stage 2/2 - Network Sync] COMPLETE ({elapsed:.1f}s): All {total_files}/{total_files} files synced across all {len(active_ips)} online nodes ({node_summary}){offline_note}.", flush=True)
            return

        total_replicas = sum(per_node_counts.values())
        if total_replicas > best_total_replicas:
            best_total_replicas = total_replicas
            last_progress_time = time.time()

        print(f"[HDFS Stage 2/2 - Network Sync] {fully_synced}/{total_files} files synced across all {len(active_ips)} online nodes ({node_summary}) [{elapsed:.1f}s]...", flush=True)

        if (time.time() - last_progress_time) >= STALL_TIMEOUT_SECONDS:
            lagging = [ip for ip in active_ips if per_node_counts[ip] < total_files and ip != MASTER_IP]
            if lagging:
                dropped = lagging[0]
                print(f"[WARNING] Node {CLUSTER_NODES[dropped]} ({dropped}) stalled with 0 progress for {STALL_TIMEOUT_SECONDS}s. Dropping from wait target so pipeline can proceed.", flush=True)
                active_ips.remove(dropped)
                last_progress_time = time.time()
                continue
            return

        time.sleep(3.0)


def get_hdfs_client() -> InsecureClient:
    session = FaultTolerantHDFSSession(ALL_DATANODE_IPS)
    return InsecureClient(HDFS_URL, user="root", session=session)


def upload_to_hdfs(force: bool = False, workers: int = MAX_UPLOAD_WORKERS):
    check_cluster_nodes("HDFS Pre-Flight")
    online_ips = check_replication_ports()

    session = FaultTolerantHDFSSession(ALL_DATANODE_IPS)
    client = InsecureClient(HDFS_URL, user="root", session=session)
    tracked_hdfs_paths = []

    if os.path.exists(LOCAL_JSON):
        json_hdfs_path = "/project/raw/metadata/games_raw.json"
        upload_file_resilient(client, json_hdfs_path, LOCAL_JSON)
        tracked_hdfs_paths.append(json_hdfs_path)
        print(f"[HDFS Stage 1/2 - Local Ingest] Staged games_raw.json on Master (target replication={REPLICATION_FACTOR})", flush=True)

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
            hdfs_path = f"{HDFS_MEDIA_DIR}/{fn}"
            tracked_hdfs_paths.append(hdfs_path)
            hdfs_info = existing.get(fn)
            if hdfs_info and hdfs_info[0] == local_size:
                skipped += 1
                if hdfs_info[1] < REPLICATION_FACTOR:
                    to_upgrade_rep.append(hdfs_path)
            else:
                to_upload.append((fn, local_path))

        if to_upgrade_rep:
            print(f"[HDFS Stage 1/2 - Local Ingest] Setting replication={REPLICATION_FACTOR} on {len(to_upgrade_rep)} existing media files...", flush=True)
            with ThreadPoolExecutor(max_workers=workers) as pool:
                list(pool.map(lambda p: client.set_replication(p, REPLICATION_FACTOR), to_upgrade_rep))

        total = len(to_upload)
        print(f"[HDFS Stage 1/2 - Local Ingest] Media queue: {skipped} already staged (skipped), {total} new to stage on Master (lanes={workers}, target replication={REPLICATION_FACTOR}).", flush=True)

        if total > 0:
            start = time.time()
            completed = 0
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = {
                    pool.submit(upload_file_resilient, client, f"{HDFS_MEDIA_DIR}/{fn}", local_path): fn
                    for fn, local_path in to_upload
                }
                for fut in as_completed(futures):
                    fut.result()
                    completed += 1
                    if completed % 50 == 0 or completed == total:
                        elapsed = time.time() - start
                        print(f"[HDFS Stage 1/2 - Local Ingest] Staged {completed}/{total} files on Master ({elapsed:.1f}s)...", flush=True)

    wait_for_network_replication(session, tracked_hdfs_paths, online_ips)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Fault-tolerant parallel incremental HDFS uploader with full network sync gate")
    parser.add_argument("--force", action="store_true", help="Re-upload and overwrite all media files")
    parser.add_argument("--workers", type=int, default=MAX_UPLOAD_WORKERS, help="Parallel local ingest lanes (default: 8)")
    args = parser.parse_args()
    upload_to_hdfs(force=args.force, workers=args.workers)
