import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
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

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)
from storage.cluster_health import CLUSTER_NODES, MASTER_IP, check_cluster_nodes

load_dotenv(os.path.join(PROJECT_ROOT, ".env"))

HDFS_HOST = os.getenv("HDFS_HOST", MASTER_IP)
HDFS_URL = f"http://{HDFS_HOST}:9870"
LOCAL_JSON = os.path.join(PROJECT_ROOT, "data", "raw", "games_raw.json")
LOCAL_MEDIA_DIR = os.path.join(PROJECT_ROOT, "data", "media")
HDFS_META_DIR = "/project/raw/metadata"
HDFS_MEDIA_DIR = "/project/raw/media"
COOLDOWN_SECONDS = 60
REPLICATION_FACTOR = 3
MAX_UPLOAD_WORKERS = 8
STALL_TIMEOUT_SECONDS = 120
PRINT_BLOCK_STEP = 50
OFFLINE_GRACE_POLLS = 3
ALL_DATANODE_IPS = list(CLUSTER_NODES.keys())


def check_replication_ports() -> list[str]:
    print("\n[HDFS] Checking WebHDFS (9864) & Replication Transfer (9866) ports on all 4 DataNodes:", flush=True)
    online_ips = []
    for ip in ALL_DATANODE_IPS:
        name = CLUSTER_NODES[ip]
        p9864 = False
        p9866 = False
        try:
            with socket.create_connection((ip, 9864), timeout=2.5):
                p9864 = True
        except OSError:
            pass
        try:
            with socket.create_connection((ip, 9866), timeout=2.5):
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


def get_cluster_jmx_stats(session: FaultTolerantHDFSSession) -> tuple[int, int, dict[str, tuple[int, int]]]:
    """
    Query NameNode JMX in 2 lightweight HTTP calls (~10ms total).
    Returns: (pending_replication_blocks, under_replicated_blocks, {ip: (num_blocks, used_bytes)})
    """
    pending_rep = 0
    under_rep = 0
    node_stats: dict[str, tuple[int, int]] = {}

    try:
        r1 = session.get(f"{HDFS_URL}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem", timeout=(3, 10))
        r1.raise_for_status()
        beans1 = r1.json().get("beans", [])
        if beans1:
            pending_rep = int(beans1[0].get("PendingReplicationBlocks", 0))
            under_rep = int(beans1[0].get("UnderReplicatedBlocks", beans1[0].get("LowRedundancyBlocks", 0)))
    except Exception:
        return 0, 0, {}

    try:
        r2 = session.get(f"{HDFS_URL}/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo", timeout=(3, 10))
        r2.raise_for_status()
        beans2 = r2.json().get("beans", [])
        if beans2:
            live_nodes_raw = beans2[0].get("LiveNodes", "{}")
            live_nodes = json.loads(live_nodes_raw) if isinstance(live_nodes_raw, str) else live_nodes_raw
            for key, info in live_nodes.items():
                candidates = {
                    key.split(":")[0],
                    str(info.get("xferaddr", "")).split(":")[0],
                    str(info.get("infoAddr", "")).split(":")[0],
                }
                matched_ip = next((ip for ip in ALL_DATANODE_IPS if ip in candidates), None)
                if matched_ip:
                    node_stats[matched_ip] = (
                        int(info.get("numBlocks", 0)),
                        int(info.get("usedSpace", 0)),
                    )
    except Exception:
        return pending_rep, under_rep, {}

    return pending_rep, under_rep, node_stats


def wait_for_network_replication(session: FaultTolerantHDFSSession, expected_min_blocks: int, online_ips: list[str]):
    if expected_min_blocks == 0:
        return

    active_ips = list(online_ips)
    missing_strikes = {ip: 0 for ip in active_ips}
    start = time.time()
    last_progress_time = start
    best_progress = (-1, -1)
    last_printed_replicas = -1

    initial_eff_rep = min(REPLICATION_FACTOR, len(active_ips))
    print(
        f"\n[HDFS Stage 2/2 - Network Sync] Waiting for replication={initial_eff_rep} across "
        f"{len(active_ips)}/{len(ALL_DATANODE_IPS)} online nodes (printing every {PRINT_BLOCK_STEP} replicas)...",
        flush=True,
    )

    while True:
        pending_rep, under_rep, node_stats = get_cluster_jmx_stats(session)
        if not node_stats:
            time.sleep(3.0)
            continue

        node_dropped = False
        still_active = []
        for ip in active_ips:
            if ip == MASTER_IP or ip in node_stats:
                missing_strikes[ip] = 0
                still_active.append(ip)
            else:
                missing_strikes[ip] = missing_strikes.get(ip, 0) + 1
                if missing_strikes[ip] >= OFFLINE_GRACE_POLLS:
                    node_dropped = True
                    print(
                        f"[WARNING] Node {CLUSTER_NODES[ip]} ({ip}) left NameNode LiveNodes! "
                        f"Excluding from wait target (HDFS will heal replicas onto surviving nodes).",
                        flush=True,
                    )
                else:
                    still_active.append(ip)
        active_ips = still_active

        if node_dropped:
            best_progress = (-1, -1)
            last_progress_time = time.time()
            last_printed_replicas = -1

        offline_names = [CLUSTER_NODES[ip] for ip in ALL_DATANODE_IPS if ip not in set(active_ips)]
        offline_note = f" | Offline: {', '.join(offline_names)}" if offline_names else ""

        if len(active_ips) <= 1:
            only_name = CLUSTER_NODES[active_ips[0]] if active_ips else CLUSTER_NODES[MASTER_IP]
            print(
                f"[HDFS Stage 2/2 - Network Sync] COMPLETE: Only 1 active node online ({only_name}){offline_note}.",
                flush=True,
            )
            return

        effective_rep = min(REPLICATION_FACTOR, len(active_ips))
        max_live_blocks = max((node_stats.get(ip, (0, 0))[0] for ip in active_ips), default=0)
        target_blocks = max(expected_min_blocks, max_live_blocks)
        target_total_replicas = target_blocks * effective_rep

        per_node_parts = []
        total_blocks_sum = 0
        total_bytes_sum = 0

        for ip in active_ips:
            num_blocks, used_bytes = node_stats.get(ip, (0, 0))
            total_blocks_sum += num_blocks
            total_bytes_sum += used_bytes
            used_mb = used_bytes / (1024 * 1024)
            per_node_parts.append(f"{CLUSTER_NODES[ip]}: {num_blocks} ({used_mb:.1f} MB)")

        summary = ", ".join(per_node_parts)
        elapsed = time.time() - start

        if len(active_ips) >= REPLICATION_FACTOR:
            all_synced = (total_blocks_sum >= target_total_replicas) and (under_rep == 0)
        else:
            all_synced = total_blocks_sum >= target_total_replicas

        if all_synced:
            print(
                f"[HDFS Stage 2/2 - Network Sync] COMPLETE ({elapsed:.1f}s): Replicas {total_blocks_sum}/{target_total_replicas} "
                f"(rep={effective_rep}, under-rep={under_rep}) | {summary}{offline_note}.",
                flush=True,
            )
            return

        progress_now = (total_blocks_sum, total_bytes_sum)
        if progress_now > best_progress:
            best_progress = progress_now
            last_progress_time = time.time()

        if last_printed_replicas == -1 or (total_blocks_sum - last_printed_replicas) >= PRINT_BLOCK_STEP:
            last_printed_replicas = total_blocks_sum
            print(
                f"[HDFS Stage 2/2 - Network Sync] Replicas: {total_blocks_sum}/{target_total_replicas} "
                f"(rep={effective_rep}) | {summary} | queue: {pending_rep}, under-rep: {under_rep} [{elapsed:.1f}s]...",
                flush=True,
            )

        if (time.time() - last_progress_time) >= STALL_TIMEOUT_SECONDS:
            non_master = [ip for ip in active_ips if ip != MASTER_IP]
            if non_master:
                dropped = min(non_master, key=lambda ip: node_stats.get(ip, (0, 0))[0])
                print(
                    f"[WARNING] Cluster stalled with 0 progress for {STALL_TIMEOUT_SECONDS}s "
                    f"(Replicas: {total_blocks_sum}/{target_total_replicas}, under-rep: {under_rep}). "
                    f"Dropping lowest-count worker {CLUSTER_NODES[dropped]} ({dropped}) from wait target.",
                    flush=True,
                )
                active_ips.remove(dropped)
                best_progress = (-1, -1)
                last_progress_time = time.time()
                last_printed_replicas = -1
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
    expected_files = 0

    if os.path.exists(LOCAL_JSON):
        json_hdfs_path = f"{HDFS_META_DIR}/games_raw.json"
        upload_file_resilient(client, json_hdfs_path, LOCAL_JSON)
        expected_files += 1
        print(f"[HDFS Stage 1/2 - Local Ingest] Staged games_raw.json on Master (target replication={REPLICATION_FACTOR})", flush=True)

    if os.path.isdir(LOCAL_MEDIA_DIR):
        all_files = sorted(
            f for f in os.listdir(LOCAL_MEDIA_DIR)
            if os.path.isfile(os.path.join(LOCAL_MEDIA_DIR, f))
        )
        existing = {} if force else get_existing_hdfs_media(client)

        to_upload = []
        to_update_rep = []
        skipped = 0
        for fn in all_files:
            local_path = os.path.join(LOCAL_MEDIA_DIR, fn)
            local_size = os.path.getsize(local_path)
            if local_size == 0:
                continue
            expected_files += 1
            hdfs_path = f"{HDFS_MEDIA_DIR}/{fn}"
            hdfs_info = existing.get(fn)
            if hdfs_info and hdfs_info[0] == local_size:
                skipped += 1
                if hdfs_info[1] != REPLICATION_FACTOR:
                    to_update_rep.append(hdfs_path)
            else:
                to_upload.append((fn, local_path))

        if to_update_rep:
            print(f"[HDFS Stage 1/2 - Local Ingest] Setting replication={REPLICATION_FACTOR} on {len(to_update_rep)} existing media files...", flush=True)
            with ThreadPoolExecutor(max_workers=workers) as pool:
                list(pool.map(lambda p: client.set_replication(p, REPLICATION_FACTOR), to_update_rep))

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

    wait_for_network_replication(session, expected_files, online_ips)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Fault-tolerant parallel incremental HDFS uploader with JMX network sync gate")
    parser.add_argument("--force", action="store_true", help="Re-upload and overwrite all media files")
    parser.add_argument("--workers", type=int, default=MAX_UPLOAD_WORKERS, help="Parallel local ingest lanes (default: 8)")
    args = parser.parse_args()
    upload_to_hdfs(force=args.force, workers=args.workers)
