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
STALL_TIMEOUT_SECONDS = 300
PRINT_BLOCK_STEP = 50
OFFLINE_GRACE_POLLS = 5
IMAGE_MAX_DIM = 480
IMAGE_COMPRESS_THRESHOLD_BYTES = 50_000
ALL_DATANODE_IPS = list(CLUSTER_NODES.keys())


def compress_local_media(
    media_dir: str,
    max_dim: int = IMAGE_MAX_DIM,
    threshold_bytes: int = IMAGE_COMPRESS_THRESHOLD_BYTES,
):
    """Resize oversized media banners in place while preserving exact filenames/extensions."""
    if not os.path.isdir(media_dir):
        return

    try:
        from PIL import Image
    except ImportError:
        print("[HDFS Pre-Ingest] Pillow not installed; skipping image optimization (pip install pillow).", flush=True)
        return

    before = 0
    after = 0
    optimized = 0
    total_files = 0

    for fn in sorted(os.listdir(media_dir)):
        path = os.path.join(media_dir, fn)
        if not os.path.isfile(path) or fn.endswith(".opt.tmp"):
            continue
        total_files += 1
        orig_sz = os.path.getsize(path)
        before += orig_sz
        if orig_sz <= threshold_bytes:
            after += orig_sz
            continue

        ext = os.path.splitext(fn)[1].lower()
        if ext not in (".jpg", ".jpeg", ".png", ".webp"):
            after += orig_sz
            continue

        tmp = path + ".opt.tmp"
        try:
            with Image.open(path) as img:
                img.thumbnail((max_dim, max_dim))
                if ext in (".jpg", ".jpeg"):
                    img.convert("RGB").save(tmp, format="JPEG", quality=70, optimize=True)
                elif ext == ".png":
                    img.convert("RGB").quantize(colors=128).save(tmp, format="PNG", optimize=True)
                elif ext == ".webp":
                    img.convert("RGB").save(tmp, format="WEBP", quality=70)

            new_sz = os.path.getsize(tmp)
            if 0 < new_sz < orig_sz:
                os.replace(tmp, path)
                after += new_sz
                optimized += 1
            else:
                os.remove(tmp)
                after += orig_sz
        except Exception:
            if os.path.exists(tmp):
                os.remove(tmp)
            after += orig_sz

    if optimized > 0:
        saved_pct = ((before - after) / before * 100.0) if before else 0.0
        print(
            f"[HDFS Pre-Ingest] Optimized {optimized}/{total_files} oversized images: "
            f"{before / 1e6:.1f} MB -> {after / 1e6:.1f} MB (-{saved_pct:.1f}%)",
            flush=True,
        )
    elif total_files > 0:
        print(f"[HDFS Pre-Ingest] Media already compact ({total_files} images, {before / 1e6:.1f} MB).", flush=True)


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


def build_sync_table(
    active_ips: list[str],
    stalled_snapshot: dict[str, int],
    missing_strikes: dict[str, int],
    node_stats: dict[str, tuple[int, int]],
    target_blocks: int,
    total_blocks_sum: int,
    target_total_replicas: int,
    effective_rep: int,
    pending_rep: int,
    under_rep: int,
    elapsed: float,
) -> list[str]:
    bar_w = 20
    pct = min(100.0, (total_blocks_sum / target_total_replicas * 100.0)) if target_total_replicas else 0.0
    filled = int(round(bar_w * pct / 100.0))
    bar = "#" * filled + "-" * (bar_w - filled)
    active_set = set(active_ips)

    lines = [
        "=" * 78,
        f"HDFS Stage 2/2 Sync | [{bar}] {pct:5.1f}% | {total_blocks_sum}/{target_total_replicas} | {elapsed:.1f}s",
        f"Target rep={effective_rep} | Active: {len(active_ips)}/{len(ALL_DATANODE_IPS)} | Queue: {pending_rep} | Under-rep: {under_rep}",
        "-" * 78,
        f"{'Node':<19}  {'IP':<15}  {'Status':<7}  {'Blocks':>11}  {'Size':>9}  {'Progress':>7}",
        "-" * 78,
    ]

    for ip in ALL_DATANODE_IPS:
        name = CLUSTER_NODES[ip][:19]
        num_blocks, used_bytes = node_stats.get(ip, (0, 0))
        used_mb = used_bytes / (1024 * 1024)

        if ip in active_set:
            status = "DELAYED" if missing_strikes.get(ip, 0) > 0 else "ONLINE"
        elif ip in stalled_snapshot:
            status = "STALLED"
        else:
            status = "OFFLINE"

        blocks_str = f"{num_blocks}/{target_blocks}"
        size_str = f"{used_mb:.1f} MB"
        if status in ("ONLINE", "DELAYED") and target_blocks > 0:
            node_pct = min(100.0, num_blocks / target_blocks * 100.0)
            prog_str = f"{node_pct:.1f}%"
        else:
            prog_str = "--"

        lines.append(
            f"{name:<19}  {ip:<15}  {status:<7}  {blocks_str:>11}  {size_str:>9}  {prog_str:>7}"
        )

    lines.append("=" * 78)
    return lines


def wait_for_network_replication(session: FaultTolerantHDFSSession, expected_min_blocks: int, online_ips: list[str]):
    if expected_min_blocks == 0:
        return

    active_ips = list(online_ips) if online_ips else [MASTER_IP]
    stalled_snapshot: dict[str, int] = {}
    missing_strikes = {ip: 0 for ip in ALL_DATANODE_IPS}
    start = time.time()
    last_progress_time = start
    best_progress = (-1, -1)
    last_printed_replicas = -1

    is_tty = sys.stdout.isatty()
    rendered_lines = 0

    def clear_dashboard():
        nonlocal rendered_lines
        if is_tty and rendered_lines > 0:
            sys.stdout.write(f"\033[{rendered_lines}A\033[J")
            sys.stdout.flush()
            rendered_lines = 0

    def log_event(msg: str):
        clear_dashboard()
        print(msg, flush=True)

    def draw_dashboard(lines: list[str]):
        nonlocal rendered_lines
        clear_dashboard()
        sys.stdout.write("\n".join(lines) + "\n")
        sys.stdout.flush()
        rendered_lines = len(lines)

    initial_eff_rep = min(REPLICATION_FACTOR, len(active_ips))
    print(
        f"\n[HDFS Stage 2/2 - Network Sync] Starting live replication monitor "
        f"(target rep={initial_eff_rep}, {len(active_ips)}/{len(ALL_DATANODE_IPS)} online nodes)...",
        flush=True,
    )

    while True:
        pending_rep, under_rep, node_stats = get_cluster_jmx_stats(session)
        if not node_stats:
            time.sleep(3.0)
            continue

        now = time.time()
        elapsed = now - start
        topology_changed = False
        still_active = []

        for ip in active_ips:
            if ip == MASTER_IP or ip in node_stats:
                missing_strikes[ip] = 0
                still_active.append(ip)
            else:
                missing_strikes[ip] = missing_strikes.get(ip, 0) + 1
                if missing_strikes[ip] >= OFFLINE_GRACE_POLLS:
                    topology_changed = True
                    log_event(
                        f"[{elapsed:5.1f}s] [WARNING] Node {CLUSTER_NODES[ip]} ({ip}) left NameNode LiveNodes! "
                        f"Excluding from wait target (HDFS healing replicas onto surviving nodes)."
                    )
                else:
                    still_active.append(ip)

        for ip in ALL_DATANODE_IPS:
            if ip in node_stats and ip not in still_active:
                cur_blocks = node_stats[ip][0]
                if ip in stalled_snapshot and cur_blocks <= stalled_snapshot[ip]:
                    continue
                stalled_snapshot.pop(ip, None)
                still_active.append(ip)
                missing_strikes[ip] = 0
                topology_changed = True
                log_event(
                    f"[{elapsed:5.1f}s] [INFO] Node {CLUSTER_NODES[ip]} ({ip}) joined NameNode LiveNodes "
                    f"({cur_blocks} blocks). Added back to sync target."
                )

        active_ips = [ip for ip in ALL_DATANODE_IPS if ip in set(still_active)]

        if topology_changed:
            best_progress = (-1, -1)
            last_progress_time = now
            last_printed_replicas = -1

        offline_names = [CLUSTER_NODES[ip] for ip in ALL_DATANODE_IPS if ip not in set(active_ips)]
        offline_note = f" | Offline: {', '.join(offline_names)}" if offline_names else ""

        effective_rep = min(REPLICATION_FACTOR, len(active_ips))
        max_live_blocks = max((node_stats.get(ip, (0, 0))[0] for ip in active_ips), default=0)
        if max_live_blocks == 0 and expected_min_blocks <= 1:
            log_event("[HDFS Stage 2/2 - Network Sync] No blocks found in HDFS yet. Run Stage 1 upload first.")
            return

        target_blocks = max(expected_min_blocks, max_live_blocks)
        target_total_replicas = target_blocks * max(1, effective_rep)

        total_blocks_sum = 0
        total_bytes_sum = 0
        for ip in active_ips:
            num_blocks, used_bytes = node_stats.get(ip, (0, 0))
            total_blocks_sum += num_blocks
            total_bytes_sum += used_bytes

        table_lines = build_sync_table(
            active_ips=active_ips,
            stalled_snapshot=stalled_snapshot,
            missing_strikes=missing_strikes,
            node_stats=node_stats,
            target_blocks=target_blocks,
            total_blocks_sum=total_blocks_sum,
            target_total_replicas=target_total_replicas,
            effective_rep=effective_rep,
            pending_rep=pending_rep,
            under_rep=under_rep,
            elapsed=elapsed,
        )

        if len(active_ips) <= 1:
            draw_dashboard(table_lines)
            rendered_lines = 0
            only_name = CLUSTER_NODES[active_ips[0]] if active_ips else CLUSTER_NODES[MASTER_IP]
            print(
                f"[HDFS Stage 2/2 - Network Sync] COMPLETE ({elapsed:.1f}s): "
                f"Only 1 active node online ({only_name}){offline_note}.",
                flush=True,
            )
            return

        if len(active_ips) >= REPLICATION_FACTOR:
            all_synced = (total_blocks_sum >= target_total_replicas) and (under_rep == 0)
        else:
            all_synced = total_blocks_sum >= target_total_replicas

        if all_synced:
            draw_dashboard(table_lines)
            rendered_lines = 0
            print(
                f"[HDFS Stage 2/2 - Network Sync] COMPLETE ({elapsed:.1f}s): "
                f"Replicas {total_blocks_sum}/{target_total_replicas} (rep={effective_rep}, under-rep={under_rep}){offline_note}.",
                flush=True,
            )
            return

        progress_now = (total_blocks_sum, total_bytes_sum)
        if progress_now > best_progress:
            best_progress = progress_now
            last_progress_time = now

        if is_tty:
            draw_dashboard(table_lines)
        elif last_printed_replicas == -1 or (total_blocks_sum - last_printed_replicas) >= PRINT_BLOCK_STEP or topology_changed:
            last_printed_replicas = total_blocks_sum
            print("\n".join(table_lines), flush=True)

        if (now - last_progress_time) >= STALL_TIMEOUT_SECONDS:
            non_master = [ip for ip in active_ips if ip != MASTER_IP]
            if non_master:
                dropped = min(non_master, key=lambda ip: node_stats.get(ip, (0, 0))[0])
                stalled_snapshot[dropped] = node_stats.get(dropped, (0, 0))[0]
                log_event(
                    f"[{elapsed:5.1f}s] [WARNING] Cluster stalled for {STALL_TIMEOUT_SECONDS}s "
                    f"(Replicas: {total_blocks_sum}/{target_total_replicas}, under-rep: {under_rep}). "
                    f"Dropping lowest-count worker {CLUSTER_NODES[dropped]} ({dropped}) from wait target."
                )
                active_ips.remove(dropped)
                best_progress = (-1, -1)
                last_progress_time = now
                last_printed_replicas = -1
                continue
            return

        time.sleep(3.0)


def get_hdfs_client() -> InsecureClient:
    session = FaultTolerantHDFSSession(ALL_DATANODE_IPS)
    return InsecureClient(HDFS_URL, user="root", session=session)


def upload_to_hdfs(
    force: bool = False,
    workers: int = MAX_UPLOAD_WORKERS,
    sync_only: bool = False,
    compress: bool = True,
):
    check_cluster_nodes("HDFS Pre-Flight")
    online_ips = check_replication_ports()

    session = FaultTolerantHDFSSession(ALL_DATANODE_IPS)
    if sync_only:
        wait_for_network_replication(session, expected_min_blocks=1, online_ips=online_ips)
        return

    if compress:
        compress_local_media(LOCAL_MEDIA_DIR)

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
            if os.path.isfile(os.path.join(LOCAL_MEDIA_DIR, f)) and not f.endswith(".opt.tmp")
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
    parser = argparse.ArgumentParser(description="Fault-tolerant parallel incremental HDFS uploader with JMX network sync dashboard")
    parser.add_argument("--force", action="store_true", help="Re-upload and overwrite all media files")
    parser.add_argument("--workers", type=int, default=MAX_UPLOAD_WORKERS, help="Parallel local ingest lanes (default: 8)")
    parser.add_argument("--sync-only", action="store_true", help="Skip Stage 1 upload and only run Stage 2/2 live sync monitor")
    parser.add_argument("--no-compress", action="store_true", help="Skip automatic image compression before upload")
    args = parser.parse_args()
    upload_to_hdfs(force=args.force, workers=args.workers, sync_only=args.sync_only, compress=not args.no_compress)
