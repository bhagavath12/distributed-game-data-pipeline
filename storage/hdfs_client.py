import argparse
import os
import re
import socket
import sys
import time
from urllib.parse import urlparse, urlunparse
import requests
from dotenv import load_dotenv
from hdfs import InsecureClient
from hdfs.util import HdfsError

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from storage.cluster_health import CLUSTER_NODES

load_dotenv()

HDFS_HOST = os.getenv("HDFS_HOST", "localhost")
HDFS_URL = f"http://{HDFS_HOST}:9870"
LOCAL_JSON = "data/raw/games_raw.json"
LOCAL_MEDIA_DIR = "data/media"
HDFS_MEDIA_DIR = "/project/raw/media"
COOLDOWN_SECONDS = 60


def check_replication_ports():
    print("\n[HDFS] Checking WebHDFS (9864) & Replication Transfer (9866) ports across nodes:")
    for ip, name in CLUSTER_NODES.items():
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
    def __init__(self):
        super().__init__()
        self.bad_hosts = {}

    def mark_host_bad(self, host: str, reason: str = "connection error"):
        if not host or host == HDFS_HOST:
            return
        now = time.time()
        already_alerted = host in self.bad_hosts and (now - self.bad_hosts[host]) < COOLDOWN_SECONDS
        self.bad_hosts[host] = now
        if not already_alerted:
            worker_name = CLUSTER_NODES.get(host, host)
            print(f"\n[WARNING] Node {worker_name} ({host}) hit a {reason}! Rerouting to surviving nodes...\n")

    def is_host_in_cooldown(self, host: str) -> bool:
        if host not in self.bad_hosts:
            return False
        if (time.time() - self.bad_hosts[host]) >= COOLDOWN_SECONDS:
            del self.bad_hosts[host]
            return False
        return True

    def send(self, request, **kwargs):
        kwargs.setdefault("timeout", (3, 60))
        p = urlparse(request.url)
        if p.port == 9864 and p.hostname != HDFS_HOST:
            if not (p.hostname and p.hostname.startswith("100.")):
                request.url = urlunparse(p._replace(netloc=f"{HDFS_HOST}:9864"))
            elif self.is_host_in_cooldown(p.hostname):
                request.url = urlunparse(p._replace(netloc=f"{HDFS_HOST}:9864"))
            else:
                try:
                    return super().send(request, **kwargs)
                except (requests.exceptions.ConnectTimeout, requests.exceptions.ConnectionError):
                    self.mark_host_bad(p.hostname, "connection timeout on port 9864")
                    request.url = urlunparse(p._replace(netloc=f"{HDFS_HOST}:9864"))
        return super().send(request, **kwargs)


def upload_file_resilient(client: InsecureClient, session: FaultTolerantHDFSSession, hdfs_path: str, local_path: str, retries: int = 5):
    for attempt in range(retries):
        try:
            client.upload(hdfs_path, local_path, overwrite=True)
            return
        except (HdfsError, requests.RequestException, OSError) as exc:
            err_msg = str(exc)
            for ip in re.findall(r"100\.\d+\.\d+\.\d+", err_msg):
                session.mark_host_bad(ip, "block transfer failure on port 9866")
            if attempt < retries - 1:
                time.sleep(2)
            else:
                raise


def get_existing_hdfs_media(client: InsecureClient) -> dict:
    """Fetch {filename: size_bytes} from HDFS in a single metadata call."""
    try:
        client.makedirs(HDFS_MEDIA_DIR)
        entries = client.list(HDFS_MEDIA_DIR, status=True)
        return {
            name: meta.get("length", -1)
            for name, meta in entries
            if meta.get("type") == "FILE"
        }
    except Exception:
        return {}


def upload_to_hdfs(force: bool = False):
    check_replication_ports()
    session = FaultTolerantHDFSSession()
    client = InsecureClient(HDFS_URL, user="root", session=session)

    if os.path.exists(LOCAL_JSON):
        upload_file_resilient(client, session, "/project/raw/metadata/games_raw.json", LOCAL_JSON)
        print("[HDFS] Uploaded games_raw.json (3x replicated across active nodes)")

    if os.path.isdir(LOCAL_MEDIA_DIR):
        all_files = sorted(
            f for f in os.listdir(LOCAL_MEDIA_DIR)
            if os.path.isfile(os.path.join(LOCAL_MEDIA_DIR, f))
        )
        existing = {} if force else get_existing_hdfs_media(client)

        to_upload = []
        skipped = 0
        for fn in all_files:
            local_path = os.path.join(LOCAL_MEDIA_DIR, fn)
            local_size = os.path.getsize(local_path)
            if local_size == 0:
                continue
            if existing.get(fn) == local_size:
                skipped += 1
            else:
                to_upload.append((fn, local_path))

        print(f"[HDFS] Media sync: {skipped} already in HDFS (skipped), {len(to_upload)} missing/new to upload.")

        total = len(to_upload)
        for idx, (fn, local_path) in enumerate(to_upload, 1):
            upload_file_resilient(client, session, f"{HDFS_MEDIA_DIR}/{fn}", local_path)
            if idx % 50 == 0 or idx == total:
                print(f"[HDFS] Uploaded {idx}/{total} missing media files...")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Fault-tolerant incremental HDFS uploader")
    parser.add_argument("--force", action="store_true", help="Re-upload and overwrite all media files")
    args = parser.parse_args()
    upload_to_hdfs(force=args.force)
