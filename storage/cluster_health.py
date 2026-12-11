import socket
import requests

CLUSTER_NODES = {
    "100.72.241.126": "Pranadir (Master)",
    "100.66.3.79": "Saif (Worker 2)",
    "100.64.245.13": "Sairam (Worker 3)",
    "100.111.65.6": "Pranav (Worker 4)",
}


def check_cluster_nodes(context: str = "Cluster"):
    """Probe all 4 cluster nodes and print clear [WARNING] banners if any node is down."""
    online = []
    offline = []

    print(f"\n[{context}] Checking node availability across Tailscale...")
    for ip, name in CLUSTER_NODES.items():
        try:
            with socket.create_connection((ip, 9864), timeout=1.5):
                online.append((ip, name))
                print(f"  [ONLINE]  {name} ({ip})")
        except OSError:
            offline.append((ip, name))
            print(f"  [OFFLINE] {name} ({ip})")

    if offline:
        down_list = ", ".join(f"{name} [{ip}]" for ip, name in offline)
        print("!" * 68)
        print(f"[WARNING] {len(offline)}/{len(CLUSTER_NODES)} node(s) DOWN: {down_list}")
        print(f"[WARNING] Failing over gracefully to the {len(online)} active node(s).")
        print("!" * 68 + "\n")
    else:
        print(f"[{context}] All {len(online)}/{len(CLUSTER_NODES)} nodes are ONLINE.\n")

    return online, offline


def check_spark_workers(master_ip: str = "100.72.241.126"):
    """Verify active Spark workers registered on Spark Master."""
    try:
        resp = requests.get(f"http://{master_ip}:8080/json/", timeout=2)
        data = resp.json()
        alive_workers = [w for w in data.get("workers", []) if w.get("state") == "ALIVE"]
        alive_ips = set()
        for w in alive_workers:
            host = str(w.get("host", ""))
            if host in CLUSTER_NODES:
                alive_ips.add(host)
            elif host.startswith(("172.", "127.", "10.", "spark-worker")):
                alive_ips.add(master_ip)

        missing = [f"{name} [{ip}]" for ip, name in CLUSTER_NODES.items() if ip not in alive_ips]
        if missing:
            print(f"[WARNING] Spark Master sees {len(alive_workers)}/{len(CLUSTER_NODES)} ALIVE workers. Missing: {', '.join(missing)}")
        else:
            print(f"[Spark] Confirmed all {len(alive_workers)}/{len(CLUSTER_NODES)} Spark workers are ALIVE.")
    except Exception:
        pass
