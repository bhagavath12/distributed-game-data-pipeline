import os
from urllib.parse import urlparse, urlunparse
import requests
from dotenv import load_dotenv
from hdfs import InsecureClient

load_dotenv()

HDFS_HOST = os.getenv("HDFS_HOST", "localhost")
HDFS_URL = f"http://{HDFS_HOST}:9870"
LOCAL_JSON = "data/raw/games_raw.json"
LOCAL_MEDIA_DIR = "data/media"


class LocalHDFSSession(requests.Session):
    def send(self, request, **kwargs):
        p = urlparse(request.url)
        if p.port == 9864 and p.hostname != HDFS_HOST:
            if not (p.hostname and p.hostname.startswith("100.")):
                request.url = urlunparse(p._replace(netloc=f"{HDFS_HOST}:9864"))
        return super().send(request, **kwargs)


def get_hdfs_client():
    return InsecureClient(HDFS_URL, user="root", session=LocalHDFSSession())


def upload_to_hdfs():
    client = get_hdfs_client()
    if os.path.exists(LOCAL_JSON):
        client.upload("/project/raw/metadata/games_raw.json", LOCAL_JSON, overwrite=True)
        print("[HDFS] Uploaded games_raw.json")

    if os.path.isdir(LOCAL_MEDIA_DIR):
        files = [f for f in os.listdir(LOCAL_MEDIA_DIR) if os.path.isfile(os.path.join(LOCAL_MEDIA_DIR, f))]
        for fn in files:
            client.upload(f"/project/raw/media/{fn}", os.path.join(LOCAL_MEDIA_DIR, fn), overwrite=True)
        print(f"[HDFS] Uploaded {len(files)} media files")


if __name__ == "__main__":
    upload_to_hdfs()
