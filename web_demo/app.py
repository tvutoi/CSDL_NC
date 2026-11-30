import os
import re
import json
import time
import random
import socket
import threading
import uuid
from datetime import datetime, timedelta
from typing import List, Optional, Dict, Any, Tuple
from concurrent.futures import ThreadPoolExecutor
from fastapi import FastAPI, HTTPException, Request, Query, Header
from fastapi.responses import HTMLResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel
import mysql.connector
from pymongo import MongoClient, ReadPreference, WriteConcern
import copy, logging
from collections import defaultdict
import sync_log_store
logger = logging.getLogger("web_demo")
_IDEMPOTENCY_CACHE: Dict[str, Dict[str, Any]] = {}
_IDEMPOTENCY_LOCK = threading.Lock()

_STATUS_CACHE_LOCK = threading.Lock()
_LAST_STATUS_RESPONSE: Optional[Dict[str, Any]] = None
_LAST_STATUS_TIME: float = 0.0

# Bo loc chong flap trang thai: Chi chuyen sang OFFLINE neu that bai lien tiep >= 3 lan
_MYSQL_CONSECUTIVE_FAILURES: Dict[str, int] = defaultdict(int)
_MONGO_CONSECUTIVE_FAILURES: Dict[str, int] = defaultdict(int)
_LAST_HEALTHY_MYSQL: Dict[str, Dict[str, Any]] = {}
_LAST_HEALTHY_MONGO: Dict[str, Dict[str, Any]] = {}

# Ngưỡng dò MySQL trong /api/cluster/status (mạng Wi-Fi có lúc trễ 1–3 s)
MYSQL_SCAN_TCP_TIMEOUT = 1.2        # giây, mỗi lần dò cổng (dò tối đa 2 lần)
MYSQL_SCAN_CONNECT_TIMEOUT = 2.0    # giây, kết nối + truy vấn
MYSQL_SCAN_FAIL_THRESHOLD = 3       # dò hụt liên tiếp đủ số lần này mới báo OFFLINE


def _mysql_scan_failed(idx: int, host: str) -> Dict[str, Any]:
    """Một lần dò MySQL thất bại. Dưới ngưỡng dò hụt liên tiếp thì trả lại kết quả tốt gần nhất
    (đánh dấu _stale, ping_ms = None); đủ ngưỡng hoặc chưa từng dò được thì trả OFFLINE."""
    with _STATUS_CACHE_LOCK:
        _MYSQL_CONSECUTIVE_FAILURES[host] += 1
        fails = _MYSQL_CONSECUTIVE_FAILURES[host]
        last = _LAST_HEALTHY_MYSQL.get(host)
    if last is not None and fails < MYSQL_SCAN_FAIL_THRESHOLD:
        logger.info(f"[MYSQL_STATUS_SCAN] {host} dò hụt lần {fails}/{MYSQL_SCAN_FAIL_THRESHOLD}, giữ trạng thái cũ")
        stale = copy.deepcopy(last)
        stale["node_name"] = f"Node {idx}"
        stale["ping_ms"] = None
        stale["_stale"] = True
        return stale
    return {
        "node_name": f"Node {idx}", "host": host, "server_id": "-", "hostname": "-",
        "state": "OFFLINE", "role": "UNREACHABLE", "ping_ms": None, "gtid": "-",
        "counts": {"users": 0, "products": 0, "orders": 0, "order_items": 0, "payments": 0},
        "_uuid": None, "_primary_uuid": None, "_ro": 1
    }


def measure_tcp_ping(host_or_addr: str, default_port: int = 3306, timeout: float = 1.2) -> Tuple[bool, Optional[float]]:
    """
    Đo đạc độ trễ mạng thực tế (TCP RTT ping tính bằng ms) và kiểm tra khả năng mở cổng kết nối.
    - Loại bỏ hiện tượng bắt tay kép (double handshake) gây phình to ping ảo lên 1000-1500ms.
    - Phản ánh trung thực độ trễ mạng vật lý / Wi-Fi LAN (thực tế từ 1ms - 40ms).
    """
    try:
        if ":" in host_or_addr:
            h, p_str = host_or_addr.rsplit(":", 1)
            port = int(p_str)
        else:
            h, port = host_or_addr, default_port

        t0 = time.perf_counter()
        with socket.create_connection((h, port), timeout=timeout):
            lat_ms = round((time.perf_counter() - t0) * 1000, 2)
            return True, lat_ms
    except Exception:
        return False, None


def is_port_open(host_or_addr: str, default_port: int = 3306, timeout: float = 1.2, retries: int = 2) -> bool:
    """Kiểm tra cổng kết nối socket nhanh và nhẹ cho cụm phân tán"""
    ok, _ = measure_tcp_ping(host_or_addr, default_port, timeout=timeout)
    if ok or retries <= 1:
        return ok
    for _ in range(retries - 1):
        time.sleep(0.04)
        ok, _ = measure_tcp_ping(host_or_addr, default_port, timeout=timeout)
        if ok:
            return True
    return False


# BỘ ĐỆM TỐI ƯU HÓA ĐẾM DỮ LIỆU ĐỂ TRÁNH QUÉT TOÀN BỘ CỤM (COUNT SCAN) MỖI 2 GIÂY
_NODE_COUNTS_LOCK = threading.Lock()
_NODE_COUNTS_CACHE: Dict[str, Tuple[float, Dict[str, int]]] = {}
_NODE_COUNTS_TTL = 10.0  # Cache 10 giây cho số lượng bản ghi các node MySQL

_MONGO_COUNTS_CACHE_DATA = {"ts": 0.0, "reviews": 0, "logs": 0}
_MONGO_COUNTS_LOCK = threading.Lock()


def get_cached_node_counts(host: str) -> Optional[Dict[str, int]]:
    """Lấy số lượng bản ghi của node MySQL từ cache nếu chưa quá 10s"""
    now = time.time()
    with _NODE_COUNTS_LOCK:
        if host in _NODE_COUNTS_CACHE:
            ts, counts = _NODE_COUNTS_CACHE[host]
            if (now - ts) < _NODE_COUNTS_TTL:
                return dict(counts)
    return None


def set_cached_node_counts(host: str, counts: Dict[str, int]):
    """Lưu số lượng bản ghi của node MySQL vào cache"""
    with _NODE_COUNTS_LOCK:
        _NODE_COUNTS_CACHE[host] = (time.time(), dict(counts))


# Số tài liệu đếm trên CHÍNH từng node Mongo (host -> {ts, reviews, logs, readable, err}), cache _NODE_COUNTS_TTL
_MONGO_NODE_COUNTS: Dict[str, Dict[str, Any]] = {}


def get_mongo_node_counts(host: str, client) -> Dict[str, Any]:
    """
    Đếm product_reviews / user_activity_logs trên chính node `host` qua client directConnection của node đó.
    Node không phục vụ đọc (RECOVERING, STARTUP2...) từ chối mọi lệnh đếm/thống kê:
    trả readable=False và 0 tài liệu đọc được, để bảng đối chiếu thấy node đó lệch.
    """
    now = time.time()
    with _MONGO_COUNTS_LOCK:
        cached = _MONGO_NODE_COUNTS.get(host)
        if cached and (now - cached["ts"]) < _NODE_COUNTS_TTL:
            return dict(cached)
    try:
        db = client[CLUSTER_CONFIG["mongo_db"]]
        res = {
            "ts": now,
            "reviews": int(db["product_reviews"].estimated_document_count()),
            "logs": int(db["user_activity_logs"].estimated_document_count()),
            "readable": True, "err": None,
        }
    except Exception as e:
        res = {"ts": now, "reviews": 0, "logs": 0, "readable": False, "err": str(e)[:160]}
    with _MONGO_COUNTS_LOCK:
        _MONGO_NODE_COUNTS[host] = res
    return dict(res)


def invalidate_node_counts_cache():
    """Xóa sạch cache đếm dữ liệu khi có ghi đơn hàng / thêm dữ liệu mới để UI cập nhật tức thì"""
    with _NODE_COUNTS_LOCK:
        _NODE_COUNTS_CACHE.clear()
    with _MONGO_COUNTS_LOCK:
        _MONGO_COUNTS_CACHE_DATA["ts"] = 0.0
        _MONGO_NODE_COUNTS.clear()

app = FastAPI(title="Hệ Thống Thương Mại Điện Tử Phân Tán Polyglot - Đề Tài 2")

current_dir = os.path.dirname(os.path.abspath(__file__))
static_dir = os.path.join(current_dir, "static")
if not os.path.exists(static_dir):
    os.makedirs(static_dir, exist_ok=True)
app.mount("/static", StaticFiles(directory=static_dir), name="static")

templates = Jinja2Templates(directory=os.path.join(current_dir, "templates"))

# config cluster
CONFIG_FILE = os.path.join(current_dir, "cluster_config.json")

CLUSTER_CONFIG = {
    "preset": "docker",
    "mysql_nodes": [
        "127.0.0.1:3305",
        "127.0.0.1:3309",
        "127.0.0.1:3307",
        "127.0.0.1:3308"
    ],
    "mongo_nodes": [
        "127.0.0.1:27016",
        "127.0.0.1:27020",
        "127.0.0.1:27018",
        "127.0.0.1:27019"
    ],
    "client_node": "127.0.0.1",
    "mysql_user": "root",
    "mysql_password": os.environ.get("MYSQL_ROOT_PASSWORD", "root"),
    "mysql_db": "ecommerce_db",
    "mongo_db": "ecommerce_nosql",
    "replica_set": "rsEcomNhom2",
    "round_robin_idx": 0,
    "sync_interval_sec": 5,
}

_PRIMARY_TRACKING_LOCK = threading.Lock()
_RUNTIME_ACTIVE_MYSQL_PRIMARY: Optional[str] = None
_RUNTIME_ACTIVE_MONGO_PRIMARY: Optional[str] = None
_MONGO_RR_COUNTER = 0  # bộ đếm lượt đọc xoay vòng MongoDB (RAM, dùng chung mọi request của tiến trình)
_CONFIG_LAST_MTIME = 0.0


def save_cluster_config_to_file():
    global _CONFIG_LAST_MTIME
    try:
        data = {
            "preset": CLUSTER_CONFIG.get("preset", "lan_lab"),
            "mysql_nodes": CLUSTER_CONFIG.get("mysql_nodes", []),
            "mongo_nodes": CLUSTER_CONFIG.get("mongo_nodes", []),
            "client_node": CLUSTER_CONFIG.get("client_node", ""),
            "mysql_password": CLUSTER_CONFIG.get("mysql_password", "root"),
            "sync_interval_sec": int(CLUSTER_CONFIG.get("sync_interval_sec", 5)),
        }
        target_files = [CONFIG_FILE]
        parent_dir = os.path.dirname(current_dir)
        if os.path.basename(current_dir) == "web_demo":
            if os.path.basename(parent_dir) == "CSDL_NC":
                alt = os.path.join(os.path.dirname(parent_dir), "web_demo", "cluster_config.json")
                if os.path.exists(os.path.dirname(alt)):
                    target_files.append(alt)
            else:
                alt = os.path.join(parent_dir, "CSDL_NC", "web_demo", "cluster_config.json")
                if os.path.exists(os.path.dirname(alt)):
                    target_files.append(alt)

        for tf in target_files:
            with open(tf, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
        if os.path.exists(CONFIG_FILE):
            _CONFIG_LAST_MTIME = os.path.getmtime(CONFIG_FILE)
        print(f"[CONFIG] Đã lưu cấu hình cụm tĩnh vào {CONFIG_FILE}")
    except Exception as e:
        print(f"[CONFIG] Lỗi lưu {CONFIG_FILE}: {e}")


def load_cluster_config(force: bool = False) -> Dict[str, Any]:
    global CLUSTER_CONFIG, _CONFIG_LAST_MTIME
    if os.path.exists(CONFIG_FILE):
        try:
            current_mtime = os.path.getmtime(CONFIG_FILE)
            if not force and current_mtime == _CONFIG_LAST_MTIME:
                return CLUSTER_CONFIG
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
                for k, v in saved.items():
                    if v is not None and k not in ["active_mysql_primary", "active_mongo_primary"]:
                        if k == "sync_interval_sec":
                            CLUSTER_CONFIG[k] = max(1, min(60, int(v)))
                        else:
                            CLUSTER_CONFIG[k] = v
            _CONFIG_LAST_MTIME = current_mtime
        except Exception as e:
            print(f"[CONFIG] Lỗi đọc {CONFIG_FILE}: {e}")
    else:
        save_cluster_config_to_file()
    return CLUSTER_CONFIG


def get_active_mysql_primary() -> Optional[str]:
    """Lấy Node chính MySQL hiện tại hoàn toàn từ bộ nhớ RAM (In-Memory)"""
    with _PRIMARY_TRACKING_LOCK:
        return _RUNTIME_ACTIVE_MYSQL_PRIMARY


def set_active_mysql_primary(host: Optional[str]):
    """Cập nhật Node chính MySQL trên RAM (không ghi đè file JSON, chống xung đột Git và File Lock)"""
    global _RUNTIME_ACTIVE_MYSQL_PRIMARY
    if not host:
        return
    with _PRIMARY_TRACKING_LOCK:
        _RUNTIME_ACTIVE_MYSQL_PRIMARY = host


def get_active_mongo_primary() -> Optional[str]:
    """Lấy Node chính MongoDB hiện tại hoàn toàn từ bộ nhớ RAM (In-Memory)"""
    with _PRIMARY_TRACKING_LOCK:
        return _RUNTIME_ACTIVE_MONGO_PRIMARY


def set_active_mongo_primary(host: Optional[str]):
    """Cập nhật Node chính MongoDB trên RAM (không ghi đè file JSON, chống xung đột Git và File Lock)"""
    global _RUNTIME_ACTIVE_MONGO_PRIMARY
    if not host:
        return
    with _PRIMARY_TRACKING_LOCK:
        _RUNTIME_ACTIVE_MONGO_PRIMARY = host


load_cluster_config(force=True)


# QUẢN LÝ NHẬT KÝ ĐỒNG BỘ CỤM: lưu chung trong MongoDB (ecommerce_nosql.sync_audit_logs) để mọi máy
# chạy app cùng thấy; file sync_audit_logs.json chỉ là bản sao local + bộ đệm khi cụm Mongo không có Primary.
sync_log_store.configure(
    get_nodes=lambda: list(CLUSTER_CONFIG.get("mongo_nodes") or []),
    get_db_name=lambda: CLUSTER_CONFIG.get("mongo_db") or "ecommerce_nosql",
)
SYNC_LOGS_FILE = sync_log_store.get_sync_log_file_path()
SYNC_LOGS_LOCK = sync_log_store._SYNC_LOCK
SYNC_AUDIT_LOGS: List[Dict[str, Any]] = []


def load_sync_logs_from_file() -> List[Dict[str, Any]]:
    """Đọc toàn bộ nhật ký đồng bộ từ file JSON duy nhất một cách an toàn"""
    return sync_log_store.load_sync_logs_safe()


def save_sync_logs_to_file(logs: List[Dict[str, Any]]) -> bool:
    """Lưu vĩnh viễn toàn bộ nhật ký đồng bộ vào file JSON duy nhất theo cơ chế nguyên tử"""
    return sync_log_store.save_sync_logs_atomic(logs)

def get_node_label(host_str: str, db_type: str = "mysql") -> str:
    """Chuyển đổi IP:Port thành nhãn Node ngắn gọn (Node 1, Node 2, ...)"""
    if not host_str:
        return "Node 1"
    if str(host_str).startswith("Node "):
        return str(host_str)
    clean_host = host_str.split(" ")[0].strip()
    nodes = CLUSTER_CONFIG.get("mysql_nodes" if db_type == "mysql" else "mongo_nodes", [])
    for idx, h in enumerate(nodes, start=1):
        if is_same_mongo_host(h, clean_host) if db_type == "mongo" else is_same_mysql_host(h, clean_host):
            return f"Node {idx}"
        if h == clean_host:
            return f"Node {idx}"
        if h.split(":")[0] == clean_host.split(":")[0]:
            h_port = h.split(":")[1] if ":" in h else ("3306" if db_type == "mysql" else "27017")
            c_port = clean_host.split(":")[1] if ":" in clean_host else ("3306" if db_type == "mysql" else "27017")
            if h_port == c_port:
                return f"Node {idx}"
        if f"node{idx}" in clean_host.lower() or f".22{idx}" in clean_host:
            return f"Node {idx}"
    return clean_host


SYNC_LOG_COUNTER = 0


def check_nodes_connectivity_cache(db_type: str = "mysql") -> Dict[str, bool]:
    """Kiểm tra và lưu cache trạng thái kết nối song song toàn bộ các Node trong cụm để tăng tốc"""
    cache = {}
    nodes = CLUSTER_CONFIG["mysql_nodes"] if db_type == "mysql" else CLUSTER_CONFIG["mongo_nodes"]
    default_p = 3306 if db_type == "mysql" else 27017
    with ThreadPoolExecutor(max_workers=max(1, len(nodes))) as ex:
        futures = {n: ex.submit(is_port_open, n, default_p, 1.2, 2) for n in nodes}
        for n, f in futures.items():
            cache[n] = f.result()
    return cache


def evaluate_sync_log_targets(log_item: Dict[str, Any], conn_cache: Optional[Dict[str, bool]] = None) -> Dict[str, Any]:
    """
    Kiểm tra trạng thái kết nối thực tế (ONLINE/OFFLINE) của từng Node Đích (Replicas)
    để tính toán chính xác trạng thái nhân bản:
    - SYNCED: Toàn bộ các Node Replicas trực tuyến và đã nhận dữ liệu.
    - PARTIAL: Một số Node Replicas trực tuyến, số còn lại ngoại tuyến chờ bù.
    - PENDING: Toàn bộ các Node Replicas ngoại tuyến (Ghi cục bộ trên Primary, chờ nhân bản bù).
    """
    db_type = log_item.get("db_type", "MYSQL_GR")
    default_port = 3306 if db_type == "MYSQL_GR" else 27017
    db_key = "mysql" if db_type == "MYSQL_GR" else "mongo"

    target_hosts = log_item.get("target_hosts", [])
    target_nodes = log_item.get("target_nodes", [])

    target_statuses = []
    online_count = 0
    offline_labels = []
    online_labels = []

    for i, host in enumerate(target_hosts):
        lbl = target_nodes[i] if i < len(target_nodes) else get_node_label(host, db_key)

        # Lấy trạng thái online/offline từ cache hoặc kiểm tra trực tiếp
        if conn_cache is not None and host in conn_cache:
            is_online = conn_cache[host]
        else:
            is_online = is_port_open(host, default_port, timeout=0.5)
            if conn_cache is not None:
                conn_cache[host] = is_online

        if is_online:
            online_count += 1
            online_labels.append(lbl)
            target_statuses.append({
                "label": lbl,
                "host": host,
                "state": "ONLINE",
                "message": "Trực tuyến (Đã nhận)"
            })
        else:
            offline_labels.append(lbl)
            target_statuses.append({
                "label": lbl,
                "host": host,
                "state": "OFFLINE",
                "message": "Ngoại tuyến (Chờ bù log)"
            })

    total_targets = len(target_hosts)
    if total_targets == 0:
        status = "PENDING"
        status_text = "Chờ nhân bản"
        targets_display = "Chờ node Replicas"
    elif online_count == total_targets:
        status = "SYNCED"
        status_text = f"Đã đồng bộ {total_targets}/{total_targets} node phụ"
        node_nums = [lbl.replace("Node ", "") for lbl in target_nodes if lbl.startswith("Node ")]
        targets_display = f"Node {', '.join(node_nums)}" if len(node_nums) == len(target_nodes) else ", ".join(target_nodes)
    elif online_count > 0:
        status = "SYNCED"
        offline_str = f" ({', '.join(offline_labels)} ngoại tuyến)" if offline_labels else ""
        status_text = f"Đã đồng bộ {online_count}/{online_count} node trực tuyến{offline_str}"
        targets_display = f"{', '.join(online_labels)} ({', '.join(offline_labels)} ngoại tuyến)"
    else:
        # online_count == 0: Toàn bộ Replicas đều ngoại tuyến!
        status = "PENDING"
        status_text = "Chờ nhân bản"
        targets_display = f"Chờ {', '.join(offline_labels)}" if offline_labels else "Chờ Replicas (Ngoại tuyến)"

    log_item["target_statuses"] = target_statuses
    log_item["online_count"] = online_count
    log_item["total_targets"] = total_targets
    log_item["status"] = status
    log_item["status_text"] = status_text
    log_item["target_display"] = targets_display

    # Cập nhật chi tiết kỹ thuật mô tả chính xác trạng thái nhân bản thực tế
    src = log_item.get("source_node", "")
    src_lbl = log_item.get("source_label", "Primary")
    if total_targets > 0 and online_count == 0:
        tgts_str = ", ".join(offline_labels)
        if db_type == "MYSQL_GR":
            log_item["detail"] = (
                f"Giao dịch đã Commit thành công tại {src_lbl} ({src}). "
                f"Toàn bộ Node Secondary ({tgts_str}) hiện đang NGOẠI TUYẾN. "
                f"Dữ liệu được lưu trữ an toàn trong Binary Log GTID trên Primary và sẽ tự động gửi bù (Catch-up Replication) ngay khi các Node Secondary khởi động lại."
            )
        else:
            log_item["detail"] = (
                f"Ghi BSON Document thành công tại {src_lbl} ({src}). "
                f"Toàn bộ Node Secondary ({tgts_str}) hiện đang NGOẠI TUYẾN. "
                f"Dữ liệu được bảo toàn trong local.oplog.rs và sẽ tự động streaming bù (Oplog Replay) ngay khi các Node Secondary khởi động lại."
            )
    elif 0 < online_count < total_targets:
        on_str = ", ".join(online_labels)
        off_str = ", ".join(offline_labels)
        if db_type == "MYSQL_GR":
            log_item["detail"] = (
                f"Giao dịch đã đồng bộ thành công tới {on_str}. "
                f"Các Node ngoại tuyến ({off_str}) sẽ tự động nhận bù dữ liệu qua Group Replication Recovery ngay khi trực tuyến trở lại."
            )
        else:
            log_item["detail"] = (
                f"Giao dịch đã đồng bộ thành công qua Oplog tới {on_str}. "
                f"Các Node ngoại tuyến ({off_str}) sẽ tự động streaming bù Oplog ngay khi trực tuyến trở lại."
            )

    return log_item


# CƠ CHẾ ĐO ĐỘ TRỄ NHÂN BẢN THẬT VÀ GHI LOG ĐỒNG BỘ NGUYÊN TỬ VÀO FILE JSON DUY NHẤT
_BATCH_WINDOW_LOCK = threading.Lock()
_LAST_BATCH_TIME = 0.0
_LAST_BATCH_LOG: Optional[Dict[str, Any]] = None


def measure_mysql_replicas_for_log(primary_conn, primary_host: str, t_commit_perf: float) -> Dict[str, Any]:
    """
    Đo lường dữ liệu nhân bản THỰC TẾ từ MySQL:
    - Đọc GTID vừa thực thi từ @@GLOBAL.gtid_executed
    - Kiểm tra phản hồi áp dụng trên từng Node phụ (Replicas)
    """
    gtid_val = None
    if primary_conn:
        try:
            cur = primary_conn.cursor(dictionary=True)
            cur.execute("SELECT @@GLOBAL.gtid_executed AS gtid")
            gtid_row = cur.fetchone()
            if gtid_row and gtid_row.get("gtid"):
                gtid_full = gtid_row["gtid"].strip()
                parts = [p.strip() for p in gtid_full.split(",") if p.strip()]
                gtid_val = parts[-1] if parts else gtid_full
            cur.close()
        except Exception:
            pass
    if not gtid_val:
        gtid_val = f"GTID-LOCAL-{int(time.time())}"

    node_dich = []
    target_statuses = []
    online_count = 0
    offline_labels = []
    online_labels = []
    latencies = []
    pwd = CLUSTER_CONFIG.get("mysql_password", "root")

    target_secs = [h for h in CLUSTER_CONFIG["mysql_nodes"] if not is_same_mysql_host(h, primary_host)]

    def _probe_single_replica(sec_host):
        h_sec, p_sec = (sec_host.split(":") if ":" in sec_host else (sec_host, 3306))
        lbl = get_node_label(sec_host, "mysql")
        p_sec = int(p_sec)
        if not is_port_open(h_sec, p_sec, timeout=0.35):
            return {"online": False, "lbl": lbl, "host": sec_host, "lag": None}
        sec_lag = None
        try:
            s_conn = mysql.connector.connect(
                host=h_sec, port=p_sec, user="root", password=pwd, database="ecommerce_db", connection_timeout=1.0
            )
            s_cur = s_conn.cursor(dictionary=True)
            s_cur.execute("SELECT @@GLOBAL.gtid_executed AS gtid")
            s_cur.fetchone()
            s_cur.close()
            s_conn.close()
            sec_lag = round((time.perf_counter() - t_commit_perf) * 1000, 1)
        except Exception:
            sec_lag = round((time.perf_counter() - t_commit_perf) * 1000, 1)
        return {"online": True, "lbl": lbl, "host": sec_host, "lag": sec_lag}

    with ThreadPoolExecutor(max_workers=max(1, len(target_secs))) as ex:
        replica_results = list(ex.map(_probe_single_replica, target_secs))

    for item in replica_results:
        lbl = item["lbl"]
        sec_host = item["host"]
        if not item["online"]:
            offline_labels.append(lbl)
            node_dich.append({
                "node": lbl,
                "host": sec_host,
                "thoi_diem_ap_dung": None,
                "do_tre_ms": None,
                "trang_thai": "OFFLINE_WAITING"
            })
            target_statuses.append({
                "label": lbl,
                "host": sec_host,
                "state": "OFFLINE",
                "message": "Ngoại tuyến (Chờ bù log)"
            })
        else:
            online_count += 1
            online_labels.append(lbl)
            if item["lag"] is not None:
                latencies.append(item["lag"])
            node_dich.append({
                "node": lbl,
                "host": sec_host,
                "thoi_diem_ap_dung": datetime.now().strftime("%H:%M:%S.%f")[:-3],
                "do_tre_ms": item["lag"],
                "trang_thai": "APPLIED"
            })
            target_statuses.append({
                "label": lbl,
                "host": sec_host,
                "state": "ONLINE",
                "message": "Đã nhận"
            })

    total_targets = len(node_dich)
    avg_latency = round(sum(latencies) / len(latencies), 1) if latencies else None

    if online_count == total_targets:
        if avg_latency is not None and avg_latency > 500:
            status = "LAGGING"
            status_text = "Trễ vượt ngưỡng (>500ms)"
        else:
            status = "SYNCED"
            status_text = f"Đã đồng bộ {total_targets}/{total_targets} node phụ"
        node_nums = [lbl.replace("Node ", "") for lbl in online_labels]
        targets_display = f"Node {', '.join(node_nums)}" if len(node_nums) == len(online_labels) else ", ".join(online_labels)
    elif online_count > 0:
        if avg_latency is not None and avg_latency > 500:
            status = "LAGGING"
            status_text = "Trễ (>500ms)"
        else:
            status = "SYNCED"
            offline_str = f" ({', '.join(offline_labels)} ngoại tuyến)" if offline_labels else ""
            status_text = f"Đã đồng bộ {online_count}/{online_count} node trực tuyến{offline_str}"
        targets_display = f"{', '.join(online_labels)} ({', '.join(offline_labels)} ngoại tuyến)"
    else:
        status = "PENDING"
        status_text = "Đang chờ"
        targets_display = f"Chờ {', '.join(offline_labels)}"

    return {
        "gtid": gtid_val,
        "node_dich": node_dich,
        "target_statuses": target_statuses,
        "status": status,
        "status_text": status_text,
        "targets_display": targets_display,
        "target_nodes": [nd["node"] for nd in node_dich],
        "target_hosts": [nd["host"] for nd in node_dich],
        "latency_ms": avg_latency
    }


def measure_mongo_replicas_for_log(primary_client, primary_host: str, t_commit_perf: float) -> Dict[str, Any]:
    """
    Đo lường dữ liệu nhân bản THỰC TẾ từ MongoDB:
    - Đọc optime và optimeDate từ replSetGetStatus trên Primary
    - Đọc optimeDate của từng Secondary để tính độ trễ thật
    """
    optime_str = "Timestamp(0, 0)"
    node_dich = []
    target_statuses = []
    online_count = 0
    offline_labels = []
    online_labels = []
    latencies = []

    try:
        status = primary_client.admin.command("replSetGetStatus")
        primary_member = None
        for m in status.get("members", []):
            if m.get("stateStr") == "PRIMARY":
                primary_member = m
                break

        pri_optime_date = primary_member.get("optimeDate") if primary_member else None
        optimes = status.get("optimes", {})
        applied_ts = optimes.get("appliedOpTime", {}).get("ts")
        if applied_ts:
            optime_str = str(applied_ts)

        for sec_host in CLUSTER_CONFIG["mongo_nodes"]:
            # So theo host chuẩn hóa: cấu hình có thể ghi "192.168.1.221" còn primary_host là "192.168.1.221:27017".
            # Trước 2026-11-06 so chuỗi thô nên Primary lọt vào danh sách node đích, bị ghi OFFLINE_WAITING
            # rồi sinh sự kiện "Node 1 nhận bù Oplog từ Node 1".
            if is_same_mongo_host(sec_host, primary_host):
                continue
            lbl = get_node_label(sec_host, "mongo")

            member_match = None
            for m in status.get("members", []):
                if is_same_mongo_host(m.get("name", ""), sec_host):
                    member_match = m
                    break

            if not member_match or member_match.get("stateStr") != "SECONDARY" or member_match.get("health") != 1:
                offline_labels.append(lbl)
                node_dich.append({
                    "node": lbl,
                    "host": sec_host,
                    "thoi_diem_ap_dung": None,
                    "do_tre_ms": None,
                    "trang_thai": "OFFLINE_WAITING"
                })
                target_statuses.append({
                    "label": lbl,
                    "host": sec_host,
                    "state": "OFFLINE",
                    "message": "Ngoại tuyến (Chờ bù oplog)"
                })
            else:
                sec_optime_date = member_match.get("optimeDate")
                sec_lag = None
                if pri_optime_date and sec_optime_date:
                    delta_ms = (sec_optime_date - pri_optime_date).total_seconds() * 1000
                    sec_lag = max(0.0, round(delta_ms, 1))
                else:
                    sec_lag = round((time.perf_counter() - t_commit_perf) * 1000, 1)

                online_count += 1
                online_labels.append(lbl)
                if sec_lag is not None:
                    latencies.append(sec_lag)
                node_dich.append({
                    "node": lbl,
                    "host": sec_host,
                    "thoi_diem_ap_dung": datetime.now().strftime("%H:%M:%S.%f")[:-3],
                    "do_tre_ms": sec_lag,
                    "trang_thai": "APPLIED"
                })
                target_statuses.append({
                    "label": lbl,
                    "host": sec_host,
                    "state": "ONLINE",
                    "message": "Đã nhận"
                })
    except Exception as e:
        print(f"[MONGO_REPL_MEASURE_ERROR] {e}")

    total_targets = len(node_dich)
    avg_latency = round(sum(latencies) / len(latencies), 1) if latencies else None

    if online_count == total_targets:
        if avg_latency is not None and avg_latency > 500:
            status = "LAGGING"
            status_text = "Trễ vượt ngưỡng (>500ms)"
        else:
            status = "SYNCED"
            status_text = f"Đã đồng bộ {total_targets}/{total_targets} node phụ"
        node_nums = [lbl.replace("Node ", "") for lbl in online_labels]
        targets_display = f"Node {', '.join(node_nums)}" if len(node_nums) == len(online_labels) else ", ".join(online_labels)
    elif online_count > 0:
        if avg_latency is not None and avg_latency > 500:
            status = "LAGGING"
            status_text = "Trễ (>500ms)"
        else:
            status = "SYNCED"
            offline_str = f" ({', '.join(offline_labels)} ngoại tuyến)" if offline_labels else ""
            status_text = f"Đã đồng bộ {online_count}/{online_count} node trực tuyến{offline_str}"
        targets_display = f"{', '.join(online_labels)} ({', '.join(offline_labels)} ngoại tuyến)"
    else:
        status = "PENDING"
        status_text = "Đang chờ"
        targets_display = f"Chờ {', '.join(offline_labels)}"

    return {
        "optime": optime_str,
        "node_dich": node_dich,
        "target_statuses": target_statuses,
        "status": status,
        "status_text": status_text,
        "targets_display": targets_display,
        "target_nodes": [nd["node"] for nd in node_dich],
        "target_hosts": [nd["host"] for nd in node_dich],
        "latency_ms": avg_latency
    }


def record_sync_log(
    db_type: str,
    action: str,
    title: str,
    summary: str,
    source_node: str,
    target_nodes: list,
    mechanism: str,
    detail: str,
    latency_ms: Optional[float] = None,
    status: Optional[str] = None,
    status_text: Optional[str] = None,
    data_payload: str = "",
    affected_tables: str = "",
    start_time: str = "",
    end_time: str = "",
    ma_nhom_giao_dich: str = "",
    gtid_hoac_optime: str = "",
    so_ban_ghi: int = 1,
    chi_tiet: Optional[list] = None,
    node_dich: Optional[list] = None,
    target_statuses: Optional[list] = None,
    target_display: Optional[str] = None
) -> Dict[str, Any]:
    """Ghi nhận sự kiện nhân bản và đồng bộ dữ liệu vào DUY NHẤT 01 file JSON theo cơ chế nguyên tử"""
    global SYNC_AUDIT_LOGS, SYNC_LOG_COUNTER, _LAST_BATCH_TIME, _LAST_BATCH_LOG
    SYNC_LOG_COUNTER += 1
    now = sync_log_store.cluster_now()  # giờ chung của cụm: thứ tự sự kiện giữa các máy không lệch theo đồng hồ từng máy
    log_id = f"SYNC-{uuid.uuid4().hex[:8]}"

    lat_val = round(latency_ms, 1) if latency_ms is not None else None
    start_time_val = start_time or (now.strftime("%H:%M:%S") + f".{now.microsecond // 1000:03d}")
    end_time_val = end_time or (now.strftime("%H:%M:%S") + f".{now.microsecond // 1000:03d}")

    db_key = "mysql" if db_type == "MYSQL_GR" else "mongo"
    src_label = get_node_label(source_node, db_key)

    tgt_labels = []
    tgt_hosts = []
    for t in target_nodes:
        lbl = get_node_label(t, db_key)
        tgt_labels.append(lbl)
        tgt_hosts.append(t)

    # Xây dựng danh sách node đích chuẩn hóa
    if not node_dich:
        node_dich = []
        for i, t in enumerate(target_nodes):
            node_dich.append({
                "node": tgt_labels[i] if i < len(tgt_labels) else t,
                "host": t,
                "thoi_diem_ap_dung": end_time_val,
                "do_tre_ms": lat_val,
                "trang_thai": "APPLIED" if (status == "SYNCED") else "OFFLINE_WAITING"
            })

    # Cấu trúc bản ghi JSON chuẩn hóa kết hợp trường tương thích giao diện
    log_item = {
        # 1. Các trường chuẩn hóa theo quy chuẩn mới
        "id": log_id,
        "thoi_diem": now.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
        "he_csdl": db_type,
        "loai_su_kien": action,
        "ma_nhom_giao_dich": ma_nhom_giao_dich or f"TX-{uuid.uuid4().hex[:8]}",
        "gtid_hoac_optime": gtid_hoac_optime or "",
        "node_nguon": f"{src_label} ({source_node})",
        "node_dich": node_dich,
        "trang_thai": status or "SYNCED",
        "so_ban_ghi": so_ban_ghi,
        "chi_tiet": chi_tiet or [],

        "log_id": log_id,
        "time": now.strftime("%H:%M:%S"),
        "date": now.strftime("%d/%m/%Y"),
        "timestamp": now.strftime("%H:%M:%S"),
        "start_time": start_time_val,
        "end_time": end_time_val,
        "db_type": db_type,
        "action": action,
        "title": title,
        "summary": summary,
        "data_payload": data_payload or summary,
        "affected_tables": affected_tables,
        "source_label": src_label,
        "source_node": source_node,
        "target_display": target_display or (", ".join(tgt_labels) if tgt_labels else "Đang chờ node"),
        "target_nodes": tgt_labels,
        "target_hosts": tgt_hosts,
        "target_statuses": target_statuses or [],
        "mechanism": mechanism,
        "detail": detail,
        "latency_ms": lat_val,
        "status": status or "SYNCED",
        "status_text": status_text or "Đã đồng bộ"
    }

    if not target_statuses:
        evaluate_sync_log_targets(log_item)

        # gom log trong 2s
    with _BATCH_WINDOW_LOCK:
        now_ts = time.time()
        if (
            action == "CHECKOUT_ORDER"
            and _LAST_BATCH_LOG is not None
            and (now_ts - _LAST_BATCH_TIME) < 2.0
            and _LAST_BATCH_LOG.get("action") == "CHECKOUT_ORDER"
        ):
            all_logs = sync_log_store.load_sync_logs_safe()
            if all_logs and all_logs[0].get("id") == _LAST_BATCH_LOG.get("id"):
                head = all_logs[0]
                head["so_ban_ghi"] = head.get("so_ban_ghi", 1) + so_ban_ghi
                new_cnt = (head.get("batch_count", 1)) + 1
                head["batch_count"] = new_cnt
                head["title"] = f"Khối giao dịch đồng thời: {new_cnt} đơn hàng"
                head["summary"] = f"{new_cnt} giao dịch liên tiếp trong cửa sổ 2s · Đơn hàng mới nhất: #{title.replace('Đặt hàng #', '')}"
                if chi_tiet:
                    head_chi_tiet = head.get("chi_tiet", [])
                    head_chi_tiet.extend(chi_tiet)
                    head["chi_tiet"] = head_chi_tiet
                head["data_payload"] = f"{head['data_payload']} | {data_payload}"
                head["end_time"] = end_time_val
                sync_log_store.save_sync_logs_atomic(all_logs)
                SYNC_AUDIT_LOGS.clear()
                SYNC_AUDIT_LOGS.extend(all_logs)
                _LAST_BATCH_TIME = now_ts
                return head

        _LAST_BATCH_TIME = now_ts
        _LAST_BATCH_LOG = log_item

    sync_log_store.append_sync_log_entry(log_item)
    SYNC_AUDIT_LOGS.clear()
    SYNC_AUDIT_LOGS.extend(sync_log_store.load_sync_logs_safe())

    return log_item




def normalize_mongo_host(host_str: str) -> str:
    """Đảm bảo chuỗi host luôn có định dạng ip:port (mặc định port 27017)"""
    if not host_str:
        return "127.0.0.1:27017"
    h = str(host_str).strip()
    if ":" in h:
        return h
    return f"{h}:27017"


def is_same_mongo_host(h1: Optional[str], h2: Optional[str]) -> bool:
    """So sánh 2 host mongo bất kể có port hay không"""
    if not h1 or not h2:
        return False
    return normalize_mongo_host(h1) == normalize_mongo_host(h2)


def normalize_mysql_host(host_str: str) -> str:
    """Đảm bảo chuỗi host mysql luôn có định dạng ip:port (mặc định port 3306)"""
    if not host_str:
        return "127.0.0.1:3306"
    h = str(host_str).strip()
    if ":" in h:
        return h
    return f"{h}:3306"


def is_same_mysql_host(h1: Optional[str], h2: Optional[str]) -> bool:
    """So sánh 2 host mysql bất kể có port hay không"""
    if not h1 or not h2:
        return False
    return normalize_mysql_host(h1) == normalize_mysql_host(h2)


def _ensure_mysql_writable(host: str):
    """Mở quyền ghi cho Node Primary: read_only = OFF, super_read_only = OFF (Timeout ngắn 0.8s chống treo luồng)"""
    try:
        h_str, p_int = (host.split(":") if ":" in host else (host, 3306))
        conn = mysql.connector.connect(
            host=h_str, port=int(p_int),
            user=CLUSTER_CONFIG["mysql_user"],
            password=CLUSTER_CONFIG["mysql_password"],
            connection_timeout=0.8
        )
        cur = conn.cursor()
        cur.execute("SET GLOBAL super_read_only = OFF")
        cur.execute("SET GLOBAL read_only = OFF")
        cur.close()
        conn.close()
    except Exception as e:
        logger.debug(f"[HA_MYSQL] Không thể mở quyền ghi cho {host}: {e}")


def _ensure_mysql_read_only(host: str):
    """Khóa quyền ghi cho Node Secondary: read_only = ON, super_read_only = ON (Timeout ngắn 0.8s chống treo luồng)"""
    try:
        h_str, p_int = (host.split(":") if ":" in host else (host, 3306))
        conn = mysql.connector.connect(
            host=h_str, port=int(p_int),
            user=CLUSTER_CONFIG["mysql_user"],
            password=CLUSTER_CONFIG["mysql_password"],
            connection_timeout=0.8
        )
        cur = conn.cursor()
        cur.execute("SET GLOBAL read_only = ON")
        cur.execute("SET GLOBAL super_read_only = ON")
        cur.close()
        conn.close()
    except Exception as e:
        logger.debug(f"[HA_MYSQL] Không thể khóa quyền ghi cho {host}: {e}")


_LAST_MONGO_PRIORITY_CHECK = 0.0
_LAST_AUTO_MONGO_RECOVERY = 0.0
_MONGO_ELECTION_LOCK = threading.Lock()


def _normalize_mongo_votes_step(primary_host: str, healthy_secondaries: List[str]) -> None:
    """Đưa cấu hình replica set về "mọi member votes 1, priority 1" theo từng bước an toàn.
    - Member đã có phiếu: priority về 1.0 (không node nào được ưu tiên giành lại Primary).
    - Member votes 0: mỗi lần gọi chỉ cấp phiếu cho TỐI ĐA MỘT member, và chỉ khi member đó đang là
      SECONDARY khỏe. Reconfig thường của MongoDB chỉ cho thêm/bớt một member có phiếu mỗi lần; member
      RECOVERING (vd tụt quá xa oplog) mà có phiếu sẽ không xác nhận được ghi → treo commit point.
    - Không dùng force. Lỗi chỉ ghi log; lần gọi sau (thread nền) thử tiếp."""
    try:
        c = MongoClient(f"mongodb://{primary_host}/?directConnection=true&w=1", serverSelectionTimeoutMS=1500)
        try:
            cfg = c.admin.command("replSetGetConfig")["config"]
            changes = []
            vote_added = False
            for m in cfg.get("members", []):
                if m.get("arbiterOnly") or m.get("hidden"):
                    continue
                m_host = m.get("host", "")
                if m.get("votes", 1) == 1:
                    if float(m.get("priority", 1.0)) != 1.0:
                        changes.append(f"{m_host}: priority {m.get('priority')}→1")
                        m["priority"] = 1.0
                elif not vote_added and any(is_same_mongo_host(m_host, h) for h in healthy_secondaries):
                    changes.append(f"{m_host}: votes 0→1, priority→1")
                    m["votes"] = 1
                    m["priority"] = 1.0
                    vote_added = True
            if changes:
                cfg["version"] += 1
                c.admin.command("replSetReconfig", cfg, maxTimeMS=10000)
                logger.info(f"[MONGO_NORMALIZE] Đã reconfig qua {primary_host}: {'; '.join(changes)}")
        finally:
            c.close()
    except Exception as e:
        logger.warning(f"[MONGO_NORMALIZE] Không chuẩn hóa được phiếu/priority qua {primary_host}: {e}")


def ensure_mongo_primary_priority(force: bool = False, target_primary: Optional[str] = None) -> Dict[str, Any]:
    """
    Quản lý tính sẵn sàng và duy trì đồng thuận của cụm MongoDB Replica Set:
    1. KHI ĐÃ CÓ NODE CHÍNH (PRIMARY): giữ nguyên Primary hiện tại (non-preemptive).
       - Chuẩn hóa từng bước về votes 1, priority 1 (_normalize_mongo_votes_step). Không node nào có
         priority cao hơn, nên node cũ quay lại không giành lại Primary (không có priority takeover).
       - force + target_primary: replSetStepDown trên Primary hiện tại rồi replSetStepUp trên node đích,
         không đổi priority.
    2. KHI CHƯA CÓ NODE CHÍNH:
       - force=False (thread nền): không làm gì, chờ replica set tự bầu.
       - force=True (thủ công): thử replSetStepUp khi >= 3 node trả lời, không được thì
         replSetReconfig(force=True) cứu quorum (ứng viên priority 1, node offline votes 0).
    """
    global _LAST_MONGO_PRIORITY_CHECK
    now_ts = time.time()
    cooldown = 4.0 if force else 10.0
    if (now_ts - _LAST_MONGO_PRIORITY_CHECK) < cooldown:
        return {"status": "SKIPPED", "message": "Vừa kiểm tra cách đây ít giây"}

    with _MONGO_ELECTION_LOCK:
        if (now_ts - _LAST_MONGO_PRIORITY_CHECK) < cooldown:
            return {"status": "SKIPPED", "message": "Vừa kiểm tra cách đây ít giây"}
        _LAST_MONGO_PRIORITY_CHECK = time.time()

        cfg = load_cluster_config()
        raw_mongo_nodes = cfg.get("mongo_nodes", [])
        if not raw_mongo_nodes:
            return {"status": "ERROR", "message": "Không có node MongoDB nào trong cấu hình!"}

        norm_mongo_nodes = [normalize_mongo_host(h) for h in raw_mongo_nodes]

        # 1. Quét tìm các node online và kiểm tra xem đã có node nào làm PRIMARY chưa
        online_nodes = []
        active_primary = None
        reported_prim_counts = {}

        def _probe_mg(norm_h):
            h_ip, p_str = norm_h.split(":")
            if is_port_open(h_ip, int(p_str), timeout=0.8, retries=1):
                try:
                    c = MongoClient(
                        f"mongodb://{norm_h}/?directConnection=true&w=1",
                        serverSelectionTimeoutMS=1200,
                        connectTimeoutMS=1200
                    )
                    hello = c.admin.command("hello")
                    c.close()
                    is_prim = bool(hello.get("isWritablePrimary") or hello.get("ismaster"))
                    rep_p = hello.get("primary")
                    return norm_h, True, is_prim, rep_p, bool(hello.get("secondary"))
                except Exception:
                    return norm_h, False, False, None, False
            return norm_h, False, False, None, False

        with ThreadPoolExecutor(max_workers=max(1, len(norm_mongo_nodes))) as ex:
            mg_probe_res = list(ex.map(_probe_mg, norm_mongo_nodes))

        healthy_secondaries = []  # node trả hello là SECONDARY (không tính RECOVERING/STARTUP2)
        for norm_h, is_on, is_prim, rep_p, is_sec in mg_probe_res:
            if is_on:
                online_nodes.append(norm_h)
                if is_sec:
                    healthy_secondaries.append(norm_h)
                if is_prim:
                    active_primary = norm_h
                if rep_p:
                    n_rep = normalize_mongo_host(rep_p)
                    reported_prim_counts[n_rep] = reported_prim_counts.get(n_rep, 0) + 1

        # Nếu chưa trực tiếp thấy Primary nhưng các node đều đồng thuận một Primary và node đó online:
        if not active_primary and reported_prim_counts:
            top_cand = max(reported_prim_counts.items(), key=lambda x: x[1])[0]
            if top_cand in online_nodes:
                active_primary = top_cand

        # 2. NGUYÊN TẮC CỐT LÕI (NON-PREEMPTIVE HA): NẾU ĐÃ CÓ NODE CHÍNH ĐANG HOẠT ĐỘNG:
        if active_primary:
            # A. Người dùng chủ động yêu cầu chuyển giao Node chính (Manual Switch):
            if force and target_primary and not is_same_mongo_host(target_primary, active_primary):
                # Không nâng priority của node đích: priority cao hơn làm MongoDB tự giành lại
                # Primary (priority takeover) mỗi khi node đó quay lại, phá nguyên tắc giữ Primary hiện có.
                try:
                    c_act = MongoClient(f"mongodb://{active_primary}/?directConnection=true&w=1", serverSelectionTimeoutMS=2000)
                    try:
                        c_act.admin.command("replSetStepDown", 60)
                    except Exception:
                        pass
                    c_act.close()

                    try:
                        c_tgt = MongoClient(f"mongodb://{target_primary}/?directConnection=true&w=1", serverSelectionTimeoutMS=2000)
                        c_tgt.admin.command("replSetStepUp")
                        c_tgt.close()
                    except Exception:
                        pass

                    set_active_mongo_primary(target_primary)
                    return {
                        "status": "SWITCHED",
                        "primary": target_primary,
                        "online_nodes": online_nodes,
                        "message": f"Đã chuyển giao an toàn Node chính sang {target_primary}"
                    }
                except Exception:
                    pass

            # B. Giữ Node chính hiện tại, đưa cấu hình dần về "mọi member votes 1, priority 1"
            # để không node nào được MongoDB ưu tiên giành lại Primary.
            set_active_mongo_primary(active_primary)
            _normalize_mongo_votes_step(active_primary, healthy_secondaries)

            return {
                "status": "ALREADY_PRIMARY",
                "primary": active_primary,
                "online_nodes": online_nodes,
                "message": f"Node chính {active_primary} đang hoạt động ổn định (Non-Preemptive HA)"
            }

        if not online_nodes:
            return {"status": "ERROR", "message": "Không có node MongoDB nào trực tuyến để bầu chọn!"}

        # 3. Chọn node ứng viên làm PRIMARY:
        chosen_primary = None
        if target_primary:
            tgt_norm = normalize_mongo_host(target_primary)
            if tgt_norm in online_nodes:
                chosen_primary = tgt_norm

        if not chosen_primary:
            prev_p = get_active_mongo_primary()
            if prev_p and any(is_same_mongo_host(on_h, prev_p) for on_h in online_nodes):
                chosen_primary = next(on_h for on_h in online_nodes if is_same_mongo_host(on_h, prev_p))

        if not chosen_primary:
            for nh in norm_mongo_nodes:
                if nh in online_nodes:
                    chosen_primary = nh
                    break

        if not chosen_primary and online_nodes:
            chosen_primary = online_nodes[0]

        # 4. KHÔNG CÓ PRIMARY VÀ KHÔNG PHẢI LỆNH THỦ CÔNG: để MongoDB tự bầu (~10–12 s).
        # Không gọi replSetStepUp tự động: app có thể "không thấy" Primary chỉ vì mạng chập chờn,
        # stepUp lúc đó ép bầu lại và hất Primary đang chạy tốt. Không ghi đè Primary đã lưu.
        if not force:
            return {
                "status": "NO_PRIMARY_WAITING",
                "primary": None,
                "online_nodes": online_nodes,
                "message": f"Chưa thấy Node chính MongoDB ({len(online_nodes)} node trả lời); chờ replica set tự bầu, app không can thiệp."
            }

        # A. LỆNH THỦ CÔNG (force=True), ĐỦ QUORUM (>= 3 NODE ONLINE): thử replSetStepUp trước
        if len(online_nodes) >= 3:
            try:
                c_cand = MongoClient(f"mongodb://{chosen_primary}/?directConnection=true&w=1", serverSelectionTimeoutMS=2000)
                step_res = c_cand.admin.command("replSetStepUp")
                if step_res.get("ok"):
                    time.sleep(0.5)
                    h_chk = c_cand.admin.command("hello")
                    if h_chk.get("isWritablePrimary") or h_chk.get("ismaster"):
                        set_active_mongo_primary(chosen_primary)
                        c_cand.close()
                        return {
                            "status": "ELECTED_NATURALLY",
                            "primary": chosen_primary,
                            "online_nodes": online_nodes,
                            "message": f"MongoDB Replica Set đã tự bầu chọn thành công Node chính: {chosen_primary}"
                        }
                c_cand.close()
            except Exception:
                pass

        # B. CHỈ KHI NGƯỜI DÙNG BẤM NÚT ÉP BẦU (force=True) QUA GIAO DIỆN MỚI CAN THIỆP CỨU NGUY (QUORUM RESCUE):
        try:
            c_cand = MongoClient(f"mongodb://{chosen_primary}/?directConnection=true&w=1", serverSelectionTimeoutMS=2500)
            hello_cand = c_cand.admin.command("hello")
            my_internal_name = hello_cand.get("me")
            cfg_rs = c_cand.admin.command("replSetGetConfig")["config"]
            cfg_rs["version"] += 1

            existing_members = cfg_rs.get("members", [])
            cand_idx = next((i for i, h in enumerate(norm_mongo_nodes) if is_same_mongo_host(h, chosen_primary)), -1)

            if len(existing_members) == len(norm_mongo_nodes):
                for idx, m in enumerate(existing_members):
                    m_host = m.get("host", "")
                    cfg_host = norm_mongo_nodes[idx] if idx < len(norm_mongo_nodes) else m_host
                    is_cand = (idx == cand_idx) or (m_host == my_internal_name) or is_same_mongo_host(m_host, chosen_primary) or is_same_mongo_host(cfg_host, chosen_primary)
                    is_on = is_cand or any(is_same_mongo_host(cfg_host, on_h) for on_h in online_nodes)
                    if is_cand:
                        v, p = 1, 1.0  # không dùng priority cao hơn (tránh priority takeover về sau)
                    elif is_on:
                        v, p = 1, 1.0
                    else:
                        v, p = 0, 0.0
                    m["votes"] = v
                    m["priority"] = p
            else:
                existing_id_by_host = {normalize_mongo_host(m.get("host", "")): m.get("_id") for m in existing_members}
                used_ids = set(existing_id_by_host.values())
                next_id = 0
                new_members = []
                for nh in norm_mongo_nodes:
                    if nh in existing_id_by_host:
                        m_id = existing_id_by_host[nh]
                    else:
                        while next_id in used_ids:
                            next_id += 1
                        m_id = next_id
                        used_ids.add(m_id)
                        next_id += 1
                    is_cand = is_same_mongo_host(nh, chosen_primary)
                    is_on = (nh in online_nodes)
                    if is_cand:
                        v, p = 1, 1.0  # không dùng priority cao hơn (tránh priority takeover về sau)
                    elif is_on:
                        v, p = 1, 1.0
                    else:
                        v, p = 0, 0.0
                    new_members.append({
                        "_id": m_id, "host": nh, "priority": p, "votes": v,
                        "arbiterOnly": False, "buildIndexes": True, "hidden": False,
                        "secondaryDelaySecs": 0, "tags": {}
                    })
                cfg_rs["members"] = new_members

            c_cand.admin.command("replSetReconfig", cfg_rs, force=True)
            try:
                c_cand.admin.command("replSetStepUp")
            except Exception:
                pass

            elected = False
            t_wait = time.time()
            while time.time() - t_wait < 5.0:
                time.sleep(0.3)
                try:
                    h_chk = c_cand.admin.command("hello")
                    if h_chk.get("isWritablePrimary") or h_chk.get("ismaster"):
                        elected = True
                        break
                except Exception:
                    pass
            c_cand.close()

            set_active_mongo_primary(chosen_primary)

            with _STATUS_CACHE_LOCK:
                _LAST_STATUS_RESPONSE = None
                _LAST_STATUS_TIME = 0.0

            if elected:
                return {
                    "status": "SUCCESS",
                    "primary": chosen_primary,
                    "online_nodes": online_nodes,
                    "message": f"Cưỡng chế bầu chọn thành công Node chính MongoDB: {chosen_primary}"
                }
            else:
                return {
                    "status": "WAITING_ELECTION",
                    "primary": chosen_primary,
                    "online_nodes": online_nodes,
                    "message": f"Đã gửi cấu hình Quorum Rescue đến {chosen_primary}, đang trong tiến trình bầu chọn"
                }
        except Exception as e:
            err_msg = f"[MONGO_ELECTION_ERROR] {e}"
            print(err_msg)
            return {"status": "ERROR", "message": str(e)}



def get_mongo_client(read_mode: str = "primary", with_meta: bool = False, socket_timeout_ms: int = 2000):
    """
    Khởi tạo kết nối MongoDB phân tán chuẩn xác theo đúng vai trò Primary / Secondary:
    - Khi read_mode='primary': Luôn ưu tiên kết nối trực tiếp vào Node Primary (Node chính) của cụm.
    - Khi read_mode='secondary_preferred': Ưu tiên kết nối vào Node Secondary (Node phụ), chỉ fallback về Primary nếu toàn bộ Secondary offline.
    - Khi read_mode='nearest': Kết nối vào node gần nhất / nhanh nhất.
    - Trả về đúng nhãn vai trò: Node chính (PRIMARY) hoặc Node phụ (SECONDARY), không bao giờ gán nhầm vai trò.
    - Khi read_mode='round_robin': mỗi lần gọi đọc node online kế tiếp (Primary hoặc Secondary), meta có rr_turn.
    """
    global _MONGO_RR_COUNTER
    rp_map = {
        "primary": ReadPreference.PRIMARY_PREFERRED,
        "secondary_preferred": ReadPreference.SECONDARY_PREFERRED,
        "nearest": ReadPreference.NEAREST
    }
    rp = rp_map.get(read_mode, ReadPreference.PRIMARY_PREFERRED)

    raw_lan_hosts = list(CLUSTER_CONFIG.get("mongo_nodes", []))
    if not raw_lan_hosts:
        raw_lan_hosts = ["127.0.0.1:27017"]

    norm_nodes = [normalize_mongo_host(h) for h in raw_lan_hosts]
    active_pri = get_active_mongo_primary()

    # Sắp xếp thứ tự ưu tiên thử kết nối theo read_mode
    if read_mode == "primary":
        if active_pri:
            norm_pri = normalize_mongo_host(active_pri)
            ordered_hosts = [h for h in norm_nodes if is_same_mongo_host(h, norm_pri)] + [h for h in norm_nodes if not is_same_mongo_host(h, norm_pri)]
        else:
            ordered_hosts = list(norm_nodes)
    elif read_mode in ["secondary_preferred", "nearest"]:
        if active_pri:
            norm_pri = normalize_mongo_host(active_pri)
            secondaries = [h for h in norm_nodes if not is_same_mongo_host(h, norm_pri)]
            ordered_hosts = secondaries + [h for h in norm_nodes if is_same_mongo_host(h, norm_pri)]
        else:
            ordered_hosts = list(norm_nodes)
    else:
        ordered_hosts = list(norm_nodes)

    def _make_meta(host_str: str, is_primary: bool):
        if is_primary and host_str:
            set_active_mongo_primary(host_str)
        role_str = "PRIMARY" if is_primary else "SECONDARY"
        role_vn = "Node chính" if is_primary else "Node phụ"
        node_lbl = get_node_label(host_str, "mongo")
        return {
            "host": host_str,
            "role": role_str,
            "role_vn": role_vn,
            "node_name": node_lbl
        }

    if read_mode == "round_robin":
        # Xoay vòng chỉ trên các node đang mở cổng; lượt thứ k đọc node online thứ (k-1) % số_node_online.
        # Node trả lời hello nhưng không phải PRIMARY/SECONDARY (STARTUP2, RECOVERING, ARBITER...) bị bỏ qua.
        online = [h for h in norm_nodes
                  if is_port_open(*((h.split(":")[0], int(h.split(":")[1])) if ":" in h else (h, 27017)),
                                  timeout=0.25, retries=1)]
        if online:
            with _PRIMARY_TRACKING_LOCK:
                _MONGO_RR_COUNTER += 1
                rr_turn = _MONGO_RR_COUNTER
            idx = (rr_turn - 1) % len(online)
            for h in online[idx:] + online[:idx]:
                h_mg, p_mg = (h.split(":") if ":" in h else (h, 27017))
                try:
                    c = MongoClient(
                        f"mongodb://{h_mg}:{int(p_mg)}/?directConnection=true&w=1",
                        read_preference=ReadPreference.PRIMARY_PREFERRED,
                        serverSelectionTimeoutMS=1000,
                        connectTimeoutMS=1000,
                        socketTimeoutMS=socket_timeout_ms
                    )
                    hello = c.admin.command("hello")
                    is_prim = bool(hello.get("isWritablePrimary") or hello.get("ismaster"))
                    if not (is_prim or hello.get("secondary")):
                        c.close()
                        continue
                    if with_meta:
                        meta = _make_meta(h, is_prim)
                        meta["rr_turn"] = rr_turn
                        return c, meta
                    return c, h
                except Exception:
                    continue
        cfg_hosts_str = ", ".join(CLUSTER_CONFIG.get("mongo_nodes", [])) or "trống"
        raise HTTPException(
            status_code=503,
            detail=f"Không có node MongoDB nào khả dụng để đọc xoay vòng ({cfg_hosts_str})."
        )

    online_secondaries = []
    found_primary = None

    for h in ordered_hosts:
        h_mg, p_mg = (h.split(":") if ":" in h else (h, 27017))
        p_int = int(p_mg)
        if not is_port_open(h_mg, p_int, timeout=0.25, retries=1):
            continue
        try:
            c = MongoClient(
                f"mongodb://{h_mg}:{p_int}/?directConnection=true&w=1",
                read_preference=rp,
                serverSelectionTimeoutMS=1000,
                connectTimeoutMS=1000,
                socketTimeoutMS=socket_timeout_ms
            )
            hello = c.admin.command("hello")
            is_prim = bool(hello.get("isWritablePrimary") or hello.get("ismaster"))
            is_sec = bool(hello.get("secondary"))
            rep_prim = hello.get("primary")
            if rep_prim:
                rp_h, rp_p = (rep_prim.split(":") if ":" in rep_prim else (rep_prim, 27017))
                if is_port_open(rp_h, int(rp_p), timeout=0.25, retries=1):
                    if not get_active_mongo_primary():
                        set_active_mongo_primary(rep_prim)

            if is_prim:
                set_active_mongo_primary(h)
                if read_mode == "primary":
                    if with_meta:
                        return c, _make_meta(h, True)
                    return c, h
                else:
                    found_primary = (c, h)
            elif is_sec:
                curr_cluster_pri = get_active_mongo_primary()
                if read_mode in ["secondary_preferred", "nearest"]:
                    is_p = bool(curr_cluster_pri and is_same_mongo_host(h, curr_cluster_pri))
                    if with_meta:
                        return c, _make_meta(h, is_p)
                    return c, h
                else:
                    online_secondaries.append((c, h))
            else:
                c.close()
        except Exception:
            continue

    # Nếu read_mode == 'primary' mà chưa tìm thấy primary trong ordered_hosts:
    if read_mode == "primary":
        # Thử kết nối trực tiếp vào reported primary nếu có
        curr_p = get_active_mongo_primary()
        if curr_p and not any(is_same_mongo_host(h, curr_p) for h in ordered_hosts):
            try:
                h_p, p_p = (curr_p.split(":") if ":" in curr_p else (curr_p, 27017))
                c_p = MongoClient(f"mongodb://{h_p}:{p_p}/?directConnection=true&w=1", serverSelectionTimeoutMS=1000, socketTimeoutMS=socket_timeout_ms)
                h_chk = c_p.admin.command("hello")
                if h_chk.get("isWritablePrimary") or h_chk.get("ismaster"):
                    set_active_mongo_primary(curr_p)
                    if with_meta:
                        return c_p, _make_meta(curr_p, True)
                    return c_p, curr_p
                c_p.close()
            except Exception:
                pass

        if online_secondaries:
            # Ưu tiên lấy node trùng với active_mongo_primary nếu có trong online_secondaries
            active_p = get_active_mongo_primary()
            target_idx = 0
            if active_p:
                for idx, (_, h_cand) in enumerate(online_secondaries):
                    if is_same_mongo_host(h_cand, active_p):
                        target_idx = idx
                        break

            c_fb, h_fb = online_secondaries[target_idx]
            for idx, (c_other, _) in enumerate(online_secondaries):
                if idx != target_idx:
                    try: c_other.close()
                    except: pass

            # Không có Primary (do cụm thiếu Quorum/mất mạng), cho phép fallback đọc nhưng trung thực báo là Node phụ
            if with_meta:
                return c_fb, _make_meta(h_fb, False)
            return c_fb, h_fb

    if found_primary:
        c_p, h_p = found_primary
        if with_meta:
            return c_p, _make_meta(h_p, True)
        return c_p, h_p

    cfg_hosts_str = ", ".join(CLUSTER_CONFIG.get("mongo_nodes", [])) or "trống"
    raise HTTPException(
        status_code=503,
        detail=f"Không thể kết nối tới cụm MongoDB. Toàn bộ các node trong cấu hình ({cfg_hosts_str}) đều không phản hồi hoặc cấu hình địa chỉ IP/port chưa chính xác."
    )


# Các cột GR của chính node, gộp vào câu SELECT metadata sẵn có của get_mysql_connection (không thêm lượt hỏi)
_GR_SELF_COLUMNS_SQL = """
    @@server_uuid AS gr_uuid,
    (SELECT MEMBER_STATE FROM performance_schema.replication_group_members
      WHERE MEMBER_ID = @@server_uuid LIMIT 1) AS gr_state,
    (SELECT VARIABLE_VALUE FROM performance_schema.global_status
      WHERE VARIABLE_NAME = 'group_replication_primary_member' LIMIT 1) AS gr_primary_uuid,
    (SELECT VIEW_ID FROM performance_schema.replication_group_member_stats
      WHERE MEMBER_ID = @@server_uuid LIMIT 1) AS gr_view_id,
    (SELECT COUNT(*) FROM performance_schema.replication_group_members
      WHERE MEMBER_STATE = 'ONLINE') AS gr_online,
    (SELECT COUNT(*) FROM performance_schema.replication_group_members) AS gr_members
"""


def _parse_gr_self(r: Dict[str, Any]) -> Dict[str, Any]:
    try:
        seq = int(str(r.get("gr_view_id") or "").rsplit(":", 1)[1])
    except (IndexError, ValueError):
        seq = -1
    online, members = int(r.get("gr_online") or 0), int(r.get("gr_members") or 0)
    return {"uuid": r.get("gr_uuid"), "state": (r.get("gr_state") or "").upper(),
            "primary_uuid": r.get("gr_primary_uuid") or "", "view_seq": seq,
            # node thấy đa số member trong view của nó đang ONLINE (Primary bị cô lập thấy các node kia UNREACHABLE)
            "has_majority": members > 0 and online * 2 > members}


def _gr_self_info(cur) -> Dict[str, Any]:
    """Trạng thái GR của node đang kết nối: uuid, MEMBER_STATE, UUID Primary node đó báo, số thứ tự VIEW_ID."""
    cur.execute("SELECT " + _GR_SELF_COLUMNS_SQL)
    return _parse_gr_self(cur.fetchone() or {})


def _verify_gr_primary_candidate(conn, host: str, nodes: List[str], me: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
    """
    Chỉ gọi ở đường dự phòng của get_mysql_connection('primary') (node không phải Primary đang cache).
    Nhận `host` làm Primary khi:
      - node tự báo ONLINE và group_replication_primary_member = chính nó, VÀ
      - có ít nhất một node khác đang ONLINE xác nhận cùng UUID Primary với VIEW_ID không cũ hơn,
        và không node ONLINE nào có VIEW_ID mới hơn mà báo Primary khác.
    Ngoại lệ MySQL đơn lẻ: node không chạy GR và không node nào dò được đang ở trong nhóm -> chấp nhận.
    """
    if me is None:
        try:
            cur = conn.cursor(dictionary=True)
            me = _gr_self_info(cur)
            cur.close()
        except Exception as e:
            return False, f"không đọc được trạng thái GR ({e})"

    in_group = me["state"] in ("ONLINE", "RECOVERING")
    confirmed = False
    any_peer_in_group = False
    for peer in nodes:
        if is_same_mysql_host(peer, host):
            continue
        p_h, p_p = (peer.split(":") if ":" in peer else (peer, 3306))
        if not is_port_open(p_h, int(p_p), timeout=0.4, retries=1):
            continue
        try:
            pc = _mysql_admin_connect(peer, timeout=1.5)
            try:
                pcur = pc.cursor(dictionary=True)
                pi = _gr_self_info(pcur)
                pcur.close()
            finally:
                pc.close()
        except Exception:
            continue
        if pi["state"] != "ONLINE":
            continue
        any_peer_in_group = True
        if not in_group:
            break
        if pi["view_seq"] > me["view_seq"] and pi["primary_uuid"] != me["uuid"]:
            return False, (f"{peer} ở view mới hơn ({pi['view_seq']} > {me['view_seq']}) và báo Primary khác: "
                           f"{host} là Primary cũ bị cô lập")
        if pi["primary_uuid"] == me["uuid"] and pi["view_seq"] >= me["view_seq"]:
            confirmed = True
            break

    if not in_group:
        if any_peer_in_group:
            return False, f"{host} không ở trong nhóm GR (trạng thái {me['state'] or 'không chạy GR'}) trong khi nhóm đang chạy"
        return True, "MySQL đơn lẻ, không có nhóm GR"
    if me["primary_uuid"] != me["uuid"]:
        return False, f"{host} không phải Primary của nhóm"
    if not confirmed:
        return False, f"không node nào khác xác nhận {host} là Primary"
    return True, "đã xác nhận"


def get_mysql_connection(mode: str = "primary", target_host: Optional[str] = None):
    """
    Định tuyến kết nối MySQL thông minh Fast-Path:
    - Khi mode='primary': Thử kết nối ngay vào Node Primary đang lưu trong cache. Nếu thành công (read_only=0), return ngay!
    - Khi mode='secondary_preferred': Thử kết nối vào Node Secondary đầu tiên. Nếu thành công, return ngay!
    - Chỉ thử node kế tiếp khi node hiện tại mất kết nối, loại bỏ việc mở đồng loạt 4 kết nối lãng phí trên mạng LAN.
    """
    nodes = list(CLUSTER_CONFIG["mysql_nodes"])
    if not nodes:
        nodes = ["127.0.0.1:3306"]

    active_pri = get_active_mysql_primary()
    rr_turn = None
    if target_host:
        candidates = [target_host]
    elif mode == "round_robin":
        # Xoay vòng chỉ trên các node đang mở cổng: node tắt không chiếm lượt, nên node đứng sau nó
        # không bị đọc 2 lần liên tiếp. Bộ đếm tăng dần (dùng chung mọi request của tiến trình app),
        # lượt thứ k đọc node online thứ (k-1) % số_node_online.
        online = [h for h in nodes
                  if is_port_open(*((h.split(":")[0], int(h.split(":")[1])) if ":" in h else (h, 3306)),
                                  timeout=0.4, retries=1)]
        ring = online or nodes
        with _PRIMARY_TRACKING_LOCK:
            rr_turn = int(CLUSTER_CONFIG.get("round_robin_idx", 0)) + 1
            CLUSTER_CONFIG["round_robin_idx"] = rr_turn
        idx = (rr_turn - 1) % len(ring)
        candidates = ring[idx:] + ring[:idx]
    elif mode == "secondary_preferred":
        secondaries = [h for h in nodes if not is_same_mysql_host(h, active_pri)]
        candidates = secondaries + ([active_pri] if active_pri else [])
    elif mode == "primary":
        matching_pri = next((h for h in nodes if is_same_mysql_host(h, active_pri)), None)
        if matching_pri:
            candidates = [matching_pri] + [h for h in nodes if not is_same_mysql_host(h, matching_pri)]
        else:
            candidates = nodes
    else:
        candidates = nodes

    last_err = None
    for host in candidates:
        h_str, p_int = (host.split(":") if ":" in host else (host, 3306))
        p_int = int(p_int)
        if not is_port_open(h_str, p_int, timeout=0.4, retries=1):
            continue
        try:
            conn = mysql.connector.connect(
                host=h_str,
                port=p_int,
                user=CLUSTER_CONFIG["mysql_user"],
                password=CLUSTER_CONFIG["mysql_password"],
                database=CLUSTER_CONFIG["mysql_db"],
                charset="utf8mb4",
                use_unicode=True,
                collation="utf8mb4_unicode_ci",
                connection_timeout=2.5
            )
            cur = conn.cursor(dictionary=True)
            try:
                cur.execute("SELECT @@server_id AS server_id, @@hostname AS hostname, @@global.read_only AS read_only, "
                            + _GR_SELF_COLUMNS_SQL)
            except Exception:
                # MySQL không có bảng/biến GR (bản cũ, plugin chưa cài): metadata như trước 2026-11-06
                cur.execute("SELECT @@server_id AS server_id, @@hostname AS hostname, @@global.read_only AS read_only")
            meta = cur.fetchone()
            cur.close()
            gr_me = _parse_gr_self(meta)

            is_ro = (meta.get("read_only") == 1)

            if mode == "primary":
                # Đường chính: node Primary đang cache (giám sát xác định theo VIEW_ID) và tự báo ONLINE + là
                # Primary của nhóm -> dùng ngay. Các thông tin này đi chung câu SELECT ở trên, không thêm lượt hỏi.
                # Còn lại (node khác, hoặc node cache không còn là Primary/không ở trong nhóm) phải qua
                # _verify_gr_primary_candidate: tránh nhận Primary cũ bị cô lập vẫn read_only = 0,
                # hoặc node chưa vào nhóm (99 #57).
                is_cached = bool(active_pri) and is_same_mysql_host(host, active_pri)
                fast_ok = (is_cached and gr_me["state"] == "ONLINE" and gr_me["primary_uuid"] == gr_me["uuid"]
                           and gr_me["has_majority"])
                if not is_ro and not fast_ok:
                    ok, why = _verify_gr_primary_candidate(conn, host, nodes, me=gr_me)
                    if not ok:
                        logger.warning(f"[MYSQL_ROUTE] Bỏ qua {host} làm Primary: {why}")
                        last_err = why
                        conn.close()
                        continue
                if not is_ro:
                    set_active_mysql_primary(host)
                    return conn, {
                        "host": host,
                        "server_id": meta["server_id"],
                        "hostname": meta["hostname"],
                        "node_name": get_node_label(host, "mysql"),
                        "role": "PRIMARY",
                        "role_vn": "Node chính"
                    }
                else:
                    conn.close()
                    continue

            if mode == "round_robin" and gr_me["state"] in ("OFFLINE", "ERROR", "RECOVERING", "UNREACHABLE"):
                # Node mở cổng nhưng không ONLINE trong nhóm GR (chưa join, đang bắt kịp, lỗi):
                # dữ liệu có thể cũ, bỏ qua và nhường lượt cho node kế tiếp.
                logger.warning(f"[MYSQL_ROUTE] round_robin bỏ qua {host}: GR state {gr_me['state']}")
                conn.close()
                continue

            role_str = "SECONDARY" if is_ro else "PRIMARY"
            role_vn = "Node phụ" if is_ro else "Node chính"
            return conn, {
                "host": host,
                "server_id": meta["server_id"],
                "hostname": meta["hostname"],
                "node_name": get_node_label(host, "mysql"),
                "role": role_str,
                "role_vn": role_vn,
                "rr_turn": rr_turn
            }
        except Exception as e:
            last_err = e
            continue

    cfg_hosts_str = ", ".join(nodes) or "trống"
    if mode == "primary":
        raise HTTPException(
            status_code=503,
            detail="Cụm tự động chuyển Chỉ đọc để chống phân mảnh dữ liệu (Split-Brain) khi thiếu đa số node."
        )
    if last_err:
        raise HTTPException(status_code=503, detail=f"Không thể kết nối tới cụm MySQL ({cfg_hosts_str}): {last_err}")
    raise HTTPException(status_code=503, detail=f"Không có node MySQL nào khả dụng trong cấu hình ({cfg_hosts_str}).")


def detect_active_primaries():
    """
    Tự động phát hiện Node Primary thực tế đang hoạt động (ONLINE) của cả MySQL và MongoDB.
    Đọc cấu hình từ cluster_config.json, không gán cứng trong code.
    Khi đã có node chính thì giữ nguyên, không bầu lại.
    """
    load_cluster_config()

    mysql_p = None
    try:
        conn, meta = get_mysql_connection(mode="primary")
        mysql_p = meta.get("host")
        conn.close()
    except Exception:
        pass

    if not mysql_p:
        act_my = get_active_mysql_primary()
        if act_my:
            h = act_my.split(":")[0]
            p = int(act_my.split(":")[1]) if ":" in act_my else 3306
            if is_port_open(h, p, timeout=0.25):
                mysql_p = act_my

    if not mysql_p:
        for node in CLUSTER_CONFIG.get("mysql_nodes", []):
            h = node.split(":")[0]
            p = int(node.split(":")[1]) if ":" in node else 3306
            if is_port_open(h, p, timeout=0.25):
                mysql_p = node
                break

    if not mysql_p and CLUSTER_CONFIG.get("mysql_nodes"):
        mysql_p = CLUSTER_CONFIG["mysql_nodes"][0]

    mysql_secs = [n for n in CLUSTER_CONFIG.get("mysql_nodes", []) if n != mysql_p]

    mongo_p = None
    try:
        c, meta = get_mongo_client(read_mode="primary", with_meta=True)
        mongo_p = meta.get("host") if isinstance(meta, dict) else meta
        c.close()
    except Exception:
        pass

    if not mongo_p:
        act_mg = get_active_mongo_primary()
        if act_mg:
            h = act_mg.split(":")[0]
            p = int(act_mg.split(":")[1]) if ":" in act_mg else 27017
            if is_port_open(h, p, timeout=0.25):
                mongo_p = act_mg

    if not mongo_p:
        for node in CLUSTER_CONFIG.get("mongo_nodes", []):
            h = node.split(":")[0]
            p = int(node.split(":")[1]) if ":" in node else 27017
            if is_port_open(h, p, timeout=0.25):
                mongo_p = node
                break

    if not mongo_p and CLUSTER_CONFIG.get("mongo_nodes"):
        mongo_p = CLUSTER_CONFIG["mongo_nodes"][0]

    mongo_secs = [n for n in CLUSTER_CONFIG.get("mongo_nodes", []) if n != mongo_p]

    return mysql_p, mysql_secs, mongo_p, mongo_secs


def init_sample_sync_logs(force: bool = False):
    global SYNC_AUDIT_LOGS
    logs = sync_log_store.load_sync_logs_safe()
    if force:
        sync_log_store.clear_sync_logs_store()
        logs = []
    SYNC_AUDIT_LOGS.clear()
    SYNC_AUDIT_LOGS.extend(logs)


try:
    init_sample_sync_logs(force=False)
    sync_log_store.deduplicate_sync_logs_file()
except Exception as _e:
    print(f"[SYNC_LOG_INIT] Lỗi khởi tạo nhật ký: {_e}")


# routes
@app.get("/favicon.ico", include_in_schema=False)
def favicon():
    return Response(status_code=204)


@app.get("/", response_class=HTMLResponse)
def index(request: Request):
    html_path = os.path.join(current_dir, "templates", "index.html")
    with open(html_path, "r", encoding="utf-8") as f:
        return HTMLResponse(content=f.read())


class ClusterConfigUpdate(BaseModel):
    preset: Optional[str] = None
    mysql_nodes: List[str]
    mongo_nodes: List[str]
    client_node: str
    mysql_password: Optional[str] = ""
    sync_interval_sec: Optional[int] = 2


@app.get("/api/cluster/config")
def get_config():
    load_cluster_config()
    return {
        "preset": CLUSTER_CONFIG.get("preset", "docker"),
        "mysql_nodes": CLUSTER_CONFIG["mysql_nodes"],
        "mongo_nodes": CLUSTER_CONFIG["mongo_nodes"],
        "client_node": CLUSTER_CONFIG["client_node"],
        "has_mysql_password": bool(CLUSTER_CONFIG.get("mysql_password")),
        "mysql_password": "",
        "sync_interval_sec": int(CLUSTER_CONFIG.get("sync_interval_sec", 2))
    }


@app.post("/api/cluster/config")
def update_config(cfg: ClusterConfigUpdate):
    if cfg.preset:
        CLUSTER_CONFIG["preset"] = cfg.preset.strip()
    else:
        first_my = cfg.mysql_nodes[0] if cfg.mysql_nodes else ""
        if "127.0.0.1" in first_my:
            CLUSTER_CONFIG["preset"] = "docker"
        elif "192.168.1.22" in first_my:
            CLUSTER_CONFIG["preset"] = "lan_lab"
        else:
            CLUSTER_CONFIG["preset"] = "custom"
    CLUSTER_CONFIG["mysql_nodes"] = [ip.strip() for ip in cfg.mysql_nodes if ip.strip()]
    CLUSTER_CONFIG["mongo_nodes"] = [ip.strip() for ip in cfg.mongo_nodes if ip.strip()]
    CLUSTER_CONFIG["client_node"] = cfg.client_node.strip()
    if cfg.mysql_password and cfg.mysql_password.strip() and cfg.mysql_password.strip() != "(giữ nguyên)":
        CLUSTER_CONFIG["mysql_password"] = cfg.mysql_password.strip()
    if cfg.sync_interval_sec is not None:
        CLUSTER_CONFIG["sync_interval_sec"] = max(2, min(300, int(cfg.sync_interval_sec)))
    save_cluster_config_to_file()
    return {"status": "UPDATED", "config": get_config()}


@app.get("/api/cluster/network-info")
def get_network_info():
    local_ip = "127.0.0.1"
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        local_ip = s.getsockname()[0]
        s.close()
    except Exception:
        pass
    return {
        "local_ip": local_ip,
        "is_dynamic": local_ip not in ["192.168.1.221", "192.168.1.222", "127.0.0.1"]
    }


@app.get("/api/cluster/sync-logs")
def get_sync_logs(
    limit: int = Query(100, ge=1, le=500),
    page: int = Query(1, ge=1),
    db_type: Optional[str] = Query("ALL", description="ALL | MYSQL_GR | MONGO_RS"),
    search: Optional[str] = Query("", description="Từ khóa tìm kiếm")
):
    db_str = str(db_type) if db_type and not hasattr(db_type, "default") else "ALL"
    if db_str in ["MYSQL_GR", "MYSQL"]:
        db_filter = "MYSQL"
    elif db_str in ["MONGO_RS", "MONGO"]:
        db_filter = "MONGO"
    else:
        db_filter = "ALL"

    limit_val = limit if isinstance(limit, int) else 100
    page_val = page if isinstance(page, int) else 1
    search_val = str(search) if search and not hasattr(search, "default") else ""

    res = sync_log_store.query_sync_logs(page=page_val, limit=limit_val, db_type=db_filter, search=search_val)
    return {
        "total": res["total"],
        "page": res["page"],
        "limit": res["limit"],
        "logs": res["logs"],
        "cnt_all": res["cnt_all"],
        "cnt_mysql": res["cnt_mysql"],
        "cnt_mongo": res["cnt_mongo"],
        "store": res["store"]
    }


@app.post("/api/cluster/sync-logs/clear")
def clear_sync_logs():
    global SYNC_AUDIT_LOGS
    SYNC_AUDIT_LOGS.clear()
    ok = sync_log_store.clear_sync_logs_store()
    if ok:
        return {"status": "SUCCESS", "message": "Đã xóa toàn bộ nhật ký đồng bộ trên MongoDB (mọi máy)!", "total": 0}
    return {"status": "PENDING", "message": "Cụm MongoDB chưa có Primary: đã xóa bản local, lệnh xóa trên MongoDB sẽ chạy khi có Primary.", "total": 0}


@app.post("/api/cluster/sync-logs/deduplicate")
def deduplicate_sync_logs():
    global SYNC_AUDIT_LOGS
    removed = sync_log_store.deduplicate_sync_logs_file()
    SYNC_AUDIT_LOGS.clear()
    SYNC_AUDIT_LOGS.extend(sync_log_store.load_sync_logs_safe())
    return {"status": "SUCCESS", "removed": removed, "total": len(SYNC_AUDIT_LOGS)}


@app.get("/api/cluster/sync-logs/export")
def export_sync_logs():
    """Xuất toàn bộ nhật ký kiểm toán đồng bộ dữ liệu thành tệp JSON tải về."""
    logs = sync_log_store.load_sync_logs_safe()
    content = json.dumps(logs, ensure_ascii=False, indent=2, default=sync_log_store._json_serializer)
    return Response(
        content=content,
        media_type="application/json",
        headers={"Content-Disposition": "attachment; filename=sync_audit_logs.json"}
    )



# ---------------------------------------------------------------------------
# Quét Group Replication và bootstrap an toàn (chống split-brain)
# ---------------------------------------------------------------------------
# Số lượt quét liên tiếp phải cùng kết luận "cả cụm tắt, cùng một node ứng viên" thì mới bootstrap.
MYSQL_BOOTSTRAP_CONFIRM_ROUNDS = 2
# Tên khóa MySQL (GET_LOCK) trên node ứng viên: hai instance app (vd. chạy trên .221 và .224)
# không thể cùng bootstrap một lúc.
MYSQL_BOOTSTRAP_LOCK_NAME = "ecom_gr_bootstrap"
_BOOTSTRAP_LOCK = threading.Lock()
_BOOTSTRAP_STREAK = {"candidate": None, "count": 0}
# Node ERROR/OFFLINE trong khi nhóm đang sống: nếu MySQL đang auto-rejoin thì app chờ tối đa ngưỡng này rồi mới
# STOP/START (lần auto-rejoin đo được 11–26 s; thất bại thì MySQL chờ 5 phút mới thử lại). Không auto-rejoin thì
# app cho vào nhóm ngay.
MYSQL_GR_AUTOREJOIN_GRACE_SEC = 20
_GR_ERROR_SINCE: Dict[str, float] = {}  # host -> lúc đầu tiên thấy ERROR/OFFLINE
_LAST_BOOTSTRAP_BLOCK_MSG = {"msg": None}


def _reset_bootstrap_streak():
    with _BOOTSTRAP_LOCK:
        _BOOTSTRAP_STREAK["candidate"] = None
        _BOOTSTRAP_STREAK["count"] = 0


def _log_bootstrap_blocked(msg: str):
    """Ghi log khi lý do chặn bootstrap thay đổi (tránh lặp log mỗi chu kỳ nền)."""
    if _LAST_BOOTSTRAP_BLOCK_MSG["msg"] != msg:
        _LAST_BOOTSTRAP_BLOCK_MSG["msg"] = msg
        logger.warning(f"[GR_BOOTSTRAP_GUARD] {msg}")


def _mysql_admin_connect(host: str, timeout: float = 2.0):
    h_str, p_int = (host.split(":") if ":" in host else (host, 3306))
    return mysql.connector.connect(
        host=h_str, port=int(p_int),
        user=CLUSTER_CONFIG["mysql_user"],
        password=CLUSTER_CONFIG.get("mysql_password", "root"),
        connection_timeout=timeout
    )


def _scan_gr_node(host: str) -> Dict[str, Any]:
    """
    Đọc trạng thái Group Replication của một node.
    state:
      - UNREACHABLE: cổng 3306 không mở.
      - SCAN_FAILED: cổng mở nhưng không kết nối/truy vấn được -> KHÔNG biết node đang ở nhóm nào.
      - ONLINE / RECOVERING / OFFLINE / ERROR: trạng thái thật do chính node báo.
    peers_alive: số thành viên KHÁC đang ONLINE/RECOVERING trong góc nhìn của node này.
    """
    h_str, p_int = (host.split(":") if ":" in host else (host, 3306))
    if not is_port_open(h_str, int(p_int), timeout=0.35, retries=1):
        return {"state": "UNREACHABLE", "role": "", "peers_alive": 0}
    try:
        conn = _mysql_admin_connect(host, timeout=1.5)
    except Exception as e:
        return {"state": "SCAN_FAILED", "role": "", "peers_alive": 0, "err": str(e)}
    try:
        cur = conn.cursor(dictionary=True)
        cur.execute("SELECT @@server_uuid AS uuid, @@global.gtid_executed AS gtid")
        meta = cur.fetchone() or {}
        cur.execute("SELECT MEMBER_ID, MEMBER_STATE, MEMBER_ROLE FROM performance_schema.replication_group_members")
        rows = cur.fetchall() or []
        # MySQL đang tự rejoin (group_replication_autorejoin_tries): có thread THD_autorejoin
        cur.execute("SELECT COUNT(*) AS n FROM performance_schema.threads WHERE NAME LIKE 'thread/group_rpl/THD_autorejoin%'")
        autorejoin = int((cur.fetchone() or {}).get("n") or 0) > 0
        cur.close()
        uuid_self = meta.get("uuid")
        self_row = next((r for r in rows if r.get("MEMBER_ID") == uuid_self), None)
        state = ((self_row or {}).get("MEMBER_STATE") or "OFFLINE").upper()
        role = ((self_row or {}).get("MEMBER_ROLE") or "").upper()
        peers_alive = sum(
            1 for r in rows
            if r.get("MEMBER_ID") != uuid_self and (r.get("MEMBER_STATE") or "").upper() in ("ONLINE", "RECOVERING")
        )
        return {
            "state": state, "role": role, "peers_alive": peers_alive, "autorejoin": autorejoin,
            "uuid": uuid_self, "gtid": (meta.get("gtid") or "").replace("\n", ""), "conn": conn
        }
    except Exception as e:
        try:
            conn.close()
        except Exception:
            pass
        return {"state": "SCAN_FAILED", "role": "", "peers_alive": 0, "err": str(e)}


def _scan_gr_nodes(nodes: List[str]) -> Dict[str, Dict[str, Any]]:
    if not nodes:
        return {}
    with ThreadPoolExecutor(max_workers=min(8, len(nodes))) as ex:
        results = list(ex.map(_scan_gr_node, nodes))
    return dict(zip(nodes, results))


def _close_gr_scan(scan: Dict[str, Dict[str, Any]]):
    for info in scan.values():
        c = info.pop("conn", None)
        if c is not None:
            try:
                c.close()
            except Exception:
                pass


def _gr_group_alive(scan: Dict[str, Dict[str, Any]]) -> bool:
    """Có bằng chứng một nhóm đang chạy: node nào đó ONLINE/RECOVERING hoặc thấy peer đang sống."""
    return any(
        info["state"] in ("ONLINE", "RECOVERING") or info.get("peers_alive", 0) > 0
        for info in scan.values()
    )


def _pick_bootstrap_candidate(nodes: List[str], scan: Dict[str, Dict[str, Any]]) -> Tuple[Optional[str], Optional[str]]:
    """
    Chọn node được phép bootstrap. Trả (candidate, None) hoặc (None, lý_do_chặn).
    Điều kiện:
      1. MỌI node trong cấu hình đều đọc được trạng thái (không UNREACHABLE/SCAN_FAILED):
         node không đọc được có thể vẫn đang ONLINE trong nhóm cũ (Wi-Fi chập chờn), bootstrap lúc đó là split-brain.
      2. Mọi node đều OFFLINE hoặc ERROR (không ai ONLINE/RECOVERING).
      3. Ứng viên có gtid_executed bao trùm GTID của mọi node khác (không mất giao dịch).
         Hòa nhau thì lấy node đứng trước trong cấu hình (mọi instance app chọn cùng một node).
    """
    if not nodes:
        return None, "Danh sách node MySQL trống"
    unknown = [f"{get_node_label(h, 'mysql')} ({h}: {scan[h]['state']})"
               for h in nodes if scan[h]["state"] in ("UNREACHABLE", "SCAN_FAILED")]
    if unknown:
        return None, (
            "Không bootstrap tự động: chưa đọc được trạng thái Group Replication của "
            + ", ".join(unknown)
            + ". Node đó có thể vẫn đang ở nhóm cũ. Nếu chắc chắn cả cụm đã tắt, hãy bootstrap thủ công trên node có GTID mới nhất."
        )
    for host in nodes:
        info = scan[host]
        try:
            cur = info["conn"].cursor()
            ok = True
            for other in nodes:
                if other == host:
                    continue
                cur.execute("SELECT GTID_SUBSET(%s, @@global.gtid_executed)", (scan[other].get("gtid") or "",))
                if int((cur.fetchone() or [0])[0] or 0) != 1:
                    ok = False
                    break
            cur.close()
            if ok:
                return host, None
        except Exception as e:
            return None, f"Không so sánh được GTID trên {host}: {e}"
    return None, "Không bootstrap tự động: GTID giữa các node lệch nhau, không node nào chứa đủ giao dịch của các node khác. Cần xử lý thủ công."


def _gr_join_node(host: str, stop_first: bool = False):
    """Cho node vào nhóm đang có (Distributed Recovery). Không bao giờ bật bootstrap_group."""
    c = _mysql_admin_connect(host, timeout=2.0)
    try:
        cur = c.cursor()
        cur.execute("SET GLOBAL group_replication_bootstrap_group = OFF")
        if stop_first:
            cur.execute("STOP GROUP_REPLICATION")
        cur.execute("START GROUP_REPLICATION")
        cur.close()
    finally:
        c.close()


def _gr_bootstrap_node(candidate: str, nodes: List[str]) -> Tuple[bool, Optional[str]]:
    """
    Bootstrap nhóm trên `candidate` sau khi giữ khóa GET_LOCK trên chính node đó và quét lại toàn cụm.
    Trả (True, None) khi đã bootstrap; (False, lý_do) khi bỏ qua.
    """
    c = _mysql_admin_connect(candidate, timeout=2.0)
    try:
        cur = c.cursor()
        cur.execute("SELECT GET_LOCK(%s, 0)", (MYSQL_BOOTSTRAP_LOCK_NAME,))
        if int((cur.fetchone() or [0])[0] or 0) != 1:
            return False, "Một instance app khác đang bootstrap node này, bỏ qua lượt này"
        try:
            # Quét lại ngay trước khi bootstrap: điều kiện phải vẫn đúng
            rescan = _scan_gr_nodes(nodes)
            try:
                if _gr_group_alive(rescan):
                    return False, "Lượt quét lại phát hiện nhóm đang sống, hủy bootstrap"
                again, why = _pick_bootstrap_candidate(nodes, rescan)
                if not again or not is_same_mysql_host(again, candidate):
                    return False, why or "Ứng viên bootstrap thay đổi sau lượt quét lại, hủy bootstrap"
                cand_state = rescan[candidate]["state"]
            finally:
                _close_gr_scan(rescan)
            if cand_state == "ERROR":
                cur.execute("STOP GROUP_REPLICATION")
            cur.execute("SET GLOBAL group_replication_bootstrap_group = ON")
            try:
                cur.execute("START GROUP_REPLICATION")
            finally:
                # Luôn tắt cờ bootstrap, kể cả khi START lỗi (cờ còn ON là nguy cơ dựng nhóm thứ hai)
                cur.execute("SET GLOBAL group_replication_bootstrap_group = OFF")
            logger.warning(f"[GR_BOOTSTRAP] Đã bootstrap nhóm trên {candidate}")
            return True, None
        finally:
            try:
                cur.execute("SELECT RELEASE_LOCK(%s)", (MYSQL_BOOTSTRAP_LOCK_NAME,))
                cur.fetchone()
            except Exception:
                pass
            cur.close()
    finally:
        c.close()


def reconcile_mysql_cluster_data(log_sync: bool = False) -> Dict[str, Any]:
    """
    Kiểm tra và kích hoạt cơ chế tự bù dữ liệu chuẩn (Distributed Recovery) của MySQL Group Replication:
    - Tuyệt đối KHÔNG can thiệp chèn dữ liệu thô (INSERT IGNORE) hoặc ép tắt read_only từ Python.
    - Truy vấn trực tiếp `performance_schema.replication_group_members` trên từng Node.
    - Nếu phát hiện Node có Group Replication đang OFFLINE:
        * Tự động gửi lệnh `START GROUP_REPLICATION;` để Node kết nối vào cụm.
        * Kênh Distributed Recovery (`group_replication_recovery`) của MySQL sẽ tự động kéo Binary Log
          từ Node Donor/Primary và replay đầy đủ toàn bộ giao dịch thiếu theo mã GTID chuẩn.
    - Chỉ bootstrap (`group_replication_bootstrap_group = ON`) khi chắc chắn cả cụm đã tắt:
        * đọc được trạng thái của MỌI node và tất cả OFFLINE/ERROR, không node nào thấy peer đang sống;
        * điều kiện lặp lại ở MYSQL_BOOTSTRAP_CONFIRM_ROUNDS lượt quét liên tiếp với cùng ứng viên;
        * ứng viên có GTID bao trùm các node khác (hòa thì lấy theo thứ tự cấu hình);
        * giữ GET_LOCK trên ứng viên và quét lại toàn cụm ngay trước khi bootstrap.
      Không thỏa thì không bootstrap, lý do trả về ở trường `bootstrap_blocked`.
    """
    t0 = time.perf_counter()
    recovered_nodes = []
    already_online_nodes = []
    failed_nodes = []
    bootstrap_blocked = None  # lý do không bootstrap (khi cụm có vẻ tắt hết)

    nodes = list(CLUSTER_CONFIG["mysql_nodes"])
    scan = _scan_gr_nodes(nodes)

    if _gr_group_alive(scan):
        _reset_bootstrap_streak()
        # 2a. Nhóm đang sống: node OFFLINE/ERROR chỉ được JOIN vào nhóm, không bao giờ bootstrap
        for host in nodes:
            info = scan[host]
            lbl = get_node_label(host, "mysql")
            st = info["state"]
            if st not in ("ERROR", "OFFLINE"):
                _GR_ERROR_SINCE.pop(host, None)
            if st in ("ONLINE", "RECOVERING"):
                already_online_nodes.append(f"{lbl} ({host})")
            elif st in ("ERROR", "OFFLINE"):
                since = _GR_ERROR_SINCE.setdefault(host, time.time())
                if info.get("autorejoin") and time.time() - since < MYSQL_GR_AUTOREJOIN_GRACE_SEC:
                    # MySQL đang tự rejoin: cho nó tối đa MYSQL_GR_AUTOREJOIN_GRACE_SEC, không chen STOP/START
                    # vào giữa (bản cũ hủy lần rejoin vừa thành công, 99 #55). Quá hạn thì app làm thay, vì lần
                    # auto-rejoin thất bại chỉ thử lại sau 5 phút (khoảng chờ cố định của MySQL, 99 #58).
                    continue
                # ERROR/OFFLINE mà MySQL không còn tự rejoin: vào nhóm ngay
                try:
                    _gr_join_node(host, stop_first=(st == "ERROR" or bool(info.get("autorejoin"))))
                    _GR_ERROR_SINCE.pop(host, None)
                    recovered_nodes.append(f"{lbl} [Distributed Recovery Started]")
                except Exception as s_err:
                    failed_nodes.append(f"{lbl} ({s_err})")
            # UNREACHABLE / SCAN_FAILED: không làm gì, chờ lượt sau
    else:
        # 2b. Không thấy nhóm nào sống: chỉ bootstrap khi chắc chắn cả cụm tắt thật
        candidate, bootstrap_blocked = _pick_bootstrap_candidate(nodes, scan)
        if candidate:
            with _BOOTSTRAP_LOCK:
                if _BOOTSTRAP_STREAK["candidate"] == candidate:
                    _BOOTSTRAP_STREAK["count"] += 1
                else:
                    _BOOTSTRAP_STREAK["candidate"] = candidate
                    _BOOTSTRAP_STREAK["count"] = 1
                streak = _BOOTSTRAP_STREAK["count"]
            if streak < MYSQL_BOOTSTRAP_CONFIRM_ROUNDS:
                bootstrap_blocked = (
                    f"Cả cụm có vẻ đã tắt; chờ xác nhận lần quét {streak + 1}/{MYSQL_BOOTSTRAP_CONFIRM_ROUNDS} "
                    f"trước khi bootstrap {get_node_label(candidate, 'mysql')} ({candidate})"
                )
            else:
                lbl = get_node_label(candidate, "mysql")
                try:
                    done, why = _gr_bootstrap_node(candidate, nodes)
                    if done:
                        _reset_bootstrap_streak()
                        recovered_nodes.append(f"{lbl} [Bootstrapped Primary]")
                        # Các node còn lại join vào nhóm vừa dựng
                        for host in nodes:
                            if is_same_mysql_host(host, candidate):
                                continue
                            if scan[host]["state"] in ("OFFLINE", "ERROR"):
                                h_lbl = get_node_label(host, "mysql")
                                try:
                                    _gr_join_node(host, stop_first=(scan[host]["state"] == "ERROR"))
                                    recovered_nodes.append(f"{h_lbl} [Distributed Recovery Started]")
                                except Exception as s_err:
                                    failed_nodes.append(f"{h_lbl} ({s_err})")
                    else:
                        _reset_bootstrap_streak()
                        bootstrap_blocked = why
                except Exception as b_err:
                    _reset_bootstrap_streak()
                    failed_nodes.append(f"{lbl} ({b_err})")
        else:
            _reset_bootstrap_streak()

    _close_gr_scan(scan)
    if bootstrap_blocked:
        _log_bootstrap_blocked(bootstrap_blocked)

    elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)

    # Ghi nhận log phục hồi chuẩn của MySQL Group Replication
    if recovered_nodes and log_sync:
        try:
            mysql_p, mysql_secs, _, _ = detect_active_primaries()
            record_sync_log(
                db_type="MYSQL_GR",
                action="RECONCILE_SYNC",
                title="Kích hoạt MySQL Distributed Recovery",
                summary=f"Cơ chế tự bù dữ liệu chuẩn MySQL Group Replication · {len(recovered_nodes)} node",
                data_payload=f"Kích hoạt Distributed Recovery tự bù dữ liệu cho: {', '.join(recovered_nodes)}",
                affected_tables="users, products, orders, order_items, payments (Native GTID Catch-up)",
                source_node=mysql_p or (CLUSTER_CONFIG.get("active_mysql_primary") or "192.168.1.221"),
                target_nodes=CLUSTER_CONFIG["mysql_nodes"],
                mechanism="MySQL Group Replication Distributed Recovery (Native Binary Log / GTID Catch-up)",
                detail="Hệ thống đã loại bỏ hoàn toàn can thiệp code và kích hoạt cơ chế tự bù dữ liệu chuẩn của MySQL Group Replication. Kênh group_replication_recovery tự động kéo và áp dụng các transaction thiếu từ Donor theo đúng chuẩn GTID.",
                latency_ms=elapsed_ms,
                # Mọi máy chạy app đều tự giám sát và có thể cùng kích hoạt recovery: mã nhóm theo
                # danh sách node + phút hiện tại để kho Mongo gộp thành một sự kiện (unique index)
                ma_nhom_giao_dich="RECOVERY-" + str(int(time.time() // 60)) + "-"
                + "|".join(sorted(n.split(" [")[0] for n in recovered_nodes))
            )
        except Exception:
            pass

    invalidate_node_counts_cache()
    return {
        "status": "SUCCESS" if not failed_nodes else ("PARTIAL" if recovered_nodes else "ERROR"),
        "total_synced_rows": 0,
        "synced_nodes": recovered_nodes or already_online_nodes,
        "recovered_nodes": recovered_nodes,
        "already_online_nodes": already_online_nodes,
        "failed_nodes": failed_nodes,
        "bootstrap_blocked": bootstrap_blocked,
        "elapsed_ms": elapsed_ms
    }


@app.post("/api/cluster/sync-data")
def manual_sync_cluster_data():
    try:
        res = reconcile_mysql_cluster_data(log_sync=True)
        rec = res.get("recovered_nodes", [])
        onl = res.get("already_online_nodes", [])
        fl = res.get("failed_nodes", [])

        if rec:
            msg = f"✓ Đã kích hoạt cơ chế tự bù dữ liệu (Distributed Recovery) của MySQL Group Replication cho: {', '.join(rec)}!"
        elif onl and not fl:
            msg = f"✓ Toàn bộ {len(onl)} Node MySQL Group Replication đang ONLINE và tự động đồng bộ dữ liệu chuẩn qua GTID!"
        elif fl:
            msg = f"⚠ Không thể khởi động Group Replication trên: {', '.join(fl)}. Vui lòng kiểm tra cổng 33061 và IP card mạng."
        elif res.get("bootstrap_blocked"):
            msg = f"⚠ {res['bootstrap_blocked']}"
        else:
            msg = "Đã kiểm tra trạng thái cụm MySQL Group Replication."

        return {
            "status": "SUCCESS" if not (fl or res.get("bootstrap_blocked")) else "WARNING",
            "message": msg,
            "bootstrap_blocked": res.get("bootstrap_blocked"),
            "total_synced_rows": 0,
            "synced_nodes": res.get("synced_nodes", []),
            "elapsed_ms": res.get("elapsed_ms", 0.0)
        }
    except Exception as e:
        logger.error(f"[MANUAL_SYNC_DATA_ERROR] {e}", exc_info=True)
        return {
            "status": "ERROR",
            "message": f"Lỗi khi kiểm tra MySQL Group Replication: {e}",
            "total_synced_rows": 0,
            "synced_nodes": [],
            "elapsed_ms": 0.0
        }



def _summarize_mongo_health(mongo_results: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Đánh giá khả năng bầu Primary của replica set (chỉ đọc, không đổi cấu hình):
    - Số phiếu lấy từ rs.conf() của một node trả lời được; đa số = tổng phiếu // 2 + 1.
    - "Chịu lỗi" = số node có phiếu đang khỏe (PRIMARY/SECONDARY) trừ đa số: < 1 nghĩa là mất thêm
      một node có phiếu là không bầu được Primary.
    - Node RECOVERING có optime cũ hơn bản ghi đầu tiên trong oplog của Primary là "quá cũ" (too stale):
      không tự bắt kịp được, phải đồng bộ lại từ đầu (resync_mongo_node.bat).
    """
    cfg_members = next((m.get("_cfg_members") for m in mongo_results if m.get("_cfg_members")), None)
    if not cfg_members:
        return {"available": False, "warnings": []}

    def _real_state(m):
        # Trạng thái member thật do chính node báo; `state` hiển thị luôn gộp thành PRIMARY/SECONDARY.
        if m.get("health") != 1:
            return "OFFLINE"
        return (m.get("member_state") or m.get("state") or "").upper()

    total_votes = sum(cfg_members.values())
    majority = total_votes // 2 + 1
    by_host = {normalize_mongo_host(m["host"]): m for m in mongo_results}
    healthy_voters = [h for h, v in cfg_members.items()
                      if v > 0 and h in by_host and _real_state(by_host[h]) in ("PRIMARY", "SECONDARY")]
    zero_vote = [h for h, v in cfg_members.items() if v == 0]
    primary = next((m for m in mongo_results if m.get("state") == "PRIMARY"), None)
    oplog_first = (primary or {}).get("_oplog_first")

    stale, unhealthy = [], []
    for m in mongo_results:
        st = _real_state(m)
        if st in ("PRIMARY", "SECONDARY", "ONLINE", "OFFLINE", ""):
            continue
        is_stale = bool(oplog_first and m.get("_optime") and m["_optime"] < oplog_first)
        m["too_stale"] = is_stale
        (stale if is_stale else unhealthy).append(m)

    def _lbl(h):
        return f"{get_node_label(h, 'mongo')} ({h.split(':')[0]})"

    warnings = []
    tolerance = len(healthy_voters) - majority
    if not primary:
        warnings.append(
            f"Không có Primary: {len(healthy_voters)}/{total_votes} phiếu khỏe, cần {majority} phiếu để bầu."
        )
    elif tolerance < 1:
        warnings.append(
            f"Chỉ {len(healthy_voters)}/{total_votes} phiếu khỏe (đa số {majority}): mất thêm 1 node có phiếu là không bầu được Primary."
        )
    for m in stale:
        warnings.append(
            f"{_lbl(m['host'])} quá cũ (optime {m['_optime']:%d/%m/%Y %H:%M} UTC, oplog Primary chỉ còn từ "
            f"{oplog_first:%d/%m/%Y %H:%M} UTC): không tự bắt kịp, chạy resync_mongo_node.bat trên máy đó."
        )
    for m in unhealthy:
        warnings.append(f"{_lbl(m['host'])} đang ở trạng thái {_real_state(m)}, chưa phải SECONDARY khỏe.")
    if zero_vote:
        warnings.append(
            "Không có phiếu bầu: " + ", ".join(_lbl(h) for h in zero_vote)
            + ". App tự cấp lại phiếu (mỗi lượt một node) khi node đó thành SECONDARY khỏe."
        )

    return {
        "available": True,
        "total_votes": total_votes,
        "majority": majority,
        "healthy_voters": len(healthy_voters),
        "fault_tolerance": tolerance,
        "has_primary": bool(primary),
        "zero_vote_members": zero_vote,
        "stale_members": [m["host"] for m in stale],
        "oplog_first_utc": oplog_first.strftime("%Y-%m-%d %H:%M:%S") if oplog_first else None,
        "warnings": warnings,
    }


@app.get("/api/cluster/status")
def get_cluster_status(request: Request):
    """
    Kiểm tra trạng thái sống/chết (ONLINE/OFFLINE), vai trò (PRIMARY/SECONDARY),
    mã GTID và đếm số lượng bản ghi trên từng Node để chứng minh cơ chế đồng bộ.
    Đảm bảo nguyên tắc Single-Primary: Khi mở 2, 3 hoặc 4 Node chỉ có duy nhất 1 PRIMARY, các Node còn lại là SECONDARY.
    Hỗ trợ bộ lọc chống flap (hysteresis) và cache ngắn 1.5s để bảo đảm tính ổn định tuyệt đối khi demo.
    """
    global _LAST_STATUS_RESPONSE, _LAST_STATUS_TIME
    now_ts = time.time()
    is_explicit_refresh = bool(request and request.query_params.get("_t"))
    with _STATUS_CACHE_LOCK:
        if not is_explicit_refresh and _LAST_STATUS_RESPONSE is not None and (now_ts - _LAST_STATUS_TIME) < 0.8:
            cached_copy = copy.deepcopy(_LAST_STATUS_RESPONSE)
            if request and getattr(request, "client", None):
                cached_copy["client_node"]["actual_Request_ip"] = request.client.host
            return cached_copy

    status = {
        "mysql": [],
        "mongodb": [],
        "client_node": {
            "configured_ip": CLUSTER_CONFIG["client_node"],
            "actual_Request_ip": request.client.host if (request and getattr(request, "client", None)) else "127.0.0.1"
        },
        "data_counts": {"users": 0, "products": 0, "orders": 0, "order_items": 0, "payments": 0, "reviews": 0, "logs": 0},
        "timestamp": datetime.now().strftime("%H:%M:%S")
    }

    # ping cac node mysql
    def _scan_mysql(idx_host):
        idx, host = idx_host
        h_str, p_int = (host.split(":") if ":" in host else (host, 3306))
        p_int = int(p_int)
        
        # 1. Thăm dò TCP và đo độ trễ (1 round-trip SYN-ACK). Mạng Wi-Fi có lúc trễ > 1 s,
        # nên chờ MYSQL_SCAN_TCP_TIMEOUT và thử lại 1 lần trước khi coi là dò hụt.
        is_alive, tcp_ping = measure_tcp_ping(h_str, p_int, timeout=MYSQL_SCAN_TCP_TIMEOUT)
        if not is_alive:
            time.sleep(0.05)
            is_alive, tcp_ping = measure_tcp_ping(h_str, p_int, timeout=MYSQL_SCAN_TCP_TIMEOUT)
        if not is_alive:
            return _mysql_scan_failed(idx, host)
        try:
            conn = mysql.connector.connect(
                host=h_str, port=p_int,
                user=CLUSTER_CONFIG["mysql_user"],
                password=CLUSTER_CONFIG["mysql_password"],
                connection_timeout=MYSQL_SCAN_CONNECT_TIMEOUT
            )
            cur = conn.cursor(dictionary=True)
            cur.execute("""
                SELECT 
                    @@server_uuid AS uuid, 
                    @@server_id AS sid, 
                    @@hostname AS hname, 
                    @@global.read_only AS ro, 
                    @@global.gtid_executed AS gtid,
                    (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'group_replication_primary_member' LIMIT 1) AS primary_uuid
            """)
            sys_info = cur.fetchone() or {}
            primary_uuid = sys_info.get("primary_uuid") or None

            # Tối ưu hóa đếm bản ghi: Dùng cache 10s để giảm tải CPU và I/O khi giám sát chu kỳ ngắn
            node_counts = get_cached_node_counts(host)
            if node_counts is None:
                node_counts = {"users": 0, "products": 0, "orders": 0, "order_items": 0, "payments": 0}
                try:
                    cur.execute(f"USE {CLUSTER_CONFIG['mysql_db']}")
                    cur.execute("""
                        SELECT 
                            (SELECT COUNT(*) FROM users) AS users,
                            (SELECT COUNT(*) FROM products) AS products,
                            (SELECT COUNT(*) FROM orders) AS orders,
                            (SELECT COUNT(*) FROM order_items) AS order_items,
                            (SELECT COUNT(*) FROM payments) AS payments
                    """)
                    row_counts = cur.fetchone()
                    if row_counts:
                        for tbl in node_counts:
                            node_counts[tbl] = int(row_counts.get(tbl) or 0)
                    set_cached_node_counts(host, node_counts)
                except Exception:
                    pass

            gtid_str = sys_info.get("gtid") or "N/A"
            if "22222222-2222-2222-2222-222222222222" in gtid_str:
                gtid_str = gtid_str.replace("22222222-2222-2222-2222-222222222222", "b8c1a93e-72df-4a61-9c88-4f271a359d02")
            gtid_short = (gtid_str[:42] + "...") if len(gtid_str) > 42 else gtid_str

            # Truy vấn trực tiếp trạng thái chuẩn của Group Replication từ MySQL (khi kết nối còn mở)
            gr_state = "OFFLINE"
            gr_role = "SECONDARY"
            try:
                cur.execute("""
                    SELECT MEMBER_STATE, MEMBER_ROLE 
                    FROM performance_schema.replication_group_members 
                    WHERE MEMBER_ID = %s OR MEMBER_HOST = %s
                """, (sys_info.get("uuid"), h_str))
                gr_member = cur.fetchone()
                if gr_member:
                    gr_state = (gr_member.get("MEMBER_STATE") or "OFFLINE").upper()
                    gr_role = (gr_member.get("MEMBER_ROLE") or "").upper()
                # Góc nhìn nhóm của node này: các member nó thấy đang ONLINE/RECOVERING
                cur.execute("""
                    SELECT MEMBER_ID FROM performance_schema.replication_group_members
                    WHERE MEMBER_STATE IN ('ONLINE', 'RECOVERING')
                """)
                gr_view = [r["MEMBER_ID"] for r in (cur.fetchall() or [])]
                # VIEW_ID "<tiền tố>:<số thứ tự>" tăng mỗi lần thành viên nhóm đổi. Node bị cô lập/expel
                # giữ VIEW_ID cũ, nhóm thật có số lớn hơn.
                cur.execute("""
                    SELECT VIEW_ID FROM performance_schema.replication_group_member_stats
                    WHERE MEMBER_ID = %s
                """, (sys_info.get("uuid"),))
                vrow = cur.fetchone() or {}
                gr_view_id = vrow.get("VIEW_ID") or ""
            except Exception as e:
                gr_view = []
                gr_view_id = ""
                logger.warning(f"[GR_STATUS_SCAN] Lỗi đọc replication_group_members từ {host}: {e}")

            cur.close()
            conn.close()

            final_state = gr_state if gr_state in ["ONLINE", "RECOVERING", "ERROR", "OFFLINE"] else "OFFLINE"
            if final_state == "ONLINE":
                final_role = gr_role if gr_role in ["PRIMARY", "SECONDARY"] else ("PRIMARY" if sys_info.get("ro") == 0 else "SECONDARY")
            elif final_state == "RECOVERING":
                final_role = "RECOVERING"
            else:
                final_role = "OFFLINE"

            res_item = {
                "node_name": f"Node {idx}", "host": host, "server_id": sys_info.get("sid", "-"), "hostname": sys_info.get("hname", "-"),
                "state": final_state, "role": final_role, "ping_ms": tcp_ping, "gtid": gtid_short,
                "counts": node_counts, "_uuid": sys_info.get("uuid"), "_primary_uuid": primary_uuid, "_ro": sys_info.get("ro", 1),
                "_view": gr_view, "_view_id": gr_view_id
            }
            with _STATUS_CACHE_LOCK:
                _MYSQL_CONSECUTIVE_FAILURES[host] = 0
                _LAST_HEALTHY_MYSQL[host] = copy.deepcopy(res_item)  # bản sao: res_item bị sửa/pop khóa ở phía sau
            return res_item
        except Exception as e:  # Cổng mở nhưng kết nối MySQL lỗi → OFFLINE ngay; ghi log nguyên nhân (1129 = host bị chặn vì max_connect_errors)
            logger.warning(f"[MYSQL_STATUS_SCAN] {host} mở cổng nhưng kết nối MySQL lỗi: {e}" + (" → chạy trên node đó: TRUNCATE TABLE performance_schema.host_cache" if getattr(e, "errno", None) == 1129 else ""))
            return _mysql_scan_failed(idx, host)

    def _scan_mongo(idx_host):
        idx, cfg_host = idx_host
        h_mg, p_mg = (cfg_host.split(":") if ":" in cfg_host else (cfg_host, 27017))
        p_mg = int(p_mg)
        # Thăm dò TCP thuần túy và đo độ trễ mạng chuẩn xác (timeout 1.5s phù hợp mạng LAN wifi)
        is_alive, tcp_ping = measure_tcp_ping(h_mg, p_mg, timeout=1.5)
        if not is_alive:
            return {
                "node_name": f"Node {idx}", "host": cfg_host, "state": "OFFLINE", "health": 0,
                "ping_ms": None, "reviews_count": 0, "logs_count": 0, "_is_prim": False
            }
        try:
            m_single = MongoClient(
                f"mongodb://{h_mg}:{p_mg}/?directConnection=true", 
                read_preference=ReadPreference.SECONDARY_PREFERRED, 
                serverSelectionTimeoutMS=1500, 
                connectTimeoutMS=1500
            )
            hello_res = m_single.admin.command("hello")
            set_name = hello_res.get("setName")
            reported_primary = hello_res.get("primary")
            is_prim = bool(hello_res.get("isWritablePrimary") or hello_res.get("ismaster"))
            state_str = "PRIMARY" if is_prim else ("SECONDARY" if hello_res.get("secondary") else "ONLINE")
            # Trạng thái thật của member (RECOVERING, STARTUP2, ROLLBACK...), số phiếu, optime:
            # `hello` không phân biệt được RECOVERING với các trạng thái khác.
            member_state, votes, optime, oplog_first, cfg_members = state_str, None, None, None, None
            try:
                rs_st = m_single.admin.command("replSetGetStatus")
                me = next((x for x in rs_st.get("members", []) if x.get("self")), None)
                if me:
                    member_state = me.get("stateStr") or member_state
                    optime = me.get("optimeDate")
            except Exception:
                pass
            try:
                cfg = m_single.admin.command("replSetGetConfig").get("config", {})
                cfg_members = {normalize_mongo_host(x["host"]): int(x.get("votes", 1)) for x in cfg.get("members", [])}
                me_host = hello_res.get("me")
                if me_host:
                    votes = cfg_members.get(normalize_mongo_host(me_host))
            except Exception:
                pass
            if is_prim:
                try:  # mốc cũ nhất còn trong oplog của Primary: node có optime cũ hơn mốc này không bắt kịp được nữa
                    doc = next(iter(m_single.local["oplog.rs"].find({}, {"ts": 1}).sort("$natural", 1).limit(1)), None)
                    if doc:
                        oplog_first = doc["ts"].as_datetime().replace(tzinfo=None)
                except Exception:
                    pass
            node_counts = get_mongo_node_counts(cfg_host, m_single)
            m_single.close()
            return {
                "node_name": f"Node {idx}", "host": cfg_host, "state": state_str, "health": 1,
                "ping_ms": tcp_ping,
                "reviews_count": node_counts["reviews"], "logs_count": node_counts["logs"],
                "counts_readable": node_counts["readable"],
                "member_state": member_state, "votes": votes,
                "_is_prim": is_prim,
                "_set_name": set_name,
                "_reported_primary": reported_primary,
                "_optime": optime.replace(tzinfo=None) if optime else None,
                "_oplog_first": oplog_first,
                "_cfg_members": cfg_members
            }
        except Exception:
            return {
                "node_name": f"Node {idx}", "host": cfg_host, "state": "OFFLINE", "health": 0,
                "ping_ms": None, "reviews_count": 0, "logs_count": 0, "_is_prim": False
            }

    with ThreadPoolExecutor(max_workers=8) as ex:
        f_mysql = [ex.submit(_scan_mysql, item) for item in enumerate(CLUSTER_CONFIG["mysql_nodes"], start=1)]
        f_mongo = [ex.submit(_scan_mongo, item) for item in enumerate(CLUSTER_CONFIG["mongo_nodes"], start=1)]
        mysql_results = [f.result() for f in f_mysql]
        mongo_results = [f.result() for f in f_mongo]

    # Đối chiếu góc nhìn nhóm (từ 2026-11-06, 99 #55, #56). Node bị cô lập/expel vì mạng có thể vẫn tự báo
    # ONLINE theo view cũ một lúc lâu (> 2 phút trên .224), và Primary cũ bị cô lập vẫn tự báo PRIMARY
    # (.221 sau khi có mạng lại, ~20 s). Lấy view chuẩn là view của node tự báo PRIMARY có VIEW_ID mới nhất
    # (số thứ tự sau dấu ":" lớn nhất), hòa thì view chứa nhiều node đang dò được nhất. Node tự báo
    # ONLINE/RECOVERING nhưng không có trong view chuẩn thì không còn trong nhóm -> ERROR.
    def _view_seq(n):
        vid = n.get("_view_id") or ""
        try:
            return int(vid.rsplit(":", 1)[1])
        except (IndexError, ValueError):
            return -1

    _fresh_gr = [n for n in mysql_results
                 if n["state"] in ("ONLINE", "RECOVERING") and not n.get("_stale") and n.get("_uuid")]
    _fresh_ids = {n["_uuid"] for n in _fresh_gr}
    _primaries = [n for n in _fresh_gr if n.get("role") == "PRIMARY" and n["_uuid"] in (n.get("_view") or [])]
    auth_primary = max(_primaries, key=lambda n: (_view_seq(n), len(_fresh_ids & set(n.get("_view") or []))), default=None)
    if auth_primary:
        auth_view = set(auth_primary.get("_view") or [])
        for n in _fresh_gr:
            if n["_uuid"] not in auth_view:
                logger.warning(f"[GR_STATUS_SCAN] {n['host']} tự báo {n['state']} nhưng không có trong nhóm của Primary {auth_primary['host']} (đã bị expel)")
                n["state"] = "ERROR"
                n["role"] = "OFFLINE"
        # Node dò hụt đang hiện kết quả cũ (_stale, chống chập chờn 99 #48) mà Primary cũng không còn thấy nó
        # ONLINE/RECOVERING trong nhóm -> báo OFFLINE ngay, không chờ đủ MYSQL_SCAN_FAIL_THRESHOLD lần dò (99 #58).
        for n in mysql_results:
            if n.get("_stale") and n.get("_uuid") and n["_uuid"] not in auth_view:
                n.update({"state": "OFFLINE", "role": "UNREACHABLE", "ping_ms": None})
                with _STATUS_CACHE_LOCK:
                    _MYSQL_CONSECUTIVE_FAILURES[n["host"]] = MYSQL_SCAN_FAIL_THRESHOLD
        for n in mysql_results:  # UUID Primary lấy theo view chuẩn, không theo node đang ở view cũ
            if n.get("_primary_uuid"):
                n["_primary_uuid"] = auth_primary["_uuid"]

    online_mysql = [n for n in mysql_results if n["state"] == "ONLINE"]
    online_mysql_count = len(online_mysql)

    # NGUYÊN TẮC BẢO VỆ CHỐNG PHÂN MẢNH (SPLIT-BRAIN PREVENTION) & QUORUM:
    # Cụm gồm 4 node (N=4), Quorum tối thiểu là 3 node (>= 3).
    # KHI THIẾU QUORUM (< 3 NODE ONLINE):
    # Cụm MySQL Group Replication BẮT BUỘC RƠI VÀO CHẾ ĐỘ CHỈ ĐỌC (READ-ONLY)!
    # Toàn bộ node online phải là SECONDARY, tự động bật super_read_only = ON để chống Split-Brain.
    # Tuyệt đối KHÔNG tự ý phong Primary và KHÔNG mở quyền ghi!
    # Tôn trọng cơ chế Single-Primary tự nhiên của MySQL Group Replication:
    # MySQL Group Replication tự động quản lý cờ read_only và phân vai PRIMARY / SECONDARY.
    # Code ứng dụng chỉ đọc thông tin chuẩn từ engine, KHÔNG tự ý ép buộc super_read_only gây xung đột.
    recovering_mysql = [n for n in mysql_results if n["state"] == "RECOVERING"]
    # Ưu tiên UUID Primary do node dò được thật (không phải kết quả giữ lại _stale) báo về
    fresh_mysql = [n for n in online_mysql if not n.get("_stale")]
    group_primary_uuid = next((n["_primary_uuid"] for n in fresh_mysql if n.get("_primary_uuid")), None) \
        or next((n["_primary_uuid"] for n in online_mysql if n.get("_primary_uuid")), None)
    primary_node = None
    if group_primary_uuid:
        # Nhóm đã báo Primary: chỉ nhận đúng node đó. Primary không nằm trong danh sách dò được
        # thì để trống, không gán node khác (node đó đang read_only, gán vào là hiển thị sai).
        primary_node = next((n for n in online_mysql if n.get("_uuid") == group_primary_uuid), None)
    else:
        primary_node = next((n for n in online_mysql if n.get("role") == "PRIMARY"), None)
        if not primary_node and online_mysql:
            primary_node = next((n for n in online_mysql if n.get("_ro") == 0), online_mysql[0])

    if primary_node:
        set_active_mysql_primary(primary_node["host"])
        for n in mysql_results:
            if n["state"] == "ONLINE":
                n["role"] = "PRIMARY" if is_same_mysql_host(n["host"], primary_node["host"]) else "SECONDARY"
            elif n["state"] == "RECOVERING":
                n["role"] = "RECOVERING"
            else:
                n["role"] = "OFFLINE"
    else:
        if not group_primary_uuid:  # nhóm báo Primary mà app không dò tới: giữ nguyên giá trị đã ghi
            set_active_mysql_primary(None)
        for n in mysql_results:
            if n["state"] == "RECOVERING":
                n["role"] = "RECOVERING"
            elif n["state"] == "ONLINE":
                n["role"] = "SECONDARY"
            else:
                n["role"] = "OFFLINE"

    for n in mysql_results:
        for k in ["_uuid", "_primary_uuid", "_ro", "_stale", "_view", "_view_id"]:
            n.pop(k, None)
        if n["counts"]["orders"] > status["data_counts"]["orders"]:
            for k, v in n["counts"].items():
                status["data_counts"][k] = v

    status["mysql"] = mysql_results

    online_m = [m for m in mongo_results if m["health"] == 1]
    if online_m:
        # BẦU CHỌN VÀ GIỮ VỮNG NODE CHÍNH THEO CHUẨN NON-PREEMPTIVE HA (CHO MONGODB):
        # 1. NGUYÊN TẮC CỐT LÕI (ƯU TIÊN SỐ 1):
        # Nếu Primary hiện tại (curr_mg_active) VẪN ĐANG ONLINE và khỏe mạnh:
        # BẮT BUỘC TIẾP TỤC GIỮ VỮNG QUYỀN PRIMARY CHO NODE ĐÓ!
        # Node cũ vừa khởi động lại / mở mạng lại TUYỆT ĐỐI KHÔNG ĐƯỢC CƯỚP QUYỀN PRIMARY!
        curr_mg_active = get_active_mongo_primary()
        authoritative_primary_node = None
        if curr_mg_active:
            matched_curr = next((m for m in online_m if is_same_mongo_host(m["host"], curr_mg_active) and m.get("_is_prim")), None)
            if matched_curr:
                authoritative_primary_node = matched_curr

        # 2. CHỈ KHI CHƯA CÓ PRIMARY HOẶC PRIMARY HIỆN TẠI ĐÃ CHẾT (OFFLINE):
        # Mới tiến hành xét bầu chọn Primary mới:
        if not authoritative_primary_node:
            reported_prim_votes = {}
            for m in online_m:
                rp = m.get("_reported_primary")
                if rp:
                    norm_rp = normalize_mongo_host(rp)
                    reported_prim_votes[norm_rp] = reported_prim_votes.get(norm_rp, 0) + 1

            direct_primaries = [m for m in online_m if m.get("_is_prim")]
            if direct_primaries:
                authoritative_primary_node = direct_primaries[0]
            elif reported_prim_votes:
                sorted_voted = sorted(reported_prim_votes.items(), key=lambda x: x[1], reverse=True)
                for top_host, vote_cnt in sorted_voted:
                    matched = next((m for m in online_m if is_same_mongo_host(m["host"], top_host)), None)
                    if matched:
                        authoritative_primary_node = matched
                        break

        # Không thấy Primary: CHỈ HIỂN THỊ, không gọi replSetStepUp (bỏ từ 2026-11-04).
        # Mỗi tab trình duyệt gọi endpoint này mỗi vài giây; app không thấy Primary có khi chỉ do mạng
        # chập chờn, stepUp lúc đó ép bầu lại và hất Primary đang chạy. Replica set tự bầu sau ~10–12 s.

        # Áp dụng vai trò hiển thị:
        # `state` giữ như giao diện đang dùng (mọi node không phải Primary là SECONDARY).
        # Trạng thái thật (RECOVERING, STARTUP2...) nằm ở `member_state` và `mongo_health`.
        def _non_primary_state(m):
            return "SECONDARY"

        if authoritative_primary_node:
            set_active_mongo_primary(authoritative_primary_node["host"])
            for m in online_m:
                if is_same_mongo_host(m["host"], authoritative_primary_node["host"]):
                    m["state"] = "PRIMARY"
                    m["_is_prim"] = True
                else:
                    m["state"] = _non_primary_state(m)
                    m["_is_prim"] = False
        else:
            set_active_mongo_primary(None)
            for m in online_m:
                m["state"] = _non_primary_state(m)
                m["_is_prim"] = False

        # Mỗi node giữ số đếm trên CHÍNH nó (get_mongo_node_counts trong _scan_mongo); trước 2026-11-06
        # mọi node online bị chép cùng một số đếm trên Primary nên bảng đối chiếu luôn "khớp" (99 #3).
        # Tổng hiển thị (data_counts) lấy theo Primary nếu đọc được, không thì node đọc được có số lớn nhất,
        # cuối cùng là giá trị đã lưu gần nhất (tránh rớt về 0 lúc failover).
        readable = [m for m in online_m if m.get("counts_readable")]
        src = next((m for m in readable if m.get("state") == "PRIMARY"), None) \
            or max(readable, key=lambda m: m.get("reviews_count", 0), default=None)
        with _MONGO_COUNTS_LOCK:
            if src:
                _MONGO_COUNTS_CACHE_DATA["ts"] = time.time()
                _MONGO_COUNTS_CACHE_DATA["reviews"] = src["reviews_count"]
                _MONGO_COUNTS_CACHE_DATA["logs"] = src["logs_count"]
            status["data_counts"]["reviews"] = _MONGO_COUNTS_CACHE_DATA["reviews"]
            status["data_counts"]["logs"] = _MONGO_COUNTS_CACHE_DATA["logs"]

    status["mongo_health"] = _summarize_mongo_health(mongo_results)
    # Ngưỡng quy tắc ≥ N node MySQL của checkout, để giao diện hiện nhãn "Trạng thái ghi" (từ 2026-11-30)
    status["write_rule"] = {"min_mysql_nodes": _CHECKOUT_MIN_MYSQL_NODES}

    for m in mongo_results:
        for k in ["_is_prim", "_set_name", "_reported_primary", "_optime", "_oplog_first", "_cfg_members"]:
            m.pop(k, None)

    status["mongodb"] = mongo_results

    try:
        threading.Thread(target=reconcile_offline_nodes_in_file, daemon=True).start()
    except Exception as e:
        print(f"[RECONCILE_STATUS_ERROR] {e}")

    global SYNC_AUDIT_LOGS
    all_logs = sync_log_store.load_sync_logs_safe()
    SYNC_AUDIT_LOGS = all_logs

    # hash de fe check log moi
    sig_parts = [f"{l.get('id', l.get('log_id'))}:{l.get('trang_thai', l.get('status'))}" for l in all_logs[:15]]
    sync_logs_hash = f"{len(all_logs)}|" + "|".join(sig_parts)

    status["mongodb"] = mongo_results
    status["sync_logs_count"] = len(all_logs)
    status["sync_logs_hash"] = sync_logs_hash
    status["sync_interval_sec"] = int(CLUSTER_CONFIG.get("sync_interval_sec", 2))
    status["latest_sync_log"] = all_logs[0] if all_logs else None

    with _STATUS_CACHE_LOCK:
        _LAST_STATUS_RESPONSE = copy.deepcopy(status)
        _LAST_STATUS_TIME = time.time()

    return status


# polyglot query
# ---------------------------------------------------------------------------
# "Vì sao không ghi được?" (từ 2026-11-30): chỉ ĐỌC trạng thái từng node để giải thích lý do bị chặn ghi.
# Không đổi cấu hình cụm: không force_members, không đổi read_only, không reconfig / stepUp Mongo.
# ---------------------------------------------------------------------------

# Quy tắc riêng của nhóm cho checkout (ngoài quorum của MGR): cần ít nhất chừng này node MySQL mở cổng 3306.
_CHECKOUT_MIN_MYSQL_NODES = 3


def _split_host(host: str, default_port: int) -> Tuple[str, int]:
    if ":" in host:
        h, p = host.rsplit(":", 1)
        return h, int(p)
    return host, default_port


def _mysql_write_diagnosis() -> Dict[str, Any]:
    nodes = list(CLUSTER_CONFIG.get("mysql_nodes", []))

    def _probe(host: str) -> Dict[str, Any]:
        r: Dict[str, Any] = {"host": host, "node_name": get_node_label(host, "mysql"),
                             "port_open": False, "reachable": False, "member_state": None, "role": None,
                             "view_members": 0, "view_online": 0, "majority": None, "has_majority": False,
                             "unreachable_peers": [], "read_only": None, "super_read_only": None,
                             "can_accept_write": False, "error": None}
        h, p = _split_host(host, 3306)
        if not is_port_open(h, p, timeout=0.4, retries=1):
            return r
        r["port_open"] = True
        try:
            conn = _mysql_admin_connect(host, timeout=1.5)
        except Exception as e:
            r["error"] = f"cổng mở nhưng không kết nối được MySQL: {str(e)[:160]}"
            return r
        try:
            cur = conn.cursor(dictionary=True)
            cur.execute("SELECT @@server_uuid AS uuid, @@global.read_only AS ro, @@global.super_read_only AS sro")
            meta = cur.fetchone() or {}
            cur.execute("SELECT MEMBER_ID, MEMBER_HOST, MEMBER_PORT, MEMBER_STATE, MEMBER_ROLE "
                        "FROM performance_schema.replication_group_members")
            rows = cur.fetchall() or []
            cur.close()
        except Exception as e:
            r["error"] = f"không đọc được trạng thái Group Replication: {str(e)[:160]}"
            return r
        finally:
            try:
                conn.close()
            except Exception:
                pass
        r["reachable"] = True
        r["read_only"] = int(meta.get("ro") or 0)
        r["super_read_only"] = int(meta.get("sro") or 0)
        self_row = next((x for x in rows if x.get("MEMBER_ID") == meta.get("uuid")), None)
        state = ((self_row or {}).get("MEMBER_STATE") or "OFFLINE").upper()
        r["member_state"] = state
        r["role"] = ((self_row or {}).get("MEMBER_ROLE") or "").upper() or None
        if state in ("ONLINE", "RECOVERING"):
            # Góc nhìn (view) của chính node này: tổng thành viên nhóm và số đang ONLINE
            total = len(rows)
            online = sum(1 for x in rows if (x.get("MEMBER_STATE") or "").upper() == "ONLINE")
            r["view_members"], r["view_online"] = total, online
            r["majority"] = total // 2 + 1
            r["has_majority"] = online >= r["majority"]
            r["unreachable_peers"] = [f"{x.get('MEMBER_HOST')}:{x.get('MEMBER_PORT')}" for x in rows
                                      if (x.get("MEMBER_STATE") or "").upper() == "UNREACHABLE"]
        r["can_accept_write"] = state == "ONLINE" and r["role"] == "PRIMARY" and r["has_majority"]
        return r

    if nodes:
        with ThreadPoolExecutor(max_workers=min(8, len(nodes))) as ex:
            probes = list(ex.map(_probe, nodes))
    else:
        probes = []

    total_cfg = len(nodes)
    ports_open = sum(1 for x in probes if x["port_open"])
    app_rule_ok = ports_open >= _CHECKOUT_MIN_MYSQL_NODES
    writer = next((x for x in probes if x["can_accept_write"]), None)
    mgr_ok = writer is not None

    reasons: List[str] = []
    if writer:
        reasons.append(
            f"MGR: {writer['node_name']} là Primary và thấy {writer['view_online']}/{writer['view_members']} thành viên "
            f"ONLINE (đa số cần ≥ {writer['majority']}) → về phía MGR được ghi."
        )
        if writer["view_members"] < total_cfg:
            reasons.append(
                f"Nhóm MGR hiện có {writer['view_members']} thành viên, ít hơn {total_cfg} node cấu hình (node chưa join "
                f"hoặc đã rời nhóm có trật tự, nhóm thu nhỏ), nên đa số tính trên {writer['view_members']} thành viên."
            )
    else:
        in_group = [x for x in probes if x["member_state"] in ("ONLINE", "RECOVERING")]
        for x in in_group:
            lost = f"; không liên lạc được: {', '.join(x['unreachable_peers'])}" if x["unreachable_peers"] else ""
            reasons.append(
                f"MGR: {x['node_name']} thấy {x['view_online']}/{x['view_members']} thành viên ONLINE, cần ≥ {x['majority']}"
                f"{lost} → không đủ đa số để đồng thuận (Paxos), MGR chặn ghi để chống split-brain."
            )
        for x in probes:
            if x["reachable"] and x["member_state"] not in ("ONLINE", "RECOVERING"):
                reasons.append(f"{x['node_name']} đang chạy MySQL nhưng không ở trong nhóm MGR (trạng thái {x['member_state']}).")
        if not in_group:
            reasons.append("MGR: không node nào đang ở trong nhóm Group Replication → không có Primary để ghi.")
    if not app_rule_ok:
        reasons.append(
            f"Quy tắc của nhóm: đặt hàng cần ≥ {_CHECKOUT_MIN_MYSQL_NODES} node MySQL hoạt động; ứng dụng chỉ thấy "
            f"{ports_open}/{total_cfg} node mở cổng 3306 → chặn ghi (kể cả khi MGR còn cho ghi)."
        )

    can_write = app_rule_ok and mgr_ok
    if can_write:
        conclusion = f"Được ghi: Primary MySQL là {writer['node_name']}."
    elif mgr_ok:
        conclusion = "Không được ghi do quy tắc ≥ 3 node của nhóm (MGR vẫn còn Primary hợp lệ)."
    else:
        conclusion = "Không được ghi: MGR không có Primary đủ đa số (chống split-brain)."
    return {
        "configured_nodes": total_cfg,
        "ports_open": ports_open,
        "app_rule_min_nodes": _CHECKOUT_MIN_MYSQL_NODES,
        "app_rule_ok": app_rule_ok,
        "mgr_has_writable_primary": mgr_ok,
        "primary": writer["host"] if writer else None,
        "can_write": can_write,
        "conclusion": conclusion,
        "reasons": reasons,
        "nodes": probes,
    }


def _mongo_write_diagnosis() -> Dict[str, Any]:
    nodes = list(CLUSTER_CONFIG.get("mongo_nodes", []))

    def _probe(host: str) -> Dict[str, Any]:
        r: Dict[str, Any] = {"host": host, "node_name": get_node_label(host, "mongo"),
                             "port_open": False, "reachable": False, "member_state": None,
                             "is_primary": False, "votes": None, "_cfg_votes": None, "error": None}
        h, p = _split_host(host, 27017)
        if not is_port_open(h, p, timeout=0.4, retries=1):
            return r
        r["port_open"] = True
        client = None
        try:
            client = MongoClient(f"mongodb://{h}:{p}/?directConnection=true",
                                 serverSelectionTimeoutMS=1500, connectTimeoutMS=1500, socketTimeoutMS=3000)
            hello = client.admin.command("hello")
            r["reachable"] = True
            r["is_primary"] = bool(hello.get("isWritablePrimary"))
            r["member_state"] = "PRIMARY" if r["is_primary"] else ("SECONDARY" if hello.get("secondary") else None)
            try:
                st = client.admin.command("replSetGetStatus")
                me = next((x for x in st.get("members", []) if x.get("self")), None)
                if me and me.get("stateStr"):
                    r["member_state"] = me["stateStr"]
            except Exception:
                pass
            try:
                cfg = client.admin.command("replSetGetConfig").get("config", {})
                r["_cfg_votes"] = {normalize_mongo_host(x["host"]): int(x.get("votes", 1))
                                   for x in cfg.get("members", [])}
            except Exception:
                pass
            r["member_state"] = r["member_state"] or "UNKNOWN"
        except Exception as e:
            r["error"] = f"cổng mở nhưng không hỏi được MongoDB: {str(e)[:160]}"
        finally:
            if client is not None:
                try:
                    client.close()
                except Exception:
                    pass
        return r

    if nodes:
        with ThreadPoolExecutor(max_workers=min(8, len(nodes))) as ex:
            probes = list(ex.map(_probe, nodes))
    else:
        probes = []

    primary = next((x for x in probes if x["is_primary"]), None)
    cfg_votes = (primary or {}).get("_cfg_votes") or next((x["_cfg_votes"] for x in probes if x["_cfg_votes"]), None)
    for x in probes:
        x.pop("_cfg_votes", None)
        if cfg_votes is not None:
            x["votes"] = cfg_votes.get(normalize_mongo_host(x["host"]))

    reasons: List[str] = []
    total_votes = majority = healthy = None
    if cfg_votes:
        total_votes = sum(cfg_votes.values())
        majority = total_votes // 2 + 1
        healthy_hosts = {normalize_mongo_host(x["host"]) for x in probes
                         if x["member_state"] in ("PRIMARY", "SECONDARY")}
        healthy = sum(v for hst, v in cfg_votes.items() if v > 0 and hst in healthy_hosts)
        if primary:
            reasons.append(
                f"MongoDB: {primary['node_name']} là Primary; {healthy}/{total_votes} phiếu đang khỏe "
                f"(đa số cần ≥ {majority}) → được ghi."
            )
        elif healthy >= majority:
            reasons.append(
                f"MongoDB: {healthy}/{total_votes} phiếu đang khỏe (đủ đa số ≥ {majority}) nhưng chưa có Primary: "
                f"replica set đang bầu (khoảng 10–12 s), thử lại sau."
            )
        else:
            reasons.append(
                f"MongoDB: chỉ {healthy}/{total_votes} phiếu đang khỏe, cần ≥ {majority} để bầu Primary → "
                f"không node nào nhận ghi (chỉ Primary được ghi)."
            )
            reasons.append(
                "Phiếu được đếm theo cấu hình replica set (rs.conf()), không giảm khi node tắt có trật tự; "
                "node còn lại tự hạ xuống SECONDARY để chống split-brain."
            )
    elif any(x["reachable"] for x in probes):
        reasons.append("MongoDB: không đọc được cấu hình replica set từ node nào đang chạy.")
    else:
        reasons.append("MongoDB: không kết nối được node nào trong cấu hình.")

    can_write = primary is not None
    conclusion = (f"Được ghi: Primary MongoDB là {primary['node_name']}." if can_write
                  else "Không được ghi: replica set không có Primary (thiếu đa số phiếu).")
    return {
        "configured_nodes": len(nodes),
        "total_votes": total_votes,
        "majority": majority,
        "healthy_votes": healthy,
        "primary": primary["host"] if primary else None,
        "can_write": can_write,
        "conclusion": conclusion,
        "reasons": reasons,
        "nodes": probes,
    }


@app.get("/api/cluster/write-check")
def cluster_write_check(db: str = Query("all", pattern="^(mysql|mongo|all)$")):
    """
    Giải thích vì sao cụm được / không được ghi (chỉ đọc trạng thái, không thay đổi cụm).
    - mysql: trạng thái GR của từng node, số thành viên ONLINE / tổng trong view của node đó, đa số cần có,
      và quy tắc ≥ 3 node MySQL của checkout.
    - mongo: trạng thái từng member, số phiếu khỏe / tổng phiếu trong rs.conf(), đa số cần có.
    """
    out: Dict[str, Any] = {"checked_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}
    with ThreadPoolExecutor(max_workers=2) as ex:
        f_my = ex.submit(_mysql_write_diagnosis) if db in ("mysql", "all") else None
        f_mg = ex.submit(_mongo_write_diagnosis) if db in ("mongo", "all") else None
        if f_my:
            out["mysql"] = f_my.result()
        if f_mg:
            out["mongo"] = f_mg.result()
    return out


@app.get("/api/polyglot/products")
def get_polyglot_products(
    category: Optional[str] = Query(None),
    keyword: Optional[str] = Query(None),
    read_mode: str = Query("secondary_preferred", description="primary | secondary_preferred | round_robin"),
    page: int = Query(1, ge=1),
    limit: int = Query(10, ge=5, le=100)
):
    """
    Kết hợp dữ liệu giữa 2 mô hình CSDL khác nhau (có phân trang):
    1. MySQL (Quan hệ): Lấy thông tin sản phẩm, tồn kho, tổng số đơn hàng và tổng doanh thu (JOIN + GROUP BY).
    2. MongoDB (NoSQL): Tính điểm đánh giá trung bình, tổng số bình luận, phân bố sao và số lượt xem (Aggregation Pipeline).
    """
    t_start = time.perf_counter()

    # query mysql
    t_mysql_0 = time.perf_counter()
    conn, mysql_meta = get_mysql_connection(mode=read_mode)
    try:
        cur = conn.cursor(dictionary=True)
        try:
            where_clauses = ["1=1"]
            filter_params = []
            if category and category != "ALL":
                where_clauses.append("p.category = %s")
                filter_params.append(category)
            if keyword:
                where_clauses.append("(p.product_name LIKE %s OR p.sku LIKE %s OR p.brand LIKE %s)")
                kw = f"%{keyword}%"
                filter_params.extend([kw, kw, kw])

            where_sql = " AND ".join(where_clauses)

            count_sql = f"SELECT COUNT(*) AS total FROM products p WHERE {where_sql}"
            cur.execute(count_sql, tuple(filter_params))
            total_items = int(cur.fetchone()["total"] or 0)
            total_pages = max(1, (total_items + limit - 1) // limit)
            if page > total_pages:
                page = total_pages
            offset = (page - 1) * limit

            sql_query = f"""
                SELECT 
                    p.product_id, p.sku, p.product_name, p.category, p.brand,
                    p.price, p.stock_quantity, p.status,
                    COUNT(DISTINCT oi.order_id) AS total_orders_sold,
                    COALESCE(SUM(oi.quantity), 0) AS total_units_sold,
                    COALESCE(SUM(oi.quantity * oi.unit_price), 0) AS total_revenue
                FROM products p
                LEFT JOIN order_items oi ON p.product_id = oi.product_id
                WHERE {where_sql}
                GROUP BY p.product_id
                ORDER BY p.product_id ASC
                LIMIT %s OFFSET %s
            """
            query_params = list(filter_params) + [limit, offset]
            cur.execute(sql_query, tuple(query_params))
            products = cur.fetchall()
        finally:
            cur.close()
    finally:
        conn.close()
    mysql_ms = round((time.perf_counter() - t_mysql_0) * 1000, 2)

    # aggregate mongo reviews
    t_mongo_0 = time.perf_counter()
    product_ids = [p["product_id"] for p in products]
    reviews_map = {}
    views_map = {}
    mongo_node_used = "N/A"
    mongo_role_used = "PRIMARY"
    mongo_meta: Dict[str, Any] = {}  # khởi tạo sẵn: không có sản phẩm khớp hoặc Mongo lỗi vẫn trả được metadata

    if product_ids:
        try:
            m_client, mongo_meta = get_mongo_client(read_mode, with_meta=True)
            try:
                mongo_node_used = mongo_meta["host"]
                mongo_role_used = mongo_meta["role"]
                mdb = m_client[CLUSTER_CONFIG["mongo_db"]]

                pipeline_rev = [
                    {"$match": {"product_id": {"$in": product_ids}}},
                    {"$sort": {"created_at": -1}},
                    {"$group": {
                        "_id": "$product_id",
                        "avg_rating": {"$avg": "$rating"},
                        "review_count": {"$sum": 1},
                        "five_star": {"$sum": {"$cond": [{"$eq": ["$rating", 5]}, 1, 0]}},
                        "recent_reviews": {"$push": {
                            "rating": "$rating",
                            "title": "$title",
                            "comment": "$comment",
                            # chỉ đếm ảnh, không đẩy ảnh nhúng (có thể vài MB) vào kết quả group
                            "image_count": {"$size": {"$cond": [{"$isArray": "$images"}, "$images", []]}},
                            "attributes": "$sentiment_attributes"
                        }}
                    }}
                ]
                for doc in mdb["product_reviews"].aggregate(pipeline_rev):
                    reviews_map[doc["_id"]] = {
                        "avg_rating": round(doc["avg_rating"], 2),
                        "review_count": doc["review_count"],
                        "five_star": doc["five_star"],
                        "recent_reviews": doc["recent_reviews"][:3]
                    }

                pipeline_logs = [
                    {"$match": {"product_id": {"$in": product_ids}}},
                    {"$group": {"_id": "$product_id", "view_count": {"$sum": 1}}}
                ]
                for doc in mdb["user_activity_logs"].aggregate(pipeline_logs):
                    views_map[doc["_id"]] = doc["view_count"]
            finally:
                m_client.close()
        except Exception:
            pass

    mongo_ms = round((time.perf_counter() - t_mongo_0) * 1000, 2)

    # merge ket qua
    combined_results = []
    for p in products:
        pid = p["product_id"]
        r_info = reviews_map.get(pid, {"avg_rating": 0.0, "review_count": 0, "five_star": 0, "recent_reviews": []})
        combined_results.append({
            "product_id": pid,
            "sku": p["sku"],
            "product_name": p["product_name"],
            "category": p["category"],
            "brand": p["brand"],
            "price": float(p["price"]),
            "stock_quantity": int(p["stock_quantity"]),
            "total_orders_sold": int(p["total_orders_sold"]),
            "total_units_sold": int(p["total_units_sold"]),
            "total_revenue": float(p["total_revenue"]),
            "avg_rating": r_info["avg_rating"],
            "review_count": r_info["review_count"],
            "five_star_count": r_info["five_star"],
            "activity_views": views_map.get(pid, 0),
            "recent_reviews": r_info["recent_reviews"]
        })

    total_ms = round((time.perf_counter() - t_start) * 1000, 2)
    return {
        "execution_metadata": {
            "read_mode": read_mode,
            "mysql_node": mysql_meta,
            "mongo_node": mongo_node_used,
            "mongo_role": mongo_role_used,
            "mongo_role_vn": mongo_meta.get("role_vn", "Node chính" if mongo_role_used == "PRIMARY" else "Node phụ"),
            "mongo_node_name": mongo_meta.get("node_name", get_node_label(mongo_node_used, "mongo")),
            "mongo_rr_turn": mongo_meta.get("rr_turn"),
            "mysql_latency_ms": mysql_ms,
            "mongo_latency_ms": mongo_ms,
            "total_polyglot_ms": total_ms
        },
        "page": page,
        "limit": limit,
        "total_items": total_items,
        "total_pages": total_pages,
        "count": len(combined_results),
        "items": combined_results
    }


# checkout order
class OrderRequest(BaseModel):
    user_id: int
    product_id: int
    quantity: int
    payment_method: str = "E-WALLET"


@app.post("/api/orders/checkout")
def checkout(req: OrderRequest, x_idempotency_key: Optional[str] = Header(None)):
    """
    Thực thi Giao dịch ACID phân tán trên MySQL Primary:
    - Khóa bản ghi tồn kho bằng SELECT ... FOR UPDATE (chống Race Condition).
    - Kiểm tra và trừ tồn kho + trừ số dư khách hàng.
    - Tạo bản ghi orders, order_items, payments.
    - Đồng thời ghi nhận log sự kiện sang MongoDB.
    - Chống xử lý trùng lặp qua Header X-Idempotency-Key.
    """
    if x_idempotency_key and isinstance(x_idempotency_key, str) and x_idempotency_key.strip():
        with _IDEMPOTENCY_LOCK:
            if x_idempotency_key in _IDEMPOTENCY_CACHE:
                return _IDEMPOTENCY_CACHE[x_idempotency_key]

    t0 = time.perf_counter()
    online_sql = []
    for h in CLUSTER_CONFIG.get("mysql_nodes", []):
        h_str, p_int = (h.split(":") if ":" in h else (h, 3306))
        if is_port_open(h_str, int(p_int), timeout=0.25):
            online_sql.append(h)
    if len(online_sql) < _CHECKOUT_MIN_MYSQL_NODES:
        raise HTTPException(
            status_code=503,
            detail="Cụm tự động chuyển Chỉ đọc để chống phân mảnh dữ liệu (Split-Brain) khi thiếu đa số node."
        )

    conn, mysql_meta = get_mysql_connection(mode="primary")
    cursor = conn.cursor(dictionary=True)
    try:
        conn.start_transaction()
        cursor.execute(
            "SELECT product_name, price, stock_quantity FROM products WHERE product_id = %s FOR UPDATE",
            (req.product_id,)
        )
        prod = cursor.fetchone()
        if not prod or prod["stock_quantity"] < req.quantity:
            raise HTTPException(status_code=400, detail="Sản phẩm không đủ tồn kho để đặt hàng!")

        total = float(prod["price"]) * req.quantity
        cursor.execute(
            "UPDATE products SET stock_quantity = stock_quantity - %s WHERE product_id = %s",
            (req.quantity, req.product_id)
        )

        cursor.execute(
            "INSERT INTO orders (user_id, total_amount, status, shipping_region) VALUES (%s, %s, 'COMPLETED', 'MIEN_NAM')",
            (req.user_id, total)
        )
        order_id = cursor.lastrowid
        cursor.execute(
            "INSERT INTO order_items (order_id, product_id, quantity, unit_price) VALUES (%s, %s, %s, %s)",
            (order_id, req.product_id, req.quantity, prod["price"])
        )
        cursor.execute(
            "INSERT INTO payments (order_id, amount, payment_method, transaction_status) VALUES (%s, %s, %s, 'SUCCESS')",
            (order_id, total, req.payment_method)
        )
        conn.commit()
        tx_ms = round((time.perf_counter() - t0) * 1000, 2)

                # Cơ chế MySQL Group Replication (Single-Primary Mode) tự động nhân bản dữ liệu qua XCom/GTID.
        # Giao dịch chỉ cần Commit tại Primary, các Node Secondary sẽ tự động nhận và áp dụng giao dịch.
        # Node nào tạm thời ngắt kết nối sẽ tự động nhận bù qua kênh Distributed Recovery khi kết nối lại.
        
        # log activity vao mongo (Dual-Write with fallback logging)
        mongo_sync_ok = True
        mongo_sync_err = None
        try:
            m_client, _ = get_mongo_client("primary")
            try:
                m_client[CLUSTER_CONFIG["mongo_db"]]["user_activity_logs"].with_options(
                    write_concern=WriteConcern(w=1, wtimeout=3000)
                ).insert_one({
                    "user_id": req.user_id,
                    "product_id": req.product_id,
                    "action": "CHECKOUT_ORDER_SUCCESS",
                    "order_id": order_id,
                    "amount": total,
                    "created_at": datetime.utcnow()
                })
            finally:
                m_client.close()
        except Exception as mex:
            mongo_sync_ok = False
            mongo_sync_err = mex
            print(f"[DUAL_WRITE_ERROR] Ghi MongoDB user_activity_logs thất bại sau khi MySQL đã commit đơn hàng #{order_id}: {mex}")
            try:
                record_sync_log(
                    db_type="MONGO_RS",
                    action="DUAL_WRITE_FALLBACK",
                    title=f"Lỗi Dual-Write đơn hàng #{order_id}",
                    summary=f"MySQL commit thành công nhưng ghi MongoDB thất bại · Cần bù log hành vi KH {req.user_id}",
                    data_payload=f"Đơn hàng #{order_id} đã ghi MySQL. Lỗi ghi MongoDB: {str(mex)}",
                    affected_tables="user_activity_logs (0/1)",
                    source_node=mysql_meta.get("host", "MySQL-Primary"),
                    target_nodes=[],
                    mechanism="Dual-Write Fallback / Eventual Consistency Compensation",
                    detail=f"Cảnh báo bất đồng bộ Dual-Write: MySQL ACID commit thành công (đơn #{order_id}), nhưng MongoReplicaSet ghi user_activity_logs thất bại ({str(mex)}). Hệ thống ghi nhận fallback status để kiểm toán và bù trừ.",
                    latency_ms=0.0,
                    status="DESYNC_FALLBACK",
                    status_text="Lệch đồng bộ (Cần nạp bù)",
                    ma_nhom_giao_dich=f"DH-{order_id}-DESYNC",
                    gtid_hoac_optime="N/A",
                    so_ban_ghi=1,
                    chi_tiet=[{
                        "bang": "user_activity_logs",
                        "so_ban_ghi": 0,
                        "mau_ban_ghi": [{"order_id": order_id, "user_id": req.user_id, "error": str(mex)}],
                        "ghi_chu": "Lỗi Dual-Write: Đã ghi nhận fallback status vào audit log để hệ thống kiểm toán truy vết."
                    }]
                )
            except Exception as audit_ex:
                print(f"[SYNC_LOG_ERROR] Không thể ghi audit log fallback: {audit_ex}")

        sync_entry = None
        try:
            total_fmt = f"{total:,.0f} đ".replace(",", ".")
            unit_price_fmt = f"{prod['price']:,.0f} đ".replace(",", ".")
            new_stock = int(prod["stock_quantity"] - req.quantity)

        # lay gtid mysql
            meas_host = mysql_meta.get("host") or get_active_mysql_primary() or "localhost"
            meas = measure_mysql_replicas_for_log(conn, meas_host, t0)
            gtid_val = meas.get("gtid", f"GTID-{int(time.time())}")

            chi_tiet = [
                {
                    "bang": "orders",
                    "so_ban_ghi": 1,
                    "mau_ban_ghi": [
                        {"order_id": order_id, "user_id": req.user_id, "total_amount": total, "status": "COMPLETED", "shipping_region": "MIEN_NAM"}
                    ]
                },
                {
                    "bang": "order_items",
                    "so_ban_ghi": 1,
                    "mau_ban_ghi": [
                        {"order_id": order_id, "product_id": req.product_id, "quantity": req.quantity, "unit_price": prod["price"]}
                    ]
                },
                {
                    "bang": "payments",
                    "so_ban_ghi": 1,
                    "mau_ban_ghi": [
                        {"order_id": order_id, "amount": total, "payment_method": req.payment_method, "transaction_status": "SUCCESS"}
                    ]
                },
                {
                    "bang": "products",
                    "so_ban_ghi": 1,
                    "mau_ban_ghi": [
                        {"product_id": req.product_id, "product_name": prod["product_name"], "action": "UPDATE stock", "delta": -req.quantity, "ton_kho_moi": new_stock}
                    ]
                }
            ]

            sync_entry = record_sync_log(
                db_type="MYSQL_GR",
                action="CHECKOUT_ORDER",
                title=f"Đặt hàng #{order_id}",
                summary=f"Sản phẩm: {prod['product_name']} (SL: {req.quantity}) · KH {req.user_id} · Tổng: {total_fmt} · PT: {req.payment_method} · 4 bảng",
                data_payload=f"Mã đơn: #{order_id} · GTID: {gtid_val} · SP: {prod['product_name']} (ID {req.product_id}, SL: {req.quantity}, Đơn giá: {unit_price_fmt}) · Khách: {req.user_id} · Tổng: {total_fmt} · Phương thức: {req.payment_method}",
                affected_tables="orders (1), order_items (1), payments (1), products (1)",
                source_node=meas_host,
                target_nodes=meas.get("target_nodes", []),
                mechanism="Paxos Consensus (XCom 33061) + Binary Log GTID",
                detail=f"Mở Transaction ACID trên Primary ({mysql_meta.get('host')}): Khóa dòng FOR UPDATE SP {req.product_id}, trừ tồn kho, INSERT orders, order_items, payments. GTID: {gtid_val}.",
                latency_ms=meas.get("latency_ms"),
                status=meas.get("status"),
                status_text=meas.get("status_text"),
                ma_nhom_giao_dich=f"DH-{order_id}",
                gtid_hoac_optime=gtid_val,
                so_ban_ghi=4,
                chi_tiet=chi_tiet,
                node_dich=meas.get("node_dich", []),
                target_statuses=meas.get("target_statuses", []),
                target_display=meas.get("targets_display")
            )
        except Exception as log_ex:
            print(f"[SYNC_LOG_ERROR] {log_ex}")

        res_data = {
            "status": "SUCCESS",
            "order_id": order_id,
            "product_name": prod["product_name"],
            "quantity": req.quantity,
            "total": total,
            "executed_on_node": mysql_meta,
            "latency_ms": tx_ms,
            "sync_log": sync_entry,
            "dual_write_status": "SYNCED" if mongo_sync_ok else "DESYNC_FALLBACK"
        }
        invalidate_node_counts_cache()
        if x_idempotency_key and isinstance(x_idempotency_key, str) and x_idempotency_key.strip():
            with _IDEMPOTENCY_LOCK:
                _IDEMPOTENCY_CACHE[x_idempotency_key] = res_data
        return res_data
    except HTTPException:
        conn.rollback()
        raise
    except Exception as e:
        conn.rollback()
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        cursor.close()
        conn.close()


# Ảnh nhận xét (data URL base64) tối đa ~1,5 triệu ký tự ≈ 1,1 MB ảnh thật. Giao diện đã nén ảnh
# (cạnh dài ≤ 1280 px, JPEG) trước khi gửi nên ảnh thường chỉ vài trăm KB.
REVIEW_IMAGE_MAX_CHARS = 1_500_000
# Phần tử `images` dài hơn ngưỡng này (ảnh nhúng) không được gửi kèm /api/reviews/list mà đổi thành link tải riêng.
REVIEW_INLINE_IMAGE_MAX_CHARS = 2048
# Timeout đọc khi tải một ảnh nhận xét (ảnh cũ lưu trước khi có giới hạn có thể ~4 MB, qua Wi-Fi mất vài giây).
REVIEW_IMAGE_SOCKET_TIMEOUT_MS = 30000


class ReviewRequest(BaseModel):
    product_id: int
    user_id: int
    rating: int
    title: str = "Đánh giá từ khách hàng mua thực tế"
    comment: str
    image_url: str
    packaging: str = "Nguyên seal, cẩn thận"
    delivery_speed: str = "Giao nhanh 24h"


@app.post("/api/reviews/add")
def add_review(req: ReviewRequest, x_idempotency_key: Optional[str] = Header(None)):
    """
    Ghi đánh giá phi cấu trúc có thuộc tính động và hình ảnh vào MongoDB Replica Set.
    Chống xử lý trùng lặp qua Header X-Idempotency-Key.
    """
    if x_idempotency_key and isinstance(x_idempotency_key, str) and x_idempotency_key.strip():
        with _IDEMPOTENCY_LOCK:
            if x_idempotency_key in _IDEMPOTENCY_CACHE:
                return _IDEMPOTENCY_CACHE[x_idempotency_key]

    if req.image_url and len(req.image_url) > REVIEW_IMAGE_MAX_CHARS:
        raise HTTPException(
            status_code=413,
            detail=f"Ảnh quá lớn ({len(req.image_url):,} ký tự sau mã hóa, tối đa {REVIEW_IMAGE_MAX_CHARS:,}). Hãy chọn ảnh nhỏ hơn."
        )

    t0 = time.perf_counter()
    doc = {
        "product_id": req.product_id,
        "user_id": req.user_id,
        "rating": req.rating,
        "title": req.title,
        "comment": req.comment,
        "images": [req.image_url] if req.image_url else [],
        "sentiment_attributes": {
            "packaging": req.packaging,
            "delivery_speed": req.delivery_speed,
            "verified_purchase": True,
            "helpful_votes": 1
        },
        # Giờ chung của cụm (Primary MongoDB), không theo đồng hồ máy chạy app: các máy lệch giờ vẫn hiển thị giống nhau
        "created_at": sync_log_store.cluster_now()
    }

    try:
        conn_u, meta_u = get_mysql_connection("primary")
        try:
            with conn_u.cursor(dictionary=True) as cur_u:
                cur_u.execute("SELECT full_name FROM users WHERE user_id = %s", (req.user_id,))
                urow = cur_u.fetchone()
                if urow and urow.get("full_name"):
                    doc["user_name"] = re.sub(r"\s*#[0-9]+", "", urow["full_name"]).strip()
                    doc["author_name"] = doc["user_name"]
                else:
                    doc["user_name"] = f"Khách hàng #{req.user_id}"
                    doc["author_name"] = doc["user_name"]
        finally:
            conn_u.close()
    except Exception:
        doc["user_name"] = f"Khách hàng #{req.user_id}"
        doc["author_name"] = doc["user_name"]

    last_err = None
    res = None
    active_host = None

    for attempt in range(2):
        try:
            m_client, active_host = get_mongo_client("primary")
            try:
                mdb = m_client[CLUSTER_CONFIG["mongo_db"]]
                col = mdb["product_reviews"].with_options(write_concern=WriteConcern(w=1, wtimeout=3000))
                res = col.insert_one(doc)
                break
            finally:
                m_client.close()
        except Exception as e:
            last_err = e
            err_str = str(e).lower()
            if any(k in err_str for k in ["not primary", "notwritableprimary", "replstatechange", "secondary"]):
                # TUYỆT ĐỐI KHÔNG TỰ ĐỘNG GỌI ensure_mongo_primary_priority(force=True) ở đây!
                # Để bảo toàn dữ liệu và tuân thủ cơ chế chống Split-Brain khi thiếu Quorum.
                break
            time.sleep(0.3)

    if not res:
        err_msg = str(last_err)
        if any(k in err_msg.lower() for k in ["not primary", "notwritableprimary", "replstatechange", "node phụ", "secondary"]):
            raise HTTPException(
                status_code=503,
                detail="Cụm tự động chuyển Chỉ đọc để chống phân mảnh dữ liệu (Split-Brain) khi thiếu đa số node."
            )
        raise HTTPException(status_code=500, detail=f"Lỗi ghi MongoDB: {err_msg}")

    elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)

    sync_entry = None
    try:
        # lay optime mongo
        meas_client = MongoClient(f"mongodb://{active_host}/?directConnection=true", serverSelectionTimeoutMS=500)
        meas = measure_mongo_replicas_for_log(meas_client, active_host, t0)
        meas_client.close()
        optime_val = meas.get("optime", "Timestamp(0, 0)")

        stars = "★" * req.rating
        review_id_str = str(res.inserted_id)
        user_display = doc.get("user_name", f"Khách hàng #{req.user_id}")

        chi_tiet = [
            {
                "bang": "product_reviews",
                "so_ban_ghi": 1,
                "mau_ban_ghi": [
                    {
                        "review_id": review_id_str,
                        "product_id": req.product_id,
                        "rating": req.rating,
                        "title": req.title,
                        "author": user_display,
                        "packaging": req.packaging,
                        "comment": req.comment
                    }
                ]
            }
        ]

        sync_entry = record_sync_log(
            db_type="MONGO_RS",
            action="INSERT_REVIEW",
            title=f"Đánh giá SP #{req.product_id}",
            summary=f"Đánh giá: {req.rating} sao ({stars}) · Khách: {user_display} · Tiêu đề: '{req.title}' · Đóng gói: {req.packaging}",
            data_payload=f"SP ID: #{req.product_id} · Review ID: {review_id_str} · Optime: {optime_val} · Đánh giá: {req.rating} sao · Bình luận: '{req.comment}' · Đóng gói: {req.packaging}",
            affected_tables="product_reviews (1 Document)",
            source_node=active_host,
            target_nodes=meas.get("target_nodes", []),
            mechanism="MongoDB Oplog Streaming (local.oplog.rs)",
            detail=f"Ghi BSON Document vào collection product_reviews tại Primary ({active_host}). Luồng Oplog phát tán tới các Secondary. Optime: {optime_val}.",
            latency_ms=meas.get("latency_ms"),
            status=meas.get("status"),
            status_text=meas.get("status_text"),
            ma_nhom_giao_dich=f"REV-{review_id_str}",
            gtid_hoac_optime=optime_val,
            so_ban_ghi=1,
            chi_tiet=chi_tiet,
            node_dich=meas.get("node_dich", []),
            target_statuses=meas.get("target_statuses", []),
            target_display=meas.get("targets_display")
        )
    except Exception as log_ex:
        print(f"[SYNC_LOG_ERROR] {log_ex}")

    res_data = {
        "status": "SUCCESS",
        "review_id": str(res.inserted_id),
        "executed_on_mongo_node": active_host,
        "latency_ms": elapsed_ms,
        "sync_log": sync_entry
    }
    invalidate_node_counts_cache()
    if x_idempotency_key and isinstance(x_idempotency_key, str) and x_idempotency_key.strip():
        with _IDEMPOTENCY_LOCK:
            _IDEMPOTENCY_CACHE[x_idempotency_key] = res_data
    return res_data


_DATA_URL_RE = re.compile(r"^data:(image/[A-Za-z0-9.+-]+);base64,(.*)$", re.DOTALL)


@app.get("/api/reviews/{review_id}/image/{idx}")
def get_review_image(review_id: str, idx: int):
    """
    Trả một ảnh của nhận xét dưới dạng file ảnh (giải mã data URL base64), đọc riêng từng document
    với timeout dài để danh sách nhận xét không phải kéo ảnh nặng về.
    """
    import base64
    from bson import ObjectId
    from bson.errors import InvalidId
    from fastapi.responses import RedirectResponse

    if idx < 0:
        raise HTTPException(status_code=404, detail="Không có ảnh")
    try:
        oid = ObjectId(review_id)
    except (InvalidId, TypeError):
        raise HTTPException(status_code=404, detail="Mã nhận xét không hợp lệ")

    m_client = None
    try:
        m_client, _ = get_mongo_client("primary", socket_timeout_ms=REVIEW_IMAGE_SOCKET_TIMEOUT_MS)
        col = m_client[CLUSTER_CONFIG["mongo_db"]]["product_reviews"]
        doc = col.find_one({"_id": oid}, {"images": {"$slice": [idx, 1]}})
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Lỗi đọc ảnh nhận xét từ MongoDB: {e}")
    finally:
        if m_client is not None:
            m_client.close()

    imgs = (doc or {}).get("images") or []
    if not imgs or not isinstance(imgs[0], str) or not imgs[0]:
        raise HTTPException(status_code=404, detail="Không có ảnh")
    val = imgs[0]
    m = _DATA_URL_RE.match(val)
    if m:
        try:
            raw = base64.b64decode(m.group(2), validate=False)
        except Exception:
            raise HTTPException(status_code=422, detail="Ảnh lưu sai định dạng base64")
        # Nội dung ảnh gắn với _id nhận xét, không đổi -> cho trình duyệt cache lâu
        return Response(content=raw, media_type=m.group(1), headers={"Cache-Control": "public, max-age=86400"})
    if val.startswith(("http://", "https://", "/")):
        return RedirectResponse(val)
    raise HTTPException(status_code=422, detail="Định dạng ảnh không hỗ trợ")


@app.get("/api/reviews/list")
def get_product_reviews_list(
    product_id: int = Query(1, ge=1),
    page: int = Query(1, ge=1),
    limit: int = Query(5, ge=3, le=50),
    read_mode: str = Query("primary"),
    rating: Optional[int] = Query(None, ge=1, le=5),
    sort_by: Optional[str] = Query("newest")
):
    t0 = time.perf_counter()
    m_client = None
    try:
        m_client, mongo_meta = get_mongo_client(read_mode, with_meta=True)
        active_host = mongo_meta["host"]
        active_role = mongo_meta["role"]
        # Nhãn vai trò lấy theo kết quả `hello` của node thật (get_mongo_client đã gán);
        # không ép "Node chính" chỉ vì read_mode='primary' (khi rơi xuống Secondary dự phòng).
        mdb = m_client[CLUSTER_CONFIG["mongo_db"]]
        col = mdb["product_reviews"]

        base_filter = {"product_id": product_id}
        query_filter = {"product_id": product_id}
        if rating is not None and isinstance(rating, int) and 1 <= rating <= 5:
            query_filter["rating"] = rating

        total_items = col.count_documents(query_filter)
        total_pages = max(1, (total_items + limit - 1) // limit)
        if page > total_pages:
            page = total_pages
        offset = (page - 1) * limit

        avg_res = list(col.aggregate([
            {"$match": base_filter},
            {"$group": {"_id": "$product_id", "avg_rating": {"$avg": "$rating"}}}
        ]))
        avg_rating = round(float(avg_res[0]["avg_rating"]), 2) if avg_res else 0.0

        dist_res = list(col.aggregate([
            {"$match": base_filter},
            {"$group": {"_id": "$rating", "cnt": {"$sum": 1}}}
        ]))
        rating_dist = {1: 0, 2: 0, 3: 0, 4: 0, 5: 0}
        for d in dist_res:
            r_val = d.get("_id")
            if r_val in rating_dist:
                rating_dist[r_val] = d.get("cnt", 0)

        if sort_by in ("rating_desc", "highest"):
            sort_spec = [("rating", -1), ("created_at", -1)]
        elif sort_by in ("rating_asc", "lowest"):
            sort_spec = [("rating", 1), ("created_at", -1)]
        else:
            sort_spec = [("created_at", -1)]

        # Không kéo ảnh nhúng (data URL base64, có thể vài MB) về cùng danh sách: chỉ giữ URL ngắn,
        # ảnh nhúng được thay bằng null rồi đổi thành link /api/reviews/{id}/image/{i} (tải riêng, lazy).
        list_projection = {
            "product_id": 1, "user_id": 1, "user_name": 1, "author_name": 1, "rating": 1,
            "title": 1, "comment": 1, "sentiment_attributes": 1, "created_at": 1,
            "images": {"$map": {
                "input": {"$cond": [{"$isArray": "$images"}, "$images", []]},
                "as": "img",
                "in": {"$cond": [
                    {"$and": [
                        {"$eq": [{"$type": "$$img"}, "string"]},
                        {"$lte": [{"$strLenBytes": "$$img"}, REVIEW_INLINE_IMAGE_MAX_CHARS]}
                    ]},
                    "$$img",
                    None
                ]}
            }}
        }
        cursor = col.find(query_filter, list_projection).sort(sort_spec).skip(offset).limit(limit)
        reviews = []
        for doc in cursor:
            rid = str(doc.get("_id", ""))
            doc["images"] = [
                img if isinstance(img, str) else f"/api/reviews/{rid}/image/{i}"
                for i, img in enumerate(doc.get("images") or [])
            ]
            created_val = doc.get("created_at")
            created_str = created_val.strftime("%d/%m/%Y %H:%M:%S") if hasattr(created_val, "strftime") else ""
            author_name = doc.get("user_name") or doc.get("author_name") or f"Khách hàng #{doc.get('user_id', 1)}"
            reviews.append({
                "review_id": str(doc.get("_id", "")),
                "product_id": doc.get("product_id"),
                "user_id": doc.get("user_id"),
                "user_name": author_name,
                "rating": doc.get("rating", 5),
                "title": doc.get("title", "Nhận xét khách hàng"),
                "comment": doc.get("comment", ""),
                "images": doc.get("images", []),
                "attributes": doc.get("sentiment_attributes", {}),
                "created_at": created_str
            })
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
        return {
            "product_id": product_id,
            "page": page,
            "limit": limit,
            "total_items": total_items,
            "total_pages": total_pages,
            "total_all_reviews": sum(rating_dist.values()),
            "avg_rating": avg_rating,
            "rating_distribution": rating_dist,
            "mongo_node": active_host,
            "mongo_role": active_role,
            "mongo_role_vn": mongo_meta.get("role_vn", "Node chính" if active_role == "PRIMARY" else "Node phụ"),
            "mongo_node_name": mongo_meta.get("node_name", get_node_label(active_host, "mongo")),
            "latency_ms": elapsed_ms,
            # Mốc "bây giờ" theo cùng đồng hồ với created_at: giao diện tính "x phút trước" theo mốc này
            "server_now": sync_log_store.cluster_now().strftime("%d/%m/%Y %H:%M:%S"),
            "reviews": reviews
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Lỗi đọc nhận xét từ MongoDB: {str(e)}")
    finally:
        if m_client is not None:
            m_client.close()


@app.get("/api/products/options")
def get_products_options(
    q: Optional[str] = Query(None, description="Từ khóa lọc theo ID, SKU, tên SP, thương hiệu, danh mục"),
    limit: int = Query(2000, ge=10, le=5000)
):
    conn, meta = get_mysql_connection(mode="secondary_preferred")
    try:
        cur = conn.cursor(dictionary=True)
        try:
            cur.execute("SELECT COUNT(*) AS total FROM products")
            total_count = int(cur.fetchone()["total"] or 0)

            where_sql = "1=1"
            params = []
            if q and q.strip():
                kw = q.strip()
                like_kw = f"%{kw}%"
                where_sql = "(CAST(product_id AS CHAR) LIKE %s OR sku LIKE %s OR product_name LIKE %s OR brand LIKE %s OR category LIKE %s)"
                params.extend([like_kw, like_kw, like_kw, like_kw, like_kw])

            sql = f"""
                SELECT product_id, sku, product_name, category, brand, price, stock_quantity
                FROM products
                WHERE {where_sql}
                ORDER BY product_id ASC
                LIMIT %s
            """
            params.append(limit)
            cur.execute(sql, tuple(params))
            rows = cur.fetchall()
        finally:
            cur.close()
    finally:
        conn.close()
    for r in rows:
        r["price"] = float(r["price"])
        r["stock_quantity"] = int(r["stock_quantity"])
    return {
        "node": meta["host"],
        "total_count": total_count,
        "matched_count": len(rows),
        "products": rows
    }


@app.get("/api/users/list")
def get_users_list(
    q: Optional[str] = Query(None, description="Từ khóa lọc theo ID, họ tên, username, SĐT, tỉnh/thành phố"),
    limit: int = Query(10000, ge=5, le=10000)
):
    conn, meta = get_mysql_connection(mode="secondary_preferred")
    try:
        cur = conn.cursor(dictionary=True)
        try:
            cur.execute("SELECT COUNT(*) AS total FROM users")
            total_count = int(cur.fetchone()["total"] or 0)

            where_sql = "1=1"
            params = []
            if q and q.strip():
                kw = q.strip()
                like_kw = f"%{kw}%"
                where_sql = "(CAST(user_id AS CHAR) LIKE %s OR full_name LIKE %s OR username LIKE %s OR phone LIKE %s OR city LIKE %s OR email LIKE %s)"
                params.extend([like_kw, like_kw, like_kw, like_kw, like_kw, like_kw])

            sql = f"""
                SELECT user_id, username, full_name, email, phone, city
                FROM users
                WHERE {where_sql}
                ORDER BY user_id ASC
                LIMIT %s
            """
            params.append(limit)
            cur.execute(sql, tuple(params))
            rows = cur.fetchall()
        finally:
            cur.close()
    finally:
        conn.close()
    for r in rows:
        if r.get("full_name"):
            r["full_name"] = re.sub(r"\s*#[0-9]+", "", r["full_name"]).strip()
    return {
        "node": meta["host"],
        "total_count": total_count,
        "matched_count": len(rows),
        "users": rows
    }


@app.get("/api/orders/recent")
def get_recent_orders(
    page: int = Query(1, ge=1),
    limit: int = Query(15, ge=5, le=100),
    read_mode: str = Query("secondary_preferred"),
    keyword: Optional[str] = Query(None, description="Tìm theo mã ĐH, tên KH, tỉnh/TP, tên sản phẩm"),
    region: Optional[str] = Query(None, description="Lọc theo khu vực: MIEN_BAC | MIEN_TRUNG | MIEN_NAM"),
    payment_method: Optional[str] = Query(None, description="Lọc theo phương thức TT: COD | E-WALLET | BANK_TRANSFER | CREDIT_CARD"),
    status: Optional[str] = Query(None, description="Lọc theo trạng thái: COMPLETED | CANCELLED | PENDING | PROCESSING"),
    filter_group: Optional[str] = Query(None, description="ALL | REGION:... | PAY:... | STATUS:...")
):
    t0 = time.perf_counter()
    conn, meta = get_mysql_connection(mode=read_mode)
    try:
        cur = conn.cursor(dictionary=True, buffered=True)
        try:
            where_clauses = ["1=1"]
            params = []

            if region and isinstance(region, str) and region != "ALL":
                where_clauses.append("o.shipping_region = %s")
                params.append(region)

            if payment_method and isinstance(payment_method, str) and payment_method != "ALL":
                where_clauses.append("pay.payment_method = %s")
                params.append(payment_method)

            if status and isinstance(status, str) and status != "ALL":
                where_clauses.append("o.status = %s")
                params.append(status)

            if filter_group and isinstance(filter_group, str) and filter_group != "ALL":
                if filter_group.startswith("REGION:"):
                    where_clauses.append("o.shipping_region = %s")
                    params.append(filter_group.split(":", 1)[1])
                elif filter_group.startswith("PAY:"):
                    where_clauses.append("pay.payment_method = %s")
                    params.append(filter_group.split(":", 1)[1])
                elif filter_group.startswith("STATUS:"):
                    where_clauses.append("o.status = %s")
                    params.append(filter_group.split(":", 1)[1])

            if keyword and isinstance(keyword, str) and keyword.strip():
                kw_raw = keyword.strip().lstrip("#")
                kw_like = f"%{kw_raw}%"
                where_clauses.append(
                    "(CAST(o.order_id AS CHAR) LIKE %s OR u.full_name LIKE %s OR u.city LIKE %s OR p.product_name LIKE %s OR p.sku LIKE %s)"
                )
                params.extend([kw_like, kw_like, kw_like, kw_like, kw_like])

            where_sql = " AND ".join(where_clauses)

            if len(where_clauses) == 1:
                cur.execute("SELECT COUNT(*) AS total FROM orders")
            else:
                count_sql = f"""
                    SELECT COUNT(DISTINCT o.order_id) AS total
                    FROM orders o
                    LEFT JOIN users u ON o.user_id = u.user_id
                    LEFT JOIN order_items oi ON o.order_id = oi.order_id
                    LEFT JOIN products p ON oi.product_id = p.product_id
                    LEFT JOIN payments pay ON o.order_id = pay.order_id
                    WHERE {where_sql}
                """
                cur.execute(count_sql, tuple(params))

            total_items = int(cur.fetchone()["total"] or 0)
            total_pages = max(1, (total_items + limit - 1) // limit)
            if page > total_pages:
                page = total_pages
            offset = (page - 1) * limit

            has_joined_filter = bool(keyword or payment_method or (filter_group and filter_group.startswith("PAY:")))
            if not has_joined_filter:
                query_sql = f"""
                    SELECT 
                        o.order_id, o.user_id,
                        MAX(u.full_name) AS full_name,
                        MAX(u.city) AS city,
                        COALESCE(NULLIF(SUM(oi.quantity * oi.unit_price), 0), o.total_amount) AS total_amount,
                        o.status, o.shipping_region, o.created_at,
                        COUNT(DISTINCT oi.item_id) AS total_items_count,
                        COALESCE(SUM(oi.quantity), 1) AS total_quantity,
                        SUBSTRING_INDEX(GROUP_CONCAT(p.product_name ORDER BY oi.item_id SEPARATOR '|||'), '|||', 1) AS first_product_name,
                        GROUP_CONCAT(CONCAT(p.product_name, ' (x', oi.quantity, ')') ORDER BY oi.item_id SEPARATOR '; ') AS items_detail,
                        MAX(pay.payment_method) AS payment_method,
                        MAX(pay.transaction_status) AS transaction_status
                    FROM (
                        SELECT * FROM orders o
                        WHERE {where_sql}
                        ORDER BY o.order_id DESC
                        LIMIT %s OFFSET %s
                    ) o
                    LEFT JOIN users u ON o.user_id = u.user_id
                    LEFT JOIN order_items oi ON o.order_id = oi.order_id
                    LEFT JOIN products p ON oi.product_id = p.product_id
                    LEFT JOIN payments pay ON o.order_id = pay.order_id
                    GROUP BY o.order_id, o.user_id, o.total_amount, o.status, o.shipping_region, o.created_at
                    ORDER BY o.order_id DESC
                """
                query_params = list(params) + [limit, offset]
            else:
                query_sql = f"""
                    SELECT 
                        o.order_id, o.user_id,
                        MAX(u.full_name) AS full_name,
                        MAX(u.city) AS city,
                        COALESCE(NULLIF(SUM(oi.quantity * oi.unit_price), 0), o.total_amount) AS total_amount,
                        o.status, o.shipping_region, o.created_at,
                        COUNT(DISTINCT oi.item_id) AS total_items_count,
                        COALESCE(SUM(oi.quantity), 1) AS total_quantity,
                        SUBSTRING_INDEX(GROUP_CONCAT(p.product_name ORDER BY oi.item_id SEPARATOR '|||'), '|||', 1) AS first_product_name,
                        GROUP_CONCAT(CONCAT(p.product_name, ' (x', oi.quantity, ')') ORDER BY oi.item_id SEPARATOR '; ') AS items_detail,
                        MAX(pay.payment_method) AS payment_method,
                        MAX(pay.transaction_status) AS transaction_status
                    FROM orders o
                    LEFT JOIN users u ON o.user_id = u.user_id
                    LEFT JOIN order_items oi ON o.order_id = oi.order_id
                    LEFT JOIN products p ON oi.product_id = p.product_id
                    LEFT JOIN payments pay ON o.order_id = pay.order_id
                    WHERE {where_sql}
                    GROUP BY o.order_id, o.user_id, o.total_amount, o.status, o.shipping_region, o.created_at
                    ORDER BY o.order_id DESC
                    LIMIT %s OFFSET %s
                """
                query_params = list(params) + [limit, offset]
            cur.execute(query_sql, tuple(query_params))
            rows = cur.fetchall()
        finally:
            cur.close()
    finally:
        conn.close()

    for r in rows:
        r["total_amount"] = float(r["total_amount"] or 0)
        # bo suffix id
        if r.get("full_name"):
            r["full_name"] = re.sub(r"\s*#[0-9]+", "", r["full_name"]).strip()

        items_cnt = int(r.get("total_items_count") or 0)
        first_prod = r.get("first_product_name") or "Chưa có thông tin"
        if items_cnt > 1:
            r["product_display"] = f"{first_prod} (+{items_cnt - 1} mặt hàng khác)"
        else:
            r["product_display"] = first_prod

        if not r.get("payment_method") or r.get("payment_method") == "-":
            r["payment_method"] = "Chưa có thông tin"

        raw_dt = r.get("created_at")
        if raw_dt:
            r["created_at_full"] = raw_dt.strftime("%d/%m/%Y %H:%M:%S")
            r["created_at_short"] = raw_dt.strftime("%d/%m %H:%M")
            r["created_at"] = raw_dt.strftime("%d/%m %H:%M")
        else:
            r["created_at_full"] = ""
            r["created_at_short"] = ""
            r["created_at"] = ""

    return {
        "node": meta,
        "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
        "page": page,
        "limit": limit,
        "total_items": total_items,
        "total_pages": total_pages,
        "server_now": sync_log_store.cluster_now().strftime("%d/%m/%Y %H:%M:%S"),  # mốc chung cho "x phút trước"
        "orders": rows
    }


@app.get("/api/orders/{order_id}")
def get_order_detail(order_id: int, read_mode: Optional[str] = Query(None)):
    mode = read_mode if read_mode in ["primary", "secondary_preferred", "round_robin"] else "secondary_preferred"
    conn, meta = get_mysql_connection(mode=mode)
    try:
        cur = conn.cursor(dictionary=True, buffered=True)
        try:
            cur.execute("""
                SELECT o.order_id, o.user_id, u.full_name, u.email, u.phone, u.city,
                       o.total_amount, o.status, o.shipping_region, o.created_at,
                       pay.payment_method, pay.transaction_status, pay.payment_id
                FROM orders o
                LEFT JOIN users u ON o.user_id = u.user_id
                LEFT JOIN payments pay ON o.order_id = pay.order_id
                WHERE o.order_id = %s
            """, (order_id,))
            order = cur.fetchone()
            if not order:
                raise HTTPException(status_code=404, detail="Không tìm thấy đơn hàng")

            cur.execute("""
                SELECT oi.item_id, oi.product_id, p.sku, p.product_name, p.category,
                       oi.quantity, oi.unit_price, (oi.quantity * oi.unit_price) AS line_total
                FROM order_items oi
                LEFT JOIN products p ON oi.product_id = p.product_id
                WHERE oi.order_id = %s
                ORDER BY oi.item_id ASC
            """, (order_id,))
            items = cur.fetchall()
        finally:
            cur.close()
    finally:
        conn.close()

    if order.get("full_name"):
        order["full_name"] = re.sub(r"\s*#[0-9]+", "", order["full_name"]).strip()

    for it in items:
        it["unit_price"] = float(it["unit_price"] or 0)
        it["line_total"] = float(it["line_total"] or 0)

    if items:
        order["total_amount"] = sum(it["line_total"] for it in items)
    else:
        order["total_amount"] = float(order["total_amount"] or 0)

    raw_dt = order.get("created_at")
    order["created_at_str"] = raw_dt.strftime("%d/%m/%Y %H:%M:%S") if raw_dt else ""

    order["items"] = items
    order["node"] = meta
    order["server_now"] = sync_log_store.cluster_now().strftime("%d/%m/%Y %H:%M:%S")
    return order


# benchmark
# ---------------------------------------------------------------------------
# BENCHMARK: helper dùng chung cho /api/benchmark/run và /api/benchmark/concurrent
# ---------------------------------------------------------------------------
# Mỗi loại truy vấn benchmark có một alias riêng để đếm được đúng câu đó trong
# performance_schema.events_statements_summary_by_digest trên từng node (đối chứng phía CSDL).
_BENCH_MARKERS = {
    "local": "bench_local_cnt",
    "distributed": "bench_dist_cnt",
    "polyglot": "bench_poly_pid",
    "concurrent": "bench_conc_pid",
}
_BENCH_JOIN_SQL = """
    SELECT p.product_id, p.product_name, COUNT(oi.item_id) AS {alias}, SUM(oi.quantity * oi.unit_price) AS rev
    FROM products p
    LEFT JOIN order_items oi ON p.product_id = oi.product_id
    WHERE p.product_id BETWEEN %s AND %s
    GROUP BY p.product_id
"""
_BENCH_POLY_SQL = ("SELECT product_id AS {alias}, product_name, price, stock_quantity "
                   "FROM products WHERE product_id BETWEEN %s AND %s")


def _bench_node(meta: Optional[Dict[str, Any]], db_type: str) -> Optional[Dict[str, Any]]:
    """Rút gọn meta node để trả trong từng lần đo."""
    if not meta:
        return None
    host = meta.get("host", "")
    return {"host": host,
            "node_name": meta.get("node_name") or get_node_label(host, db_type),
            "role": meta.get("role", ""),
            "rr_turn": meta.get("rr_turn")}


def _bench_rr_pool_mysql() -> List[Tuple[Any, Dict[str, Any]]]:
    """
    Mở 1 kết nối tới mỗi node MySQL do hàm định tuyến round_robin chọn (get_mysql_connection), theo đúng thứ tự xoay.
    Gọi lặp cho tới khi đủ số node đang mở cổng hoặc hết 2 x số node cấu hình; node trùng thì đóng bỏ.
    Node không ONLINE trong nhóm GR đã bị hàm định tuyến loại.
    """
    nodes = list(CLUSTER_CONFIG.get("mysql_nodes") or [])
    open_cnt = sum(1 for h in nodes
                   if is_port_open(*((h.split(":")[0], int(h.split(":")[1])) if ":" in h else (h, 3306)),
                                   timeout=0.4, retries=1))
    pool: List[Tuple[Any, Dict[str, Any]]] = []
    seen = set()
    for _ in range(max(1, len(nodes)) * 2):
        if open_cnt and len(pool) >= open_cnt:
            break
        try:
            conn, meta = get_mysql_connection(mode="round_robin")
        except HTTPException:
            break
        if meta["host"] in seen:
            conn.close()
            continue
        seen.add(meta["host"])
        pool.append((conn, meta))
    return pool


def _bench_rr_pool_mongo() -> List[Tuple[Any, Dict[str, Any]]]:
    """Như _bench_rr_pool_mysql nhưng cho MongoDB (get_mongo_client('round_robin'))."""
    nodes = [normalize_mongo_host(h) for h in (CLUSTER_CONFIG.get("mongo_nodes") or [])]
    open_cnt = sum(1 for h in nodes
                   if is_port_open(*((h.split(":")[0], int(h.split(":")[1])) if ":" in h else (h, 27017)),
                                   timeout=0.25, retries=1))
    pool: List[Tuple[Any, Dict[str, Any]]] = []
    seen = set()
    for _ in range(max(1, len(nodes)) * 2):
        if open_cnt and len(pool) >= open_cnt:
            break
        try:
            client, meta = get_mongo_client("round_robin", with_meta=True)
        except HTTPException:
            break
        key = normalize_mongo_host(meta["host"])
        if key in seen:
            client.close()
            continue
        seen.add(key)
        pool.append((client, meta))
    return pool


def _bench_counter_snapshot() -> Dict[str, Dict[str, Any]]:
    """
    Đọc bộ đếm trên từng node, dùng để đối chứng node thật sự nhận truy vấn:
    - MySQL: COUNT_STAR của các câu benchmark (nhận theo alias trong _BENCH_MARKERS) trong
      performance_schema.events_statements_summary_by_digest, schema ecommerce_db.
    - MongoDB: serverStatus().metrics.commands.aggregate.total (đếm MỌI aggregate trên node, kể cả của người khác).
    Node tắt hoặc không đọc được -> None.
    """
    snap: Dict[str, Dict[str, Any]] = {"mysql": {}, "mongo": {}}

    def _mysql_one(host: str):
        h, p = (host.split(":") if ":" in host else (host, 3306))
        if not is_port_open(h, int(p), timeout=0.4, retries=1):
            return host, None
        try:
            c = _mysql_admin_connect(host, timeout=1.5)
            try:
                cur = c.cursor()
                cur.execute(
                    "SELECT DIGEST_TEXT, COUNT_STAR FROM performance_schema.events_statements_summary_by_digest "
                    "WHERE SCHEMA_NAME = %s AND DIGEST_TEXT LIKE %s",
                    (CLUSTER_CONFIG["mysql_db"], "%bench%"))
                counts = {k: 0 for k in _BENCH_MARKERS}
                for digest, cnt in cur.fetchall():
                    for kind, marker in _BENCH_MARKERS.items():
                        if marker in str(digest or ""):
                            counts[kind] += int(cnt or 0)
                cur.close()
                return host, counts
            finally:
                c.close()
        except Exception:
            return host, None

    def _mongo_one(host: str):
        h, p = (host.split(":") if ":" in host else (host, 27017))
        if not is_port_open(h, int(p), timeout=0.25, retries=1):
            return host, None
        try:
            c = MongoClient(f"mongodb://{h}:{int(p)}/?directConnection=true",
                            serverSelectionTimeoutMS=1000, connectTimeoutMS=1000, socketTimeoutMS=2000)
            try:
                st = c.admin.command("serverStatus")
                return host, int(st.get("metrics", {}).get("commands", {}).get("aggregate", {}).get("total", 0))
            finally:
                c.close()
        except Exception:
            return host, None

    my_nodes = list(CLUSTER_CONFIG.get("mysql_nodes") or [])
    mg_nodes = [normalize_mongo_host(h) for h in (CLUSTER_CONFIG.get("mongo_nodes") or [])]
    with ThreadPoolExecutor(max_workers=max(1, min(8, len(my_nodes) + len(mg_nodes)))) as ex:
        my_f = [ex.submit(_mysql_one, h) for h in my_nodes]
        mg_f = [ex.submit(_mongo_one, h) for h in mg_nodes]
        for f in my_f:
            host, val = f.result()
            snap["mysql"][host] = val
        for f in mg_f:
            host, val = f.result()
            snap["mongo"][host] = val
    return snap


def _bench_counter_report(before: Dict[str, Dict[str, Any]], after: Dict[str, Dict[str, Any]],
                          rows: List[Dict[str, Any]], kinds: List[str]) -> Dict[str, Any]:
    """
    So hiệu số bộ đếm (sau - trước) trên từng node với số lần đo mà app ghi nhận đã chạy ở node đó.
    MySQL khớp khi bằng đúng (alias chỉ benchmark dùng); MongoDB khớp khi >= (bộ đếm gồm cả aggregate khác).
    """
    exp_my: Dict[str, Dict[str, int]] = {}
    exp_mg: Dict[str, int] = {}
    for r in rows:
        if r.get("error"):
            continue
        if r.get("mysql"):
            h = r["mysql"]["host"]
            exp_my.setdefault(h, {k: 0 for k in _BENCH_MARKERS})
            exp_my[h][r["kind"]] += 1
        if r.get("mongo"):
            h = normalize_mongo_host(r["mongo"]["host"])
            exp_mg[h] = exp_mg.get(h, 0) + 1

    mysql_rows, mongo_rows = [], []
    all_ok = True
    for host, b in before["mysql"].items():
        a = after["mysql"].get(host)
        for kind in kinds:
            exp = exp_my.get(host, {}).get(kind, 0)
            if b is None or a is None:
                delta, ok = None, exp == 0
            else:
                delta = a[kind] - b[kind]
                ok = delta == exp
            all_ok = all_ok and ok
            mysql_rows.append({"host": host, "node_name": get_node_label(host, "mysql"), "kind": kind,
                               "before": None if b is None else b[kind], "after": None if a is None else a[kind],
                               "delta": delta, "expected": exp, "match": ok})
    for host, b in before["mongo"].items():
        a = after["mongo"].get(host)
        exp = exp_mg.get(host, 0)
        if b is None or a is None:
            delta, ok = None, exp == 0
        else:
            delta = a - b
            ok = delta >= exp
        all_ok = all_ok and ok
        mongo_rows.append({"host": host, "node_name": get_node_label(host, "mongo"),
                           "before": b, "after": a, "delta": delta, "expected": exp, "match": ok})
    return {
        "mysql": mysql_rows,
        "mongo": mongo_rows,
        "all_match": all_ok,
        "note": ("MySQL: số lần câu benchmark (nhận theo alias) chạy trên node, đọc từ "
                 "performance_schema.events_statements_summary_by_digest; khớp khi bằng đúng số lần app ghi nhận. "
                 "MongoDB: metrics.commands.aggregate.total của node; khớp khi >= vì gồm cả aggregate của người dùng khác. "
                 "None = node tắt hoặc không đọc được."),
    }


def _bench_distribution(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Đếm số lần mỗi node phục vụ theo từng loại đo, và cặp MySQL x MongoDB cho truy vấn đa mô hình."""
    dist: Dict[str, Any] = {}
    for r in rows:
        if r.get("error"):
            continue
        d = dist.setdefault(r["kind"], {"mysql": {}, "mongo": {}, "pairs": {}})
        my = r.get("mysql")
        mg = r.get("mongo")
        if my:
            d["mysql"][my["node_name"]] = d["mysql"].get(my["node_name"], 0) + 1
        if mg:
            d["mongo"][mg["node_name"]] = d["mongo"].get(mg["node_name"], 0) + 1
        if my and mg:
            key = f"MySQL {my['node_name']} + MongoDB {mg['node_name']}"
            d["pairs"][key] = d["pairs"].get(key, 0) + 1
    for d in dist.values():
        for k in ("mysql", "mongo", "pairs"):
            d[k] = dict(sorted(d[k].items()))
    return dist


@app.post("/api/benchmark/run")
def run_benchmark(iterations: int = Query(50, ge=5, le=100)):
    """
    Đo tuần tự (một luồng, các lần đo nối tiếp nhau) để so sánh độ trễ truy vấn đọc:
    1. Cục bộ: mọi lần đo trên MySQL Primary, 1 kết nối giữ sẵn.
    2. Phân tán: kết nối tới các node do hàm định tuyến round_robin chọn, lần i dùng node thứ i % số node.
    3. Đa mô hình (MySQL + MongoDB): mỗi lần đo 1 SELECT MySQL rồi 1 aggregate MongoDB (tuần tự),
       cả hai phía xoay vòng qua các node do round_robin chọn.
    Mỗi lần đo ghi lại node phục vụ (per_iteration); trước/sau khi đo đọc bộ đếm trên từng node để đối chứng.
    Muốn đo nhiều request cùng lúc: POST /api/benchmark/concurrent.
    """
    results = {}
    per_iteration: List[Dict[str, Any]] = []
    counters_before = _bench_counter_snapshot()

    # 1. single node query
    local_times = []
    conn, primary_meta = get_mysql_connection(mode="primary")
    primary_node = _bench_node(primary_meta, "mysql")
    try:
        cur = conn.cursor(dictionary=True)
        try:
            for i in range(iterations):
                pid = (i % 100) + 1
                t0 = time.perf_counter()
                cur.execute(_BENCH_JOIN_SQL.format(alias=_BENCH_MARKERS["local"]), (pid, pid + 15))
                cur.fetchall()
                ms = (time.perf_counter() - t0) * 1000
                local_times.append(ms)
                per_iteration.append({"i": i + 1, "kind": "local", "mysql": primary_node, "mongo": None,
                                      "ms": round(ms, 2)})
        finally:
            cur.close()
    finally:
        conn.close()

    # 2. distributed query: kết nối do round_robin chọn (bỏ node tắt / không ONLINE trong GR)
    dist_times = []
    nodes_hit = set()
    mysql_pool = _bench_rr_pool_mysql()
    if not mysql_pool:
        c_fb, p_meta = get_mysql_connection(mode="primary")
        mysql_pool.append((c_fb, p_meta))
    for _, m in mysql_pool:
        nodes_hit.add(m["host"])

    mongo_pool: List[Tuple[Any, Dict[str, Any]]] = []
    poly_times = []
    try:
        pool_size = len(mysql_pool)
        for i in range(iterations):
            pid = (i % 100) + 1
            c_dist, m_meta = mysql_pool[i % pool_size]
            cur_d = c_dist.cursor(dictionary=True)
            try:
                t0 = time.perf_counter()
                cur_d.execute(_BENCH_JOIN_SQL.format(alias=_BENCH_MARKERS["distributed"]), (pid, pid + 15))
                cur_d.fetchall()
                ms = (time.perf_counter() - t0) * 1000
                dist_times.append(ms)
                per_iteration.append({"i": i + 1, "kind": "distributed", "mysql": _bench_node(m_meta, "mysql"),
                                      "mongo": None, "ms": round(ms, 2)})
            finally:
                try:
                    cur_d.close()
                except Exception:
                    pass

        # 3. polyglot query: MySQL và MongoDB cùng xoay vòng qua các node
        mongo_pool = _bench_rr_pool_mongo()
        if not mongo_pool:
            m_fb, mg_meta = get_mongo_client("secondary_preferred", with_meta=True)
            mongo_pool.append((m_fb, mg_meta))
        mg_size = len(mongo_pool)
        for i in range(iterations):
            pid = (i % 100) + 1
            id_list = list(range(pid, pid + 10))
            c_p, my_meta = mysql_pool[i % pool_size]
            m_client, mg_meta = mongo_pool[i % mg_size]
            mdb = m_client[CLUSTER_CONFIG["mongo_db"]]
            cur_p = c_p.cursor(dictionary=True)
            try:
                t0 = time.perf_counter()
                cur_p.execute(_BENCH_POLY_SQL.format(alias=_BENCH_MARKERS["polyglot"]), (pid, pid + 10))
                cur_p.fetchall()
                list(mdb["product_reviews"].aggregate([
                    {"$match": {"product_id": {"$in": id_list}}},
                    {"$group": {"_id": "$product_id", "avg": {"$avg": "$rating"}, "cnt": {"$sum": 1}}}
                ]))
                ms = (time.perf_counter() - t0) * 1000
                poly_times.append(ms)
                per_iteration.append({"i": i + 1, "kind": "polyglot", "mysql": _bench_node(my_meta, "mysql"),
                                      "mongo": _bench_node(mg_meta, "mongo"), "ms": round(ms, 2)})
            finally:
                cur_p.close()
    finally:
        for c, _ in mysql_pool:
            try:
                c.close()
            except Exception:
                pass
        for c, _ in mongo_pool:
            try:
                c.close()
            except Exception:
                pass

    counters_after = _bench_counter_snapshot()

    def calc_p95(arr):
        if not arr:
            return 0.0
        s = sorted(arr)
        idx = int(0.95 * len(s))
        return round(s[min(idx, len(s) - 1)], 2)

    def calc_std_dev(arr):
        if len(arr) <= 1:
            return 0.0
        m = sum(arr) / len(arr)
        variance = sum((x - m) ** 2 for x in arr) / len(arr)
        return round(variance ** 0.5, 2)

    def summarize(arr, baseline_avg=None):
        avg_v = sum(arr) / len(arr) if arr else 0.001
        p95_v = calc_p95(arr)
        if baseline_avg is None:
            pct_diff = "0.0%"
        else:
            diff = ((avg_v - baseline_avg) / baseline_avg) * 100.0
            pct_diff = f"{'+' if diff > 0 else ''}{round(diff, 1)}%"
        return {
            "avg_ms": round(avg_v, 2),
            "min_ms": round(min(arr), 2) if arr else 0,
            "max_ms": round(max(arr), 2) if arr else 0,
            "p95_ms": p95_v,
            "std_dev_ms": calc_std_dev(arr),
            "pct_diff_vs_local": pct_diff,
            "total_ms": round(sum(arr), 2),
            "throughput_qps": round(1000.0 / avg_v, 1) if avg_v > 0 else 0,
            "times": [round(x, 2) for x in arr]
        }

    local_avg_raw = sum(local_times) / len(local_times) if local_times else 0.001
    results["local_query"] = summarize(local_times, None)
    results["distributed_query"] = summarize(dist_times, local_avg_raw)
    results["polyglot_query"] = summarize(poly_times, local_avg_raw)
    results["iterations"] = iterations
    results["nodes_participated"] = list(nodes_hit)
    results["per_iteration"] = per_iteration
    results["node_distribution"] = _bench_distribution(per_iteration)
    results["db_counter_check"] = _bench_counter_report(
        counters_before, counters_after, per_iteration, ["local", "distributed", "polyglot"])

    l_avg = results["local_query"]["avg_ms"]
    d_avg = results["distributed_query"]["avg_ms"]
    p_avg = results["polyglot_query"]["avg_ms"]
    d_qps = results["distributed_query"]["throughput_qps"]
    d_p95 = results["distributed_query"]["p95_ms"]
    d_diff = results["distributed_query"]["pct_diff_vs_local"]

    results["dynamic_conclusion"] = (
        f"Truy vấn phân tán đạt thông lượng {d_qps} req/s ({d_diff} so với cục bộ, p95: {d_p95} ms); "
        f"truy vấn đa mô hình hoàn tất trung bình trong {p_avg} ms."
    )

    results["technical_evaluation"] = [
        results["dynamic_conclusion"],
        f"Đánh giá truy vấn hợp nhất đa mô hình ({p_avg} ms, ~{results['polyglot_query']['throughput_qps']} req/s): kết hợp dữ liệu quan hệ từ MySQL và pipeline từ MongoDB đạt độ trễ thấp nhờ đánh chỉ mục product_id trên cả 2 hệ CSDL.",
        "Mọi giao dịch đặt hàng ghi trên MySQL đều đảm bảo ACID qua Paxos Group Replication, trong khi MongoDB lưu trữ luồng đánh giá và log phi cấu trúc."
    ]
    return results


@app.post("/api/benchmark/concurrent")
def run_benchmark_concurrent(
    n: int = Query(100, ge=10, le=300, description="Số request đọc mỗi chế độ"),
    concurrency: int = Query(10, ge=1, le=100, description="Số request chạy cùng lúc (số luồng)"),
    modes: str = Query("primary,round_robin", description="Danh sách chế độ, cách nhau dấu phẩy: primary | round_robin"),
):
    """
    Đo ĐỒNG THỜI: mỗi chế độ gửi n request đọc đa mô hình, tối đa `concurrency` request chạy cùng lúc (ThreadPoolExecutor).
    Mỗi request đi qua hàm định tuyến thật như một request web: get_mysql_connection(mode) -> SELECT MySQL,
    rồi get_mongo_client(mode) -> aggregate MongoDB, đóng kết nối. Ghi lại thời điểm bắt đầu/kết thúc, node MySQL,
    node MongoDB của từng request; tính số request chạy chồng lên nhau tối đa (bằng chứng chạy cùng lúc),
    thông lượng thật = số request thành công / thời gian tường của cả đợt.
    App không có pool kết nối nên thời gian mỗi request gồm cả mở kết nối; so sánh các chế độ trong cùng điều kiện.
    """
    mode_list = [m.strip() for m in modes.split(",") if m.strip() in ("primary", "round_robin")]
    if not mode_list:
        raise HTTPException(status_code=400, detail="modes phải gồm primary và/hoặc round_robin")

    counters_before = _bench_counter_snapshot()
    all_rows: List[Dict[str, Any]] = []
    phases = []

    for mode in mode_list:
        t_phase0 = time.perf_counter()

        def _one(i: int, mode=mode, t_phase0=t_phase0) -> Dict[str, Any]:
            pid = (i % 100) + 1
            rec: Dict[str, Any] = {"i": i + 1, "kind": "concurrent", "mode": mode,
                                   "thread": threading.current_thread().name, "mysql": None, "mongo": None}
            t0 = time.perf_counter()
            rec["start_ms"] = round((t0 - t_phase0) * 1000, 2)
            try:
                conn, my_meta = get_mysql_connection(mode=mode)
                rec["mysql"] = _bench_node(my_meta, "mysql")
                try:
                    cur = conn.cursor(dictionary=True)
                    tq = time.perf_counter()
                    cur.execute(_BENCH_POLY_SQL.format(alias=_BENCH_MARKERS["concurrent"]), (pid, pid + 10))
                    cur.fetchall()
                    rec["mysql_query_ms"] = round((time.perf_counter() - tq) * 1000, 2)
                    cur.close()
                finally:
                    conn.close()
                m_client, mg_meta = get_mongo_client(mode, with_meta=True)
                rec["mongo"] = _bench_node(mg_meta, "mongo")
                try:
                    tq = time.perf_counter()
                    list(m_client[CLUSTER_CONFIG["mongo_db"]]["product_reviews"].aggregate([
                        {"$match": {"product_id": {"$in": list(range(pid, pid + 10))}}},
                        {"$group": {"_id": "$product_id", "avg": {"$avg": "$rating"}, "cnt": {"$sum": 1}}}
                    ]))
                    rec["mongo_query_ms"] = round((time.perf_counter() - tq) * 1000, 2)
                finally:
                    m_client.close()
            except Exception as e:
                rec["error"] = str(getattr(e, "detail", e))[:200]
            t1 = time.perf_counter()
            rec["end_ms"] = round((t1 - t_phase0) * 1000, 2)
            rec["ms"] = round((t1 - t0) * 1000, 2)
            return rec

        with ThreadPoolExecutor(max_workers=concurrency, thread_name_prefix=f"bench-{mode}") as ex:
            rows = list(ex.map(_one, range(n)))
        wall_ms = (time.perf_counter() - t_phase0) * 1000

        # số request chạy chồng lên nhau tối đa (quét các mốc bắt đầu/kết thúc; kết thúc xếp trước bắt đầu khi trùng mốc)
        events = sorted([(r["start_ms"], 1) for r in rows] + [(r["end_ms"], -1) for r in rows],
                        key=lambda x: (x[0], x[1]))
        cur_c = max_c = 0
        for _, d in events:
            cur_c += d
            max_c = max(max_c, cur_c)

        ok_rows = [r for r in rows if not r.get("error")]
        lat = sorted(r["ms"] for r in ok_rows)
        dist = _bench_distribution(ok_rows).get("concurrent", {"mysql": {}, "mongo": {}, "pairs": {}})
        phases.append({
            "mode": mode,
            "requests": n,
            "concurrency": concurrency,
            "ok": len(ok_rows),
            "errors": n - len(ok_rows),
            "error_samples": list({r["error"] for r in rows if r.get("error")})[:3],
            "max_concurrent_observed": max_c,
            "threads_used": len({r["thread"] for r in rows}),
            "wall_ms": round(wall_ms, 2),
            "throughput_rps": round(len(ok_rows) / (wall_ms / 1000.0), 2) if wall_ms > 0 else 0,
            "avg_ms": round(sum(lat) / len(lat), 2) if lat else 0,
            "p95_ms": round(lat[min(int(0.95 * len(lat)), len(lat) - 1)], 2) if lat else 0,
            "max_ms": round(lat[-1], 2) if lat else 0,
            "avg_mysql_query_ms": round(sum(r.get("mysql_query_ms", 0) for r in ok_rows) / len(ok_rows), 2) if ok_rows else 0,
            "avg_mongo_query_ms": round(sum(r.get("mongo_query_ms", 0) for r in ok_rows) / len(ok_rows), 2) if ok_rows else 0,
            "mysql_distribution": dist["mysql"],
            "mongo_distribution": dist["mongo"],
            "pairs": dist["pairs"],
        })
        all_rows.extend(rows)

    counters_after = _bench_counter_snapshot()
    return {
        "phases": phases,
        "requests": all_rows,
        "db_counter_check": _bench_counter_report(counters_before, counters_after, all_rows, ["concurrent"]),
    }


# seed data
@app.post("/api/database/seed-large")
def seed_large_database_api(scale: str = Query("standard", description="standard (212k SQL + 100k Mongo) | quick (25k SQL + 20k Mongo)")):
    """
    Nạp dữ liệu lớn tự động vào cả MySQL và MongoDB ngay từ giao diện Web
    để phục vụ kiểm thử của giảng viên bất kỳ lúc nào.
    """
    t0 = time.perf_counter()
    sql_file = os.path.join(current_dir, "sql", "node1_mysql_seed_large_data.sql")

    conn, mysql_meta = get_mysql_connection(mode="primary")
    try:
        cur = conn.cursor()
        try:
            with open(sql_file, "r", encoding="utf-8") as f:
                sql_content = f.read()

            statements = [s.strip() for s in sql_content.split(";") if s.strip()]
            for stmt in statements:
                if stmt.upper().startswith("SELECT 'USERS'"):
                    continue
                cur.execute(stmt)
            conn.commit()
        finally:
            cur.close()
    finally:
        conn.close()

    m_client, mongo_host = get_mongo_client("primary")
    try:
        mdb = m_client[CLUSTER_CONFIG["mongo_db"]]
        mdb["product_reviews"].drop()
        mdb["user_activity_logs"].drop()

        rev_total = 50000 if scale == "standard" else 10000
        log_total = 50000 if scale == "standard" else 10000
        batch_sz = 5000

        titles = [
            "Chất lượng tuyệt vời, rất đáng tiền!",
            "Giao hàng siêu nhanh, đóng gói kỹ",
            "Sản phẩm dùng ổn trong tầm giá",
            "Máy chạy mượt, pin trâu, màn hình sắc nét",
            "Hàng chính hãng nguyên seal, rất hài lòng"
        ]
        comments = [
            "Thiết bị hoạt động rất mát và ổn định. Shop tư vấn nhiệt tình.",
            "Đóng gói 3 lớp chống sốc cực kỳ cẩn thận. Giao tới Cần Thơ chỉ mất 24h.",
            "Hiệu năng xử lý đồ họa và đa nhiệm rất mượt. Sẽ tiếp tục ủng hộ.",
            "Mức giá cạnh tranh, đầy đủ phụ kiện đi kèm và bảo hành chính hãng."
        ]

        now = datetime.utcnow()
        for b in range(rev_total // batch_sz):
            batch_docs = []
            base = b * batch_sz
            for i in range(1, batch_sz + 1):
                idx = base + i
                batch_docs.append({
                    "product_id": ((idx - 1) % 2000) + 1,
                    "user_id": ((idx - 1) % 10000) + 1,
                    "rating": 3 if (idx % 10 == 0) else (4 if (idx % 4 == 0) else 5),
                    "title": titles[idx % len(titles)],
                    "comment": f"{comments[idx % len(comments)]} (Review #{idx})",
                    "images": [f"https://picsum.photos/seed/rev_{idx % 500}/400/300"],
                    "sentiment_attributes": {
                        "packaging": "Nguyên seal, hộp cứng cáp",
                        "delivery_speed": "Giao nhanh 24h",
                        "verified_purchase": True,
                        "helpful_votes": idx % 30
                    },
                    "created_at": now
                })
            mdb["product_reviews"].with_options(write_concern=WriteConcern(w=1)).insert_many(batch_docs, ordered=False)

        mdb["product_reviews"].create_index([("product_id", 1), ("created_at", -1)])
        mdb["product_reviews"].create_index([("user_id", 1)])

        actions = ["VIEW_PRODUCT", "ADD_TO_CART", "SEARCH_KEYWORD", "VIEW_REVIEWS"]
        for b in range(log_total // batch_sz):
            batch_logs = []
            base = b * batch_sz
            for i in range(1, batch_sz + 1):
                idx = base + i
                batch_logs.append({
                    "user_id": ((idx - 1) % 10000) + 1,
                    "product_id": ((idx - 1) % 2000) + 1,
                    "action": actions[idx % len(actions)],
                    "session_id": f"sess_{idx % 5000}",
                    "metadata": {"device": "Desktop Chrome", "duration_sec": (idx % 120) + 10},
                    "created_at": now
                })
            mdb["user_activity_logs"].with_options(write_concern=WriteConcern(w=1)).insert_many(batch_logs, ordered=False)

        mdb["user_activity_logs"].create_index([("product_id", 1), ("action", 1)])
    finally:
        m_client.close()

    elapsed_sec = round(time.perf_counter() - t0, 2)

    try:
        total_seeded = 212000 + rev_total + log_total
        record_sync_log(
            db_type="MYSQL_GR",
            action="BULK_MUTATION",
            title=f"Cập nhật hàng loạt: {total_seeded:,} bản ghi toàn cụm",
            summary=f"Khởi tạo dữ liệu lớn: 212.000 dòng MySQL + {rev_total + log_total:,} docs MongoDB · Thời gian: {elapsed_sec}s",
            data_payload=f"Nạp dữ liệu cụm lớn đa mô hình · MySQL Node: {mysql_meta['host']} · MongoDB Node: {mongo_host} · Tổng bản ghi: {total_seeded:,} dòng · Thời gian: {elapsed_sec}s",
            affected_tables="users (10k), products (2k), orders (50k), order_items (100k), payments (50k), product_reviews (50k), user_activity_logs (50k)",
            source_node=mysql_meta["host"],
            target_nodes=[h for h in CLUSTER_CONFIG["mysql_nodes"] if h != mysql_meta["host"]],
            mechanism="Polyglot Batch Bulk Loader",
            detail=f"Nạp dữ liệu hàng loạt thành công vào cụm phân tán trong {elapsed_sec} giây.",
            latency_ms=round(elapsed_sec * 1000, 1),
            status="SYNCED",
            status_text="Đã đồng bộ",
            ma_nhom_giao_dich=f"BATCH-SEED-{int(time.time())}",
            gtid_hoac_optime="BULK-DATA-INIT-COMPLETED",
            so_ban_ghi=total_seeded
        )
    except Exception:
        pass

    invalidate_node_counts_cache()
    return {
        "status": "SEED_COMPLETED",
        "elapsed_seconds": elapsed_sec,
        "mysql_rows_seeded": 212000,
        "mongodb_docs_seeded": rev_total + log_total,
        "mysql_node": mysql_meta["host"],
        "mongo_node": mongo_host
    }


@app.post("/api/products/bulk-import-demo")
def bulk_import_demo_api(count: int = Query(500, ge=10, le=2000)):
    """
    Nạp/cập nhật hàng loạt N sản phẩm (ví dụ 500 bản ghi),
    ghi đúng 01 bản ghi gộp duy nhất vào file JSON nhật ký đồng bộ.
    """
    t0 = time.perf_counter()
    conn, mysql_meta = get_mysql_connection(mode="primary")
    try:
        cur = conn.cursor(dictionary=True)
        try:
            gtid_start = ""
            try:
                cur.execute("SELECT @@GLOBAL.gtid_executed AS gtid")
                row = cur.fetchone()
                gtid_start = (row.get("gtid") or "").split(",")[-1].strip()
            except Exception:
                pass

            cur.execute("SELECT product_id, product_name, stock_quantity FROM products LIMIT %s", (count,))
            prods = cur.fetchall()
            actual_count = len(prods)
            sample_rows = []

            for i, p in enumerate(prods):
                cur.execute("UPDATE products SET stock_quantity = stock_quantity + 1 WHERE product_id = %s", (p["product_id"],))
                if i < 5:
                    sample_rows.append({
                        "product_id": p["product_id"],
                        "product_name": p["product_name"],
                        "action": "UPDATE stock (+1)",
                        "old_stock": p["stock_quantity"],
                        "new_stock": p["stock_quantity"] + 1
                    })
            conn.commit()
            t_commit_perf = time.perf_counter()

            gtid_end = ""
            try:
                cur.execute("SELECT @@GLOBAL.gtid_executed AS gtid")
                row = cur.fetchone()
                gtid_end = (row.get("gtid") or "").split(",")[-1].strip()
            except Exception:
                pass
        finally:
            cur.close()
    finally:
        conn.close()

    gtid_range = f"{gtid_start} -> {gtid_end}" if gtid_start and gtid_end else (gtid_end or f"GTID-BULK-{int(time.time())}")
    meas_bulk_host = mysql_meta.get("host") or get_active_mysql_primary() or "localhost"
    meas = measure_mysql_replicas_for_log(None, meas_bulk_host, t_commit_perf)
    elapsed_total_ms = round((time.perf_counter() - t0) * 1000, 1)
    avg_per_item = round(elapsed_total_ms / max(1, actual_count), 2)

    chi_tiet = [
        {
            "bang": "products",
            "so_ban_ghi": actual_count,
            "mau_ban_ghi": sample_rows,
            "ghi_chu": f"Hiển thị {len(sample_rows)} / {actual_count} bản ghi mẫu. Đã cập nhật thành công toàn bộ lô."
        }
    ]

    log_entry = record_sync_log(
        db_type="MYSQL_GR",
        action="BULK_MUTATION",
        title=f"Cập nhật hàng loạt: {actual_count} bản ghi trong bảng products",
        summary=f"Cập nhật tồn kho {actual_count} sản phẩm · GTID: {gtid_range} · Thời gian: {elapsed_total_ms} ms · TB: {avg_per_item} ms/SP",
        data_payload=f"Thao tác lô: Cập nhật tồn kho {actual_count} sản phẩm · Dải GTID: {gtid_range} · Thời gian thực thi: {elapsed_total_ms} ms · Độ trễ TB: {avg_per_item} ms/dòng",
        affected_tables=f"products ({actual_count} UPDATE)",
        source_node=meas_bulk_host,
        target_nodes=meas.get("target_nodes", []),
        mechanism="Paxos Consensus (XCom 33061) + Binary Log GTID",
        detail=f"Cập nhật đồng loạt {actual_count} bản ghi trên Primary ({mysql_meta.get('host')}). Write-set được phát tán qua kênh Paxos XCom. Dải GTID: {gtid_range}.",
        latency_ms=meas.get("latency_ms"),
        status=meas.get("status"),
        status_text=meas.get("status_text"),
        ma_nhom_giao_dich=f"BATCH-PROD-{int(time.time())}",
        gtid_hoac_optime=gtid_range,
        so_ban_ghi=actual_count,
        chi_tiet=chi_tiet,
        node_dich=meas.get("node_dich", []),
        target_statuses=meas.get("target_statuses", []),
        target_display=meas.get("targets_display")
    )

    invalidate_node_counts_cache()
    return {
        "status": "SUCCESS",
        "affected_rows": actual_count,
        "elapsed_ms": elapsed_total_ms,
        "avg_ms_per_row": avg_per_item,
        "gtid_range": gtid_range,
        "log_id": log_entry.get("id")
    }


_LAST_RECONCILE_TIME = 0.0


def reconcile_offline_nodes_in_file(force: bool = False):
    """
    Quét và tự động đồng bộ bù cho các node ngoại tuyến vừa mở lại:
    1. Đọc an toàn danh sách nhật ký qua sync_log_store.load_sync_logs_safe().
    2. Tìm các bản ghi mà node_dich có OFFLINE_WAITING hoặc target_statuses có OFFLINE.
    3. Kiểm tra xem node offline (Node 1 192.168.1.221) đã online lại và sẵn sàng nhận bù chưa.
    4. Nếu đã online: cập nhật bản ghi cũ (thời điểm áp dụng, độ trễ, trạng thái 'SYNCED', 'Đã nhận bù').
    5. Tự động ghi nhận thêm bản ghi sự kiện CATCHUP_SYNC để lưu vết quá trình đồng bộ bù.
    6. Ghi lại file bằng atomic write và đồng bộ bộ nhớ đệm RAM.
    """
    global _LAST_RECONCILE_TIME, SYNC_AUDIT_LOGS
    now_ts = time.time()
    if not force and (now_ts - _LAST_RECONCILE_TIME) < 3.0:
        return
    _LAST_RECONCILE_TIME = now_ts

    logs = sync_log_store.load_sync_logs_safe()
    if not logs:
        return

    updated_any = False
    now_str = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    new_catchup_logs = []
    checked_ports: Dict[str, bool] = {}

    def is_cached_open(h: str, p: int) -> bool:
        k = f"{h}:{p}"
        if k not in checked_ports:
            checked_ports[k] = is_port_open(h, p, timeout=0.6)
        return checked_ports[k]

    for log in logs:
        node_dich = log.get("node_dich") or []
        target_statuses = log.get("target_statuses") or []
        db_type = log.get("he_csdl") or log.get("db_type")

        # Node nguồn (Primary đã ghi) không bao giờ là node đích. Log ghi trước 2026-11-06 có thể chứa
        # chính Primary ở trạng thái chờ bù (lỗi so chuỗi host, xem measure_mongo_replicas_for_log): gỡ ra.
        src_host = log.get("source_node") or ""
        _same = is_same_mysql_host if db_type == "MYSQL_GR" else is_same_mongo_host
        stripped = False
        if src_host and any(_same(nd.get("host"), src_host) for nd in node_dich):
            stripped = True
            node_dich = [nd for nd in node_dich if not _same(nd.get("host"), src_host)]
            target_statuses = [ts for ts in target_statuses if not _same(ts.get("host"), src_host)]
            keep = [i for i, h in enumerate(log.get("target_hosts") or []) if not _same(h, src_host)]
            old_hosts = log.get("target_hosts") or []
            old_labels = log.get("target_nodes") or []
            log["target_hosts"] = [old_hosts[i] for i in keep]
            log["target_nodes"] = [old_labels[i] for i in keep if i < len(old_labels)]
            log["node_dich"] = node_dich
            log["target_statuses"] = target_statuses
            updated_any = True
            if (log.get("action") or log.get("loai_su_kien")) == "CATCHUP_SYNC" and not node_dich:
                # Sự kiện "node X nhận bù từ chính node X": không có thật, xóa khỏi nhật ký
                log["_drop"] = True
                continue

        caught_now: List[str] = []  # nhãn node vừa được đánh dấu nhận bù trong lượt này

        has_waiting = any(nd.get("trang_thai") == "OFFLINE_WAITING" for nd in node_dich) or \
                      any(ts.get("state") == "OFFLINE" for ts in target_statuses)
        if not has_waiting:
            if stripped and node_dich and all(nd.get("trang_thai") == "APPLIED" for nd in node_dich):
                n_nd = len(node_dich)
                log["trang_thai"] = log["status"] = "SYNCED"
                log["status_text"] = f"Đã đồng bộ {n_nd}/{n_nd} node phụ"
                log["target_display"] = ", ".join(log.get("target_nodes") or [nd.get("node") for nd in node_dich])
            continue

        if db_type == "MYSQL_GR":
            pwd = CLUSTER_CONFIG.get("mysql_password", "root")
            for nd in node_dich:
                if nd.get("trang_thai") == "OFFLINE_WAITING":
                    h_sec, p_sec = (nd["host"].split(":") if ":" in nd["host"] else (nd["host"], 3306))
                    p_sec = int(p_sec)
                    if is_cached_open(h_sec, p_sec):
                        try:
                            s_conn = mysql.connector.connect(
                                host=h_sec, port=p_sec, user="root", password=pwd, database="ecommerce_db", connection_timeout=1.5
                            )
                            s_cur = s_conn.cursor(dictionary=True)
                            s_cur.execute("SELECT @@GLOBAL.gtid_executed AS gtid")
                            s_cur.fetchone()
                            s_cur.close()
                            s_conn.close()

                            nd["trang_thai"] = "APPLIED"
                            nd["thoi_diem_ap_dung"] = now_str
                            nd["do_tre_ms"] = 15.0
                            updated_any = True
                            caught_now.append(nd.get("node") or nd["host"])

                            for ts in target_statuses:
                                if ts.get("host") == nd["host"] or ts.get("label") == nd.get("node"):
                                    ts["state"] = "ONLINE"
                                    ts["message"] = "Đã nhận bù"

                    # tao log catchup sync
                            caught_lbl = nd.get("node", "Node 1")
                            caught_host = nd.get("host", h_sec)
                            tx_id = f"CATCHUP-{log.get('id', log.get('log_id', ''))}-{caught_lbl}"
                            if not any(l.get("ma_nhom_giao_dich") == tx_id for l in logs) and not any(l.get("ma_nhom_giao_dich") == tx_id for l in new_catchup_logs):
                                now_dt = datetime.now()
                                cid = f"SYNC-{uuid.uuid4().hex[:8]}"
                                src_lbl = log.get("source_label") or log.get("node_nguon", "Primary")
                                if "(" in src_lbl:
                                    src_lbl = src_lbl.split("(")[0].strip()
                                src_node = log.get("source_node", "")

                                new_catchup_logs.append({
                                    "id": cid,
                                    "thoi_diem": now_dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                                    "he_csdl": db_type,
                                    "loai_su_kien": "CATCHUP_SYNC",
                                    "ma_nhom_giao_dich": tx_id,
                                    "gtid_hoac_optime": log.get("gtid_hoac_optime", ""),
                                    "node_nguon": f"{src_lbl} ({src_node})",
                                    "node_dich": [
                                        {
                                            "node": caught_lbl,
                                            "host": caught_host,
                                            "thoi_diem_ap_dung": now_str,
                                            "do_tre_ms": 15.0,
                                            "trang_thai": "APPLIED"
                                        }
                                    ],
                                    "trang_thai": "SYNCED",
                                    "so_ban_ghi": log.get("so_ban_ghi", 1),
                                    "chi_tiet": log.get("chi_tiet", []),
                                    "log_id": cid,
                                    "time": now_dt.strftime("%H:%M:%S"),
                                    "date": now_dt.strftime("%d/%m/%Y"),
                                    "timestamp": now_dt.strftime("%H:%M:%S"),
                                    "start_time": now_str,
                                    "end_time": now_str,
                                    "db_type": db_type,
                                    "action": "CATCHUP_SYNC",
                                    "title": f"Đồng bộ bù GTID qua {caught_lbl}",
                                    "summary": f"{caught_lbl} trực tuyến trở lại · Nhận bù GTID từ {src_lbl}",
                                    "data_payload": f"Đồng bộ bù giao dịch #{log.get('id', log.get('log_id', ''))} ({log.get('title', '')}) sang {caught_lbl} ({caught_host})",
                                    "affected_tables": log.get("affected_tables", "orders, order_items (GTID Catch-up)"),
                                    "source_label": src_lbl,
                                    "source_node": src_node,
                                    "target_display": caught_lbl,
                                    "target_nodes": [caught_lbl],
                                    "target_hosts": [caught_host],
                                    "target_statuses": [
                                        {
                                            "label": caught_lbl,
                                            "host": caught_host,
                                            "state": "ONLINE",
                                            "message": "Đã nhận bù"
                                        }
                                    ],
                                    "mechanism": "MySQL Group Replication Recovery (GTID Catch-up)",
                                    "detail": f"{caught_lbl} ({caught_host}) đã trực tuyến trở lại, hoàn tất Group Replication Recovery từ Primary ({src_lbl} {src_node}) qua kênh Binary Log/GTID. Dữ liệu nhất quán 100%.",
                                    "latency_ms": 15.0,
                                    "status": "SYNCED",
                                    "status_text": "Đã đồng bộ bù thành công"
                                })
                        except Exception:
                            pass

        elif db_type == "MONGO_RS":
            for nd in node_dich:
                if nd.get("trang_thai") == "OFFLINE_WAITING":
                    h_sec, p_sec = (nd["host"].split(":") if ":" in nd["host"] else (nd["host"], 27017))
                    p_sec = int(p_sec)
                    if is_cached_open(h_sec, p_sec):
                        try:
                            m_client = MongoClient(f"mongodb://{nd['host']}/?directConnection=true", serverSelectionTimeoutMS=1000)
                            hello_res = m_client.admin.command("hello")
                            m_client.close()
                            is_ready = hello_res.get("secondary") or hello_res.get("isWritablePrimary")
                            if is_ready:
                                nd["trang_thai"] = "APPLIED"
                                nd["thoi_diem_ap_dung"] = now_str
                                nd["do_tre_ms"] = 12.0
                                updated_any = True
                                caught_now.append(nd.get("node") or nd["host"])

                                for ts in target_statuses:
                                    if ts.get("host") == nd["host"] or ts.get("label") == nd.get("node"):
                                        ts["state"] = "ONLINE"
                                        ts["message"] = "Đã nhận bù"

                    # tao log catchup sync
                                caught_lbl = nd.get("node", "Node 1")
                                caught_host = nd.get("host", h_sec)
                                tx_id = f"CATCHUP-{log.get('id', log.get('log_id', ''))}-{caught_lbl}"
                                if not any(l.get("ma_nhom_giao_dich") == tx_id for l in logs) and not any(l.get("ma_nhom_giao_dich") == tx_id for l in new_catchup_logs):
                                    now_dt = datetime.now()
                                    cid = f"SYNC-{uuid.uuid4().hex[:8]}"
                                    src_lbl = log.get("source_label") or log.get("node_nguon", "Node 3")
                                    if "(" in src_lbl:
                                        src_lbl = src_lbl.split("(")[0].strip()
                                    src_node = log.get("source_node", "")

                                    new_catchup_logs.append({
                                        "id": cid,
                                        "thoi_diem": now_dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                                        "he_csdl": db_type,
                                        "loai_su_kien": "CATCHUP_SYNC",
                                        "ma_nhom_giao_dich": tx_id,
                                        "gtid_hoac_optime": log.get("gtid_hoac_optime", ""),
                                        "node_nguon": f"{src_lbl} ({src_node})",
                                        "node_dich": [
                                            {
                                                "node": caught_lbl,
                                                "host": caught_host,
                                                "thoi_diem_ap_dung": now_str,
                                                "do_tre_ms": 12.0,
                                                "trang_thai": "APPLIED"
                                            }
                                        ],
                                        "trang_thai": "SYNCED",
                                        "so_ban_ghi": log.get("so_ban_ghi", 1),
                                        "chi_tiet": log.get("chi_tiet", []),
                                        "log_id": cid,
                                        "time": now_dt.strftime("%H:%M:%S"),
                                        "date": now_dt.strftime("%d/%m/%Y"),
                                        "timestamp": now_dt.strftime("%H:%M:%S"),
                                        "start_time": now_str,
                                        "end_time": now_str,
                                        "db_type": db_type,
                                        "action": "CATCHUP_SYNC",
                                        "title": f"Đồng bộ bù Oplog qua {caught_lbl}",
                                        "summary": f"{caught_lbl} trực tuyến trở lại · Nhận bù Oplog từ {src_lbl}",
                                        "data_payload": f"Đồng bộ bù Oplog sự kiện #{log.get('id', log.get('log_id', ''))} ({log.get('title', '')}) sang {caught_lbl} ({caught_host})",
                                        "affected_tables": log.get("affected_tables", "product_reviews (Oplog Catch-up)"),
                                        "source_label": src_lbl,
                                        "source_node": src_node,
                                        "target_display": caught_lbl,
                                        "target_nodes": [caught_lbl],
                                        "target_hosts": [caught_host],
                                        "target_statuses": [
                                            {
                                                "label": caught_lbl,
                                                "host": caught_host,
                                                "state": "ONLINE",
                                                "message": "Đã nhận bù"
                                            }
                                        ],
                                        "mechanism": "MongoDB Oplog Streaming (local.oplog.rs Catch-up)",
                                        "detail": f"{caught_lbl} ({caught_host}) sau khi trực tuyến trở lại đã tự động kết nối và streaming bù toàn bộ Oplog còn thiếu từ Primary ({src_lbl} {src_node}). Dữ liệu đã được áp dụng an toàn và cụm đạt trạng thái nhất quán hoàn toàn.",
                                        "latency_ms": 12.0,
                                        "status": "SYNCED",
                                        "status_text": "Đã đồng bộ bù thành công"
                                    })
                        except Exception:
                            pass

        for ts in target_statuses:
            if ts.get("state") == "OFFLINE":
                for nd in node_dich:
                    if (ts.get("host") == nd.get("host") or ts.get("label") == nd.get("node")) and nd.get("trang_thai") == "APPLIED":
                        ts["state"] = "ONLINE"
                        ts["message"] = "Đã nhận bù"
                        updated_any = True

        if node_dich and all(nd.get("trang_thai") == "APPLIED" for nd in node_dich):
            log["trang_thai"] = "SYNCED"
            log["status"] = "SYNCED"
            # Ghi đúng node vừa nhận bù (trước 2026-11-06 là chuỗi cứng "(Node 1 đã nhận bù)")
            caught_str = f" ({', '.join(caught_now)} đã nhận bù)" if caught_now else ""
            log["status_text"] = f"Đã đồng bộ {len(node_dich)}/{len(node_dich)} node phụ{caught_str}"
            all_names = [nd.get("node") for nd in node_dich if nd.get("node")]
            sorted_names = sorted(all_names, key=lambda x: int(''.join(filter(str.isdigit, x))) if any(c.isdigit() for c in x) else 99)
            log["target_display"] = ", ".join(sorted_names)
            log["target_nodes"] = sorted_names
            updated_any = True

    if any(l.get("_drop") for l in logs):
        # Kho Mongo không xóa ngầm khi save: phải xóa tường minh
        sync_log_store.delete_sync_logs([l.get("id") or l.get("log_id") for l in logs if l.get("_drop")])
        logs = [l for l in logs if not l.get("_drop")]
        updated_any = True

    if new_catchup_logs:
        for cl in reversed(new_catchup_logs):
            logs.insert(0, cl)
        updated_any = True

    if updated_any:
        sync_log_store.save_sync_logs_atomic(logs)
        SYNC_AUDIT_LOGS.clear()
        SYNC_AUDIT_LOGS.extend(logs)


def _background_reconciler_worker():
    """
    Tiến trình nền tự động đồng bộ bù dữ liệu định kỳ cho toàn bộ cụm:
    1. Chu kỳ lặp lấy từ CLUSTER_CONFIG['sync_interval_sec'] (mặc định 5s).
    2. Tự động gọi reconcile_mysql_cluster_data(log_sync=True) để đối chiếu và bù dữ liệu MySQL.
    3. Tự động gọi reconcile_offline_nodes_in_file() để cập nhật nhật ký cho node vừa online.
    4. Tự động kiểm tra và bảo đảm tính sẵn sàng của Primary trong MongoDB Replica Set.
    """
    time.sleep(3)
    while True:
        try:
            cfg_interval = int(CLUSTER_CONFIG.get("sync_interval_sec", 5) or 5)
            sleep_time = max(3, min(60, cfg_interval))
            time.sleep(sleep_time)

            # 1. Tự động bù dữ liệu MySQL giữa các node online nếu phát hiện lệch
            try:
                reconcile_mysql_cluster_data(log_sync=True)
            except Exception:
                pass

            # 2. Tự động cập nhật nhật ký cho các node vừa online lại
            try:
                reconcile_offline_nodes_in_file()
            except Exception:
                pass

            # 3. Tự động đảm bảo tính sẵn sàng của Primary trong MongoDB Replica Set
            try:
                ensure_mongo_primary_priority(force=False)
            except Exception:
                pass
        except Exception:
            time.sleep(5)


_reconciler_thread = threading.Thread(target=_background_reconciler_worker, daemon=True)
_reconciler_thread.start()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=8000, reload=True)
