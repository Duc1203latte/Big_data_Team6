"""Client ClickHouse (HTTP) và Redis (RESP) tối giản cho speed layer.

Chỉ dùng thư viện chuẩn: chạy được trong image Spark gốc (chưa có clickhouse-connect, redis) lẫn image Gold.
Tài khoản ClickHouse lấy từ biến môi trường CLICKHOUSE_USER, CLICKHOUSE_PASSWORD (spark/submit.sh tự truyền
từ infra/.env, cùng giá trị container clickhouse dùng).
"""

from __future__ import annotations

import json
import os
import socket
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

# Ghi price:last:{master_id} chỉ khi sự kiện MỚI HƠN giá đang lưu của sàn đó.
# KEYS[1] = price:last:{master_id}, ARGV = sàn, giá, event_time ISO UTC ('2026-11-15T17:13:00Z').
# Cùng định dạng ISO nên so sánh chuỗi = so sánh thời gian. Trả 1 nếu đã ghi, 0 nếu giá đang lưu mới hơn.
# Dùng cho cả speed layer (mỗi sự kiện) và daily_stats.seed_redis (mỗi sáng), để bản nạp từ Silver
# không đè giá mới hơn speed layer đã ghi.
HSET_IF_NEWER_LUA = """
local cur = redis.call('HGET', KEYS[1], ARGV[1])
if cur then
  local ts = string.match(cur, '|(.+)$')
  if ts and ts >= ARGV[3] then return 0 end
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2] .. '|' .. ARGV[3])
return 1
"""


def ch_datetime(dt: datetime | None) -> str | None:
    """datetime -> '2026-11-15 00:00:00.000' (UTC) cho cột DateTime64(3, 'UTC') khi ghi JSONEachRow."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


class ClickHouseHTTP:
    """Gọi HTTP interface của ClickHouse bằng urllib."""

    def __init__(self, url: str = "http://clickhouse:8123", database: str = "bigdata",
                 user: str | None = None, password: str | None = None, timeout: float = 30.0):
        self.url = url.rstrip("/") + "/"
        self.database = database
        self.user = user if user is not None else os.environ.get("CLICKHOUSE_USER", "bigdata")
        self.password = password if password is not None else os.environ.get("CLICKHOUSE_PASSWORD", "")
        self.timeout = timeout

    def execute(self, query: str, data: bytes | None = None, settings: dict | None = None) -> str:
        params = urllib.parse.urlencode({"database": self.database, "query": query, **(settings or {})})
        req = urllib.request.Request(f"{self.url}?{params}", data=data, method="POST",
                                     headers={"X-ClickHouse-User": self.user, "X-ClickHouse-Key": self.password})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return resp.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            raise RuntimeError(f"ClickHouse error ({exc.code}): {exc.read().decode('utf-8', 'replace')}") from exc

    def insert_rows(self, table: str, rows: list[dict]) -> int:
        if not rows:
            return 0
        payload = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows).encode("utf-8")
        self.execute(f"INSERT INTO {self.database}.{table} FORMAT JSONEachRow", data=payload)
        return len(rows)

    def query_rows(self, sql: str) -> list[dict]:
        # Mặc định JSON của ClickHouse ghi Int64 thành chuỗi ("21290000"): tắt để nhận số
        out = self.execute(f"{sql} FORMAT JSONEachRow", settings={"output_format_json_quote_64bit_integers": 0})
        return [json.loads(line) for line in out.splitlines() if line.strip()]


class RedisClient:
    """Client Redis tối giản (giao thức RESP qua socket), gửi nhiều lệnh một lần (pipeline)."""

    def __init__(self, host: str = "redis", port: int = 6379, timeout: float = 5.0):
        self.host, self.port, self.timeout = host, port, timeout

    @staticmethod
    def encode(*args) -> bytes:
        parts = [f"*{len(args)}\r\n".encode()]
        for a in args:
            b = a if isinstance(a, bytes) else str(a).encode("utf-8")
            parts.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
        return b"".join(parts)

    def _read(self, f):
        line = f.readline()
        if not line:
            raise ConnectionError("Redis connection closed")
        prefix, payload = line[:1], line[1:-2]
        if prefix == b"+":
            return payload.decode()
        if prefix == b"-":
            return RedisError(payload.decode("utf-8", "replace"))
        if prefix == b":":
            return int(payload)
        if prefix == b"$":
            n = int(payload)
            if n == -1:
                return None
            data = f.read(n + 2)[:-2]
            return data.decode("utf-8", "replace")
        if prefix == b"*":
            n = int(payload)
            return None if n == -1 else [self._read(f) for _ in range(n)]
        raise ConnectionError(f"Unknown Redis reply prefix {prefix!r}")

    def pipeline(self, commands: list[tuple]) -> list:
        """Gửi các lệnh, trả kết quả theo thứ tự. Lệnh lỗi trả về RedisError (không dừng các lệnh khác)."""
        if not commands:
            return []
        with socket.create_connection((self.host, self.port), timeout=self.timeout) as sock:
            sock.sendall(b"".join(self.encode(*c) for c in commands))
            with sock.makefile("rb") as f:
                return [self._read(f) for _ in commands]

    def hgetall_many(self, keys: list[str]) -> dict[str, dict[str, str]]:
        out = {}
        for k, flat in zip(keys, self.pipeline([("HGETALL", k) for k in keys])):
            out[k] = {flat[i]: flat[i + 1] for i in range(0, len(flat), 2)} if isinstance(flat, list) else {}
        return out

    def get_many(self, keys: list[str]) -> dict[str, str | None]:
        if not keys:
            return {}
        return {k: (v if isinstance(v, str) else None)
                for k, v in zip(keys, self.pipeline([("MGET", *keys)])[0])}


class RedisError(Exception):
    pass
