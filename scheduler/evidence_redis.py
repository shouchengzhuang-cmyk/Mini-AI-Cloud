"""Opt-in, best-effort Redis transport for committed scheduling evidence."""

import logging
from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from typing import cast

from redis import Redis
from redis.backoff import NoBackoff
from redis.retry import Retry

_LOG = logging.getLogger(__name__)
_PREFIX = "mini:observatory:{decisions-v1}:"
_INDEX = _PREFIX + "index"
_MAX_BYTES = 128 * 1024
_BATCH = 16

# Each record is immutable. Capture time, not retry/arrival order, controls
# retention. Never derive the key to delete from untrusted task text.
_PUT = """
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local ttl = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local prefix = ARGV[3]
local index = KEYS[1]
redis.call('ZREMRANGEBYSCORE', index, '-inf', now - ttl)
for i = 4, #ARGV, 3 do
    local key = ARGV[i]
    local captured = math.min(now, tonumber(ARGV[i+1]))
    local expires = captured + ttl
    if expires > now and redis.call('SET', prefix .. key, ARGV[i+2], 'NX', 'PXAT', expires) then
        redis.call('ZADD', index, captured, key)
    end
end
local excess = redis.call('ZCARD', index) - capacity
if excess > 0 then
    for _, key in ipairs(redis.call('ZRANGE', index, 0, excess - 1)) do
        if string.match(key, '^%x+$') then redis.call('DEL', prefix .. key) end
    end
    redis.call('ZREMRANGEBYRANK', index, 0, excess - 1)
end
redis.call('PEXPIRE', index, ttl)
"""


class RedisEvidence:
    """Single bounded writer per scheduler. API reads run in a caller-owned thread."""

    def __init__(self, url: str, capacity: int, ttl_seconds: int) -> None:
        self._redis = Redis.from_url(
            url,
            socket_timeout=0.35,
            socket_connect_timeout=0.35,
            retry=Retry(NoBackoff(), 0),
            max_connections=8,
        )
        self._capacity = capacity
        self._ttl = ttl_seconds * 1000
        self._queue: Queue[tuple[str, int, bytes]] = Queue(maxsize=min(capacity, 128))
        self._closed = Event()
        self._start = Lock()
        self._writer: Thread | None = None

    def put(self, key: str, captured_ms: int, payload: bytes) -> None:
        if len(payload) > _MAX_BYTES:
            raise ValueError("oversized evidence record")
        with self._start:
            if self._closed.is_set():
                return
            if self._writer is None:
                writer = Thread(target=self._run, name="mini-evidence", daemon=True)
                writer.start()
                self._writer = writer
            try:
                self._queue.put_nowait((key, captured_ms, payload))
            except Full:
                _LOG.warning("decision evidence queue full; snapshot dropped")

    def _run(self) -> None:
        while not self._closed.is_set() or not self._queue.empty():
            try:
                first = self._queue.get(timeout=0.1)
            except Empty:
                continue
            batch = [first]
            while len(batch) < _BATCH:
                try:
                    batch.append(self._queue.get_nowait())
                except Empty:
                    break
            args = [item for row in batch for item in row]
            for attempt in range(2):
                try:
                    self._redis.execute_command(
                        "EVAL", _PUT, 1, _INDEX, self._ttl, self._capacity, _PREFIX, *args
                    )
                    break
                except Exception:
                    if attempt or self._closed.wait(0.1):
                        _LOG.warning("decision evidence batch dropped; Redis unavailable")
                        break

    def read(self, keys: set[str]) -> dict[str, bytes]:
        if not keys:
            return {}
        ordered = sorted(keys)
        values = cast(list[bytes | None], self._redis.mget([_PREFIX + k for k in ordered]))
        return {
            k: v
            for k, v in zip(ordered, values, strict=True)
            if v is not None and len(v) <= _MAX_BYTES
        }

    def close(self) -> None:
        with self._start:
            self._closed.set()
        if self._writer:
            self._writer.join(timeout=2)
        self._redis.close()
