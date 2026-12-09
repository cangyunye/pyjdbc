"""pyjdbc 会话层：一个 Session 对应一个逻辑 JDBC 连接（conn id）。

镜像 owljdbc client.go 的 Session/QueryStream：
- 会话内语句串行执行（_serial 锁）
- 控制请求经 pending 表路由响应；查询建立 QueryStream 接 ROW_BATCH 流
- 失败快速传播：表头发出后中途失败以 END(ok=false) 收尾，错误在迭代处抛出
"""
import os
import threading
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from . import proto
from .exceptions import DatabaseError, InterfaceError


def _resolve_java_exe(path: str) -> str:
    """归一化 java_exe：空值留给 PATH；传 JAVA_HOME 目录时补 bin/java[.exe]。

    字段语义是可执行文件路径（sidecar 直接 spawn），把目录误传进来会在
    Windows 上得到 WinError 5；这里对 JAVA_HOME 布局做一次宽容解析。
    """
    if not path:
        return ""
    if os.path.isdir(path):
        exe = "java.exe" if os.name == "nt" else "java"
        candidate = os.path.join(path, "bin", exe)
        if os.path.isfile(candidate):
            return candidate
        raise InterfaceError(
            f"java_exe {path!r} is a directory but {candidate!r} not found; "
            "pass the java executable path (or a valid JAVA_HOME directory)")
    return path


@dataclass
class JdbcConfig:
    """一个 JDBC agent 连接的描述（对应 owljdbc.Config）。"""
    driver_class: str
    url: str
    user: str = ""
    password: str = ""
    family: str = "mysql"            # mysql | oracle | postgres
    classpath: List[str] = field(default_factory=list)
    java_exe: str = ""               # java 可执行文件完整路径，空则用 PATH 里的 java
    agent_jar: str = "owl-agent.jar"
    # 测试/注入缝：直接指定 sidecar 启动命令（如 python fake_agent.py），None 走默认 java 命令
    spawn_command: Optional[List[str]] = None

    def __post_init__(self) -> None:
        # 传 JAVA_HOME 目录也能用；归一化后 profile_key 对两种写法一致
        self.java_exe = _resolve_java_exe(self.java_exe)

    def profile_key(self) -> Tuple:
        """进程复用指纹：同 profile 的连接共享一个 JVM（不含注入缝字段）。"""
        return (self.java_exe, self.agent_jar, tuple(self.classpath))


class _RowsQueue:
    """无界行队列；close 后 push 丢弃，pop 返回 EOF 哨兵。"""

    class _Eof:
        def __repr__(self):
            return "<EOF>"

    EOF = _Eof()

    def __init__(self):
        self._items: List[Any] = []
        self._closed = False
        self._cv = threading.Condition()

    def push(self, item) -> None:
        with self._cv:
            if self._closed:
                return
            self._items.append(item)
            self._cv.notify()

    def close(self) -> None:
        with self._cv:
            self._closed = True
            self._cv.notify_all()

    def pop(self):
        with self._cv:
            while not self._items and not self._closed:
                self._cv.wait()
            if self._items:
                return self._items.pop(0)
            return _RowsQueue.EOF


class _Mailbox:
    """单值信箱：put/push 一个结果（dict 或 Exception），take 阻塞取（可带超时）。
    push 别名让 _abort 的中止路径与行队列共用同一接口。"""

    def __init__(self):
        self._cv = threading.Condition()
        self._item = None
        self._set = False

    def put(self, item) -> None:
        with self._cv:
            if not self._set:
                self._item = item
                self._set = True
            self._cv.notify_all()

    push = put

    def take(self, timeout: Optional[float] = None):
        with self._cv:
            if not self._cv.wait_for(lambda: self._set, timeout):
                raise TimeoutError("response timeout")
            return self._item


class QueryStream:
    """查询结果流，可迭代取行；中途失败在迭代处抛错而非静默 EOF。"""

    def __init__(self, sess: "Session", rid: int, cols: List[dict]):
        self.session = sess
        self.id = rid
        self.cols = cols
        self.rows_affected = -1  # 流结束(END)后回填总行数
        self._q = _RowsQueue()
        self._err: Optional[Exception] = None

    @property
    def row_count(self) -> int:
        return self.rows_affected
        self._q = _RowsQueue()
        self._err: Optional[Exception] = None

    def _push(self, row: List[Any]) -> None:
        self._q.push(row)

    def _finish(self, err: Optional[Exception], rows: int = -1) -> None:
        if err is not None:
            self._err = err
        if rows >= 0:
            self.rows_affected = rows
        self._q.close()

    def _abort(self, err: Exception) -> None:
        self._finish(err)

    def __iter__(self):
        return self

    def __next__(self) -> List[Any]:
        row = self._q.pop()
        if row is _RowsQueue.EOF:
            if self._err is not None:
                raise self._err
            raise StopIteration
        return row

    def close(self) -> None:
        """放弃当前流；滞留的 ROW_BATCH 会被队列丢弃，不会卡死读线程。"""
        self._finish(InterfaceError("stream abandoned"))


class Session:
    """一个逻辑 JDBC 连接。语句串行执行；由 AgentProc 创建。"""

    def __init__(self, proc: "AgentProc", conn_id: int, family: str):
        self.proc = proc
        self.conn_id = conn_id
        self.family = family
        self._serial = threading.Lock()
        self._next_id = 1
        self._pending: Dict[int, _RowsQueue] = {}
        self._pending_cv = threading.Condition()
        self._cur_stream: Optional[QueryStream] = None

    # ------------------------------------------------------------------ 内部机制
    def _next_req_id(self) -> int:
        with self._pending_cv:
            rid = self._next_id
            self._next_id += 1
            return rid

    def _roundtrip(self, rid: int, header: dict, args: List[Any]) -> dict:
        """注册信箱 → 写请求 → 等响应。信箱必须先于写请求注册，否则响应
        可能在注册前到达而被丢弃，导致永久阻塞。"""
        box = _Mailbox()
        with self._pending_cv:
            self._pending[rid] = box
        try:
            self.proc.write_request(proto.encode_request(header, args))
            item = box.take()
        finally:
            with self._pending_cv:
                self._pending.pop(rid, None)
        if isinstance(item, Exception):
            raise item
        return item

    def _dispatch_response(self, resp: dict) -> None:
        with self._pending_cv:
            q = self._pending.get(resp.get("id"))
        if q is not None:
            q.push(resp)

    def _dispatch_rows(self, rid: int, rows: List[List[Any]]) -> None:
        qs = self._cur_stream
        if qs is not None and qs.id == rid:
            for r in rows:
                qs._push(r)

    def _dispatch_end(self, resp: dict) -> None:
        qs = self._cur_stream
        if qs is None or qs.id != resp.get("id"):
            return
        self._cur_stream = None
        err = None if resp.get("ok") else DatabaseError(resp.get("error", "query failed"))
        qs._finish(err, int(resp.get("rows", 0) or 0))

    def _abort(self, err: Exception) -> None:
        """进程死亡/协议损坏：所有等待者立即报错。"""
        with self._pending_cv:
            pending = list(self._pending.values())
            self._pending.clear()
        for q in pending:
            q.push(err)
        qs = self._cur_stream
        if qs is not None:
            self._cur_stream = None
            qs._abort(err)

    # ------------------------------------------------------------------ 公共接口
    def _request(self, op: str, sql: Optional[str] = None, args: Optional[List[Any]] = None) -> dict:
        header = {"conn": self.conn_id, "op": op, "family": self.family}
        if sql is not None:
            header["sql"] = sql
        rid = self._next_req_id()
        header["id"] = rid
        return self._roundtrip(rid, header, args or [])

    def exec_op(self, op: str, args: Optional[List[Any]] = None) -> dict:
        """控制类操作（CONNECT/CLOSE/BEGIN/COMMIT/ROLLBACK/PING）。"""
        with self._serial:
            resp = self._request(op, None, args)
        if not resp.get("ok"):
            raise DatabaseError(resp.get("error", f"{op} failed"))
        return resp

    def execute(self, sql: str, args: Optional[List[Any]] = None) -> int:
        """执行 DML/DDL，返回受影响行数。占位符用 JDBC 的 ?。"""
        with self._serial:
            resp = self._request("EXEC", sql, args)
        if not resp.get("ok"):
            raise DatabaseError(resp.get("error", "exec failed"))
        return int(resp.get("affected", 0) or 0)

    def query(self, sql: str, args: Optional[List[Any]] = None) -> QueryStream:
        """执行查询，返回流式结果。占位符用 JDBC 的 ?。"""
        with self._serial:
            rid = self._next_req_id()
            qs = QueryStream(self, rid, cols=[])
            header = {"id": rid, "conn": self.conn_id, "op": "QUERY",
                      "family": self.family, "sql": sql}
            # 先挂流再发请求：ROW_BATCH 在表头响应之前不会到，
            # 但读线程按 cur_stream 路由，必须赶在首个响应前就位
            self._cur_stream = qs
            try:
                resp = self._roundtrip(rid, header, args or [])
            except BaseException:
                self._cur_stream = None
                raise
            if not resp.get("ok"):
                self._cur_stream = None
                raise DatabaseError(resp.get("error", "query failed"))
            qs.cols = resp.get("cols", [])
            return qs
        # 流建立后 _serial 释放，行由读线程继续派发；
        # 同会话下一条语句会在下一次 query/execute 时串行化。

    def cancel(self) -> None:
        """尽力取消当前在执行的语句（best-effort，不等回包）。"""
        header = {"id": 0, "conn": self.conn_id, "op": "CANCEL", "family": self.family}
        try:
            self.proc.write_request(proto.encode_request(header, []))
        except Exception:
            pass

    def close(self) -> None:
        try:
            self.exec_op("CLOSE")
        except Exception:
            pass
        self.proc.remove_session(self.conn_id)
