"""pyjdbc DB-API 2.0 (PEP 249) 封装。

用法：
    import pyjdbc
    cfg = pyjdbc.build_config("mysql", pyjdbc.Endpoint(
        host="127.0.0.1", port="3306", user="root", password="x", database="app"),
        jars_dir="jars")
    conn = pyjdbc.connect(cfg)
    cur = conn.cursor()
    cur.execute("select id, name from t where id = ?", [1])
    print(cur.fetchall())

paramstyle 为 "qmark"（即 JDBC 原生占位符 ?），不经改写直传 sidecar；
Oracle 风格 :N 由 owl-agent 的 BindRewriter 兼容。
"""
import decimal
import json
from typing import Any, List, Optional

from .agent import AgentManager, default_manager
from .agent import JdbcConfig
from .catalog import Endpoint, build_config
from .exceptions import (DatabaseError, DataError, Error, IntegrityError,
                         InterfaceError, InternalError, NotSupportedError,
                         OperationalError, ProgrammingError, Warning)

apilevel = "2.0"
paramstyle = "qmark"
threadsafety = 1  # Session 内语句串行；不同 Session 可并行

_QUERY_KEYWORDS = ("select", "with", "show", "explain", "values", "table", "desc", "describe")


def connect(obj: Any = None, manager: Optional[AgentManager] = None) -> "Connection":
    """建立连接。obj 可为 JdbcConfig / 其 dict / JSON 字符串。"""
    if isinstance(obj, JdbcConfig):
        cfg = obj
    elif isinstance(obj, str):
        cfg = _config_from_mapping(json.loads(obj))
    elif isinstance(obj, dict):
        cfg = _config_from_mapping(obj)
    elif obj is None:
        raise InterfaceError("connect() requires a JdbcConfig")
    else:
        raise InterfaceError(f"unsupported connect argument {type(obj)!r}")
    return Connection(cfg, manager or default_manager())


def _config_from_mapping(data: dict) -> JdbcConfig:
    """dict/JSON 入口兼容旧字段名 java_home（等价 java_exe）。"""
    if "java_home" in data and "java_exe" not in data:
        data = dict(data)
        data["java_exe"] = data.pop("java_home")
    return JdbcConfig(**data)


class Connection:
    def __init__(self, cfg: JdbcConfig, manager: AgentManager):
        self._cfg = cfg
        self._manager = manager
        self._proc = manager.acquire(cfg)
        self._in_txn = False  # sidecar 默认 autoCommit=true，begin() 后才显式开事务
        try:
            self._session = self._proc.new_session(cfg)
        except BaseException:
            self._manager.release(self._proc)
            raise

    def cursor(self) -> "Cursor":
        return Cursor(self)

    def commit(self) -> None:
        if not self._in_txn:
            return  # 无事务时的 commit 是 no-op：openGauss 等驱动在 autoCommit=true 下会拒绝
        self._session.exec_op("COMMIT")
        self._in_txn = False

    def rollback(self) -> None:
        if not self._in_txn:
            return  # 同 commit：无事务不发 op，避免驱动侧报错
        self._session.exec_op("ROLLBACK")
        self._in_txn = False

    def begin(self) -> None:
        self._session.exec_op("BEGIN")
        self._in_txn = True

    def close(self) -> None:
        try:
            self._session.close()
        finally:
            self._manager.release(self._proc)

    @property
    def family(self) -> str:
        return self._cfg.family

    def __enter__(self) -> "Connection":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        try:
            if exc_type is None:
                self.commit()
        finally:
            self.close()


class Cursor:
    def __init__(self, conn: Connection):
        self._conn = conn
        self.description = None
        self.rowcount = -1
        self._stream = None
        self._results: Optional[List[List[Any]]] = None
        self._pos = 0
        self.arraysize = 1

    def execute(self, operation: str, parameters: Optional[List[Any]] = None) -> "Cursor":
        if self._stream is not None:
            self._stream.close()
            self._stream = None
        sql = operation.strip()
        if _looks_like_query(sql):
            stream = self._conn._session.query(operation, parameters)
            self._stream = stream
            self.description = [(c["name"], c["type"], None, None, None, None, None)
                                for c in stream.cols]
            self.rowcount = -1
        else:
            self.rowcount = self._conn._session.execute(operation, parameters)
            self.description = None
        return self

    def executemany(self, operation: str, seq_of_parameters) -> "Cursor":
        for params in seq_of_parameters:
            self.execute(operation, params)
        return self

    def _fetch_rows(self, n: Optional[int]) -> List[List[Any]]:
        if self._stream is None:
            raise ProgrammingError("no result set (did you execute a query?)")
        rows = []
        for row in self._stream:
            rows.append(_convert(row))
            if n is not None and len(rows) >= n:
                break
        else:
            # 自然取尽（非 break）：END 已回填总行数
            if self._stream.rows_affected >= 0:
                self.rowcount = self._stream.rows_affected
        return rows

    def fetchone(self) -> Optional[List[Any]]:
        rows = self._fetch_rows(1)
        return rows[0] if rows else None

    def fetchmany(self, size: Optional[int] = None) -> List[List[Any]]:
        return self._fetch_rows(size or self.arraysize)

    def fetchall(self) -> List[List[Any]]:
        return self._fetch_rows(None)

    def close(self) -> None:
        if self._stream is not None:
            self._stream.close()
            self._stream = None


def _looks_like_query(sql: str) -> bool:
    # 支持 ()/注释前缀的最小实现：剥掉前导空白与括号后看首关键字
    s = sql.lstrip("( \t\r\n")
    for prefix in ("--", "/*"):
        # 简化：注释开头且不含关键字的极少见于查询场景，按首词兜底
        break
    first = s.split(None, 1)[0].lower().rstrip(";") if s else ""
    return first in _QUERY_KEYWORDS


def _convert(row: List[Any]) -> List[Any]:
    """proto 层的 DECIMAL 以 _Decimal(str) 传递，这里转 decimal.Decimal。"""
    from .proto import _Decimal
    return [decimal.Decimal(v) if isinstance(v, _Decimal) else v for v in row]
