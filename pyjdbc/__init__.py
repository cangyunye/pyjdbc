"""pyjdbc —— 通过 JVM sidecar（owl-agent）执行 JDBC 的 Python 通道驱动。

把「只有 JDBC 驱动」的数据库（达梦、人大金仓、TimesTen、GoldenDB、
OceanBase Oracle 模式等）伪装成 Python DB-API 2.0 驱动，架构与 owljdbc
（Go 版）共享同一个 owl-agent.jar 与帧协议。

    import pyjdbc
    cfg = pyjdbc.build_config("mysql", pyjdbc.Endpoint(
        host="127.0.0.1", port="3306", user="root", password="x", database="app"),
        jars_dir="jars")
    with pyjdbc.connect(cfg) as conn:
        cur = conn.cursor()
        cur.execute("select 1")
        print(cur.fetchall())
"""
from .agent import AgentManager, JdbcConfig, default_manager
from .catalog import (DBTYPE_TO_PROFILE, PROFILES, Endpoint, Profile,
                      build_config, has_profile, profile_for,
                      resolve_profile_name)
from .dbapi import (Connection, Cursor, apilevel, connect, paramstyle,
                    threadsafety, DatabaseError, DataError, Error,
                    IntegrityError, InterfaceError, InternalError,
                    NotSupportedError, OperationalError, ProgrammingError,
                    Warning)
from .session import QueryStream, Session

__version__ = "0.1.0"

__all__ = [
    "AgentManager", "JdbcConfig", "default_manager",
    "Endpoint", "Profile", "PROFILES", "DBTYPE_TO_PROFILE",
    "build_config", "has_profile", "profile_for", "resolve_profile_name",
    "connect", "apilevel", "paramstyle", "threadsafety",
    "Connection", "Cursor", "QueryStream", "Session",
    "Error", "Warning", "InterfaceError", "DatabaseError",
    "DataError", "OperationalError", "IntegrityError",
    "InternalError", "ProgrammingError", "NotSupportedError",
]
