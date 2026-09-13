"""pyjdbc 异常体系（DB-API 2.0 层级）。

通道/协议层错误映射为 InterfaceError，JDBC 侧错误映射为 DatabaseError。
"""


class Warning(Exception):
    pass


class Error(Exception):
    pass


class InterfaceError(Error):
    """通道自身问题：sidecar 进程死亡、协议损坏、连接未建立等。"""


class DatabaseError(Error):
    """JDBC 侧返回的错误（SQL 语法、约束冲突、连接失败等）。"""


class DataError(DatabaseError):
    pass


class OperationalError(DatabaseError):
    pass


class IntegrityError(DatabaseError):
    pass


class InternalError(DatabaseError):
    pass


class ProgrammingError(DatabaseError):
    pass


class NotSupportedError(DatabaseError):
    pass
