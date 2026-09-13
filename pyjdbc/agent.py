"""pyjdbc JVM sidecar 进程管理。

镜像 owljdbc client.go 的 AgentProc 与 manager.go：
- 惰性 spawn：首次连接才启动 `java -cp <agentJar>:<driverJars> owl.agent.Main`
- 启动握手：PING（conn=0）带超时，确认 JVM 就绪
- 读线程：RESPONSE/ROW_BATCH/END 按 conn 路由；stdout EOF → 所有会话立即报错
- AgentManager：1 个 classpath profile = 1 个 JVM，多连接复用，引用计数归零回收
"""
import atexit
import os
import subprocess
import sys
import threading
from typing import Dict, Optional, Tuple

from . import proto
from .exceptions import InterfaceError
from .session import JdbcConfig, Session

STARTUP_TIMEOUT = 30.0


class AgentProc:
    """一个 JVM sidecar 进程及其帧读写循环。"""

    def __init__(self, cfg: JdbcConfig):
        self.cfg = cfg
        if cfg.spawn_command:
            cmd = list(cfg.spawn_command)
        else:
            java = cfg.java_home or "java"
            cp = cfg.agent_jar
            for j in cfg.classpath:
                cp += os.pathsep + j
            cmd = [java, "-cp", cp, "owl.agent.Main"]
        try:
            self._proc = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
        except OSError as e:
            raise InterfaceError(f"cannot spawn sidecar ({cmd[0]}): {e}") from e
        self._write_lock = threading.Lock()
        self._sessions: Dict[int, Session] = {}
        self._sessions_cv = threading.Condition()
        self._next_conn = 1
        self._closed = threading.Event()
        self._reader = threading.Thread(target=self._read_loop, daemon=True,
                                        name="pyjdbc-reader")
        self._logger = threading.Thread(target=self._log_loop, daemon=True,
                                        name="pyjdbc-logger")
        self._reader.start()
        self._logger.start()
        self._handshake()

    # ------------------------------------------------------------------ 启动
    def _handshake(self) -> None:
        """PING 握手（conn=0 允许无连接）：确认 JVM 就绪，隐式确认协议版本。
        probe 必须登记进路由表（conn=0），否则 PING 响应无人接收只能等超时。"""
        from .session import _Mailbox
        box = _Mailbox()
        probe = Session(self, 0, family="")
        with self._sessions_cv:
            self._sessions[0] = probe
            probe._pending[1] = box
        header = {"id": 1, "conn": 0, "op": "PING", "family": ""}
        try:
            self.write_request(proto.encode_request(header, []))
            resp = box.take(timeout=STARTUP_TIMEOUT)
        except TimeoutError:
            self.kill()
            raise InterfaceError("JVM sidecar startup timeout (PING no reply)")
        except Exception:
            self.kill()
            raise
        finally:
            with self._sessions_cv:
                self._sessions.pop(0, None)
                with probe._pending_cv:
                    probe._pending.pop(1, None)
        if not resp.get("ok"):
            self.kill()
            raise InterfaceError(f"JVM sidecar PING failed: {resp.get('error')}")

    # ------------------------------------------------------------------ 会话
    def new_session(self, cfg: JdbcConfig) -> Session:
        with self._sessions_cv:
            if self._closed.is_set():
                raise InterfaceError("agent process closed")
            conn_id = self._next_conn
            self._next_conn += 1
            s = Session(self, conn_id, cfg.family)
            self._sessions[conn_id] = s
        try:
            s.exec_op("CONNECT", [cfg.driver_class, cfg.url, cfg.user, cfg.password])
        except Exception:
            with self._sessions_cv:
                self._sessions.pop(conn_id, None)
            raise
        return s

    def remove_session(self, conn_id: int) -> None:
        with self._sessions_cv:
            self._sessions.pop(conn_id, None)

    def refcount_closed(self) -> bool:
        return self._closed.is_set()

    # ------------------------------------------------------------------ 读写
    def write_request(self, payload: bytes) -> None:
        """整帧原子写入 stdin；帧间加锁防交错，绝不在等响应时持有。"""
        with self._write_lock:
            try:
                proto.write_frame(self._proc.stdin, proto.FRAME_REQUEST, payload)
                self._proc.stdin.flush()
            except (OSError, ValueError) as e:
                raise InterfaceError(f"agent stdin write failed: {e}") from e

    def _read_loop(self) -> None:
        try:
            while True:
                ftype, payload = proto.read_frame(self._proc.stdout)
                self._dispatch(ftype, payload)
        except (EOFError, proto.ProtocolError, OSError):
            pass
        finally:
            self._closed.set()
            self._abort_all(InterfaceError("agent process closed"))

    def _dispatch(self, ftype: int, payload: bytes) -> None:
        if ftype == proto.FRAME_RESPONSE:
            resp = proto.parse_response(payload)
            s = self._session(resp.get("conn"))
            if s is not None:
                s._dispatch_response(resp)
        elif ftype == proto.FRAME_ROW_BATCH:
            try:
                conn, rid, rows, err = proto.decode_row_batch(payload)
            except proto.ProtocolError as e:
                # 12 字节头都解析不出：协议级损坏，中止所有会话
                self._abort_all(InterfaceError(f"corrupt row batch: {e}"))
                return
            s = self._session(conn)
            if s is None:
                return
            qs = s._cur_stream
            if qs is not None and qs.id == rid:
                if err is not None:
                    # 值解码失败≠静默丢弃：头仍有效，把错误路由回在读流（fail-fast）
                    s._cur_stream = None
                    qs._abort(InterfaceError(f"row batch decode: {err}"))
                else:
                    for r in rows:
                        qs._push(r)
        elif ftype == proto.FRAME_END:
            resp = proto.parse_response(payload)
            s = self._session(resp.get("conn"))
            if s is not None:
                s._dispatch_end(resp)
        # 其余类型入站忽略（与 Java 侧对称）

    def _session(self, conn_id) -> Optional[Session]:
        with self._sessions_cv:
            return self._sessions.get(conn_id)

    def _abort_all(self, err: Exception) -> None:
        with self._sessions_cv:
            sessions = list(self._sessions.values())
        for s in sessions:
            s._abort(err)

    def _log_loop(self) -> None:
        """sidecar stderr 原样转发到本进程 stderr，不影响帧流。"""
        try:
            for line in self._proc.stderr:
                sys.stderr.write("[owl-agent] " + line.decode("utf-8", "replace"))
                sys.stderr.flush()
        except (OSError, ValueError):
            pass

    # ------------------------------------------------------------------ 生命周期
    def shutdown(self) -> None:
        """礼貌退出：发 SHUTDOWN 后兜底 kill。"""
        if self._closed.is_set():
            return
        try:
            header = {"id": 0, "conn": 0, "op": "SHUTDOWN", "family": ""}
            self.write_request(proto.encode_request(header, []))
        except Exception:
            pass
        self.kill()

    def kill(self) -> None:
        try:
            self._proc.kill()
        except Exception:
            pass


def os_pathsep() -> str:
    """JVM -cp 的分隔符：Windows 分号、其余冒号。"""
    return os.pathsep


class AgentManager:
    """按 profile（java + agent jar + classpath）复用 sidecar，引用计数管理生命周期。"""

    def __init__(self):
        self._lock = threading.Lock()
        self._procs: Dict[Tuple, Tuple[AgentProc, int]] = {}

    def acquire(self, cfg: JdbcConfig) -> AgentProc:
        key = cfg.profile_key()
        with self._lock:
            hit = self._procs.get(key)
            if hit is not None:
                proc, n = hit
                if not proc.refcount_closed():
                    self._procs[key] = (proc, n + 1)
                    return proc
                del self._procs[key]  # 已死进程换新
        proc = AgentProc(cfg)  # 在锁外启动（慢操作）
        with self._lock:
            self._procs[key] = (proc, 1)
        return proc

    def release(self, proc: AgentProc) -> None:
        key = proc.cfg.profile_key()
        with self._lock:
            hit = self._procs.get(key)
            if hit is None:
                proc.kill()
                return
            _, n = hit
            if n <= 1:
                del self._procs[key]
                proc.shutdown()
            else:
                self._procs[key] = (proc, n - 1)


_default_manager = AgentManager()


def default_manager() -> AgentManager:
    return _default_manager


@atexit.register
def _cleanup_on_exit():
    for proc, _ in list(_default_manager._procs.values()):
        proc.kill()
