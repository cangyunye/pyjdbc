"""catalog / dbapi 单测：fake-agent（python 仿冒 sidecar）端到端，无需 JVM。"""
import decimal
import inspect
import os
import sys
import tempfile
import unittest

import pyjdbc
from pyjdbc.agent import AgentManager, AgentProc
from pyjdbc.session import JdbcConfig

FAKE = os.path.join(os.path.dirname(__file__), "fake_agent.py")


def fake_cfg(**kw):
    defaults = dict(driver_class="fake.Driver", url="jdbc:fake://x", user="u",
                    password="p", family="mysql",
                    spawn_command=[sys.executable, "-u", FAKE])
    defaults.update(kw)
    return JdbcConfig(**defaults)


class TestCatalog(unittest.TestCase):
    def _jars_dir(self, tmp, with_agent=True):
        os.makedirs(tmp, exist_ok=True)
        if with_agent:
            open(os.path.join(tmp, "owl-agent.jar"), "wb").close()
        open(os.path.join(tmp, "mysql-connector-j-8.0.33.jar"), "wb").close()
        return tmp

    def test_build_config_mysql(self):
        with tempfile.TemporaryDirectory() as tmp:
            self._jars_dir(tmp)
            cfg = pyjdbc.build_config(
                "mysql", pyjdbc.Endpoint(host="127.0.0.1", port="3306", user="root",
                                         password="x", database="app"),
                jars_dir=tmp)
        self.assertEqual(cfg.driver_class, "com.mysql.cj.jdbc.Driver")
        self.assertEqual(cfg.family, "mysql")
        self.assertIn("jdbc:mysql://127.0.0.1:3306/app", cfg.url)
        self.assertTrue(any("mysql-connector-j" in j for j in cfg.classpath))

    def test_dbtype_alias(self):
        # dbtype 别名 postgresql 映射到 postgres profile
        with tempfile.TemporaryDirectory() as tmp:
            self._jars_dir(tmp)
            open(os.path.join(tmp, "postgresql-42.7.13.jar"), "wb").close()
            cfg = pyjdbc.build_config("postgresql",
                                      pyjdbc.Endpoint(host="h", database="d"),
                                      jars_dir=tmp)
        self.assertEqual(cfg.family, "postgres")

    def test_unknown_profile_rejected(self):
        with self.assertRaises(pyjdbc.InterfaceError):
            pyjdbc.build_config("nosuchdb", pyjdbc.Endpoint(host="h"), jars_dir=".")

    def test_agent_jar_missing_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            os.makedirs(tmp, exist_ok=True)
            with self.assertRaises(pyjdbc.InterfaceError):
                pyjdbc.build_config("mysql", pyjdbc.Endpoint(host="h", database="d"),
                                    jars_dir=tmp)

    def test_java_exe_directory_resolved(self):
        # java_exe 的语义是 exe 路径；传 JAVA_HOME 目录时自动补 bin/java[.exe]
        with tempfile.TemporaryDirectory() as tmp:
            self._jars_dir(tmp)
            bin_dir = os.path.join(tmp, "bin")
            os.makedirs(bin_dir)
            exe = os.path.join(bin_dir, "java.exe" if os.name == "nt" else "java")
            open(exe, "wb").close()

            cfg = pyjdbc.build_config(
                "mysql", pyjdbc.Endpoint(host="h", database="d"),
                jars_dir=tmp, java_exe=tmp)
            self.assertEqual(cfg.java_exe, exe)

            # profile_key 对目录写法与 exe 写法归一化一致
            by_dir = pyjdbc.JdbcConfig(driver_class="x", url="u", java_exe=tmp)
            by_exe = pyjdbc.JdbcConfig(driver_class="x", url="u", java_exe=exe)
            self.assertEqual(by_dir.profile_key(), by_exe.profile_key())

            # 旧参数名 java_home 仍被接受（dbcompare 等既有调用方）
            legacy = pyjdbc.build_config(
                "mysql", pyjdbc.Endpoint(host="h", database="d"),
                jars_dir=tmp, java_home=tmp)
            self.assertEqual(legacy.java_exe, exe)

    def test_java_exe_directory_without_java_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(pyjdbc.InterfaceError):
                pyjdbc.JdbcConfig(driver_class="x", url="u", java_exe=tmp)

    def test_connection_cursor_exported(self):
        self.assertTrue(inspect.isclass(pyjdbc.Connection))
        self.assertTrue(inspect.isclass(pyjdbc.Cursor))
        self.assertIn("Connection", pyjdbc.__all__)
        self.assertIn("Cursor", pyjdbc.__all__)


class TestDbApiWithFakeAgent(unittest.TestCase):
    """走完整协议栈：客户端 ↔ fake sidecar 子进程。"""

    def setUp(self):
        self.manager = AgentManager()  # 独立 manager，避免与默认实例串味

    def tearDown(self):
        for proc, _ in list(self.manager._procs.values()):
            proc.kill()

    def connect(self):
        return pyjdbc.connect(fake_cfg(), manager=self.manager)

    def test_connect_dict_accepts_legacy_java_home_key(self):
        conn = pyjdbc.connect(
            dict(driver_class="fake.Driver", url="jdbc:fake://x", family="mysql",
                 java_home="", spawn_command=[sys.executable, "-u", FAKE]),
            manager=self.manager)
        self.addCleanup(conn.close)
        self.assertEqual(conn.family, "mysql")

    def test_exec_rowcount(self):
        with self.connect() as conn:
            cur = conn.cursor()
            cur.execute("insert into t values (?)", [1])
            self.assertEqual(cur.rowcount, 7)

    def test_query_fetch(self):
        with self.connect() as conn:
            cur = conn.cursor()
            cur.execute("select one_row from t")
            self.assertEqual([d[0] for d in cur.description], ["ONE"])
            self.assertEqual(cur.fetchall(), [[42]])
            self.assertEqual(cur.rowcount, 1)

    def test_query_multi_rows(self):
        with self.connect() as conn:
            cur = conn.cursor()
            cur.execute("select id from t")
            self.assertEqual(cur.fetchall(), [[1], [2], [3]])
            self.assertEqual(cur.rowcount, 3)

    def test_query_empty(self):
        with self.connect() as conn:
            cur = conn.cursor()
            cur.execute("select empty from t")
            self.assertEqual(cur.fetchall(), [])

    def test_value_types(self):
        with self.connect() as conn:
            cur = conn.cursor()
            cur.execute("select types from t")
            row = cur.fetchone()
        self.assertIsNone(row[0])
        self.assertIs(row[1], True)
        self.assertEqual(row[2], 42)
        self.assertEqual(row[3], 3.14)
        self.assertIsInstance(row[4], decimal.Decimal)
        self.assertEqual(str(row[4]), "12345.6789")
        self.assertEqual(row[5], "hello pyjdbc")
        self.assertEqual(row[6], b"\x00\x01\xff")
        self.assertEqual(row[7].hour, 12)
        self.assertEqual(row[8], "12:34:56")

    def test_header_fail_raises(self):
        with self.connect() as conn:
            with self.assertRaises(pyjdbc.DatabaseError):
                conn.cursor().execute("select bad_sql")

    def test_midway_fail_raises_on_fetch(self):
        with self.connect() as conn:
            cur = conn.cursor()
            cur.execute("select midway_fail")  # 表头正常返回
            with self.assertRaises(pyjdbc.DatabaseError):
                cur.fetchall()                  # 错误必须在取行处抛出，不能伪装 EOF

    def test_dml_is_not_query(self):
        with self.connect() as conn:
            cur = conn.cursor()
            cur.execute("update t set a = 1")  # 无结果集
            with self.assertRaises(pyjdbc.ProgrammingError):
                cur.fetchall()

    def test_commit_rollback_without_txn_is_noop(self):
        # sidecar 默认 autoCommit=true，只有 begin() 后才有活动事务；
        # 无事务的 commit/rollback 不应发 op（openGauss 驱动在 autoCommit=true
        # 下会直接拒绝 conn.commit()/rollback()）
        conn = self.connect()
        self.addCleanup(conn.close)

        class Recorder:
            def __init__(self):
                self.ops = []
            def exec_op(self, op):
                self.ops.append(op)
            def close(self):
                pass

        rec = Recorder()
        conn._session = rec
        conn.commit()
        conn.rollback()
        self.assertEqual(rec.ops, [])
        conn.begin()
        self.assertEqual(rec.ops, ["BEGIN"])
        conn.commit()
        self.assertEqual(rec.ops, ["BEGIN", "COMMIT"])
        conn.rollback()  # 事务已随 commit 结束，应为 no-op
        self.assertEqual(rec.ops, ["BEGIN", "COMMIT"])

    def test_manager_reuses_process(self):
        c1 = self.connect()
        p1 = c1._proc
        c2 = self.connect()
        self.assertIs(c2._proc, p1)
        c1.close()
        c2.close()
        # 引用计数归零后进程应被回收
        self.assertEqual(len(self.manager._procs), 0)

    def test_session_close_then_process_shutdown(self):
        import time
        conn = self.connect()
        proc = conn._proc
        conn.close()
        # kill/shutdown 后进程回收是异步的，给个短轮询窗口
        deadline = time.time() + 5
        while time.time() < deadline:
            if proc._closed.is_set() or proc._proc.poll() is not None:
                break
            time.sleep(0.05)
        self.assertTrue(proc._closed.is_set() or proc._proc.poll() is not None)


if __name__ == "__main__":
    unittest.main()
