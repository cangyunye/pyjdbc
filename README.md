# pyjdbc — JDBC 通道驱动（Python 版）

通过子进程 JVM sidecar（[`owljdbc`](https://github.com/cangyunye/owljdbc) 项目的
`jvm/owl-agent`，自研 java.sql 封装）执行 JDBC，把「只有 JDBC 驱动」的数据库
伪装成 Python **DB-API 2.0** 驱动。与 Go 版共享**同一个 owl-agent.jar 与帧协议**
（见 owljdbc 仓库 `docs/protocol.md`），一个 jar 服务任何宿主语言。

适用场景：目标/源库没有可用的 Python 原生驱动，只有厂商提供的 JDBC 驱动
（达梦、人大金仓、TimesTen、GoldenDB、OceanBase Oracle 模式等）。
本库源自 [dbcompare](../dbcompare) 项目的生产实践，抽离为独立子库供多项目复用；
宿主项目把它当普通 DB-API 驱动用即可，与自身原生驱动并存不冲突。

## 环境要求

- Python 3.9+
- 运行期 JRE 8+（`java` 在 `PATH`，或配置 `java_exe`）
- 目标库的 JDBC 驱动 jar + `owl-agent.jar`（构建方式见 owljdbc 仓库
  `jvm/owl-agent/build.sh`）

> `java_exe` 是 **java 可执行文件路径**（如 `C:\jdk\bin\java.exe`），不是
> `JAVA_HOME` 目录；传目录时会自动解析为 `<dir>/bin/java[.exe]`。旧参数名
> `java_home` 仍作为 `build_config` 的兼容别名接受。

## 安装

纯标准库零第三方依赖：

```bash
pip install -e F:\pantheon\Project\pyjdbc      # 源码路径安装
# 或构建 wheel 分发：python -m build && pip install dist/pyjdbc-*.whl
```

## 用法

```python
import pyjdbc

cfg = pyjdbc.build_config(
    "mysql",                       # catalog 登记名，见下表
    pyjdbc.Endpoint(host="127.0.0.1", port="3306",
                    user="root", password="***", database="app"),
    jars_dir="jars",               # 驱动 jar 与 owl-agent.jar 搜索目录
)
with pyjdbc.connect(cfg) as conn:
    cur = conn.cursor()
    cur.execute("select table_name from information_schema.tables where table_schema = ?", ["app"])
    for row in cur.fetchall():
        print(row)
```

`paramstyle` 为 `qmark`（JDBC 原生 `?`，直传 sidecar）；Oracle 风格 `:N`
由 owl-agent 的 BindRewriter 兼容改写。

### jar 定位规则

- `owl-agent.jar`：显式传 `agent_jar` 优先；否则在 `jars_dir` 与当前目录
  按 `owl-agent*.jar` glob 查找，找不到抛 `InterfaceError`（报错含目录清单）
- 驱动 jar：按 profile 的 jar glob（如 `mysql-connector-j-*.jar`）在同一组
  目录查找，首个命中即用
- `jars_dir` 默认 `"jars"`（相对 cwd），长驻服务建议传绝对路径

## Catalog（按库接入目录）

`build_config` 按登记名组装 driverClass/URL/family/jar 路径，免手写。
已登记（与 owljdbc 对齐）：`mysql` / `postgres`（实测）、`oceanbase-mysql` /
`oceanbase-oracle` / `opengaussdb`（Go 版实测）、`oracle` / `goldendb-mysql` /
`goldendb-oracle` / `dm` / `kingbase` / `timesten`（登记未测）。
`DBTYPE_TO_PROFILE` 提供常用 dbtype 别名（如 `postgresql`→`postgres`、
`dameng`→`dm`）。接入新库 = 驱动 jar + 一个 profile 登记。

### 未登记库：直接构造 JdbcConfig

catalog 没有对应 profile 时（如自定义/内部数据库，只要厂商提供 JDBC 驱动），
可跳过 `build_config` 直接构造 `JdbcConfig`：

```python
cfg = pyjdbc.JdbcConfig(
    driver_class="<驱动类>",
    url="<JDBC URL>",
    user="u", password="p",
    family="oracle",                    # 按实际兼容模式选 mysql|oracle|postgres
    classpath=["jars/<driver>.jar"],    # 驱动 jar 完整路径
    agent_jar="jars/owl-agent.jar",
    java_exe=r"C:\jdk\bin\java.exe",    # java 可执行文件完整路径
)
with pyjdbc.connect(cfg) as conn:
    ...
```

正式接入时建议在 `PROFILES` 登记 `Profile` 并在 `DBTYPE_TO_PROFILE` 加别名，
之后即可用 `build_config` 复用 jar 定位与 URL 构造。

## 架构

```
Python 进程                          JVM sidecar（owl.agent.Main）
┌──────────────────────┐   stdin    ┌──────────────────────────┐
│ dbapi.Connection      │  ───────▶ │ Session(conn id) → JDBC  │ → 数据库
│  └ Session (conn id)  │  ◀─────── │ 帧: RESPONSE/ROW_BATCH/END│
│ AgentProc: 读线程+写锁 │   stdout  └──────────────────────────┘
│ AgentManager:         │   stderr（日志原样转发）
│  1 profile = 1 JVM    │
│  引用计数归零回收       │
└──────────────────────┘
```

- 帧协议 `[u32 len][u8 type][payload]`，全小端；值按 tag 编码
  （NULL/BOOL/INT64/FLOAT64/DECIMAL/STRING/BYTES/DATETIME/DATE/TIME）
- 惰性 spawn：首次连接才启动 JVM；同 profile 复用；全部关闭即回收
- fail-fast：查询中途失败以 END(ok=false) 收尾，在迭代处抛错，不伪装 EOF；
  sidecar 死亡 → 所有在途请求/流立即报错

## 测试

```bash
python -m unittest discover -s tests   # 单测含 fake-agent（python 仿冒 sidecar），无需 JVM
```

真库联调：把 `jars/`（owl-agent.jar + 目标库驱动 jar）备好后，用上方用法
示例直连即可；`JdbcConfig.spawn_command` 可注入自定义 sidecar 启动命令
（单测即借此跑 python fake-agent 做协议对拍）。

## License

MIT
