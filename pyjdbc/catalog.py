"""pyjdbc 按库接入目录（移植自 owljdbc catalog.go）。

Endpoint 是已解析的连接要素；Profile 描述一类数据库如何经 JDBC 通道接入：
驱动类、family、驱动 jar 候选 glob、JDBC URL 构造规则。
接入新库 = 驱动 jar + 一个 profile 登记，无需改通道代码。
"""
import glob as _glob
import os
from dataclasses import dataclass
from typing import Callable, List, Optional

from .agent import JdbcConfig
from .exceptions import InterfaceError


@dataclass
class Endpoint:
    host: str = ""
    port: str = ""
    user: str = ""
    password: str = ""
    database: str = ""

    def host_port(self) -> str:
        return self.host if not self.port else f"{self.host}:{self.port}"


@dataclass
class Profile:
    driver_class: str
    family: str                        # mysql | oracle | postgres
    jar_globs: List[str]
    url_from_dsn: bool = False         # True: 调用方 dsn 本身就是完整 JDBC URL，原样使用
    build_url: Optional[Callable[[Endpoint], str]] = None


def _url(template: str):
    def build(e: Endpoint) -> str:
        return template.format(host_port=e.host_port(), database=e.database)
    return build


# 目录内容镜像 owljdbc catalog.go 登记矩阵；"登记未测"的 profile 首次接入真实
# 数据库后应回填实测结论。
PROFILES = {
    # 单 jar 双租户（owljdbc 已实测）：同一 driverClass 覆盖 MySQL 与 Oracle 兼容租户
    "oceanbase-mysql": Profile(
        "com.oceanbase.jdbc.Driver", "mysql", ["oceanbase-client-*.jar"],
        build_url=_url("jdbc:oceanbase://{host_port}/{database}?useSSL=false&characterEncoding=UTF-8")),
    "oceanbase-oracle": Profile(
        "com.oceanbase.jdbc.Driver", "oracle", ["oceanbase-client-*.jar"],
        build_url=_url("jdbc:oceanbase://{host_port}?useSSL=false")),
    "mysql": Profile(
        "com.mysql.cj.jdbc.Driver", "mysql", ["mysql-connector-j-*.jar"],
        build_url=_url("jdbc:mysql://{host_port}/{database}?useSSL=false&allowPublicKeyRetrieval=true&characterEncoding=UTF-8")),
    "postgres": Profile(
        # stringtype=unspecified：字符串参数以 unspecified 类型发给服务端，由目标列
        # 推断类型——与 native 驱动行为对齐（迁移对拍需要宽松隐式转换）
        "org.postgresql.Driver", "postgres", ["postgresql-*.jar"],
        build_url=_url("jdbc:postgresql://{host_port}/{database}?stringtype=unspecified")),
    # 登记未测：driverClass/URL 来自厂商公开文档，首次接入真实库时实测修订
    "oracle": Profile(
        "oracle.jdbc.OracleDriver", "oracle", ["ojdbc*.jar"],
        build_url=_url("jdbc:oracle:thin:@//{host_port}/{database}")),
    "goldendb-mysql": Profile(
        "com.mysql.cj.jdbc.Driver", "mysql", ["mysql-connector-j-*.jar"],
        build_url=_url("jdbc:mysql://{host_port}/{database}?useSSL=false&allowPublicKeyRetrieval=true&characterEncoding=UTF-8")),
    "goldendb-oracle": Profile(
        "oracle.jdbc.OracleDriver", "oracle", ["goldendb-jdbc-*.jar", "ojdbc*.jar"],
        build_url=_url("jdbc:oracle:thin:@//{host_port}/{database}")),
    "dm": Profile(
        "dm.jdbc.driver.DmDriver", "oracle", ["DmJdbcDriver*.jar", "dm-jdbc-*.jar"],
        build_url=_url("jdbc:dm://{host_port}")),
    "kingbase": Profile(
        "com.kingbase8.Driver", "postgres", ["kingbase8-*.jar"],
        build_url=_url("jdbc:kingbase8://{host_port}/{database}")),
    # openGauss JDBC 6.x；兼容模式（-mysql/-oracle）只影响方言，wire 与 JDBC 路径相同
    "opengaussdb": Profile(
        "org.opengauss.Driver", "postgres", ["opengauss-jdbc-*.jar"],
        build_url=_url("jdbc:opengauss://{host_port}/{database}")),
    "timesten": Profile(
        "com.timesten.jdbc.TimesTenDriver", "oracle", ["ttjdbc*.jar"],
        url_from_dsn=True),
}

# 常用 dbtype 名到目录 profile 名的映射（含国产库常见别名，宿主项目可直接复用）
DBTYPE_TO_PROFILE = {
    "mysql": "mysql",
    "postgresql": "postgres",
    "postgres": "postgres",
    "oracle": "oracle",
    "oceanbase-mysql": "oceanbase-mysql",
    "oceanbase-oracle": "oceanbase-oracle",
    "goldendb-mysql": "goldendb-mysql",
    "goldendb-oracle": "goldendb-oracle",
    "dm": "dm",
    "dameng": "dm",
    "kingbase": "kingbase",
    "opengauss": "opengaussdb",
    "opengaussdb": "opengaussdb",
    "timesten": "timesten",
    "sqlite3": None,  # sqlite3 无 JDBC 驱动，jdbc-agent 模式不适用
}


def resolve_profile_name(db_type: str, profile: str = "") -> str:
    """dbtype + 可选 profile → 目录登记名。profile 显式给出时优先（如
    dbtype=oracle + profile=oceanbase-oracle 表示 OB 的 Oracle 兼容租户）。"""
    name = str(profile or "").lower().strip()
    if name:
        return name
    dt = str(db_type).lower().strip()
    mapped = DBTYPE_TO_PROFILE.get(dt)
    return mapped if mapped is not None else dt


def profile_for(db_type: str) -> Optional[Profile]:
    return PROFILES.get(str(db_type).lower().strip())


def has_profile(db_type: str) -> bool:
    return profile_for(db_type) is not None


def build_config(db_type: str, e: Endpoint, dsn: str = "",
                 jars_dir: str = "jars", agent_jar: str = "",
                 java_exe: str = "", profile: str = "",
                 java_home: str = "") -> JdbcConfig:
    """按 profile 组装连接配置：解析 URL（或原样透传 dsn）、定位驱动 jar 与 agent jar。

    java_exe 传 java 可执行文件路径（或 JAVA_HOME 目录，自动解析）；java_home
    是旧参数名的兼容别名，优先使用 java_exe。
    """
    name = resolve_profile_name(db_type, profile)
    prof = profile_for(name)
    if prof is None:
        raise InterfaceError(f"pyjdbc: no catalog profile for database type {db_type!r}")

    url_str = str(dsn).strip()
    if not prof.url_from_dsn:
        if not e.host:
            raise InterfaceError(f"pyjdbc: type {name!r} requires a dsn with a host")
        url_str = prof.build_url(e)
    if not url_str:
        raise InterfaceError(f"pyjdbc: type {name!r} requires a non-empty dsn")

    dirs = _jar_search_dirs(jars_dir)
    driver_jars = _resolve_driver_jars(dirs, prof.jar_globs)
    jar = _resolve_agent_jar(dirs, agent_jar)

    # URLFromDSN profile 的凭证随 JDBC URL 自带（如 TimesTen uid/pwd）
    user, password = e.user, e.password
    if prof.url_from_dsn:
        user, password = "", ""

    if not java_exe:
        java_exe = java_home  # 旧参数名兼容

    return JdbcConfig(
        driver_class=prof.driver_class,
        url=url_str,
        user=user,
        password=password,
        family=prof.family,
        classpath=driver_jars,
        java_exe=java_exe,
        agent_jar=jar,
    )


def _jar_search_dirs(configured: str) -> List[str]:
    dirs = []
    if configured:
        dirs.append(configured)
    dirs.append(".")
    return dirs


def _resolve_driver_jars(dirs: List[str], globs: List[str]) -> List[str]:
    """在候选 glob 中定位驱动 jar，任一匹配即可，首中为准。"""
    for pattern in globs:
        found = _find_file(dirs, pattern)
        if found:
            return [found]
    raise InterfaceError(
        f"pyjdbc: no jar matching {' | '.join(globs)} in {dirs}; "
        "download the driver jar or set jars_dir / agent_jar")


def _resolve_agent_jar(dirs: List[str], configured: str) -> str:
    if configured:
        if not os.path.isfile(configured):
            raise InterfaceError(f"pyjdbc: agent jar {configured} not found")
        return configured
    found = _find_file(dirs, "owl-agent*.jar")
    if not found:
        raise InterfaceError(f"pyjdbc: no owl-agent*.jar in {dirs}")
    return found


def _find_file(dirs: List[str], pattern: str) -> str:
    for d in dirs:
        matches = sorted(_glob.glob(os.path.join(d, pattern)))
        if matches:
            return matches[0]
    return ""
