"""后端进程共用的运行环境。每个进程只运行一种 Spark 作业。"""

from __future__ import annotations

import atexit
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Iterator

from .graphframes_jars import local_jars

if TYPE_CHECKING:
    from pyspark import SparkConf
    from pyspark.sql import SparkSession


ROOT = Path(__file__).resolve().parents[2]
LOG4J2 = ROOT / "backend/config/log4j2.properties"
DATA = ROOT / "data"
PYTHON = ROOT / ".conda" / "python.exe"
HADOOP = ROOT / "backend" / "hadoop"


def _jdk_home() -> Path:
    java = shutil.which("java")
    candidates = [Path(os.environ["JAVA_HOME"])] if os.getenv("JAVA_HOME") else []
    if java:
        candidates.append(Path(java).resolve().parents[1])
    for home in candidates:
        release = home / "release"
        if (home / "bin/javac.exe").is_file() and release.is_file():
            if 'JAVA_VERSION="17.' in release.read_text(encoding="utf-8"):
                return home
    raise RuntimeError("找不到 JDK 17，请检查 JAVA_HOME 或 PATH。")


@dataclass(frozen=True)
class Runtime:
    temp: Path
    data: Path

    def _conf(self) -> SparkConf:
        from pyspark import SparkConf

        # 录制样本和 pytest 的小表限制并行度，避免为几行数据启动全部 CPU 对应的 Python 进程。
        isolated = self.data == self.temp
        # Ivy 用 java.io.File 解析目录，不接受 file URI，使用 JVM 的本地缓存根目录。
        # 不启用 jdk.incubator.vector：VectorBLAS 会改变 ALS 的浮点结果，且 JVM 每次启动都会打印孵化模块提示。
        java = [
            f"-Djava.io.tmpdir={self.temp.as_posix()}",
            f"-Duser.home={(DATA / 'cache').as_posix()}",
            f"-Divy.default.ivy.user.dir={(DATA / 'cache/.ivy2').as_posix()}",
        ]
        if os.getenv("STEAM_SPARK_VERBOSE") != "1":
            java.append(f"-Dlog4j2.configurationFile={LOG4J2.as_uri()}")
        # 本地目录只由 SPARK_LOCAL_DIRS 指定，见 environment()。
        return (
            SparkConf()
            .setMaster("local[4]" if isolated else "local[*]")
            .setAppName("steam-batch")
            .set("spark.driver.memory", "4g")
            .set("spark.driver.extraClassPath", local_jars())
            .set("spark.driver.extraJavaOptions", " ".join(java))
            .set("spark.sql.shuffle.partitions", "4" if isolated else "12")
            .set("spark.sql.session.timeZone", "UTC")
            .set("spark.sql.debug.maxToStringFields", "200")
            .set("spark.ui.enabled", "false")
            .set("spark.ui.showConsoleProgress", "false")
            .set("spark.sql.warehouse.dir", (self.temp / "warehouse").as_uri())
        )

    @contextmanager
    def spark(self) -> Iterator[SparkSession]:
        """在启动 JVM 前设置堆大小和 JVM 参数。

        会话结束时同时关闭 JVM，并恢复 PySpark 接管前的 Ctrl+C 处理。
        """
        from pyspark.sql import SparkSession

        conf = self._conf()
        main = threading.current_thread() is threading.main_thread()
        previous = signal.getsignal(signal.SIGINT) if main else None
        _launch_gateway(conf)
        try:
            session = SparkSession.builder.config(conf=conf).getOrCreate()
            try:
                session.sparkContext.setCheckpointDir((self.temp / "context").as_uri())
                yield session
            finally:
                session.stop()
        finally:
            _shutdown_gateway()
            # SparkContext 注册的 SIGINT 处理在停止后会访问已清空的上下文。
            if previous is not None:
                signal.signal(signal.SIGINT, previous)


def _launch_gateway(conf) -> None:
    """自己启动 JVM，使其不在控制台的进程组里：Ctrl+C 只由 Python 处理，
    JVM 随会话结束有序退出。PySpark 退出时用 taskkill 兜底的回调改由本模块负责。"""
    import pyspark.java_gateway as java_gateway
    from pyspark import SparkContext

    if SparkContext._gateway is not None:
        return
    fallbacks = []
    java_gateway.atexit = SimpleNamespace(register=fallbacks.append)
    try:
        SparkContext._gateway = java_gateway.launch_gateway(
            conf, popen_kwargs={"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
        )
    finally:
        java_gateway.atexit = atexit
    SparkContext._jvm = SparkContext._gateway.jvm
    atexit.register(_shutdown_gateway)


def _shutdown_gateway() -> None:
    """关闭标准输入让 JVM 自行退出并运行关闭钩子，超时才强制结束进程树。"""
    from pyspark import SparkContext

    gateway = SparkContext._gateway
    if gateway is None:
        return
    SparkContext._gateway = SparkContext._jvm = None
    process = getattr(gateway, "proc", None)
    try:
        gateway.shutdown()
    except Exception:
        pass  # JVM 已退出时连接无法正常关闭，不影响后续清理。
    if process is None:
        return
    try:
        process.stdin.close()
        process.wait(timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        subprocess.run(
            ["taskkill", "/f", "/t", "/pid", str(process.pid)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            print(f"未能结束 Spark 的 Java 进程（PID {process.pid}），请在任务管理器中手动结束。", flush=True)


@contextmanager
def _process_directory() -> Iterator[Path]:
    base = DATA / "tmp"
    base.mkdir(parents=True, exist_ok=True)
    directory = tempfile.TemporaryDirectory(dir=base, prefix=f"{os.getpid()}-")

    # Windows 上 JVM 会一直持有本地压缩库。先注册清理，再启动 PySpark，
    # 退出时 PySpark 的回调先执行，随后等待系统释放文件。
    def cleanup():
        for _ in range(100):
            try:
                directory.cleanup()
                return
            except PermissionError:
                time.sleep(0.05)
        directory.cleanup()

    atexit.register(cleanup)
    try:
        yield Path(directory.name)
    finally:
        try:
            directory.cleanup()
        except PermissionError:
            pass  # 等 JVM 退出后由上面的回调重试。
        else:
            atexit.unregister(cleanup)


@contextmanager
def environment(*, testing: bool = False) -> Iterator[Runtime]:
    """在进程入口调用。测试结果随本次临时目录一起清理。"""
    if Path(sys.executable) != PYTHON:
        raise RuntimeError("请使用项目 .conda 目录中的 python.exe。")
    for name in ("winutils.exe", "hadoop.dll"):
        if not (HADOOP / "bin" / name).is_file():
            raise FileNotFoundError(f"缺少 backend/hadoop/bin/{name}")
    java = _jdk_home()
    cache = DATA / "cache"
    with _process_directory() as temp:
        folder = str(temp)
        (temp / "spark").mkdir()
        (cache / ".ivy2").mkdir(parents=True, exist_ok=True)
        # 启动器、Java 和 Windows 文件 API 使用本地路径，Spark 配置使用 URI。
        variables = {
            "JAVA_HOME": str(java),
            "HADOOP_HOME": str(HADOOP),
            "PATH": os.pathsep.join([
                str(HADOOP / "bin"),
                str(java / "bin"),
                str(PYTHON.parent / "Library/bin"),
                os.environ["PATH"],
            ]),
            "PYSPARK_PYTHON": str(PYTHON),
            "PYSPARK_DRIVER_PYTHON": str(PYTHON),
            "SPARK_HOME": str(PYTHON.parent / "Lib/site-packages/pyspark"),
            "SPARK_LOCAL_DIRS": str(temp / "spark"),
            "SPARK_LOCAL_IP": "127.0.0.1",
            "CONDA_PKGS_DIRS": str(cache / "conda"),
            "PIP_CACHE_DIR": str(cache / "pip"),
            "HF_HOME": str(cache / "huggingface"),
            "PLAYWRIGHT_BROWSERS_PATH": str(cache / "ms-playwright"),
            "TEMP": folder,
            "TMP": folder,
            "TMPDIR": folder,
        }
        previous = {key: os.getenv(key) for key in variables}
        old_tempdir = tempfile.tempdir
        os.environ.update(variables)
        tempfile.tempdir = folder
        try:
            yield Runtime(temp, temp if testing else DATA)
        finally:
            tempfile.tempdir = old_tempdir
            for key, value in previous.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
