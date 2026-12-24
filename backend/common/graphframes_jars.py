"""安装时下载并校验 GraphFrames，启动 Spark 时只允许使用已锁定的本地文件。"""

import os
from hashlib import sha256
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from tempfile import NamedTemporaryFile


VERSION = "0.11.0"
DIRECTORY = Path(__file__).resolve().parents[2] / "data/cache/graphframes"
# Maven Central 的 io.graphframes 组。GraphFrames 使用自己配套的 GraphX。
SHA256 = {
    "graphframes-spark3_2.12": "c55c33315eab1cdfbd9017ed67a659b1c8f2b851818447ea17dd4f605f2a6c91",
    "graphframes-graphx-spark3_2.12": "169fe4778aafb1dab84697f46ef85660677192edf8ea657eacc8794566eb4955",
}


def _jars():
    for artifact, digest in SHA256.items():
        yield artifact, DIRECTORY / f"{artifact}-{VERSION}.jar", digest


def _verified(path, digest):
    return path.is_file() and sha256(path.read_bytes()).hexdigest() == digest


def local_jars() -> str:
    """返回 driver 类路径。本地模式的 executor 就在 driver 的 JVM 里，
    直接引用缓存里的 jar，不经 spark.jars 复制到 userFiles（Windows 上退出前删不掉）。"""
    try:
        installed = version("graphframes-py")
    except PackageNotFoundError as exc:
        raise RuntimeError("缺少 graphframes-py，请先运行 backend/scripts/setup.ps1。") from exc
    if installed != VERSION:
        raise RuntimeError("GraphFrames 的 Python 与 JVM 版本不匹配，请重新运行 backend/scripts/setup.ps1。")
    paths = []
    for _, path, digest in _jars():
        if not _verified(path, digest):
            raise RuntimeError(f"{path.name} 缺失或校验失败，请重新运行 backend/scripts/setup.ps1。")
        paths.append(str(path))
    return os.pathsep.join(paths)


def install():
    import httpx

    DIRECTORY.mkdir(parents=True, exist_ok=True)
    for artifact, path, digest in _jars():
        if _verified(path, digest):
            continue
        url = f"https://repo.maven.apache.org/maven2/io/graphframes/{artifact}/{VERSION}/{path.name}"
        response = httpx.get(url, timeout=90)
        response.raise_for_status()
        # 同目录暂存，继承项目缓存的权限，避免 Windows 保留临时目录的私有权限。
        out = NamedTemporaryFile(dir=DIRECTORY, suffix=".tmp", delete=False)
        staged = Path(out.name)
        try:
            with out:
                out.write(response.content)
            if not _verified(staged, digest):
                raise RuntimeError(f"{path.name} 的 SHA256 校验失败。")
            staged.replace(path)
        finally:
            staged.unlink(missing_ok=True)
    local_jars()
    print(f"GraphFrames {VERSION} 和 GraphX 校验通过。")


if __name__ == "__main__":
    install()
