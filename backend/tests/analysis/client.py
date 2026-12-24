"""分析测试共用的 API 客户端：临时端口启动、读取并校验响应。"""

import socket
import threading
import time
from contextlib import contextmanager

import httpx
import uvicorn

from contracts.tools.check import check_error, check_response


@contextmanager
def serve(app):
    """在本进程的线程里启动 API，端口由系统分配，不占用 8765。"""
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning", lifespan="off"))
    thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 10
        while not server.started:
            if not thread.is_alive() or time.monotonic() > deadline:
                raise RuntimeError("测试 API 未能启动。")
            time.sleep(0.01)
        with httpx.Client(base_url=f"http://127.0.0.1:{sock.getsockname()[1]}") as client:
            yield client
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        sock.close()


def fetch(client, code, path=None):
    """经 HTTP 读一个接口，先按接口约定校验，再交给测试断言数值。"""
    response = client.get(path or f"/api/v1/{code}")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    body = response.json()
    assert check_response(code, body) == []
    return body


def failure(client, method, path, status, error):
    response = client.request(method, path)
    assert response.status_code == status
    body = response.json()
    assert check_error(body) == []
    assert body["error"] == error
    return body
