#!/usr/bin/env python3
"""端到端实测：脱挂拒收、按卷号上传、上传中换卷回滚、旧包可下载。

仅使用标准库。两种运行方式：
  python3 -I tests/e2e_test.py                 # 自行拉起 uvicorn 子进程
  ARTIFACT_URL=http://127.0.0.1:8000 python3 -I tests/e2e_test.py  # 复用已运行服务
"""
from __future__ import annotations

import hashlib
import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
BASE = os.environ.get("ARTIFACT_URL", "http://127.0.0.1:8000")
HOST_PORT = BASE.replace("http://", "").replace("https://", "")

PASS, FAIL = 0, 0
FAILS: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    mark = "PASS" if cond else "FAIL"
    if cond:
        PASS += 1
    else:
        FAIL += 1
        FAILS.append(f"{name}: {detail}")
    print(f"[{mark}] {name}" + (f" — {detail}" if detail and not cond else ""))


def request(method: str, path: str, body=None, raw: bytes | None = None,
            headers: dict | None = None, want_status: int | None = None):
    url = BASE + path
    data = None
    hdr = headers or {}
    if raw is not None:
        data = raw
    elif body is not None:
        data = json.dumps(body).encode()
        hdr.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdr, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            payload = resp.read()
            status = resp.status
    except urllib.error.HTTPError as e:
        payload = e.read()
        status = e.code
    try:
        parsed = json.loads(payload)
    except (json.JSONDecodeError, UnicodeDecodeError):
        parsed = payload  # 二进制下载内容原样返回
    if want_status is not None and status != want_status:
        raise AssertionError(f"{method} {path} 期望 {want_status}，实际 {status}: {parsed}")
    return status, parsed


# 确定性内容：同一 256 KiB 块重复，便于校验下载一致性
BLOCK = bytes((i * 7 + 3) & 0xFF for i in range(256 * 1024))


def payload(size: int) -> bytes:
    return (BLOCK * (size // len(BLOCK) + 1))[:size]


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class PacedBody:
    """慢速请求体：每次只读 128 KiB 并休眠，让换卷/卸载能在上传期间生效。"""

    def __init__(self, data: bytes, chunk: int = 128 * 1024, delay: float = 0.25):
        self.data = data
        self.chunk = chunk
        self.delay = delay
        self.view = memoryview(data)
        self.pos = 0

    def read(self, size=-1):
        if self.pos >= len(self.data):
            return b""
        time.sleep(self.delay)
        n = min(self.chunk, len(self.data) - self.pos)
        part = self.view[self.pos:self.pos + n]
        self.pos += n
        return part


def slow_upload(volume_id: str, filename: str, data: bytes, delay: float = 0.25):
    host, port = HOST_PORT.split(":")
    conn = http.client.HTTPConnection(host, int(port), timeout=60)
    conn.putrequest("POST", f"/api/artifacts/upload?volume_id={volume_id}&filename={filename}")
    conn.putheader("Content-Type", "application/octet-stream")
    conn.putheader("Content-Length", str(len(data)))
    conn.endheaders()
    body = PacedBody(data, delay=delay)
    try:
        conn.send(body)  # http.client 接受具备 read() 的类文件对象并分块发送
        resp = conn.getresponse()
        out = resp.status, resp.read()
    except (http.client.HTTPException, ConnectionError, OSError) as e:
        out = None, str(e).encode()
    finally:
        conn.close()
    try:
        return out[0], json.loads(out[1])
    except (json.JSONDecodeError, TypeError):
        return out[0], out[1]


def wait_for_server(proc: subprocess.Popen) -> None:
    deadline = time.time() + 30
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("服务进程提前退出")
        try:
            with socket.create_connection(("127.0.0.1", 8000), timeout=1):
                time.sleep(0.3)
                return
        except OSError:
            time.sleep(0.3)
    raise RuntimeError("服务未在 30s 内启动")


def main() -> int:
    proc = None
    spawned = "ARTIFACT_URL" not in os.environ
    if spawned:
        if DATA.exists():
            shutil.rmtree(DATA)
        venv_py = ROOT / ".venv" / "bin" / "python"
        py = str(venv_py) if venv_py.exists() else sys.executable
        logf = open(ROOT / "tests" / "server.log", "wb")
        proc = subprocess.Popen(
            [py, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", "8000"],
            cwd=str(ROOT), stdout=logf, stderr=subprocess.STDOUT, env={**os.environ, "ARTIFACT_DATA": str(DATA)},
        )
        wait_for_server(proc)
        print(f"服务已启动 (pid={proc.pid})，数据目录 {DATA}\n")

    try:
        # T0 初始状态：默认未挂卷，挂载点为空
        st = request("GET", "/api/status", want_status=200)[1]
        check("T0 启动默认未挂卷", st["mounted"] is None, str(st["mounted"]))
        check("T0 存在两块模拟卷 vol-1 / vol-2",
              [v["volume_id"] for v in st["volumes"]] == ["vol-1", "vol-2"],
              str(st["volumes"]))
        check("T0 挂载点空目录保持为空", st["mountpoint_empty"] is True, str(st["mountpoint_entries"]))

        # T1 脱挂状态直接上传 -> 409，且挂载点与卷目录都无任何文件
        data_a = payload(300 * 1024)
        status, detail = request("POST", "/api/artifacts/upload?volume_id=vol-1&filename=a.tar.gz",
                                 raw=data_a, headers={"Content-Type": "application/octet-stream"})
        check("T1 未挂卷上传被拒收 409", status == 409, str(detail))
        mp = request("GET", "/api/mountpoint", want_status=200)[1]
        check("T1 拒收后挂载点仍为空", mp["empty"] is True, str(mp["entries"]))
        check("T1 拒收后两块卷都没有残留文件",
              all(v["artifact_count"] == 0 and not v["staging_files"] for v in
                  request("GET", "/api/status")[1]["volumes"]))

        # T2 下载/列表在未挂卷时拒绝
        status, _ = request("GET", "/api/artifacts/download/a.tar.gz")
        check("T2 未挂卷下载被拒 409", status == 409)

        # T3 挂载 vol-1，卷号不符 -> 409；卷号相符 -> 成功并可下载，内容一致
        request("POST", "/api/mount", {"volume_id": "vol-1"}, want_status=200)
        status, detail = request("POST", "/api/artifacts/upload?volume_id=vol-2&filename=a.tar.gz",
                                 raw=data_a, headers={"Content-Type": "application/octet-stream"})
        check("T3 卷号不符上传被拒收 409", status == 409, str(detail))
        status, resp = request("POST", "/api/artifacts/upload?volume_id=vol-1&filename=a.tar.gz",
                               raw=data_a, headers={"Content-Type": "application/octet-stream"})
        check("T3 卷号相符上传发布成功", status == 200, str(resp))
        status, got = request("GET", "/api/artifacts/download/a.tar.gz", want_status=200)
        check("T3 下载内容与上传一致", isinstance(got, bytes) and sha256(got) == sha256(data_a))
        check("T3 挂载点目录始终为空（没写系统盘）",
              request("GET", "/api/mountpoint")[1]["empty"] is True)

        # T4 旧包在新包完整发布前仍可下载：慢传 b.tar.gz 期间反复下载 a.tar.gz
        big = payload(4 * 1024 * 1024)  # 4 MiB，慢速约 8 次读
        holder: dict = {}

        def do_slow_upload():
            holder["result"] = slow_upload("vol-1", "b.tar.gz", big, delay=0.25)

        t = threading.Thread(target=do_slow_upload)
        t.start()
        deadline = time.time() + 10
        while time.time() < deadline:
            vols = request("GET", "/api/status")[1]["volumes"]
            v1 = next(v for v in vols if v["volume_id"] == "vol-1")
            if v1["staging_files"]:
                break
            time.sleep(0.1)
        ok_old = True
        rounds = 0
        while t.is_alive() and rounds < 6:
            s, body = request("GET", "/api/artifacts/download/a.tar.gz")
            rounds += 1
            if s != 200 or not isinstance(body, bytes) or sha256(body) != sha256(data_a):
                ok_old = False
                break
            time.sleep(0.2)
        t.join()
        check("T4 慢上传期间出现 .staging 临时文件（新包未发布）", bool(v1["staging_files"]), str(v1))
        check("T4 新包发布前旧包 a.tar.gz 全程可下载且内容正确", ok_old, f"rounds={rounds}")
        check("T4 慢上传最终发布成功 200", holder["result"][0] == 200, str(holder["result"][1]))
        arts = request("GET", "/api/artifacts")[1]["artifacts"]
        check("T4 发布后列表只有正式包、无临时文件",
              {a["filename"] for a in arts} == {"a.tar.gz", "b.tar.gz"}
              and not any(".staging." in a["filename"] for a in arts), str(arts))

        # T5 上传中换卷：换卷先于发布生效 -> 409 回滚，不写新卷、不写挂载点
        big2 = payload(4 * 1024 * 1024)
        holder2: dict = {}

        def do_slow_upload2():
            holder2["result"] = slow_upload("vol-1", "c.tar.gz", big2, delay=0.25)

        t2 = threading.Thread(target=do_slow_upload2)
        t2.start()
        deadline = time.time() + 10
        while time.time() < deadline:
            vols = request("GET", "/api/status")[1]["volumes"]
            v1 = next(v for v in vols if v["volume_id"] == "vol-1")
            if v1["staging_files"]:
                break
            time.sleep(0.1)
        gen_before = request("GET", "/api/status")[1]["generation"]
        swap = request("POST", "/api/swap", {"volume_id": "vol-2"}, want_status=200)[1]
        check("T5 上传中换卷立即生效，generation 递增", swap["generation"] == gen_before + 1, str(swap))
        t2.join()
        up_status, up_body = holder2["result"]
        check("T5 换卷先于发布 -> 上传退回 409", up_status == 409, str(up_body))
        st = request("GET", "/api/status")[1]
        check("T5 当前挂载已切到 vol-2", st["mounted"] == "vol-2")
        v1 = next(v for v in st["volumes"] if v["volume_id"] == "vol-1")
        v2 = next(v for v in st["volumes"] if v["volume_id"] == "vol-2")
        check("T5 旧卷 vol-1 临时文件已清理，无 c.tar.gz",
              not v1["staging_files"] and v1["artifact_count"] == 2, str(v1))
        check("T5 新卷 vol-2 未被写入（无 c.tar.gz、无临时文件）",
              v2["artifact_count"] == 0 and not v2["staging_files"], str(v2))
        check("T5 挂载点空目录仍为空", st["mountpoint_empty"] is True, str(st["mountpoint_entries"]))
        fs_c = DATA / "volumes"
        leaked = [str(p) for p in fs_c.rglob("*c.tar.gz*")]
        check("T5 文件系统层面无 c.tar.gz/临时文件残留", not leaked, str(leaked))

        # T6 上传中卸载（脱挂）：同样 409 回滚
        request("POST", "/api/swap", {"volume_id": "vol-1"}, want_status=200)
        holder3: dict = {}

        def do_slow_upload3():
            holder3["result"] = slow_upload("vol-1", "d.tar.gz", payload(3 * 1024 * 1024), delay=0.25)

        t3 = threading.Thread(target=do_slow_upload3)
        t3.start()
        deadline = time.time() + 10
        while time.time() < deadline:
            v1 = next(v for v in request("GET", "/api/status")[1]["volumes"] if v["volume_id"] == "vol-1")
            if v1["staging_files"]:
                break
            time.sleep(0.1)
        request("POST", "/api/unmount", want_status=200)
        t3.join()
        check("T6 上传中脱挂 -> 上传退回 409", holder3["result"][0] == 409, str(holder3["result"][1]))
        check("T6 脱挂后状态为未挂卷", request("GET", "/api/status")[1]["mounted"] is None)
        check("T6 脱挂后挂载点仍为空目录", request("GET", "/api/mountpoint")[1]["empty"] is True)
        v1 = next(v for v in request("GET", "/api/status")[1]["volumes"] if v["volume_id"] == "vol-1")
        check("T6 旧卷临时文件已清理", not v1["staging_files"], str(v1))
        status, _ = request("POST", "/api/artifacts/upload?volume_id=vol-1&filename=x.tar.gz",
                            raw=b"x", headers={"Content-Type": "application/octet-stream"})
        check("T6 脱挂期间新上传一律拒收", status == 409)

        # T7 重新挂载 vol-2：卷之间数据隔离，vol-1 的包不可见
        request("POST", "/api/mount", {"volume_id": "vol-2"}, want_status=200)
        arts2 = request("GET", "/api/artifacts")[1]["artifacts"]
        check("T7 vol-2 上看不到 vol-1 的制品", arts2 == [], str(arts2))
        status, _ = request("GET", "/api/artifacts/download/a.tar.gz")
        check("T7 新卷上旧卷文件名下载 404", status == 404)
        data_e = payload(200 * 1024)
        request("POST", "/api/artifacts/upload?volume_id=vol-2&filename=e.tar.gz",
                raw=data_e, headers={"Content-Type": "application/octet-stream"}, want_status=200)
        status, got = request("GET", "/api/artifacts/download/e.tar.gz", want_status=200)
        check("T7 vol-2 自身上传/下载正常", sha256(got) == sha256(data_e))

        # T8 重复挂载冲突与同卷幂等
        status, _ = request("POST", "/api/mount", {"volume_id": "vol-1"})
        check("T8 已挂 vol-2 时挂载别的卷 -> 409", status == 409)
        r = request("POST", "/api/mount", {"volume_id": "vol-2"}, want_status=200)[1]
        check("T8 同卷重复挂载幂等、generation 不变", r["changed"] is False)

        # T9 最终全面核对挂载点
        check("T9 全程挂载点目录为空（系统盘安全）", request("GET", "/api/mountpoint")[1]["empty"] is True)

    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()

    print(f"\n结果：{PASS} 通过，{FAIL} 失败")
    if FAILS:
        print("失败项：")
        for f in FAILS:
            print(" -", f)
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
