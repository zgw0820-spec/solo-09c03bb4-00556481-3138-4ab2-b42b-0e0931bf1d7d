#!/usr/bin/env python3
"""端到端实测：同名两版发布、回退互换、乐观并发、上传/回退交错、崩溃恢复。

仅使用标准库。两种运行方式：
  .venv/bin/python -I tests/e2e_test.py                 # 自行拉起 uvicorn 子进程（含崩溃/重启用例）
  ARTIFACT_URL=http://127.0.0.1:8000 .venv/bin/python -I tests/e2e_test.py  # 复用已运行服务（跳过崩溃用例）
"""
from __future__ import annotations

import hashlib
import http.client
import json
import os
import random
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
KNOWN_SHAS: set[str] = set()  # 所有曾上传内容的 sha，混沌阶段据此校验下载内容合法


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
    else:
        FAIL += 1
        FAILS.append(f"{name}: {detail}")
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail and not cond else ""))


def request(method: str, path: str, body=None, raw: bytes | None = None,
            headers: dict | None = None, want_status: int | None = None):
    data = None
    hdr = headers or {}
    if raw is not None:
        data = raw
    elif body is not None:
        data = json.dumps(body).encode()
        hdr.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(BASE + path, data=data, headers=hdr, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            payload, status = resp.read(), resp.status
    except urllib.error.HTTPError as e:
        payload, status = e.read(), e.code
    try:
        parsed = json.loads(payload)
    except (json.JSONDecodeError, UnicodeDecodeError):
        parsed = payload
    if want_status is not None and status != want_status:
        raise AssertionError(f"{method} {path} 期望 {want_status}，实际 {status}: {parsed}")
    return status, parsed


BLOCK = bytes((i * 7 + 3) & 0xFF for i in range(256 * 1024))


def payload(size: int, seed: int = 0) -> bytes:
    data = (BLOCK * (size // len(BLOCK) + 1))[:size]
    if seed:
        data = bytes((b ^ (seed * 31 + 7)) & 0xFF for b in data)
    KNOWN_SHAS.add(hashlib.sha256(data).hexdigest())
    return data


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class PacedBody:
    """慢速请求体：每次只读 128 KiB 并休眠，让回退/换卷/SIGKILL 能在上传期间发生。"""

    def __init__(self, data: bytes, chunk: int = 128 * 1024, delay: float = 0.25):
        self.data, self.chunk, self.delay = data, chunk, delay
        self.view, self.pos = memoryview(data), 0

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
    try:
        conn.send(PacedBody(data, delay=delay))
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


class ServerHarness:
    """可反复 SIGKILL + 重启的服务进程管理。"""

    def __init__(self) -> None:
        self.proc: subprocess.Popen | None = None
        self.logf = open(ROOT / "tests" / "server.log", "wb")
        venv_py = ROOT / ".venv" / "bin" / "python"
        self.py = str(venv_py) if venv_py.exists() else sys.executable

    def start(self) -> None:
        self.proc = subprocess.Popen(
            [self.py, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", "8000"],
            cwd=str(ROOT), stdout=self.logf, stderr=subprocess.STDOUT,
            env={**os.environ, "ARTIFACT_DATA": str(DATA)},
        )
        wait_for_server(self.proc)

    def kill(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=10)
        self.proc = None

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.proc = None
        self.logf.close()


def wait_staging(volume_id: str, timeout: float = 10.0) -> bool:
    pdir = DATA / "volumes" / volume_id / "packages"
    deadline = time.time() + timeout
    while time.time() < deadline:
        if any(p.name.startswith(".staging.") for p in pdir.glob(".staging.*")):
            return True
        time.sleep(0.1)
    return False


def fs_invariants(volume_id: str) -> tuple[bool, str]:
    """磁盘不变量：无 staging 残留；current/prev 内容与清单引用完全一致。"""
    vdir = DATA / "volumes" / volume_id
    pdir = vdir / "packages"
    staging = [p.name for p in pdir.glob(".staging.*")]
    if staging:
        return False, f"staging 残留: {staging}"
    manifest = json.loads((vdir / "manifest.json").read_text(encoding="utf-8"))
    on_disk = {p.name for p in (pdir / "blobs").iterdir() if p.is_file()}
    refs: set[str] = set()
    for item in manifest["artifacts"].values():
        for key, expect_slot in (("current", "current"), ("previous", "prev")):
            ref = item.get(key)
            if ref is None:
                continue
            # 逻辑槽位标记必须与键一致（回退互换后由服务端整体交换引用）
            if ref.get("slot") != expect_slot:
                return False, f"{key} 引用槽位标记非法: {ref}"
            refs.add(ref["blob"])
    if on_disk != refs:
        return False, f"blobs 目录与清单引用不一致: disk={sorted(on_disk)} ref={sorted(refs)}"
    # 引用的 blob 必须真实可读
    for blob in refs:
        if not (pdir / "blobs" / blob).is_file():
            return False, f"blob 缺失: {blob}"
    return True, "ok"


def main() -> int:
    harness = None
    spawned = "ARTIFACT_URL" not in os.environ
    if spawned:
        if DATA.exists():
            shutil.rmtree(DATA)
        harness = ServerHarness()
        harness.start()
        print(f"服务已启动 (pid={harness.proc.pid})，数据目录 {DATA}\n")

    try:
        # T0 初始状态与脱挂拒收
        st = request("GET", "/api/status", want_status=200)[1]
        check("T0 启动默认未挂卷", st["mounted"] is None, str(st["mounted"]))
        check("T0 存在两块模拟卷 vol-1 / vol-2",
              [v["volume_id"] for v in st["volumes"]] == ["vol-1", "vol-2"], str(st["volumes"]))
        check("T0 挂载点空目录保持为空", st["mountpoint_empty"] is True)
        d0 = payload(300 * 1024, seed=1)
        status, detail = request("POST", "/api/artifacts/upload?volume_id=vol-1&filename=a.tar.gz",
                                 raw=d0, headers={"Content-Type": "application/octet-stream"})
        check("T0 未挂卷上传被拒收 409", status == 409, str(detail))
        status, _ = request("GET", "/api/artifacts/download/a.tar.gz")
        check("T0 未挂卷下载被拒 409", status == 409)
        check("T0 拒收后无任何文件残留",
              all(v["blob_count"] == 0 and not v["staging_files"]
                  for v in request("GET", "/api/status")[1]["volumes"]))

        request("POST", "/api/mount", {"volume_id": "vol-1"}, want_status=200)
        check("T0 挂卷后生成 manifest.json", (DATA / "volumes" / "vol-1" / "manifest.json").is_file())

        # T1 卷号不符拒收；首次发布 v1：无 prev，下载内容一致，地址不变
        status, detail = request("POST", "/api/artifacts/upload?volume_id=vol-2&filename=a.tar.gz",
                                 raw=d0, headers={"Content-Type": "application/octet-stream"})
        check("T1 卷号不符上传被拒收 409", status == 409, str(detail))
        r1 = request("POST", "/api/artifacts/upload?volume_id=vol-1&filename=a.tar.gz",
                     raw=d0, headers={"Content-Type": "application/octet-stream"}, want_status=200)[1]
        check("T1 首次发布 revision=1 且无上一版", r1["revision"] == 1 and r1["previous_blob"] is None, str(r1))
        status, got = request("GET", "/api/artifacts/download/a.tar.gz", want_status=200)
        check("T1 原下载地址取当前版，内容一致", isinstance(got, bytes) and sha256(got) == sha256(d0))
        arts = request("GET", "/api/artifacts")[1]["artifacts"]
        view = next(x for x in arts if x["filename"] == "a.tar.gz")
        check("T1 列表：can_rollback=False", view["can_rollback"] is False and view["previous_blob"] is None)
        status, _ = request("POST", "/api/artifacts/rollback",
                            {"volume_id": "vol-1", "filename": "a.tar.gz",
                             "revision": 1, "current_blob": r1["current_blob"]})
        check("T1 无上一版时回退被拒 409", status == 409)

        # T2 同名再发布 v2：新包当前版、换下的 v1 成为上一版
        d1 = payload(400 * 1024, seed=2)
        r2 = request("POST", "/api/artifacts/upload?volume_id=vol-1&filename=a.tar.gz",
                     raw=d1, headers={"Content-Type": "application/octet-stream"}, want_status=200)[1]
        check("T2 第二次发布 revision=2，上一版指向 v1 的 blob",
              r2["revision"] == 2 and r2["previous_blob"] == r1["current_blob"], str(r2))
        status, got = request("GET", "/api/artifacts/download/a.tar.gz", want_status=200)
        check("T2 同一下载地址现在取到 v2 内容", sha256(got) == sha256(d1))
        ok_fs, msg = fs_invariants("vol-1")
        check("T2 磁盘布局 current/prev 与清单一致", ok_fs, msg)

        # T3 回退：两版互换，下载地址不变但内容回到 v1
        rb1 = request("POST", "/api/artifacts/rollback",
                      {"volume_id": "vol-1", "filename": "a.tar.gz",
                       "revision": 2, "current_blob": r2["current_blob"]}, want_status=200)[1]
        check("T3 回退后 current 变为 v1 blob、prev 变为 v2 blob",
              rb1["artifact"]["current_blob"] == r1["current_blob"]
              and rb1["artifact"]["previous_blob"] == r2["current_blob"], str(rb1))
        check("T3 回退后 revision 递增到 3", rb1["artifact"]["revision"] == 3)
        status, got = request("GET", "/api/artifacts/download/a.tar.gz", want_status=200)
        check("T3 回退后原下载地址取到 v1 内容", sha256(got) == sha256(d0))
        # 再回退一次：互换回来
        rb2 = request("POST", "/api/artifacts/rollback",
                      {"volume_id": "vol-1", "filename": "a.tar.gz",
                       "revision": 3, "current_blob": r1["current_blob"]}, want_status=200)[1]
        check("T3 再次回退互换回 v2", rb2["artifact"]["current_blob"] == r2["current_blob"])
        status, got = request("GET", "/api/artifacts/download/a.tar.gz", want_status=200)
        check("T3 再次回退后下载取到 v2 内容", sha256(got) == sha256(d1))

        # T4 乐观并发：页面所见状态过期 / 卷已变 -> 409 stale，不执行回退
        status, body = request("POST", "/api/artifacts/rollback",
                               {"volume_id": "vol-1", "filename": "a.tar.gz",
                                "revision": 2, "current_blob": r2["current_blob"]})  # revision 已到 4
        check("T4 旧 revision 回退被拒 409 且带 stale 标记", status == 409 and body.get("stale") is True, str(body))
        status, body = request("POST", "/api/artifacts/rollback",
                               {"volume_id": "vol-1", "filename": "a.tar.gz",
                                "revision": 4, "current_blob": "deadbeef-stale-blob"})
        check("T4 旧 current_blob 回退被拒 409 stale", status == 409 and body.get("stale") is True, str(body))
        request("POST", "/api/mount", {"volume_id": "vol-2"}, want_status=409)
        request("POST", "/api/swap", {"volume_id": "vol-2"}, want_status=200)
        status, body = request("POST", "/api/artifacts/rollback",
                               {"volume_id": "vol-1", "filename": "a.tar.gz",
                                "revision": 4, "current_blob": r2["current_blob"]})
        check("T4 页面所见卷与当前挂载卷不符 -> 409 stale", status == 409 and body.get("stale") is True, str(body))
        check("T4 拒绝回退后 vol-2 仍为空",
              request("GET", "/api/artifacts")[1]["artifacts"] == [])
        request("POST", "/api/swap", {"volume_id": "vol-1"}, want_status=200)
        status, got = request("GET", "/api/artifacts/download/a.tar.gz", want_status=200)
        check("T4 被拒回退未改变任何版本，仍为 v2", sha256(got) == sha256(d1))

        # T5 慢上传期间旧版持续可下载
        big = payload(4 * 1024 * 1024, seed=5)
        holder: dict = {}
        t = threading.Thread(target=lambda: holder.update(result=slow_upload("vol-1", "b.tar.gz", big)))
        t.start()
        check("T5 等待 .staging 临时文件出现", wait_staging("vol-1"))
        ok_old, rounds = True, 0
        while t.is_alive() and rounds < 6:
            s, body = request("GET", "/api/artifacts/download/a.tar.gz")
            rounds += 1
            if s != 200 or sha256(body) != sha256(d1):
                ok_old = False
                break
            time.sleep(0.2)
        t.join()
        check("T5 慢上传期间当前版 a.tar.gz 全程可下载", ok_old, f"rounds={rounds}")
        check("T5 慢上传发布成功 200", holder["result"][0] == 200, str(holder["result"][1]))

        # T6 回退与上传交错：回退先成功 -> 进行中的同名上传必须退回
        # 先让 a.tar.gz 具备上一版（当前 v2、上一版 v1），从 T3/T4 结束即此状态
        arts = request("GET", "/api/artifacts")[1]["artifacts"]
        a_view = next(x for x in arts if x["filename"] == "a.tar.gz")
        check("T6 前置：a.tar.gz 同时有当前版与上一版", a_view["can_rollback"] is True, str(a_view))
        cur_before = a_view["current_blob"]
        prev_before = a_view["previous_blob"]
        interleave_data = payload(4 * 1024 * 1024, seed=6)
        holder2: dict = {}
        t2 = threading.Thread(target=lambda: holder2.update(
            result=slow_upload("vol-1", "a.tar.gz", interleave_data)))
        t2.start()
        check("T6 等待交错上传的 .staging 出现", wait_staging("vol-1"))
        rb = request("POST", "/api/artifacts/rollback",
                     {"volume_id": "vol-1", "filename": "a.tar.gz",
                      "revision": a_view["revision"], "current_blob": cur_before},
                     want_status=200)[1]
        check("T6 上传未结束时回退成功，两版互换",
              rb["artifact"]["current_blob"] == prev_before
              and rb["artifact"]["previous_blob"] == cur_before, str(rb))
        t2.join()
        up_status, up_body = holder2["result"]
        check("T6 回退先成功 -> 同名上传退回 409", up_status == 409, str(up_body))
        status, got = request("GET", "/api/artifacts/download/a.tar.gz", want_status=200)
        check("T6 退回的上传内容绝不可下载（当前为回退后的 v1）", sha256(got) == sha256(d0))
        ok_fs, msg = fs_invariants("vol-1")
        check("T6 回退后临时文件清理、磁盘无残留", ok_fs, msg)
        st = request("GET", "/api/status")[1]
        check("T6 挂载点目录始终为空", st["mountpoint_empty"] is True)

        # T7 第三次发布：每次只留换下的包，再上一版被淘汰
        # 现状 a: current=v1(blob r1), prev=v2(blob r2)；发布 v3 后 prev 应为 v1，v2 被淘汰
        d3 = payload(350 * 1024, seed=7)
        r3 = request("POST", "/api/artifacts/upload?volume_id=vol-1&filename=a.tar.gz",
                     raw=d3, headers={"Content-Type": "application/octet-stream"}, want_status=200)[1]
        check("T7 发布 v3 后上一版是刚换下的 v1",
              r3["previous_blob"] == r1["current_blob"] and r3["current_blob"] != r2["current_blob"], str(r3))
        ok_fs, msg = fs_invariants("vol-1")
        check("T7 被淘汰的上一版 blob 已删除、磁盘与清单一致", ok_fs, msg)
        # 注意：目录里还包含 T5 发布的 b.tar.gz，因此按“全部制品引用”核对整个 blobs 目录
        all_artifacts = json.loads((DATA / "volumes" / "vol-1" / "manifest.json").read_text())["artifacts"]
        expect = {ref["blob"] for item in all_artifacts.values()
                  for ref in (item.get("current"), item.get("previous"))
                  if isinstance(ref, dict) and ref.get("blob")}
        blob_files = {p.name for p in (DATA / "volumes" / "vol-1" / "packages" / "blobs").iterdir()}
        check("T7 blobs 目录与清单所有引用完全一致（每次发布只留两版、无孤儿）",
              blob_files == expect, f"disk={sorted(blob_files)} expect={sorted(expect)}")
        check("T7 上一版正是本次发布换下的包",
              r3["previous_blob"] == all_artifacts["a.tar.gz"]["previous"]["blob"])
        status, got = request("GET", "/api/artifacts/download/a.tar.gz", want_status=200)
        check("T7 当前版为 v3 内容", sha256(got) == sha256(d3))

        # T8 卷间隔离
        request("POST", "/api/swap", {"volume_id": "vol-2"}, want_status=200)
        check("T8 vol-2 看不到 vol-1 的制品", request("GET", "/api/artifacts")[1]["artifacts"] == [])
        status, _ = request("GET", "/api/artifacts/download/a.tar.gz")
        check("T8 vol-2 下载 vol-1 文件名 404", status == 404)
        e1 = payload(200 * 1024, seed=8)
        request("POST", "/api/artifacts/upload?volume_id=vol-2&filename=e.tar.gz",
                raw=e1, headers={"Content-Type": "application/octet-stream"}, want_status=200)
        status, got = request("GET", "/api/artifacts/download/e.tar.gz", want_status=200)
        check("T8 vol-2 自身上传/下载正常", sha256(got) == sha256(e1))
        r_mount = request("POST", "/api/mount", {"volume_id": "vol-2"}, want_status=200)[1]
        check("T8 同卷重复挂载幂等、generation 不变", r_mount["changed"] is False)
        request("POST", "/api/swap", {"volume_id": "vol-1"}, want_status=200)

        # ---------- 以下为崩溃/重启用例，仅子进程模式执行 ----------
        if harness is not None:
            # T9 上传中途 SIGKILL：重启重新挂卷后只剩操作前状态，临时文件被回收
            kill_data = payload(5 * 1024 * 1024, seed=9)
            holder3: dict = {}
            t3 = threading.Thread(target=lambda: holder3.update(
                result=slow_upload("vol-1", "kill-upload.tar.gz", kill_data, delay=0.2)))
            t3.start()
            check("T9 等待中断上传的 .staging 出现", wait_staging("vol-1"))
            harness.kill()
            t3.join()
            check("T9 进程被 SIGKILL，上传连接中断", holder3["result"][0] is None, str(holder3["result"][1]))
            # 重启后默认未挂卷；重新挂卷触发恢复
            harness.start()
            request("POST", "/api/mount", {"volume_id": "vol-1"}, want_status=200)
            ok_fs, msg = fs_invariants("vol-1")
            check("T9 重启恢复后无 staging 残留、无孤儿 blob", ok_fs, msg)
            names = {x["filename"] for x in request("GET", "/api/artifacts")[1]["artifacts"]}
            check("T9 中断的上传从未进入清单（无 kill-upload.tar.gz）",
                  "kill-upload.tar.gz" not in names, str(names))
            status, got = request("GET", "/api/artifacts/download/a.tar.gz", want_status=200)
            check("T9 操作前已提交的当前版 v3 未丢", sha256(got) == sha256(d3))
            check("T9 恢复后挂载点仍为空", request("GET", "/api/mountpoint")[1]["empty"] is True)

            # T10 已报成功的发布在 SIGKILL 重启后不丢
            d4 = payload(256 * 1024, seed=10)
            request("POST", "/api/artifacts/upload?volume_id=vol-1&filename=survive.tar.gz",
                    raw=d4, headers={"Content-Type": "application/octet-stream"}, want_status=200)
            harness.kill()
            harness.start()
            request("POST", "/api/mount", {"volume_id": "vol-1"}, want_status=200)
            status, got = request("GET", "/api/artifacts/download/survive.tar.gz", want_status=200)
            check("T10 已成功发布的制品重启后仍可下载且内容一致",
                  isinstance(got, bytes) and sha256(got) == sha256(d4))

            # T11 已报成功的回退在 SIGKILL 重启后不丢
            arts = request("GET", "/api/artifacts")[1]["artifacts"]
            sv = next(x for x in arts if x["filename"] == "survive.tar.gz")
            d5 = payload(256 * 1024, seed=11)
            request("POST", "/api/artifacts/upload?volume_id=vol-1&filename=survive.tar.gz",
                    raw=d5, headers={"Content-Type": "application/octet-stream"}, want_status=200)
            arts = request("GET", "/api/artifacts")[1]["artifacts"]
            sv2 = next(x for x in arts if x["filename"] == "survive.tar.gz")
            request("POST", "/api/artifacts/rollback",
                    {"volume_id": "vol-1", "filename": "survive.tar.gz",
                     "revision": sv2["revision"], "current_blob": sv2["current_blob"]},
                    want_status=200)
            status, got = request("GET", "/api/artifacts/download/survive.tar.gz", want_status=200)
            check("T11 回退后下载取到第一版内容", sha256(got) == sha256(d4))
            harness.kill()
            harness.start()
            request("POST", "/api/mount", {"volume_id": "vol-1"}, want_status=200)
            status, got = request("GET", "/api/artifacts/download/survive.tar.gz", want_status=200)
            check("T11 已成功的回退重启后不丢（仍为第一版）", sha256(got) == sha256(d4))
            ok_fs, msg = fs_invariants("vol-1")
            check("T11 重启后磁盘与清单一致", ok_fs, msg)

            # T12 混沌：发布/回退/慢上传中随机 SIGKILL，反复重启，只校验不变量
            rng = random.Random(20261203)
            chaos_names = ["chaos-a.tar.gz", "chaos-b.tar.gz"]
            payloads = {n: [payload(128 * 1024, seed=20 + i) for i in range(4)] for n in chaos_names}
            for round_no in range(14):
                name = chaos_names[round_no % 2]
                choice = rng.choice(["publish-kill", "publish-ok", "rollback-kill", "rollback-ok"])
                if choice.startswith("publish"):
                    data = rng.choice(payloads[name])
                    holder4: dict = {}
                    th = threading.Thread(target=lambda: holder4.update(
                        result=slow_upload("vol-1", name, data, delay=0.05)))
                    th.start()
                    if choice == "publish-kill":
                        time.sleep(rng.uniform(0.05, 0.5))
                        harness.kill()
                        th.join()
                    else:
                        th.join()
                        check(f"T12.{round_no} 正常发布返回 200",
                              holder4["result"][0] == 200, str(holder4["result"][1]))
                else:
                    arts = request("GET", "/api/artifacts")[1]["artifacts"]
                    view = next((x for x in arts if x["filename"] == name and x["can_rollback"]), None)
                    if view is not None:
                        th = threading.Thread(target=lambda: request(
                            "POST", "/api/artifacts/rollback",
                            {"volume_id": "vol-1", "filename": name,
                             "revision": view["revision"], "current_blob": view["current_blob"]}))
                        th.start()
                        if choice == "rollback-kill":
                            time.sleep(rng.uniform(0.0, 0.15))
                        th.join()
                    if choice.endswith("kill"):
                        harness.kill()
                # 无论上一步发生什么，重启 + 重新挂卷后系统必须自洽
                if harness.proc is None:
                    harness.start()
                request("POST", "/api/mount", {"volume_id": "vol-1"}, want_status=200)
                ok_fs, msg = fs_invariants("vol-1")
                check(f"T12.{round_no} 混沌后不变量成立（{choice}）", ok_fs, msg)
                check(f"T12.{round_no} 混沌后挂载点为空",
                      request("GET", "/api/mountpoint")[1]["empty"] is True)
                # 每个可下载制品的内容必须是历史上传过的合法内容
                for art in request("GET", "/api/artifacts")[1]["artifacts"]:
                    s, body = request("GET", f"/api/artifacts/download/{urllib.request.quote(art['filename'])}")
                    check(f"T12.{round_no} {art['filename']} 下载内容合法",
                          s == 200 and isinstance(body, bytes) and sha256(body) in KNOWN_SHAS)

            # T13 恢复也覆盖第二块卷
            harness.kill()
            harness.start()
            request("POST", "/api/mount", {"volume_id": "vol-2"}, want_status=200)
            ok_fs, msg = fs_invariants("vol-2")
            check("T13 vol-2 重启恢复后磁盘与清单一致", ok_fs, msg)
            status, got = request("GET", "/api/artifacts/download/e.tar.gz", want_status=200)
            check("T13 vol-2 已提交数据重启后不丢", sha256(got) == sha256(e1))
        else:
            print("\n(ARTIFACT_URL 模式：跳过 T9-T13 崩溃/重启用例)\n")

        # T14 全程收尾：挂载点为空
        check("T14 全程挂载点目录为空（系统盘安全）",
              request("GET", "/api/mountpoint")[1]["empty"] is True)

    finally:
        if harness is not None:
            harness.stop()

    print(f"\n结果：{PASS} 通过，{FAIL} 失败")
    if FAILS:
        print("失败项：")
        for f in FAILS:
            print(" -", f)
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
