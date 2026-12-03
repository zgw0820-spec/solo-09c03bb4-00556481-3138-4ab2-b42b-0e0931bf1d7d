"""制品发布页服务。

用本地目录模拟“同一挂载点上的两块卷 + 卸载后露出的空目录”：

- DATA/mountpoint/            挂载点目录，应用永远不直接往里写，卸载后它就是露出的空目录
- DATA/volumes/<卷号>/packages/  两块（或多块）卷的后备目录，挂载时应用把读写定向到当前卷
- DATA/staging/               备用暂存目录（当前实现把临时文件放在目标卷内，见下）

发布采用“同目录临时文件 + os.replace 原子改名”：新包完整落盘并 fsync 前，
对外列表/下载只认正式文件名，因此旧包在新包发布完成前始终可下载。

换卷/卸载只会让挂载代号（generation）递增；上传在提交发布前在锁内复核代号，
代号变化即回滚删除临时文件，绝不写到新卷或挂载点空目录。
"""

from __future__ import annotations

import asyncio
import os
import re
import uuid
from pathlib import Path

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from starlette.concurrency import run_in_threadpool

DATA_ROOT = Path(os.environ.get("ARTIFACT_DATA", str(Path(__file__).resolve().parent.parent / "data")))
VOLUMES_ROOT = DATA_ROOT / "volumes"
MOUNTPOINT = DATA_ROOT / "mountpoint"
STAGING_ROOT = DATA_ROOT / "staging"
DEFAULT_VOLUMES = ["vol-1", "vol-2"]

VOLUME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
FILENAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
STAGING_PREFIX = ".staging."
MAX_UPLOAD_BYTES = 2 * 1024 * 1024 * 1024  # 2 GiB 防护上限


class RollbackError(Exception):
    """上传过程中挂载状态变化，需要回滚。"""


class MountState:
    """内存中的挂载状态机。单进程内用 asyncio.Lock 保证原子性。"""

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.mounted: str | None = None  # 当前挂载在挂载点上的卷号
        self.generation: int = 0  # 每次挂载/换卷/卸载递增，上传提交前据此复核
        self.active_uploads: int = 0


state = MountState()


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 启动初始化：挂载点空目录、暂存目录、两块默认卷（幂等）
    MOUNTPOINT.mkdir(parents=True, exist_ok=True)
    STAGING_ROOT.mkdir(parents=True, exist_ok=True)
    VOLUMES_ROOT.mkdir(parents=True, exist_ok=True)
    for vid in DEFAULT_VOLUMES:
        vdir = volume_dir(vid)
        (vdir / "packages").mkdir(parents=True, exist_ok=True)
        meta = vdir / "volume.meta"
        if not meta.exists():
            meta.write_text(f"volume_id={vid}\n", encoding="utf-8")
    yield


app = FastAPI(title="构建制品发布页", version="1.0.0", lifespan=lifespan)


# ---------------------------------------------------------------- 路径与校验

def volume_dir(volume_id: str) -> Path:
    return VOLUMES_ROOT / volume_id


def packages_dir(volume_id: str) -> Path:
    return volume_dir(volume_id) / "packages"


def validate_volume_id(volume_id: str) -> None:
    if not VOLUME_RE.fullmatch(volume_id or ""):
        raise HTTPException(status_code=400, detail="非法卷号")


def validate_filename(filename: str) -> None:
    if not FILENAME_RE.fullmatch(filename or "") or filename.startswith(STAGING_PREFIX):
        raise HTTPException(status_code=400, detail="非法文件名")


def require_volume_exists(volume_id: str) -> None:
    if not (volume_dir(volume_id) / "volume.meta").is_file():
        raise HTTPException(status_code=404, detail=f"卷 {volume_id} 不存在")


def list_dir_names(path: Path) -> list[str]:
    if not path.is_dir():
        return []
    return sorted(p.name for p in path.iterdir())


# ---------------------------------------------------------------- 启动初始化（见 lifespan）

# ---------------------------------------------------------------- 页面与状态

@app.get("/", response_class=HTMLResponse)
async def index() -> HTMLResponse:
    html_path = Path(__file__).resolve().parent / "index.html"
    return HTMLResponse(html_path.read_text(encoding="utf-8"))


def volume_snapshot() -> dict:
    volumes = []
    for vpath in sorted(VOLUMES_ROOT.iterdir()) if VOLUMES_ROOT.is_dir() else []:
        if not vpath.is_dir() or not (vpath / "volume.meta").is_file():
            continue
        pdir = vpath / "packages"
        staging = []
        if pdir.is_dir():
            files = []
            for p in pdir.iterdir():
                if not p.is_file():
                    continue
                if p.name.startswith(STAGING_PREFIX):
                    staging.append(p.name)
                else:
                    files.append(p)
        else:
            files = []
        volumes.append(
            {
                "volume_id": vpath.name,
                "artifact_count": len(files),
                "total_bytes": sum(p.stat().st_size for p in files),
                "staging_files": sorted(staging),
            }
        )
    return {
        "mounted": state.mounted,
        "generation": state.generation,
        "active_uploads": state.active_uploads,
        "mountpoint_entries": list_dir_names(MOUNTPOINT),
        "mountpoint_empty": not any(MOUNTPOINT.iterdir()) if MOUNTPOINT.is_dir() else True,
        "volumes": volumes,
    }


@app.get("/api/status")
async def get_status() -> dict:
    return volume_snapshot()


@app.get("/api/mountpoint")
async def inspect_mountpoint() -> dict:
    """直接查看挂载点目录内容：任何时候都应为空，证明脱挂后不会写系统盘。"""
    entries = list_dir_names(MOUNTPOINT)
    return {"mountpoint": str(MOUNTPOINT), "entries": entries, "empty": not entries}


# ---------------------------------------------------------------- 卷管理

@app.post("/api/volumes")
async def create_volume(payload: dict | None = None) -> dict:
    volume_id = (payload or {}).get("volume_id", "")
    validate_volume_id(volume_id)
    vdir = volume_dir(volume_id)
    async with state.lock:
        if vdir.exists():
            raise HTTPException(status_code=409, detail=f"卷 {volume_id} 已存在")
        (vdir / "packages").mkdir(parents=True)
        (vdir / "volume.meta").write_text(f"volume_id={volume_id}\n", encoding="utf-8")
    return {"ok": True, "volume_id": volume_id}


@app.post("/api/mount")
async def mount_volume(payload: dict) -> dict:
    volume_id = payload.get("volume_id", "")
    validate_volume_id(volume_id)
    require_volume_exists(volume_id)
    async with state.lock:
        if state.mounted is not None and state.mounted != volume_id:
            raise HTTPException(
                status_code=409,
                detail=f"已挂载 {state.mounted}，请先卸载或使用换卷接口",
            )
        if state.mounted == volume_id:
            return {"ok": True, "mounted": state.mounted, "generation": state.generation, "changed": False}
        state.mounted = volume_id
        state.generation += 1
        return {"ok": True, "mounted": volume_id, "generation": state.generation, "changed": True}


@app.post("/api/unmount")
async def unmount_volume() -> dict:
    async with state.lock:
        previous = state.mounted
        state.mounted = None
        state.generation += 1
    return {"ok": True, "previous": previous, "generation": state.generation}


@app.post("/api/swap")
async def swap_volume(payload: dict) -> dict:
    """原子换卷：一次锁内完成卸载旧卷+挂载新卷，generation 只跳一次。"""
    volume_id = payload.get("volume_id", "")
    validate_volume_id(volume_id)
    require_volume_exists(volume_id)
    async with state.lock:
        previous = state.mounted
        if previous == volume_id:
            return {"ok": True, "mounted": volume_id, "generation": state.generation, "changed": False}
        state.mounted = volume_id
        state.generation += 1
        return {"ok": True, "previous": previous, "mounted": volume_id, "generation": state.generation, "changed": True}


# ---------------------------------------------------------------- 制品列表/下载

@app.get("/api/artifacts")
async def list_artifacts() -> dict:
    async with state.lock:
        mounted = state.mounted
        if mounted is None:
            return {"mounted": None, "generation": state.generation, "artifacts": []}
        pdir = packages_dir(mounted)
    artifacts = []
    for p in sorted(pdir.iterdir()) if pdir.is_dir() else []:
        if not p.is_file() or p.name.startswith(STAGING_PREFIX):
            continue  # 未发布的临时文件对外不可见，旧包保持可下载
        st = p.stat()
        artifacts.append({"filename": p.name, "size": st.st_size, "mtime": int(st.st_mtime)})
    return {"mounted": mounted, "generation": state.generation, "artifacts": artifacts}


@app.get("/api/artifacts/download/{filename}")
async def download_artifact(filename: str):
    validate_filename(filename)
    async with state.lock:
        if state.mounted is None:
            raise HTTPException(status_code=409, detail="当前未挂卷，拒绝读取")
        target = packages_dir(state.mounted) / filename
        if not target.is_file() or target.name.startswith(STAGING_PREFIX):
            raise HTTPException(status_code=404, detail="制品不存在")
        st = await run_in_threadpool(target.stat)
        fh = await run_in_threadpool(target.open, "rb")  # 锁内打开，杜绝换卷竞态

    async def iter_file():
        try:
            while True:
                chunk = await run_in_threadpool(fh.read, 1024 * 1024)
                if not chunk:
                    break
                yield chunk
        finally:
            await run_in_threadpool(fh.close)  # 客户端断连也能关闭句柄

    headers = {
        "Content-Disposition": f'attachment; filename="{filename}"',
        "Content-Length": str(st.st_size),
    }
    return StreamingResponse(iter_file(), media_type="application/octet-stream", headers=headers)


# ---------------------------------------------------------------- 上传发布

@app.post("/api/artifacts/upload")
async def upload_artifact(request: Request, volume_id: str, filename: str):
    """按页面所选卷号上传构建包。

    1. 入口锁内校验：未挂卷 -> 409；卷号与当前挂载不符 -> 409；记录 generation。
    2. 临时文件写在“入口时捕获的那块卷”的 packages 目录内（同文件系统，
       保证最后 os.replace 是原子改名），列表/下载均隐藏 .staging. 文件。
    3. 流式接收期间若 generation 变化，提前中止。
    4. 提交时再次锁内复核挂载卷与 generation，不符即删除临时文件并 409 回滚，
       新卷与挂载点空目录全程不会被写入。
    """
    validate_volume_id(volume_id)
    validate_filename(filename)

    async with state.lock:
        if state.mounted is None:
            raise HTTPException(status_code=409, detail="当前未挂卷，拒绝上传")
        if state.mounted != volume_id:
            raise HTTPException(
                status_code=409,
                detail=f"卷号不符：页面指定 {volume_id}，当前挂载 {state.mounted}",
            )
        generation_at_start = state.generation
        target_dir = packages_dir(volume_id)
        tmp_path = target_dir / f"{STAGING_PREFIX}{uuid.uuid4().hex}.{filename}"
        final_path = target_dir / filename
        state.active_uploads += 1

    # 目录已在启动时建好；这里不持锁做阻塞 IO
    await run_in_threadpool(target_dir.mkdir, parents=True, exist_ok=True)

    published = False
    fh = None
    try:
        fh = await run_in_threadpool(tmp_path.open, "wb")
        written = 0
        async for chunk in request.stream():
            if state.generation != generation_at_start:
                raise RollbackError("上传期间发生换卷/卸载，提前中止")
            written += len(chunk)
            if written > MAX_UPLOAD_BYTES:
                raise HTTPException(status_code=413, detail="超过最大上传体积")
            await run_in_threadpool(fh.write, chunk)
        await run_in_threadpool(fh.flush)
        await run_in_threadpool(os.fsync, fh.fileno())
        await run_in_threadpool(fh.close)
        fh = None

        # 提交发布：锁内复核并原子改名（改名是微秒级元数据操作，持锁可保证
        # “换卷先于发布生效则一律退回”的严格语义）
        async with state.lock:
            if state.mounted != volume_id or state.generation != generation_at_start:
                raise RollbackError("换卷/卸载先于发布生效，上传退回")
            await run_in_threadpool(os.replace, tmp_path, final_path)
            published = True

        return JSONResponse(
            {
                "ok": True,
                "volume_id": volume_id,
                "filename": filename,
                "size": written,
                "generation": generation_at_start,
                "message": "发布完成：新包已原子替换旧包",
            }
        )
    except RollbackError as exc:
        raise HTTPException(status_code=409, detail=f"上传已回滚：{exc}")
    finally:
        if fh is not None:
            try:
                await run_in_threadpool(fh.close)
            except OSError:
                pass
        if not published:
            def _cleanup() -> None:
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass

            await run_in_threadpool(_cleanup)
        async with state.lock:
            state.active_uploads -= 1
