"""构建制品发布页服务（同名包两版 + 回退互换 + 崩溃恢复）。

目录模拟“同一挂载点上的多块卷 + 卸载后露出的空目录”：

- DATA/mountpoint/                 挂载点目录，应用永远不直接往里写
- DATA/volumes/<卷号>/             一块卷的后备目录
    ├── volume.meta                卷标记
    ├── manifest.json              该卷的版本清单（权威元数据，原子替换 + fsync）
    └── packages/
        ├── blobs/                 已提交的制品 blob（blob-<uuid>，两版内容同处存放）
        └── .staging.<uuid>.<名>   正在上传、尚未提交的临时文件（对外不可见）

清单中每个制品的 current/previous 是对 blobs/ 内 blob 的引用（含逻辑槽位 current/prev）；
“回退互换”只交换这两个引用，物理 blob 原地不动，因此不需要重传或复制数据。

语义（对应需求）：

1. 同名发布：新包完整落盘（flush+fsync）后才在一次锁内原子提交——
   新 blob 成为 current，原 current 降级为 previous，再往前的 previous 被淘汰
   （“每次发布只留换下的包作上一版”）。
2. 回退：把同一文件名的 current 与 previous 互换（“回退则把两版互换”），
   纯元数据交换，不重传、不复制数据。
3. 乐观并发：页面带着它所见的 revision 与 current_blob 来回退，服务端锁内核对，
   任一不符即 409，要求刷新且不执行回退（“页面所见的卷或两版已变时，提示刷新，
   不执行回退”）。
4. 上传/回退交错：每次发布或回退都会让卷 epoch 递增；上传在流式接收与提交前
   都核对 epoch，回退先成功则进行中的同名上传提交时被退回（409）并清理临时文件。
5. 崩溃恢复：所有状态变更都是“先落数据并 fsync，再原子替换 manifest.json”，
   重启恢复只会看到操作前或完整提交后的状态；.staging 临时文件与无引用 blob
   在挂卷时被回收，已报成功的改动不会丢。
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import uuid
from pathlib import Path

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from starlette.concurrency import run_in_threadpool

DATA_ROOT = Path(
    os.environ.get(
        "ARTIFACT_DATA",
        str(Path(__file__).resolve().parent.parent / "data"),
    )
)
VOLUMES_ROOT = DATA_ROOT / "volumes"
MOUNTPOINT = DATA_ROOT / "mountpoint"
STAGING_ROOT = DATA_ROOT / "staging"
DEFAULT_VOLUMES = ["vol-1", "vol-2"]

VOLUME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
FILENAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
STAGING_PREFIX = ".staging."
MAX_UPLOAD_BYTES = 2 * 1024 * 1024 * 1024  # 2 GiB 防护上限
MANIFEST_NAME = "manifest.json"


class RollbackError(Exception):
    """上传过程中挂载状态/版本发生变化，需要回滚本次上传。"""


class StaleStateError(Exception):
    """页面所见状态已过期（卷或两版已变），拒绝回退，提示刷新。"""


class MountState:
    """内存中的挂载状态机。单 worker 内用 asyncio.Lock 保证原子性。"""

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.mounted: str | None = None  # 当前挂载在挂载点上的卷号
        self.generation: int = 0  # 挂载/换卷/卸载递增，上传据此复核
        self.active_uploads: int = 0
        # 已挂卷清单缓存：volume_id -> manifest dict；未挂卷不缓存
        self.manifests: dict[str, dict] = {}


state = MountState()


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 启动初始化：挂载点空目录、暂存目录、默认卷（幂等），并对每块卷做崩溃恢复
    MOUNTPOINT.mkdir(parents=True, exist_ok=True)
    STAGING_ROOT.mkdir(parents=True, exist_ok=True)
    VOLUMES_ROOT.mkdir(parents=True, exist_ok=True)
    for vid in DEFAULT_VOLUMES:
        vdir = volume_dir(vid)
        (vdir / "packages").mkdir(parents=True, exist_ok=True)
        meta = vdir / "volume.meta"
        if not meta.exists():
            meta.write_text(f"volume_id={vid}\n", encoding="utf-8")
        # 崩溃恢复在首次挂卷（mount/swap）时按需执行，重启后重新挂卷即恢复
    yield


app = FastAPI(title="构建制品发布页", version="2.0.0", lifespan=lifespan)


# ---------------------------------------------------------------- 路径与校验

def volume_dir(volume_id: str) -> Path:
    return VOLUMES_ROOT / volume_id


def packages_dir(volume_id: str) -> Path:
    return volume_dir(volume_id) / "packages"


def blobs_dir(volume_id: str) -> Path:
    return packages_dir(volume_id) / "blobs"


def manifest_path(volume_id: str) -> Path:
    return volume_dir(volume_id) / MANIFEST_NAME


def resolve_blob(volume_id: str, ref: dict | None) -> Path | None:
    """按清单引用定位 blobs/ 内的物理 blob。

    物理 blob 全部平放在 blobs/，槽位（current/prev）只是清单里的逻辑标签，
    因此定位只依赖 blob id；这样回退互换后引用依然有效。
    """
    if not ref or not ref.get("blob"):
        return None
    if ref.get("slot", "current") not in ("current", "prev"):
        return None
    return blobs_dir(volume_id) / ref["blob"]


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


def empty_manifest() -> dict:
    return {"volume_epoch": 0, "artifacts": {}}


# ---------------------------------------------------------------- 清单持久化与恢复

def _fsync_dir(path: Path) -> None:
    """fsync 目录，保证目录项改名（blob 落位、清单替换）在崩溃后仍在。"""
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def save_manifest(volume_id: str, manifest: dict) -> None:
    """原子 + 持久化写清单：临时文件 fsync 后 os.replace，再 fsync 目录。

    因此任何时刻 manifest.json 只可能是“上一份完整内容”或“新一份完整内容”，
    绝不会出现写一半的中间态——这是崩溃恢复只见到操作前/提交后状态的关键。
    """
    mpath = manifest_path(volume_id)
    tmp = mpath.with_name(f".{MANIFEST_NAME}.{uuid.uuid4().hex}.tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, ensure_ascii=False, indent=2, sort_keys=True)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, mpath)
    _fsync_dir(mpath.parent)


def load_manifest(volume_id: str) -> dict:
    mpath = manifest_path(volume_id)
    if not mpath.is_file():
        return empty_manifest()
    try:
        with open(mpath, encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, dict) or not isinstance(data.get("artifacts"), dict):
            raise ValueError("清单结构非法")
        data.setdefault("volume_epoch", 0)
        return data
    except (ValueError, OSError):
        # 清单损坏不应发生（原子写）；保守起见以空清单重启，blob 交由 GC 回收
        return empty_manifest()


def recover_volume(volume_id: str) -> dict:
    """挂卷/重启时的崩溃恢复（同步、线程内执行）。

    - 删除所有未提交的 .staging 临时文件（中断的上传）；
    - 以 manifest.json 为权威，回收 blobs/ 中无引用的 blob；
    - 清单引用了但 blob 已缺失的条目，裁剪掉缺失的一侧。
    恢复后磁盘状态与清单完全一致：要么是操作前、要么是完整提交后的状态。
    """
    pdir = packages_dir(volume_id)
    bdir = blobs_dir(volume_id)
    bdir.mkdir(parents=True, exist_ok=True)

    # 1. 清理中断上传留下的临时文件
    for child in pdir.iterdir():
        if child.is_file() and child.name.startswith(STAGING_PREFIX):
            try:
                child.unlink()
            except OSError:
                pass

    manifest = load_manifest(volume_id)
    referenced: set[str] = set()
    for fname, item in list(manifest["artifacts"].items()):
        for key in ("current", "previous"):
            ref = item.get(key)
            if ref is None:
                continue
            slot_ok = ref.get("slot", "current") in ("current", "prev")
            if not isinstance(ref, dict) or not ref.get("blob") or not slot_ok \
                    or not (bdir / ref["blob"]).is_file():
                # 引用的 blob 已缺失（崩溃只可能在提交前，正常不会走到）：裁剪该侧
                item[key] = None
            else:
                referenced.add(ref["blob"])
        if item.get("current") is None and item.get("previous") is None:
            del manifest["artifacts"][fname]
            continue
        item.setdefault("revision", 1)

    # 2. 回收无引用 blob（被淘汰的旧上一版 / 崩溃时已落盘但未提交的 blob）
    for blob in bdir.iterdir():
        if blob.is_file() and blob.name not in referenced:
            try:
                blob.unlink()
            except OSError:
                pass

    save_manifest(volume_id, manifest)
    return manifest


def get_manifest(volume_id: str) -> dict:
    return state.manifests[volume_id]


# ---------------------------------------------------------------- 启动初始化（见 lifespan）

# ---------------------------------------------------------------- 页面与状态

@app.get("/", response_class=HTMLResponse)
async def index() -> HTMLResponse:
    html_path = Path(__file__).resolve().parent / "index.html"
    return HTMLResponse(html_path.read_text(encoding="utf-8"))


def _artifact_view(fname: str, item: dict) -> dict:
    cur_ref = item.get("current")
    prev_ref = item.get("previous")
    cur_path = resolve_blob(state.mounted, cur_ref)
    prev_path = resolve_blob(state.mounted, prev_ref)
    return {
        "filename": fname,
        "revision": item.get("revision", 1),
        "current_blob": cur_ref.get("blob") if cur_ref else None,
        "current_size": cur_path.stat().st_size if cur_path and cur_path.is_file() else None,
        "previous_blob": prev_ref.get("blob") if prev_ref else None,
        "previous_size": prev_path.stat().st_size if prev_path and prev_path.is_file() else None,
        "can_rollback": prev_ref is not None,
    }


def volume_snapshot() -> dict:
    volumes = []
    for vpath in sorted(VOLUMES_ROOT.iterdir()) if VOLUMES_ROOT.is_dir() else []:
        if not vpath.is_dir() or not (vpath / "volume.meta").is_file():
            continue
        pdir = vpath / "packages"
        staging = []
        if pdir.is_dir():
            staging = sorted(
                p.name for p in pdir.iterdir() if p.is_file() and p.name.startswith(STAGING_PREFIX)
            )
        blob_count = len(list_dir_names(pdir / "blobs")) if (pdir / "blobs").is_dir() else 0
        volumes.append(
            {
                "volume_id": vpath.name,
                "blob_count": blob_count,
                "staging_files": staging,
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
        await run_in_threadpool((vdir / "packages" / "blobs").mkdir, parents=True)
        await run_in_threadpool(
            (vdir / "volume.meta").write_text, f"volume_id={volume_id}\n", encoding="utf-8"
        )
        await run_in_threadpool(save_manifest, volume_id, empty_manifest())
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
        # 挂卷即重新挂盘：先做崩溃恢复，再载入清单
        recovered = await run_in_threadpool(recover_volume, volume_id)
        state.manifests[volume_id] = recovered
        state.mounted = volume_id
        state.generation += 1
        return {"ok": True, "mounted": volume_id, "generation": state.generation, "changed": True}


@app.post("/api/unmount")
async def unmount_volume() -> dict:
    async with state.lock:
        previous = state.mounted
        state.mounted = None
        state.manifests.clear()
        state.generation += 1
    return {"ok": True, "previous": previous, "generation": state.generation}


@app.post("/api/swap")
async def swap_volume(payload: dict) -> dict:
    """原子换卷：一次锁内完成卸载旧卷+恢复挂载新卷，generation 只跳一次。"""
    volume_id = payload.get("volume_id", "")
    validate_volume_id(volume_id)
    require_volume_exists(volume_id)
    async with state.lock:
        previous = state.mounted
        if previous == volume_id:
            return {"ok": True, "mounted": volume_id, "generation": state.generation, "changed": False}
        recovered = await run_in_threadpool(recover_volume, volume_id)
        state.manifests.clear()
        state.manifests[volume_id] = recovered
        state.mounted = volume_id
        state.generation += 1
        return {
            "ok": True,
            "previous": previous,
            "mounted": volume_id,
            "generation": state.generation,
            "changed": True,
        }


# ---------------------------------------------------------------- 制品列表/下载

@app.get("/api/artifacts")
async def list_artifacts() -> dict:
    async with state.lock:
        mounted = state.mounted
        if mounted is None:
            return {"mounted": None, "generation": state.generation, "artifacts": []}
        manifest = get_manifest(mounted)
        epoch = manifest["volume_epoch"]
        artifacts = [_artifact_view(fname, item) for fname, item in sorted(manifest["artifacts"].items())]
    return {"mounted": mounted, "generation": state.generation, "volume_epoch": epoch, "artifacts": artifacts}


@app.get("/api/artifacts/download/{filename}")
async def download_artifact(filename: str):
    """下载当前版。地址保持不变，内容随发布/回退切换到当前版（无需重传）。"""
    validate_filename(filename)
    async with state.lock:
        if state.mounted is None:
            raise HTTPException(status_code=409, detail="当前未挂卷，拒绝读取")
        manifest = get_manifest(state.mounted)
        item = manifest["artifacts"].get(filename)
        target = resolve_blob(state.mounted, item.get("current")) if item else None
        if not target or not target.is_file():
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


# ---------------------------------------------------------------- 回退（两版互换）

@app.post("/api/artifacts/rollback")
async def rollback_artifact(payload: dict | None = None):
    """把同名包的当前版与上一版互换。

    乐观并发：页面须回传它所见的 revision 与 current_blob；服务端锁内核对，
    若卷已变或两版已变（revision/current_blob 不符），返回 409 要求刷新，
    且不执行任何互换。
    """
    payload = payload or {}
    volume_id = payload.get("volume_id", "")
    filename = payload.get("filename", "")
    expected_revision = payload.get("revision")
    expected_blob = payload.get("current_blob")
    validate_volume_id(volume_id)
    validate_filename(filename)

    async with state.lock:
        if state.mounted is None:
            raise HTTPException(status_code=409, detail="当前未挂卷，拒绝回退，请刷新页面")
        if state.mounted != volume_id:
            raise StaleStateError(
                f"页面所见卷 {volume_id} 与当前挂载卷 {state.mounted} 不一致，请刷新页面"
            )
        manifest = get_manifest(volume_id)
        item = manifest["artifacts"].get(filename)
        if not item or not item.get("current"):
            raise StaleStateError("该制品已不存在或版本已变，请刷新页面")

        # 乐观并发核对：revision 与当前 blob 任一不符都拒绝
        cur_ref = item["current"]
        if expected_revision != item.get("revision") or expected_blob != cur_ref.get("blob"):
            raise StaleStateError("页面所见两版已变化，请刷新页面后再回退")

        prev_ref = item.get("previous")
        if not prev_ref:
            raise HTTPException(status_code=409, detail="没有上一版，无法回退")
        cur_path = resolve_blob(volume_id, cur_ref)
        prev_path = resolve_blob(volume_id, prev_ref)
        if not cur_path or not prev_path or not cur_path.is_file() or not prev_path.is_file():
            raise HTTPException(status_code=409, detail="版本数据缺失，请刷新页面")

        # 两版互换：物理 blob 在 blobs/ 中原地不动，只交换两个引用里的 blob id；
        # 引用对象与其逻辑槽位标记（current/prev）保持原位，因此不复制、不重传数据。
        cur_ref["blob"], prev_ref["blob"] = prev_ref["blob"], cur_ref["blob"]
        item["revision"] = int(item.get("revision", 1)) + 1
        manifest["volume_epoch"] = int(manifest.get("volume_epoch", 0)) + 1
        await run_in_threadpool(save_manifest, volume_id, manifest)
        result = _artifact_view(filename, item)
        epoch = manifest["volume_epoch"]

    return JSONResponse(
        {
            "ok": True,
            "volume_id": volume_id,
            "filename": filename,
            "volume_epoch": epoch,
            "artifact": result,
            "message": "已回退：当前版与上一版互换",
        }
    )


# ---------------------------------------------------------------- 上传发布

@app.post("/api/artifacts/upload")
async def upload_artifact(request: Request, volume_id: str, filename: str):
    """按页面所选卷号上传并发布同名构建包。

    1. 入口锁内校验挂卷状态，记录挂载 generation 与卷 epoch。
    2. 流式写入 packages/ 下的 .staging 临时文件（与 blobs/ 同文件系统，保证改名原子）；
       接收期间 generation/epoch 变化即提前中止。
    3. 提交：fsync 后在锁内复核——卷、generation、epoch 任一不符即退回（409）。
       这保证“回退先成功，则这笔同名上传必须退回”。
    4. 提交动作：blob 原子落位 blobs/ -> 原子替换 manifest（旧 current 降为 prev，
       旧 prev 淘汰）-> 持久化后 GC 删除无引用 blob。全程旧版在提交完成前可下载。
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
        manifest = get_manifest(volume_id)
        generation_at_start = state.generation
        epoch_at_start = int(manifest.get("volume_epoch", 0))
        target_dir = packages_dir(volume_id)
        tmp_path = target_dir / f"{STAGING_PREFIX}{uuid.uuid4().hex}.{filename}"
        state.active_uploads += 1

    await run_in_threadpool(target_dir.mkdir, parents=True, exist_ok=True)
    await run_in_threadpool(blobs_dir(volume_id).mkdir, parents=True, exist_ok=True)

    committed = False
    fh = None
    try:
        fh = await run_in_threadpool(tmp_path.open, "wb")
        written = 0
        async for chunk in request.stream():
            # 换卷/卸载（generation）或同卷发布/回退（epoch）都会让本次上传失效
            if state.generation != generation_at_start or _epoch_of(volume_id) != epoch_at_start:
                raise RollbackError("上传期间卷或版本发生变化，提前中止")
            written += len(chunk)
            if written > MAX_UPLOAD_BYTES:
                raise HTTPException(status_code=413, detail="超过最大上传体积")
            await run_in_threadpool(fh.write, chunk)
        await run_in_threadpool(fh.flush)
        await run_in_threadpool(os.fsync, fh.fileno())
        await run_in_threadpool(fh.close)
        fh = None

        # ---- 原子提交（锁内复核 + 元数据切换 + 清单持久化）----
        async with state.lock:
            if state.mounted != volume_id or state.generation != generation_at_start:
                raise RollbackError("换卷/卸载先于发布生效，上传退回")
            manifest = get_manifest(volume_id)
            if int(manifest.get("volume_epoch", 0)) != epoch_at_start:
                # 回退（或另一笔同名发布）先成功了：本笔上传必须退回
                raise RollbackError("版本已被回退或重新发布，本笔上传退回")

            item = manifest["artifacts"].get(filename)
            old_current = item.get("current") if item else None

            new_blob = f"blob-{uuid.uuid4().hex}"
            new_blob_path = blobs_dir(volume_id) / new_blob
            # 同文件系统原子改名，数据已 fsync；改名后再 fsync 目录确保落盘
            await run_in_threadpool(os.replace, tmp_path, new_blob_path)
            await run_in_threadpool(_fsync_dir, blobs_dir(volume_id))
            committed = True  # blob 已落位；下面清单项提交仍在同一锁内

            # 旧 current 降级为 previous（仅改清单引用的逻辑槽位，物理文件不动、不重传）；
            # 旧 previous 不再被引用，待清单持久化后由 GC 统一删除
            new_previous = (
                {"blob": old_current["blob"], "slot": "prev"} if old_current else None
            )
            new_revision = int(item.get("revision", 0)) + 1 if item else 1
            manifest["artifacts"][filename] = {
                "current": {"blob": new_blob, "slot": "current"},
                # 每次发布只留换下的包作上一版
                "previous": new_previous,
                "revision": new_revision,
            }
            manifest["volume_epoch"] = epoch_at_start + 1
            await run_in_threadpool(save_manifest, volume_id, manifest)

            # 清单已持久化、成功已对外可见。仍在同一把锁内做 GC：删除本次发布后
            # 无任何引用的 blob（被淘汰的旧上一版）。放锁内可避免与并发上传的新
            # blob 互相误删；此时清单已是权威，崩溃也只会留下可在下次挂卷时回收的孤儿。
            referenced = {
                ref["blob"]
                for it in manifest["artifacts"].values()
                for ref in (it.get("current"), it.get("previous"))
                if ref and ref.get("blob")
            }

            def _gc_blobs() -> None:
                for blob in blobs_dir(volume_id).iterdir():
                    if blob.is_file() and blob.name not in referenced:
                        try:
                            blob.unlink()
                        except OSError:
                            pass

            await run_in_threadpool(_gc_blobs)

        return JSONResponse(
            {
                "ok": True,
                "volume_id": volume_id,
                "filename": filename,
                "size": written,
                "revision": new_revision,
                "current_blob": new_blob,
                "previous_blob": old_current.get("blob") if old_current else None,
                "volume_epoch": epoch_at_start + 1,
                "generation": generation_at_start,
                "message": "发布完成：新包成为当前版，换下的包保留为上一版",
            }
        )
    except StaleStateError as exc:  # 理论上提交段不会抛，防御性处理
        raise HTTPException(status_code=409, detail=str(exc))
    except RollbackError as exc:
        raise HTTPException(status_code=409, detail=f"上传已回滚：{exc}")
    finally:
        if fh is not None:
            try:
                await run_in_threadpool(fh.close)
            except OSError:
                pass
        if not committed:
            await run_in_threadpool(_unlink_quiet, tmp_path)
        async with state.lock:
            state.active_uploads -= 1


def _epoch_of(volume_id: str) -> int:
    """读取某卷当前 epoch；卷未挂载（缓存不在）时返回 -1 以触发上传中止。"""
    manifest = state.manifests.get(volume_id)
    return int(manifest["volume_epoch"]) if manifest else -1


def _unlink_quiet(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


# StaleStateError 统一转 409（页面据此提示刷新，且不执行回退）
@app.exception_handler(StaleStateError)
async def _stale_handler(_request: Request, exc: StaleStateError) -> JSONResponse:
    return JSONResponse(status_code=409, content={"detail": str(exc), "stale": True})
