# 构建制品发布页（FastAPI + Docker Compose）

模拟“制品盘挂载在固定挂载点”的发布服务，并实现**误发同名包后的两版管理与一键回退**。
构建制品盘卸下后挂载路径仍在，若继续往挂载点写就会占满系统盘；本服务用**本地目录**
模拟同一挂载点上的多块卷、以及卸载后露出的空目录，并在应用层保证任何状态下都不直接写挂载点。

## 核心需求与实现对照

| 需求 | 实现 |
| --- | --- |
| 误发同名包后可把当前卷的包退回上一版 | 每文件名维护 `current`（当前版）与 `previous`（上一版）两个引用，`POST /api/artifacts/rollback` 互换 |
| 每次发布只留换下的包作上一版 | 发布时旧 `current` 降级为 `previous`，原 `previous` 被淘汰并 GC 删除，任何文件始终最多两版 |
| 回退则把两版互换 | 回退只交换清单中两个引用的 blob id，物理 blob 原地不动，不复制、不重传数据 |
| 页面所见卷或两版已变时提示刷新、不执行回退 | 回退请求携带页面所见 `revision` + `current_blob`（+卷号），服务端锁内乐观核对，不符返回 `409 {stale:true}`，不做任何修改 |
| 同卷同名上传未结束也能回退；回退先成功则这笔上传退回 | 每次发布/回退使卷 `volume_epoch` 递增；上传在流式接收与提交前都核对 epoch，回退先成功则上传提交时 `409` 退回并清理临时文件 |
| 进程中途退出，重启重新挂卷后只见操作前或完整提交后的状态 | 数据先 `fsync` 落盘，再用 `os.replace` 原子替换 `manifest.json` 并 fsync 目录；挂卷时 `recover_volume` 清理 `.staging` 与无引用 blob |
| 已报成功的改动不能丢 | 成功响应只在清单原子持久化之后返回；重启后以清单为权威恢复，已提交版本/回退均保留 |
| 已有制品无需重传，原下载地址仍取当前版 | 下载路径 `/api/artifacts/download/{filename}` 不变，始终按清单 `current` 引用取 blob；回退后同一地址内容即切换 |

## 目录如何模拟挂载与版本存储

```
data/
├── mountpoint/                       # 挂载点目录：应用永远不直接写；卸载后是“露出的空目录”
├── volumes/
│   ├── vol-1/
│   │   ├── volume.meta               # 卷标记
│   │   ├── manifest.json             # 权威版本清单（原子替换 + fsync）
│   │   └── packages/
│   │       ├── blobs/                # 已提交 blob（当前版+上一版内容平放在一起）
│   │       └── .staging.<uuid>.<名>  # 上传中、未提交的临时文件（对外不可见）
│   └── vol-2/ ...
└── staging/                          # 预留暂存目录
```

`manifest.json` 结构（每个制品恰好 current/previous 两个槽位）：

```json
{
  "volume_epoch": 7,
  "artifacts": {
    "app-1.0.tar.gz": {
      "current":  {"blob": "blob-aaa", "slot": "current"},
      "previous": {"blob": "blob-bbb", "slot": "prev"},
      "revision": 4
    }
  }
}
```

- “挂载 vol-1”= 应用把读写定向到 `data/volumes` 下对应后备目录，并先执行崩溃恢复；
- “卸载”= 状态变为未挂卷并清空清单缓存，挂载点目录本身保持为空，任何写请求被拒收；
- “换卷”= 一次原子操作把定向切到新卷（同样先恢复），挂载代号 `generation` 加 1。

## 启动

### Docker Compose（交付方式）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

容器把宿主的 `./data` 挂为 `/data`，服务监听 8000 端口，带健康检查；`restart: unless-stopped`
会在进程异常退出后自动重启，重新挂卷即完成恢复。

### 本地直接运行（无 Docker 环境时）

```bash
python3 -m venv --without-pip .venv        # 若系统无 pip，先 bootstrap：python get-pip.py
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 网页功能

- 挂载 / 换卷 / 卸载按钮，展示当前挂载卷、`generation`、卷 `volume_epoch`、进行中上传数；
- 按页面所选卷号上传，带进度条；上传进行中仍可回退 / 换卷 / 卸载；
- 制品表展示每个文件的当前版与上一版（revision、blob、大小）与**回退（两版互换）**按钮，
  回退按钮自动携带页面所见的 `revision` 与 `current_blob`；状态过期时弹窗提示刷新、不执行；
- 当前挂载卷制品列表与下载链接（地址恒定，内容随发布/回退切换），2 秒自动刷新；
- 实时显示挂载点目录内容（始终为 `[]`）、各卷已提交 blob 数与未发布临时文件。

## 关键正确性设计

1. **乐观并发，过期不回退**：回退在 `asyncio.Lock` 内核对手页快照（卷号、revision、current_blob），
   任一不符抛 `StaleStateError` → `409 {stale:true}`，前端提示“请刷新页面”，且不写任何状态。
2. **发布原子性**：上传先写 `.staging.<uuid>` 临时文件，完整接收 + `flush + fsync` 后，
   在锁内把 blob `os.replace` 进 `blobs/`，再原子替换 `manifest.json`；提交前列表/下载只认旧版。
3. **回退/上传交错**：卷 `volume_epoch` 在每次发布、回退后递增。上传流式接收期间与提交前
   两次核对 epoch（以及挂载 generation）；回退先成功 → 进行中的同名上传提交时 `409` 退回，
   临时文件删除，回退已生效的版本绝不被覆盖。
4. **回退是纯元数据操作**：只交换清单里的 blob id 引用，物理 blob 不移动、不复制、不重传；
   下载按 blob id 在 `blobs/` 定位，回退后原下载地址立即指向新的当前版。
5. **崩溃恢复**：`manifest.json` 用“临时文件 fsync → `os.replace` → fsync 目录”写入，
   磁盘上永远只有上一份完整清单或新一份完整清单。挂卷时 `recover_volume`：
   删除 `.staging` 临时文件、裁剪缺失引用、GC 掉无引用 blob，使磁盘与清单完全一致。
   因此重启后只能看到“操作前”或“完整提交后”的状态，已报成功的改动不丢。
6. **不占系统盘**：没有任何代码路径以 `data/mountpoint` 为写入目标，`/api/mountpoint` 可随时核对为空。
7. 文件名/卷号白名单校验杜绝路径穿越；下载在锁内打开文件避免换卷竞态；上传有 2 GiB 上限。

## API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 发布页 |
| GET | `/api/status` | 挂载状态、generation、各卷 blob 数/临时文件统计 |
| GET | `/api/mountpoint` | 查看挂载点目录内容（应为空） |
| POST | `/api/mount` `{"volume_id":"vol-1"}` | 挂载（挂别人的卷 409，同卷幂等），挂卷即恢复 |
| POST | `/api/unmount` | 卸载（脱挂） |
| POST | `/api/swap` `{"volume_id":"vol-2"}` | 原子换卷并恢复新卷，上传中也可调用 |
| POST | `/api/volumes` | 新建模拟卷 |
| GET | `/api/artifacts` | 当前挂载卷制品的两版视图（含 revision、current/previous blob） |
| GET | `/api/artifacts/download/{filename}` | 下载**当前版**（地址恒定；未挂卷 409，无此文件 404） |
| POST | `/api/artifacts/upload?volume_id=&filename=` | 原始 octet-stream 上传发布；旧当前版降为上一版 |
| POST | `/api/artifacts/rollback` | 两版互换；body 含 `volume_id,filename,revision,current_blob`，过期返回 `409 stale` |

## 实测

```bash
.venv/bin/python -I tests/e2e_test.py
```

脚本自动拉起/重启 uvicorn 子进程、使用独立 `data/` 目录，**158 项断言全部通过**，覆盖：

- 脱挂拒收、卷号不符拒收、挂载点与卷目录零残留；
- 首次发布无上一版、重复同名发布的两版晋升与“再上一版被淘汰”；
- 回退两版互换、反复回退、原下载地址内容随版本正确切换、SHA-256 校验；
- **乐观并发**：旧 revision / 旧 current_blob / 卷已变三类过期回退均 `409 stale` 且不改动版本；
- 慢上传期间旧版持续可下载；
- **回退与上传交错**：上传未结束时回退成功，进行中的同名上传 `409` 退回、临时文件清理、
  被退回内容绝不可下载；
- 并发压力（12 笔同名上传 + 6 次回退、8 线程）：最终严格两版、无孤儿 blob、无 staging 残留；
- **崩溃恢复**：上传中途 `SIGKILL`、已成功发布后 `SIGKILL`、已成功回退后 `SIGKILL`，
  重启重新挂卷后只见到操作前/完整提交后的状态，已提交数据不丢；
- 14 轮发布/回退/慢上传中随机 `SIGKILL` 的混沌测试：每轮重启后磁盘与清单严格一致、
  所有可下载内容均为历史合法内容；
- 卷间数据隔离、重复挂载幂等、全程挂载点为空。

## 已知限制（未完成项）

- 挂载状态与清单缓存保存在单进程内存中，面向**单 worker**部署；多 worker 需要把锁与缓存
  放到 Redis/文件锁（清单本身已持久化，多进程读不会丢数据，只是并发控制需外置）。
- 为应用层目录模拟，未执行真正的 `mount(2)`/`umount(2)` 系统调用（容器内默认也无此权限）。
- 无认证鉴权、无制品删除接口、无断点续传；回退仅保留最近两版，更早版本按需求淘汰。
- 上传体积上限固定 2 GiB。
- 本环境未安装 Docker，Compose 文件已通过 YAML 校验与等价的本地 uvicorn 全量实测，
  但未实际执行 `docker compose up` 构建验证。
