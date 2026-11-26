# Build Cancellation Service

单实例 FastAPI 服务：以**进程组**方式运行样例“构建”，提供启动、取消、
状态查询和日志（stdout/stderr 分开留尾，每路最多 32 KiB）接口。全服务
读取日志**只用两个线程**（stdout/stderr 各一个多路复用线程），与并行构建
数量无关。

## 设计要点

- **单实例**：构建状态保存在进程内存中，每个构建是一个独立进程组
  （`start_new_session=True`，组 ID 等于主进程 PID）。因此 uvicorn 固定
  单 worker，不能横向扩容（多实例间看不到彼此的子进程）。
- **统一回收**：服务启动时通过 `PR_SET_CHILD_SUBREAPER` 把自己设为 subreaper，
  主进程先退出的同组子进程会被 reparent 到本服务；一个全局 reaper 线程用
  `waitpid(-1, WNOHANG)` 轮询回收所有僵尸并记录退出状态，避免各构建互相
  “偷走”对方子进程的退出码。
- **日志读取（全服务仅两个线程）**：不再为每个构建开两个读线程。新增
  `app/pump.py` 的 `LogPump`，内部两个 `_StreamPump` 线程——一个多路复用
  所有构建的 stdout，一个多路复用所有 stderr。每个线程用 `poll()` 监听本流
  全部非阻塞管道 fd，**每次唤醒对每个就绪 fd 只读一次**，因此轮转公平是
  结构性的：某个构建持续刷屏（管道一直可读）也只占每轮一次读取，其他构建
  新写入的日志在刷屏**结束之前**就能被采集和查询。唤醒管两端都设为非阻塞，
  注册/注销通道靠它即时打断 `poll`。
- **fd 生命周期**：`detach()` 出的原始 `FileIO` 由 `Build` 持有引用保活，
  避免被 GC 回收时关掉泵只持有编号的管道 fd；管道 EOF/出错由泵关闭 fd 后，
  再把对应 `FileIO` 置为 `closefd=False`，杜绝 Build 析构时二次关闭（含 fd
  号被复用的情况）。
- **取消流程（每个构建只执行一次，重复取消共享同一条收尾记录）**：
  1. 取消前等待整组 `READY` 握手：每个进程在装好 SIGTERM handler 后才打印
     `READY`，服务端按当前组成员数核对 READY 计数，消除“信号早于 handler
     安装、被默认处置直接打死”的启动竞态（主进程先退时也覆盖孤儿子进程）。
     READY 计数仍由 stdout 数据回调在采集时维护，交给取消流程判断；
  2. `killpg(SIGTERM)` 通知**整组**收尾；
  3. 轮询 `/proc` 检查组内是否还有 PID（僵尸也算存活，直到被回收）；
  4. 宽限期到期仍有存活进程 → `killpg(SIGKILL)` 强制终止整组，并在状态里
     标记 `forced=true`；
  5. 整组退出 **且** 所有未出错的管道都读到 EOF 后，才把状态置为终态，
     确保收尾输出（含报错）全部读入；刚启动就退出的构建也同样读到末尾。
- **读失败不拖垮整体**：某路 `os.read` 失败时，保留此前已读内容，把该路
  标记为 `incomplete=true`（并带 `error` 文本），终态不再等待这一路；另一
  路以及其他构建的管道照常采集。查询接口在对应流上标明日志不全。
- **主进程先退**：监管器按进程组而非主进程 PID 判断存活，主进程退出后
  继续跟踪同组其余进程，取消信号仍发给整组。
- **其他构建不受影响**：信号按进程组隔离；全局 reaper 统一回收，互不干扰。
- **日志**：两个独立 `TailBuffer`，分别只保留各自最新 32 KiB，
  返回 `retained_bytes / total_bytes / truncated / complete / incomplete /
  error`，两路内容绝不串流。等待退出期间泵持续读取，因此“收尾时大量输出”
  也能完整留尾。

## API（交互文档见 `/docs`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查、构建计数 |
| POST | `/builds` | 启动样例构建 |
| GET | `/builds` | 列出全部构建 |
| GET | `/builds/{id}` | 查询单个构建状态 |
| POST | `/builds/{id}/cancel` | 取消（幂等，可带 `grace_seconds`） |
| GET | `/builds/{id}/logs?stream=all|stdout|stderr` | 日志留尾 |
| POST | `/builds/{id}/wait?timeout=` | 等待构建结束 |

### 启动请求示例

```json
{
  "scenarios": ["main-exits-early", "ignore-term", "noisy-teardown", "chatty"],
  "duration": 60.0,
  "grace_seconds": 5.0,
  "build_id": "demo-1"
}
```

`scenarios` 可任意组合（见下）。状态字段 `cancellation.forced` 标明本次取消
是否动用了 SIGKILL；`leader_exit` 给出主进程退出码或致死信号。

## 样例构建（`samples/worker.py`，仅用标准库）

- `--main-exits-early`：主进程派生同组长生命周期子进程后立即退出；
- `--ignore-term`：收到 SIGTERM 只记录不退出，逼服务在宽限后 SIGKILL；
- `--noisy-teardown`：收到 SIGTERM 后在 stdout、stderr 各打印约 250 KiB
  （远超 32 KiB），并在 stderr 输出收尾错误
  `teardown error: cleanup step reported failure code 7`；
- `--chatty`：**持续输出**选项。存活期间以约每 10 ms 一行的频率持续向
  stdout 刷屏（每 50 行向 stderr 打一行），使管道长期处于可读状态，用来
  验证两线程多路复用泵在一个构建刷屏时仍能及时采集其他构建的新日志。

## 运行

### Docker Compose（要求的交付方式）

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

### 本地直接运行

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 1
```

## 测试

```bash
pip install -r requirements.txt httpx pytest
pytest -q
```

测试用 TestClient 在进程内启动真实样例子进程树，覆盖：正常成功、宽限内
优雅取消、宽限后强制 SIGKILL、主进程先退、主进程先退叠加拒绝收尾、
大量输出下双路 32 KiB 留尾、重复取消沿用首次进度、并行构建隔离、
404/409/422 错误路径、结束后再取消；另有针对两线程日志泵的专项测试
（线程总数恒为 2、刷屏不饿死其他通道、stdout/stderr 不串流、fd 号复用后
仍正确关闭、读失败保留已读并标 incomplete）、快速退出读到 EOF、刷屏期间
对端日志可实时查询、留尾缓冲与 /proc 组检测的单元测试。

## 实现与自测记录

### 实际实现要点

- 单 FastAPI 进程、uvicorn 单 worker；每个构建一个独立进程组 + 一个监管
  线程；**日志读取全服务固定两个线程**（`LogPump` 的 stdout/stderr 多路
  复用线程），构建状态全部在内存。
- `LogPump`（`app/pump.py`）：两个 `_StreamPump` 各自持有独立通道表与非
  阻塞唤醒管，用 `poll()` 监听本流全部管道，每次唤醒每通道只读一次以保证
  轮转公平；通道经 `on_data/on_eof/on_error/on_finish` 回调把策略留在
  `build.py`。
- `PR_SET_CHILD_SUBREAPER` + 全局 reaper 线程 `waitpid(-1, WNOHANG)` 统一回收，
  解决多构建间退出码归属与主进程先退后的孤儿回收。
- 存活判定走 `/proc/<pid>/stat` 的 pgrp 字段，按组而非主进程 PID 判断。
- 非阻塞管道 + 32 KiB 环形留尾（按字节保留最新内容）；READY 计数在 stdout
  数据回调内维护，继续作为取消流程的握手依据。
- 整组退出且未出错管道全部 EOF 才报告终态；读失败保留已读、标
  `incomplete` 且不阻塞终态；detach 的 FileIO 由 Build 保活并在泵关 fd 后
  置 `closefd=False`，避免 GC/复用导致的二次关闭。

### 自测结果（本机 Linux 6.8 / Python 3.11）

- `pytest`：27 项全部通过，连续 3 轮稳定，单轮约 12 秒；每轮结束后
  `pgrep` 确认无残留 worker 进程；`pyflakes` 对全部改动文件零告警。
- 真实 uvicorn + curl 端到端（本机无 Docker，以本地 uvicorn 等价验证
  Compose 启动后的同一应用）：`/docs`、`/openapi.json` 返回 200；
  从 `/docs` 同时发起 `chatty` 刷屏构建与短构建，进程内核对日志线程始终
  恰好为 `log-pump-stdout` / `log-pump-stderr` 两个（再叠加 3 个构建也不
  增加），监管线程仍每构建一个。
- 并发采集：刷屏构建总量持续增长（样本期 700 KiB+）且 stdout 留尾恰好
  32768 字节、`truncated=true`、`complete=true`；同期对端普通构建的
  heartbeat 日志 `total_bytes` 在刷屏进行中即逐次增长并可查询，两路均
  `complete=true`。
- 快速退出：`duration=0.15` 的构建在终态前读到 EOF，stdout 含 READY 与
  末行 `build exiting with code 0`，两路 `complete=true`，状态 succeeded。
- 读失败：向 `os.read` 注入异常后，stdout 标 `incomplete=true` 且带 error
  文本、此前已读的 `build started`/`READY` 仍保留；stderr 不受影响、照常
  读到 EOF 并保留收尾报错，构建正常进入终态。
- READY 取消握手仍生效：优雅取消 `forced=false`、`notified_at` 有值、
  stderr 留尾含收尾报错；`ignore-term` 宽限后 `forced=true`。
- 服务 SIGTERM 关停：lifespan 对在途 `ignore-term` 构建在宽限后强制
  SIGKILL，worker 无残留，`LogPump.shutdown()` join 两个读线程后干净退出。

### 余项 / 边界

- 本环境未安装 Docker/Compose 或任何容器运行时，`Dockerfile` 与
  `docker-compose.yml` 未实际 `docker compose up`；端到端改用本地
  uvicorn 运行同一 `app.main:app` 等价验证。镜像基于 `python:3.11-slim`，
  依赖固定在 `requirements.txt`，逻辑依赖 Linux 的 subreaper/`/proc`/进程组。
  本地测试依赖通过 `pip --target .pydeps` 安装（该目录已在 `.gitignore`）。
- 状态在内存，服务重启后历史构建记录不保留（符合单实例定位；如需持久化要
  另加存储）。
- 就绪握手超时（默认 15s）后若进程仍存活，会带 note 继续执行取消，避免卡死。
- 管道排空等待设有 10s 上限（`PIPE_DRAIN_TIMEOUT`），极端情况下未按时 EOF
  的流会被标为 `incomplete` 而不是无限挂住终态。

