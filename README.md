# 云盘克隆池：自动补货 · 快照代际换代 · 等待/成本对比

一个**纯 Python 3.11 标准库**实现的云盘克隆池控制器，外加确定性离散事件仿真与故障注入验证，
并对两种快照换代策略——**一次清池（BigBang）** 与 **分段换代（Staged）**——做了 96 次配对实验，
产出等待与成本的量化对比报告（`reports/comparison.{md,csv,json}` + 两张 SVG 图）。

任务要求的七项行为全部由代码实现并由机器校验：

| # | 要求 | 实现位置 | 校验 |
|---|---|---|---|
| 1 | 每批盘来自一个**只读快照**；作业**领取后才写数据** | `controller.py` 克隆必带 `source_snapshot_id`；`CLAIM` 前磁盘为 `READY` 且挂载快照只读；写数据发生在领取记录之后 | `check_write_gate_ordering` + 8 个单测 |
| 2 | 新快照发布时**淘汰空闲旧盘**；**租用中的旧盘保留到归还** | `strategies.py` `StagedStrategy` 发布即回收 `READY/CLONING` 旧代；`LEASED` 旧盘 pinned，归还→删除 | `check_quota_publish_reclaim`（含 leased-pin 子场景） |
| 3 | 外部克隆/删除请求**超时但继续执行** | `cloud.py` 调用拆成 `timeout`（客户端）与 `late/return`（云端完成）两个事件；云端 `finalize_due` 独立推进 | `check_late_creation_receipt`；网格累计 5790 次超时/迟到 |
| 4 | 控制器恢复后靠**盘的身份核对账本** | 事件溯源 JSONL 账本 + fold 重放；`reconcile()` 以云侧 `disk_id` 为主键、`client_token=request_id` 为兜底对账 | `check_recovery_identity_reconcile` |
| 5 | 快照发布、**容量配额**、回收流程连起来 | `quota.py` 已用 `used+reserved` 准入；配额不足触发 `reclaim_stale("quota-pressure")`（空闲旧盘优先）后重试 | `check_quota_publish_reclaim`；`tight_quota` 场景 |
| 6 | 迟到创建回执 + 来源快照失效验证：**不派出旧盘、不漏占用** | 硬调度谓词 `is_dispatchable`（READY + 来源快照 ACTIVE + 快照/代际均为当前）；失效快照上的慢克隆落地后隔离/回收 | `check_snapshot_invalidation`、`check_unknown_cloud_disk_quarantine`；96 运行 0 条错误派单 |
| 7 | 比较一次清池与分段换代的**等待与成本** | `experiments.py` 12 种子 × 4 场景 × 2 策略配对网格 + `report.py` 图表 | `reports/comparison.md` |

## 快速开始

```bash
# 环境：Python 3.11+，无需安装任何第三方包（无 pytest / matplotlib）
python3 --version

python3 run_all.py          # 一键：8 个单测 → 7 项故障验证 → 96 次仿真并重建 reports/
```

也可以分步运行：

```bash
python3 -m unittest discover -s tests -v   # 8/8 单元/场景测试
python3 -m cloudpool.verify                # 7/7 故障注入检查（打印每条 PASS 证据）
python3 -m cloudpool.experiments            # 全量网格（约 5 秒）+ 重建报告与图表

# 可选：缩小/扩大网格
python3 -m cloudpool.experiments --seeds 1 2 3 --profiles baseline heavy_wave
python3 -m cloudpool.experiments --outdir /tmp/reports
```

`run_all.py` 任一步失败即退出码 1；全部通过时打印 `[run_all] RESULT: ALL STAGES PASSED`。

## 目录结构

```
/workspace
├── run_all.py                 # 一键编排：tests → verify → experiments
├── README.md                  # 本文件
├── requirements.txt           # 空依赖声明（仅标准库）
├── cloudpool/
│   ├── model.py               # 领域模型：Disk/Lease/Snapshot/事件常量/状态枚举
│   ├── ledger.py              # 追加式 JSONL 事件账本（fsync）+ replay fold
│   ├── quota.py               # 容量配额：used_gb（已确认）+ reserved_gb（已发意图）
│   ├── cloud.py               # 模拟云盘后端：克隆/删除/重置时延、FaultPlan、超时-迟到语义
│   ├── controller.py          # 核心控制器：补货水位、领取门禁、超时处理、崩溃对账、回收
│   ├── strategies.py          # Staged / BigBang 两种换代策略 + 工厂（支持中文别名）
│   ├── sim.py                 # 离散事件内核（堆调度）、Scenario、确定性作业流生成器
│   ├── verify.py              # 7 项故障注入验收检查（可独立运行）
│   ├── experiments.py         # 96 次配对实验网格 + CSV/JSON/Markdown 报告生成
│   └── report.py              # 纯 stdlib SVG 图表（分组柱状对比 + 换代时间线）
├── tests/
│   └── test_pool.py           # 8 个 unittest（配额重放、token 幂等、调度谓词、门禁、策略端到端）
└── reports/                    # 实验产物（已随仓库生成，可随时重建）
    ├── comparison.md          # 中文对比报告（设置/等待/配对/成本/机制/证据/复现）
    ├── comparison.csv         # 96 行 × 42 列，每运行一行原始指标
    ├── comparison.json        # 原始行 + 聚合统计 + 代表种子完整采样序列
    ├── wait_cost.svg          # 四场景 P95 等待与总成本分组柱状图
    └── transition_timeline.svg# baseline seed=7 换代窗口队列/首批回执时间线
```

## 核心设计

### 双身份与账本对账

- **意图身份** `request_id` 同时作为云侧幂等键 `client_token`
  （形如 `req-g{gen}-{seq:05d}`）：同一意图的超时重投/迟到回执不会创建第二块盘。
- **云身份** `disk_id`（形如 `disk-00001`）：云后端实际资源标识。
- 账本是唯一事实源：每条状态变化先追加事件（`fsync`），控制器内存状态可由
  `Ledger.replay()` 完整重建；配额同样由事件 fold 重建。
- 崩溃恢复 `PoolController.reconcile(cloud)`：拉取云侧全部盘记录，
  以 `disk_id` 为主键核对账本，`client_token` 为兜底；能采纳迟到的创建回执、
  认领在途身份、恢复删除确认、把云侧存在而账本未知的盘隔离（`QUARANTINED`）。
  验证场景中人为制造“控制器在克隆调用超时后崩溃、云端 60s 后才完成”，
  恢复后该盘被正确认领且占用计入配额——**不丢占用、不重复计盘**。

### 磁盘状态机

```
CLONING ──创建回执──▶ READY ──作业领取(写门禁)──▶ LEASED
   │                    ▲                          │
   │失败/超时未落地       │归还                     │归还
   ▼                    │                          ▼
FAILED/QUARANTINED   RESETTING ──重置完成──▶ READY（本实验 reuse_returned=False：
                                                      归还即 DELETING）
READY/CLONING/RESETTING ──回收──▶ DELETING ──删除确认──▶ DELETED
```

- 领取的硬谓词 `is_dispatchable`：状态 `READY` **且** 来源快照 `ACTIVE`
  **且** `source_snapshot_id == 当前快照` **且** `generation == 当前代际`。
  任何一条不满足都不会被派出——这是“不派出旧盘/失效来源盘”的代码级保证，
  而不仅是统计观察。
- 写数据时机：作业到达后只进入等待队列；只有从 `READY` 盘完成 `claim`
  （状态转 `LEASED`、写出领取事件）之后，仿真才安排 `JOB_COMPLETE` 并计服务时长。

### 超时但继续

每次外部调用记录发起时刻 `t0` 与云端完成时刻 `tc`、客户端超时 `T`：

- `tc ≤ t0+T`：正常返回一个 `*_return` 事件；
- `tc > t0+T`：在 `t0+T` 投 `*_timeout`（调用方拿到超时，控制器照常推进补货/队列），
  在 `tc` 投 `*_late`（云端操作完成，回执按 `request_id`/`disk_id` 幂等落地）。

云端 `CloudBackend.finalize_due(now)` 不依赖控制器存活即可推进克隆/删除/重置完成，
因此“超时但继续执行”是系统语义而非异常分支。

### 快照发布 × 配额 × 回收

- 配额：`limit_gb`，准入条件 `used_gb + reserved_gb + size ≤ limit`；
  发克隆意图时预留，创建回执转 `used`，删除确认释放 `used`，克隆失败释放 `reserved`。
- 补货：控制器每个 tick（5s）按当前代 `target_idle` 水位统计
  `CLONING+READY+RESETTING` 管道，按 `batch_size` 发批，受 `max_inflight_clones` 约束。
- 配额不足导致无法预留时，先 `reclaim_stale("quota-pressure")`：
  **优先回收空闲且代际最旧的盘**（`READY` 旧代 / 超水位空闲盘），
  回收后重试一次；仍不足则记 `quota_blocked` 反压计数（不是泄漏——
  普查证明配额从未超承诺， blocked 发生在突发期大量盘处于 LEASED 时）。
- 快照时间线：t=0 发布 `snap-v1`（gen 1）；t=900 发布 `snap-v2`（gen 2）；
  四个场景均在 t=1800 将 `snap-v1` 置 `INVALID`（各 profile 的 `invalidate=True`，
  见 `cloudpool/experiments.py` 的 `PROFILES` 与 `build_workload`）。

### 两种换代策略

- **分段换代 `staged`（默认）**：发布瞬间把当前代切到 v2；空闲旧盘立即进入回收；
  同时按新代水位并行发起新克隆；`LEASED` 旧盘 pin 住，归还后立即删除。
  新容量上线与旧租约排空**并行**。
- **一次清池 `bigbang`**：发布即置 `clear_gate`，新代克隆请求全部挂起；
  闸门在“不存在任何代际 < 当前代且状态 ∉ {DELETED, QUARANTINED} 的盘”时打开
  （即包括所有租用旧盘归还并完成删除），之后才开始新代补货。
  闸门打开时刻在实验中平均为 t≈1103–1215s。

两种策略共用同一控制器、账本、配额、云后端与同一条确定性作业轨迹，
差异仅在策略决策，构成受控对照。

## 验证与实验证据

### 自动化检查（本机实际运行结果）

- `python3 -m unittest discover -s tests` → **Ran 8 tests … OK**（8/8）。
- `python3 -m cloudpool.verify` → **7/7 verification checks passed**：
  1. `check_write_gate_ordering` — 未领取不写、领取事件先于写完成；
  2. `check_late_creation_receipt` — 60s 克隆 + 3s 客户端超时，迟到回执幂等落地；
  3. `check_recovery_identity_reconcile` — 崩溃恢复按 disk_id+token 对账，占用不丢；
  4. `check_snapshot_invalidation` — 旧快照失效后慢旧盘被回收，零旧来源派单；
  5. `check_quota_publish_reclaim` — 配额联动：空闲旧盘先释放、租用旧盘 pinned 占额；
  6. `check_bigbang_gate` — 清池闸门时序正确（租约未排空不开闸）；
  7. `check_unknown_cloud_disk_quarantine` — 云侧未知盘隔离，不污染账本。
- 96 次网格运行全部通过 `check_invariants`：配额不超承诺、disk_id 索引双射、
  LEASED 盘与 ACTIVE 租约一一对应、所有 READY 盘满足当前代+ACTIVE 快照谓词。
  发布后错误代际派单 **0**、错误来源快照派单 **0**、未完成作业均值 **0.00**、
  期末旧代存活盘 **0.00**。

### 等待 vs 成本（12 种子 × 4 场景，跨种子均值）

| 场景 | 策略 | 突发 P95 等待 (s) | 突发最大 (s) | SLA 违约数 | 总成本 | 克隆次数 |
|---|---|---:|---:|---:|---:|---:|
| 基线 | 分段 | **41.1 ± 15.4** | 47.3 | 0.2 | **16.81** | 50.1 |
| 基线 | 清池 | 236.7 ± 69.9 | 238.1 | 12.7 | 16.56 | 50.1 |
| 慢克隆 | 分段 | **108.8 ± 6.5** | 114.0 | 0.8 | **17.32** | 51.7 |
| 慢克隆 | 清池 | 304.6 ± 85.0 | 309.0 | 13.8 | 17.07 | 51.7 |
| 配额紧张 | 分段 | **120.1 ± 81.1** | 127.4 | 4.2 | **16.46** | 49.8 |
| 配额紧张 | 清池 | 256.9 ± 87.1 | 262.2 | 13.5 | 16.18 | 49.8 |
| 高峰波 | 分段 | **258.3 ± 35.5** | 264.8 | 15.1 | **29.51** | 89.8 |
| 高峰波 | 清池 | 531.7 ± 39.0 | 546.0 | 37.7 | 28.77 | 89.8 |

- **总 headline**：四场景合并的突发 P95 均值 分段 **132.0s** vs 清池 **332.5s（2.5×）**；
  平均总成本 分段 **20.03** vs 清池 **19.65**（清池仅省 **1.9%**）。
- **同种子配对**（每条轨迹两策略完全相同）：清池突发 P95 更差的种子数为
  **4 个场景 × 12 种子全部 12/12**；配对 ΔP95 均值 +195.7 / +195.8 /
  +136.9 / +273.5s（基线/慢克隆/配额紧张/高峰波）。清池成本更省的种子数为
  基线 11/12、慢克隆 11/12、配额紧张 12/12、高峰波 12/12，但每种子仅省
  0.25–0.74 货币单位。
- **机制（`transition_timeline.svg`，baseline seed=7）**：分段首批新代回执 t≈915s
  （发布后 15s，即克隆时延），突发队列峰值 7 @ t≈926s，等待 8–37s；
  清池闸门 t≈1138s 才开（2 块旧代租用盘归还），首批新代回执 t≈1151s，
  突发队列峰值 14 @ t≈1120s，等待 246–272s。两策略旧代最后回收时刻几乎相同
  （t≈1138 vs 1137.7）——差异完全来自“新容量是否与旧租约并行”。

### 结论与建议

1. **等待/SLA 维度分段换代全面占优**：所有场景、全部 12 个配对种子下清池 P95 都更差；
   分段的突发 P95 仅为清池的 **17%–49%**（清池相对分段恶化 **+106% ~ +476%**），
   SLA 违约均值从 2.5–63 倍不等地下降（如基线 12.7 → 0.2）。
2. **成本维度清池略省（1.5%–2.5%）**：分段提前数百秒创建新代盘，多付切换重叠期
   的 GB·小时持有成本；克隆次数两策略相同（作业轨迹一致、`reuse_returned=False`），
   成本差全部来自持有时长。
3. **建议**：面向作业/交互 SLA 的克隆池**默认采用分段换代**；仅当配额极度紧张、
   成本优先于切换延迟、且业务能接受数百秒排空窗口时，对低优先级队列使用一次清池。
   配额紧张场景下分段的 P95 方差较大（受 900GB 配额与 pinned 旧盘占额影响），
   生产中应配合配额弹性或提高 `quota_gb`/`target_idle` 冗余。

## 成本模型与确定性

- 成本 = Σ 磁盘生命周期（创建确认 → 删除确认/horizon）GB·小时 × **0.01**
  + 克隆次数 × **0.20** + 重置次数 × **0.02**；`FAILED` 盘不计持有。
- 所有随机源固定种子并按用途分离：后端 RNG `seed*104729+3`、控制器 RNG `seed*31+5`、
  突发 RNG `seed*104729 + profile_index*7919 + 7`、背景流 `seed*1000+profile_index+1`。
  同一 `(profile, seed)` 的两策略看到**逐事件相同**的到达、服务时长与云时延，
  因此配对差异只来自策略。
- 重新运行 `python3 run_all.py` 会逐位重建 `reports/`（时间戳字段除外）。
- SVG 为手写标准库生成，已通过 XML 良构解析、配色 CVD/对比度校验
  （蓝 `#2a78d6` / 橙 `#eb6834`）与几何碰撞/越界审计；图内每个图形带 `<title>`
  悬浮提示，报告中同时提供完整数据表（表格视图）。

## 作为库使用

```python
from cloudpool import Scenario, Simulation
from cloudpool.experiments import build_workload, build_config, PROFILES

arrivals, timeline = build_workload("baseline", seed=7)
cfg = build_config(PROFILES["baseline"])
sc = Scenario(name="my-run", horizon=3600, seed=7, strategy="staged",
              config=cfg, quota_gb=1400, arrivals=arrivals, timeline=timeline)
sim = Simulation(sc)
result = sim.run()

print(result.ok)                          # 全部不变量检查是否通过
print(result.metrics["claims"],           # 领取作业数
      round(result.metrics["wait_p95"], 1),       # 全量 P95 等待(s)
      round(result.metrics["total_cost"], 2))     # 总成本
print(len(result.audit))                  # 领取记录 dict 列表：job_id/disk_id/
                                          # request_id/generation/source_snapshot_id
print(result.violations)                  # 不变量违规（正常为 []）
# 控制器本体（ledger / disks / quota / reconcile_reports / counters）经 sim.ctrl 访问；
# 完整指标字典 result.metrics 来自 PoolController.compute_metrics(horizon)。
```

突发波等自定义子集指标可像 `cloudpool/experiments.py: extract_row` 那样从
`result.audit` 按 `job_id` 前缀聚合；`reports/comparison.csv` 的 42 列即由此而来。

关键可调参数见 `cloudpool/experiments.py: PROFILES` 与 `cloudpool/controller.py: PoolConfig`
（`target_idle / batch_size / max_inflight_clones / client_timeout /
clone_delay_range / tick_interval / reuse_returned / sla_wait_seconds`）。

## 边界与假设

- 仿真时钟为秒级离散事件，云后端时延为均匀分布抽样；不模拟网络分区、磁盘故障 IO 错误
  （`FAILED/QUARANTINED` 路径由故障注入与未知盘检查覆盖）。
- 账本为本地 JSONL 文件（`Ledger` 支持注入路径）；生产部署可将同一 fold/对账逻辑
  映射到 etcd/数据库事件表，身份模型与谓词不变。
- 报告中的货币单位为抽象单位；成本系数集中在 `experiments.COST_MODEL`，可按真实价目调整。
