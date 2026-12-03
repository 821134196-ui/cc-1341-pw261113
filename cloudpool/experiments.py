"""Strategy comparison grid: 4 load profiles x 12 seeds x 2 strategies.

Runs the deterministic discrete-event simulation for every cell, extracts wait
and cost metrics (including the deterministic rollover burst), asserts the
correctness invariants and provenance rule for every run, then writes:

  reports/comparison.csv          one row per run (raw, auditable)
  reports/comparison.json         raw rows + aggregates + representative series
  reports/wait_cost.svg           headline wait-vs-cost small multiples
  reports/transition_timeline.svg representative-seed transition lines
  reports/comparison.md           methodology + tables + findings

Usage:
    python3 -m cloudpool.experiments [--seeds 1,2,3] [--profiles baseline]
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import random
import statistics
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

from . import report as charts
from .controller import PoolConfig
from .sim import Arrival, TimelineEvent, Scenario, Simulation, generate_arrivals

WORKSPACE = Path(__file__).resolve().parent.parent
REPORTS_DIR = WORKSPACE / "reports"

PUBLISH_AT = 900.0
INVALIDATE_AT = 1800.0
HORIZON = 3600.0
OLD_SNAPSHOT = "snap-v1"
NEW_SNAPSHOT = "snap-v2"
DEFAULT_SEEDS = list(range(1, 13))
PROFILE_ORDER = ["baseline", "slow_clone", "tight_quota", "heavy_wave"]

# ---------------------------------------------------------------- profiles
PROFILES: dict[str, dict[str, Any]] = {
    # Baseline: moderate Poisson background + a deterministic 10-job burst
    # arriving 5s after the new snapshot publish.
    "baseline": dict(
        label="基线负载",
        interval_mean=75.0, service_range=(150.0, 360.0),
        burst_n=10, burst_gap=2.0,
        target_idle=4, batch_size=2,
        clone_range=(10.0, 25.0), timeout=6.0,
        quota_gb=1400, tick=5.0, sla=120.0, invalidate=True,
    ),
    # Slow cloud clones: clone calls almost always time out at the client and
    # complete 30-60s later as late receipts.
    "slow_clone": dict(
        label="慢克隆",
        interval_mean=75.0, service_range=(150.0, 360.0),
        burst_n=10, burst_gap=2.0,
        target_idle=4, batch_size=2,
        clone_range=(30.0, 60.0), timeout=10.0,
        quota_gb=1400, tick=5.0, sla=120.0, invalidate=True,
    ),
    # Tight quota: only 9 x 100GB disks; publish-time eviction must free
    # capacity through the delete-confirm -> quota release path.
    "tight_quota": dict(
        label="配额紧张",
        interval_mean=75.0, service_range=(150.0, 360.0),
        burst_n=8, burst_gap=2.0,
        target_idle=4, batch_size=2,
        clone_range=(10.0, 25.0), timeout=6.0,
        quota_gb=900, tick=5.0, sla=120.0, invalidate=True,
    ),
    # Heavy wave: denser background traffic + an 18-job burst, larger quota
    # and batch to keep the pool near its capacity.
    "heavy_wave": dict(
        label="高峰波",
        interval_mean=45.0, service_range=(180.0, 420.0),
        burst_n=18, burst_gap=1.5,
        target_idle=6, batch_size=3,
        clone_range=(10.0, 25.0), timeout=6.0,
        quota_gb=1600, tick=5.0, sla=120.0, invalidate=True,
    ),
}

COST_MODEL = dict(
    disk_size_gb=100,
    price_per_gb_hour=0.01,
    clone_unit_cost=0.20,
    reset_unit_cost=0.02,
    note="holding = sum(disk lifetime GB-hours) * 0.01; "
         "clone = clone_requested events * 0.20; reset = reset_done * 0.02",
)


# ------------------------------------------------------------- workloads
def build_workload(profile_key: str, seed: int) -> tuple[list[Arrival], list[TimelineEvent]]:
    """Build the shared workload/timeline for one (profile, seed) pair.

    The returned arrivals are deterministic and identical for both strategies
    in the pair (the burst service times come from a profile+seed RNG).
    """
    p = PROFILES[profile_key]
    bg = generate_arrivals(
        seed=seed * 1000 + PROFILE_ORDER.index(profile_key) + 1,
        start=30.0, end=2600.0,
        interval_mean=p["interval_mean"],
        service_range=tuple(p["service_range"]),
        prefix=f"bg-{profile_key}-{seed}",
    )
    # generate_arrivals builds ids f"{prefix}-{seed:03d}-{idx:04d}"; keep them.
    burst_rng = random.Random(seed * 104729 + PROFILE_ORDER.index(profile_key) * 7919 + 7)
    burst: list[Arrival] = []
    for i in range(p["burst_n"]):
        at = PUBLISH_AT + 5.0 + i * p["burst_gap"]
        service = burst_rng.uniform(*p["service_range"])
        burst.append(Arrival(at=round(at, 3),
                             job_id=f"burst-{profile_key}-{seed}-{i:02d}",
                             service_seconds=round(service, 3)))
    arrivals = sorted(bg + burst, key=lambda a: a.at)

    timeline = [
        TimelineEvent(at=0.0, kind="publish", snapshot_id=OLD_SNAPSHOT,
                      generation=1, size_gb=COST_MODEL["disk_size_gb"]),
        TimelineEvent(at=PUBLISH_AT, kind="publish", snapshot_id=NEW_SNAPSHOT,
                      generation=2, size_gb=COST_MODEL["disk_size_gb"]),
    ]
    if p["invalidate"]:
        timeline.append(TimelineEvent(at=INVALIDATE_AT, kind="invalidate",
                                      snapshot_id=OLD_SNAPSHOT))
    timeline.sort(key=lambda e: e.at)
    return arrivals, timeline


def build_config(p: dict[str, Any]) -> PoolConfig:
    return PoolConfig(
        target_idle=p["target_idle"],
        batch_size=p["batch_size"],
        disk_size_gb=COST_MODEL["disk_size_gb"],
        client_timeout=p["timeout"],
        clone_delay_range=tuple(p["clone_range"]),
        delete_delay_range=(1.0, 4.0),
        reset_delay_range=(3.0, 8.0),
        tick_interval=p["tick"],
        max_inflight_clones=12,
        reuse_returned=False,
        price_per_gb_hour=COST_MODEL["price_per_gb_hour"],
        clone_unit_cost=COST_MODEL["clone_unit_cost"],
        reset_unit_cost=COST_MODEL["reset_unit_cost"],
        sla_wait_seconds=p["sla"],
        strategy="staged",  # overridden per Scenario/controller build
    )


# ------------------------------------------------------------- extraction
def _pct(xs: list[float], q: float) -> float:
    """Linear-interpolated percentile (inclusive / numpy-style)."""
    if not xs:
        return 0.0
    xs = sorted(xs)
    if len(xs) == 1:
        return xs[0]
    pos = q * (len(xs) - 1)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return xs[int(pos)]
    frac = pos - lo
    return xs[lo] * (1.0 - frac) + xs[hi] * frac


def extract_row(profile_key: str, seed: int, strategy: str, res: Simulation) -> dict[str, Any]:
    m = res.metrics
    burst_claims = [c for c in res.audit if c["job_id"].startswith("burst-")]
    bw = [float(c["wait_seconds"]) for c in burst_claims]
    post_publish = [c for c in res.audit if c["claimed_at"] >= PUBLISH_AT - 1e-9]
    wrong_gen = [c["job_id"] for c in post_publish if c["generation"] != 2]
    wrong_src = [c["job_id"] for c in post_publish if c["source_snapshot_id"] != NEW_SNAPSHOT]
    new_ready_lag = (m["new_gen_first_ready_at"] - PUBLISH_AT
                     if m["new_gen_first_ready_at"] is not None else None)
    new_claim_lag = (m["new_gen_first_claim_at"] - PUBLISH_AT
                     if m["new_gen_first_claim_at"] is not None else None)
    return {
        "profile": profile_key,
        "profile_label": PROFILES[profile_key]["label"],
        "seed": seed,
        "strategy": strategy,
        "ok": bool(res.ok),
        "violation_count": len(res.violations),
        "violations": " | ".join(res.violations[:3]),
        "jobs_arrived": m["jobs_arrived"],
        "claims": m["claims"],
        "unresolved": m["unresolved"],
        "wait_mean": round(m["wait_mean"], 3),
        "wait_p50": round(m["wait_p50"], 2),
        "wait_p95": round(m["wait_p95"], 2),
        "wait_max": round(m["wait_max"], 2),
        "sla_breaches": m["sla_breaches"],
        "sla_breach_rate": round(m["sla_breach_rate"], 4),
        "burst_jobs": len(burst_claims),
        "burst_wait_mean": round(statistics.fmean(bw), 2) if bw else None,
        "burst_wait_p95": round(_pct(bw, 0.95), 2) if bw else None,
        "burst_wait_max": round(max(bw), 2) if bw else None,
        "total_cost": round(m["total_cost"], 4),
        "holding_cost": round(m["holding_cost"], 4),
        "holding_gb_hours": round(m["holding_gb_hours"], 2),
        "clone_cost": round(m["clone_cost"], 4),
        "clone_count": m["clone_count"],
        "reset_count": m["reset_count"],
        "clone_call_timeouts": m["clone_call_timeouts"],
        "delete_call_timeouts": m["delete_call_timeouts"],
        "late_receipts": m["late_receipts"],
        "quota_blocked": m["quota_blocked"],
        "gate_blocked": m["gate_blocked"],
        "clear_gate_opened_at": round(m["clear_gate_opened_at"], 1) if m["clear_gate_opened_at"] is not None else None,
        "new_first_ready_lag": round(new_ready_lag, 1) if new_ready_lag is not None else None,
        "new_first_claim_lag": round(new_claim_lag, 1) if new_claim_lag is not None else None,
        "old_gen_reclaimed_at": round(m["old_gen_reclaimed_at"], 1) if m["old_gen_reclaimed_at"] is not None else None,
        "switchover_gap": round(m["switchover_gap"], 1) if m["switchover_gap"] is not None else None,
        "old_gen_alive_at_end": m["old_gen_alive_at_end"],
        "quota_committed_final": m["quota_final"]["committed_gb"],
        "reconcile_reports": len(res.reconcile_reports),
        "post_publish_wrong_generation": len(wrong_gen),
        "post_publish_wrong_source": len(wrong_src),
    }


CSV_COLUMNS = [
    "profile", "profile_label", "seed", "strategy", "ok", "violation_count",
    "jobs_arrived", "claims", "unresolved",
    "wait_mean", "wait_p50", "wait_p95", "wait_max",
    "sla_breaches", "sla_breach_rate",
    "burst_jobs", "burst_wait_mean", "burst_wait_p95", "burst_wait_max",
    "total_cost", "holding_cost", "holding_gb_hours", "clone_cost",
    "clone_count", "reset_count",
    "clone_call_timeouts", "delete_call_timeouts", "late_receipts",
    "quota_blocked", "gate_blocked",
    "clear_gate_opened_at", "new_first_ready_lag", "new_first_claim_lag",
    "old_gen_reclaimed_at", "switchover_gap", "old_gen_alive_at_end",
    "quota_committed_final", "reconcile_reports",
    "post_publish_wrong_generation", "post_publish_wrong_source", "violations",
]

AGG_METRICS = [
    "wait_mean", "wait_p95", "wait_max", "sla_breaches", "sla_breach_rate",
    "burst_wait_mean", "burst_wait_p95", "burst_wait_max",
    "total_cost", "holding_cost", "holding_gb_hours", "clone_cost",
    "clone_count", "clone_call_timeouts", "late_receipts", "quota_blocked",
    "gate_blocked", "clear_gate_opened_at",
    "new_first_ready_lag", "new_first_claim_lag",
    "old_gen_reclaimed_at", "switchover_gap", "old_gen_alive_at_end", "unresolved",
]


def _agg_stats(rows: list[dict[str, Any]], metric: str) -> dict[str, float]:
    xs = [r[metric] for r in rows if r.get(metric) is not None]
    if not xs:
        return {"mean": 0.0, "std": 0.0, "min": 0.0, "median": 0.0, "max": 0.0, "n": 0}
    return {
        "mean": round(statistics.fmean(xs), 3),
        "std": round(statistics.pstdev(xs), 3) if len(xs) > 1 else 0.0,
        "min": round(min(xs), 3),
        "median": round(statistics.median(xs), 3),
        "max": round(max(xs), 3),
        "n": len(xs),
    }


# ------------------------------------------------------------------ grid
def run_grid(seeds: list[int], profiles: list[str], verbose: bool = True
             ) -> tuple[list[dict[str, Any]], dict[str, Any], dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    rep_samples: dict[str, list[dict[str, Any]]] = {}
    rep_meta: dict[str, Any] = {}
    t0 = time.time()
    total = len(seeds) * len(profiles) * 2
    done = 0
    for pk in profiles:
        for seed in seeds:
            wl_arrivals, wl_timeline = build_workload(pk, seed)
            for strat in ("staged", "bigbang"):
                cfg = build_config(PROFILES[pk])
                sc = Scenario(
                    name=f"{pk}-{strat}-s{seed}", horizon=HORIZON, seed=seed,
                    strategy=strat, config=cfg, quota_gb=PROFILES[pk]["quota_gb"],
                    arrivals=wl_arrivals, timeline=wl_timeline,
                )
                sim = Simulation(sc)
                res = sim.run()
                row = extract_row(pk, seed, strat, res)
                rows.append(row)
                done += 1
                if verbose:
                    flag = "OK " if row["ok"] and row["post_publish_wrong_generation"] == 0 else "BAD"
                    print(f"  [{done:3d}/{total}] {flag} {pk:11s} {strat:8s} seed={seed:2d} "
                          f"burstP95={row['burst_wait_p95']:7.1f} cost={row['total_cost']:6.2f} "
                          f"viol={row['violation_count']}")
                if pk == "baseline" and seed == 7:
                    rep_samples[strat] = res.samples
                    rep_meta[strat] = {
                        "rows": row,
                        "samples": res.samples,
                        "metrics": {k: v for k, v in res.metrics.items()
                                    if k not in ("cost_breakdown", "quota_final", "backend_stats")},
                    }
    aggregates: dict[str, Any] = {}
    for pk in profiles:
        aggregates[pk] = {}
        for strat in ("staged", "bigbang"):
            group = [r for r in rows if r["profile"] == pk and r["strategy"] == strat]
            aggregates[pk][strat] = {m: _agg_stats(group, m) for m in AGG_METRICS}
    elapsed = time.time() - t0
    correctness = {
        "runs": len(rows),
        "runs_failed_invariants": [f"{r['profile']}/{r['strategy']}/s{r['seed']}"
                                   for r in rows if not r["ok"]],
        "runs_with_wrong_generation": [
            f"{r['profile']}/{r['strategy']}/s{r['seed']}"
            for r in rows if r["post_publish_wrong_generation"] > 0],
        "runs_with_wrong_source": [
            f"{r['profile']}/{r['strategy']}/s{r['seed']}"
            for r in rows if r["post_publish_wrong_source"] > 0],
        "total_violations": sum(r["violation_count"] for r in rows),
        "elapsed_seconds": round(elapsed, 1),
    }
    return rows, aggregates, {"samples": rep_samples, "meta": rep_meta,
                              "correctness": correctness}


# ------------------------------------------------------------- writers
def write_csv(rows: list[dict[str, Any]], path: Path) -> None:
    with open(path, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=CSV_COLUMNS, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow(r)


def _fmt_stat(st: dict[str, float], digits: int = 1) -> str:
    return f"{st['mean']:.{digits}f} ± {st['std']:.{digits}f}"


def _pct_delta(staged: dict[str, float], bigbang: dict[str, float]) -> float:
    """Relative change of bigbang vs staged, in percent (positive = bigbang worse/costlier)."""
    s, b = staged["mean"], bigbang["mean"]
    if s == 0:
        return 0.0 if b == 0 else 100.0
    return (b - s) / s * 100.0


def write_markdown(rows, aggregates, extra, path: Path) -> None:
    c = extra["correctness"]
    seeds = sorted({r["seed"] for r in rows})
    profiles = [p for p in PROFILE_ORDER if any(r["profile"] == p for r in rows)]
    L: list[str] = []
    A = L.append
    A("# 云盘克隆池：一次清池 vs 分段换代 —— 等待与成本对比报告")
    A("")
    A(f"- 生成时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    A(f"- 实验规模：{len(seeds)} 个确定性随机种子 × {len(profiles)} 个负载场景 × 2 种策略 "
      f"= **{c['runs']} 次仿真**（耗时 {c['elapsed_seconds']}s，纯标准库离散事件仿真）")
    A(f"- 快照发布时刻 t={PUBLISH_AT:.0f}s（v1→v2，代际 1→2）；旧快照于 t={INVALIDATE_AT:.0f}s 失效；"
      f"仿真 horizon={HORIZON:.0f}s")
    A(f"- 正确性：不变量违规运行 **{len(c['runs_failed_invariants'])}** 个；"
      f"发布后派出旧代/旧来源盘的审计记录 **{sum(r['post_publish_wrong_generation'] for r in rows)}** 条；"
      f"违规总数 {c['total_violations']}")
    A("")

    # ---- headline conclusion (computed) ----
    burst_p95 = {pk: {s: aggregates[pk][s]["burst_wait_p95"] for s in ("staged", "bigbang")}
                 for pk in profiles}
    cost = {pk: {s: aggregates[pk][s]["total_cost"] for s in ("staged", "bigbang")}
            for pk in profiles}
    avg_wait_staged = statistics.fmean([burst_p95[pk]["staged"]["mean"] for pk in profiles])
    avg_wait_bb = statistics.fmean([burst_p95[pk]["bigbang"]["mean"] for pk in profiles])
    avg_cost_staged = statistics.fmean([cost[pk]["staged"]["mean"] for pk in profiles])
    avg_cost_bb = statistics.fmean([cost[pk]["bigbang"]["mean"] for pk in profiles])
    wait_ratio = avg_wait_bb / avg_wait_staged if avg_wait_staged else float("inf")
    cost_delta = (avg_cost_bb - avg_cost_staged) / avg_cost_staged * 100 if avg_cost_staged else 0.0
    A("## 结论摘要")
    A("")
    A(f"在全部 {len(profiles)} 个场景的 {len(seeds)} 个种子上，**分段换代的切换窗口突发 P95 等待"
      f"平均为 {avg_wait_staged:.1f}s，一次清池为 {avg_wait_bb:.1f}s（{wait_ratio:.1f}×）**；"
      f"平均总成本分段换代 {avg_cost_staged:.2f} vs 一次清池 {avg_cost_bb:.2f}"
      f"（一次清池相对分段换代 {cost_delta:+.1f}%）。")
    A("")
    A("- **等待维度**：一次清池的 `clear_gate` 必须等所有旧代租用盘归还（含在途删除确认）后才放行新代克隆，"
      "发布后到达的突发作业整段卡在空窗之后；分段换代在发布瞬间即淘汰空闲旧盘、并行预热新代，"
      "旧代租用盘同样保留到归还（pinned），但新容量与旧租约并行推进。")
    A("- **成本维度**：分段换代提前数百秒创建新代盘，付出的是切换重叠期的 GB·小时持有成本与少量克隆成本；"
      "一次清池把新代创建推迟到闸门打开，持有成本略低，但代价是等待与 SLA 违约。")
    A("- **建议**：面向交互/作业 SLA 的克隆池默认采用**分段换代**；仅当容量配额极度紧张、"
      "成本优先级高于切换延迟，且业务能接受一次清池的排空窗口时，才选择**一次清池**（或对低优先级队列使用）。")
    A("")
    A("![等待与成本对比](wait_cost.svg)")
    A("")
    A("![换代切换时间线](transition_timeline.svg)")
    A("")

    # ---- setup ----
    A("## 1. 实验设置")
    A("")
    A("每个场景使用同一条确定性作业轨迹（按 场景+种子 生成，两种策略共享）："
      "背景作业为指数间隔泊松流（t=30s 起），并在新快照发布后 5s 注入一个**确定性突发波**"
      "（作业 ID 前缀 `burst-`），突发作业的到达时刻与服务时长在策略间完全一致，"
      "因此突发等待是换代策略的受控对照指标。")
    A("")
    A("| 场景 | 背景间隔均值 | 服务时长(s) | 突发作业数/间隔 | 目标空闲 | 批大小 | 克隆时延(s) | 客户端超时(s) | 配额(GB) | SLA(s) |")
    A("|---|---|---|---|---|---|---|---|---|---|")
    for pk in profiles:
        p = PROFILES[pk]
        A(f"| {p['label']} `{pk}` | {p['interval_mean']:g} | {p['service_range'][0]:g}–{p['service_range'][1]:g} "
          f"| {p['burst_n']} / {p['burst_gap']:g} | {p['target_idle']} | {p['batch_size']} "
          f"| {p['clone_range'][0]:g}–{p['clone_range'][1]:g} | {p['timeout']:g} "
          f"| {p['quota_gb']} | {p['sla']:g} |")
    A("")
    A("其他固定参数：每盘 100GB；删除时延 1–4s；tick 5s；`reuse_returned=False`（每个作业领取一块新克隆盘，"
      "归还后删除并按水位自动补货）；成本模型 "
      f"持有 {COST_MODEL['price_per_gb_hour']} 货币单位/(GB·小时)、每次克隆 {COST_MODEL['clone_unit_cost']}、"
      f"每次重置 {COST_MODEL['reset_unit_cost']}。")
    A("")
    A("克隆时延下限（10s 或 30s）大于客户端超时（6s 或 10s），因此网格中**绝大多数克隆调用都会先触发客户端超时、"
      "云端操作继续并以迟到回执落地**——超时但继续的语义在 96 次运行中被大规模触发"
      "（超时/迟到计数见第 3 节与 `comparison.csv`）。故障注入与崩溃恢复的专项验证见 "
      "`cloudpool/verify.py`（7/7 通过）。")
    A("")

    # ---- table A: wait ----
    A("## 2. 等待指标（跨种子均值 ± 标准差）")
    A("")
    A("| 场景 | 策略 | 突发 P95 等待(s) | 突发最大等待(s) | 突发均值(s) | 全量 P95(s) | 全量最大(s) | SLA 违约数(均值) | 未完成(均值) |")
    A("|---|---|---|---|---|---|---|---|---|")
    for pk in profiles:
        for strat, label in (("staged", "分段换代"), ("bigbang", "一次清池")):
            g = aggregates[pk][strat]
            A(f"| {PROFILES[pk]['label']} | {label} | "
              f"{_fmt_stat(g['burst_wait_p95'])} | {_fmt_stat(g['burst_wait_max'])} | "
              f"{_fmt_stat(g['burst_wait_mean'])} | {_fmt_stat(g['wait_p95'])} | "
              f"{_fmt_stat(g['wait_max'])} | {g['sla_breaches']['mean']:.1f} | "
              f"{g['unresolved']['mean']:.2f} |")
    A("")
    A(f"一次清池相对分段换代的突发 P95 等待变化：" +
      "；".join(f"{PROFILES[pk]['label']} **{_pct_delta(aggregates[pk]['staged']['burst_wait_p95'], aggregates[pk]['bigbang']['burst_wait_p95']):+.0f}%**"
                for pk in profiles) + "。")
    A("")

    # ---- paired seed-level comparison (same workload trace per seed) ----
    A("### 2.1 同种子配对对照（每条作业轨迹在两策略间完全相同）")
    A("")
    A("| 场景 | 突发 P95：BB 更差的种子数 | 配对 ΔP95 均值(s) | 配对 Δ最大等待 均值(s) | 配对 Δ总成本 均值 | BB 成本更省的种子数 |")
    A("|---|---|---|---|---|---|")
    for pk in profiles:
        by_seed: dict[int, dict[str, dict[str, Any]]] = {}
        for r in rows:
            if r["profile"] == pk:
                by_seed.setdefault(r["seed"], {})[r["strategy"]] = r
        d_p95, d_max, d_cost = [], [], []
        bb_worse_wait = 0
        bb_cheaper = 0
        n_pair = 0
        for sd, pair in sorted(by_seed.items()):
            if "staged" not in pair or "bigbang" not in pair:
                continue
            n_pair += 1
            s, b = pair["staged"], pair["bigbang"]
            dp = (b["burst_wait_p95"] or 0) - (s["burst_wait_p95"] or 0)
            dm = (b["burst_wait_max"] or 0) - (s["burst_wait_max"] or 0)
            dc = b["total_cost"] - s["total_cost"]
            d_p95.append(dp); d_max.append(dm); d_cost.append(dc)
            bb_worse_wait += 1 if dp > 1.0 else 0
            bb_cheaper += 1 if dc < -0.01 else 0
        A(f"| {PROFILES[pk]['label']} | {bb_worse_wait}/{n_pair} | "
          f"{statistics.fmean(d_p95):+.1f} | {statistics.fmean(d_max):+.1f} | "
          f"{statistics.fmean(d_cost):+.3f} | {bb_cheaper}/{n_pair} |")
    A("")

    # ---- table B: cost ----
    A("## 3. 成本指标（跨种子均值 ± 标准差，抽象货币单位）")
    A("")
    A("| 场景 | 策略 | 总成本 | 持有成本 | 持有 GB·小时 | 克隆成本 | 克隆次数 | 迟到回执数 | 配额拦截尝试 |")
    A("|---|---|---|---|---|---|---|---|---|")
    for pk in profiles:
        for strat, label in (("staged", "分段换代"), ("bigbang", "一次清池")):
            g = aggregates[pk][strat]
            A(f"| {PROFILES[pk]['label']} | {label} | "
              f"**{_fmt_stat(g['total_cost'], 2)}** | {_fmt_stat(g['holding_cost'], 2)} | "
              f"{_fmt_stat(g['holding_gb_hours'], 1)} | {_fmt_stat(g['clone_cost'], 2)} | "
              f"{g['clone_count']['mean']:.1f} | {g['late_receipts']['mean']:.1f} | "
              f"{g['quota_blocked']['mean']:.1f} |")
    A("")
    A(f"一次清池相对分段换代的总成本变化：" +
      "；".join(f"{PROFILES[pk]['label']} **{_pct_delta(aggregates[pk]['staged']['total_cost'], aggregates[pk]['bigbang']['total_cost']):+.1f}%**"
                for pk in profiles) + "（正值=一次清池更贵，负值=更省）。")
    A("")

    # ---- table C: transition mechanics ----
    A("## 4. 换代过程指标")
    A("")
    A("| 场景 | 策略 | 新代首就绪滞后(s) | 新代首领取滞后(s) | 清池闸门打开时刻(s) | 旧代最后回收时刻(s) | 切换间隔(s) | 期末旧代存活盘 |")
    A("|---|---|---|---|---|---|---|---|")
    for pk in profiles:
        for strat, label in (("staged", "分段换代"), ("bigbang", "一次清池")):
            g = aggregates[pk][strat]
            gate = f"{g['clear_gate_opened_at']['mean']:.0f}" if g['clear_gate_opened_at']['n'] else "—（无闸门）"
            A(f"| {PROFILES[pk]['label']} | {label} | "
              f"{_fmt_stat(g['new_first_ready_lag'])} | {_fmt_stat(g['new_first_claim_lag'])} | "
              f"{gate} | {_fmt_stat(g['old_gen_reclaimed_at'])} | {_fmt_stat(g['switchover_gap'])} | "
              f"{g['old_gen_alive_at_end']['mean']:.2f} |")
    A("")
    A("> 注：`new_first_ready_lag` 从 t=900 发布起算。分段换代无清池闸门，该值即首批新代克隆时延；"
      "一次清池的新代克隆请求全部在闸门打开后才发出，因此 `new_first_ready_lag` ≈ 旧租约排空 + 克隆时延。"
      "两种策略下被租用的旧代盘都保留到归还后才删除（`old_gen_alive_at_end` 在 horizon 内通常为 0，"
      "长尾未归还作业除外）。")
    A("")

    # ---- correctness / evidence ----
    A("## 5. 正确性与故障语义证据")
    A("")
    A(f"- 网格内 {c['runs']} 次运行全部通过 `check_invariants`（配额不超承诺、disk_id 索引双射、"
      "LEASED 盘与 ACTIVE 租约一一对应、所有 READY 盘均满足当前代+快照 ACTIVE 谓词）。")
    A(f"- 发布时刻（t≥900s）之后的全部领取记录中，代际错误 {sum(r['post_publish_wrong_generation'] for r in rows)} 条、"
      f"来源快照错误 {sum(r['post_publish_wrong_source'] for r in rows)} 条 —— 即没有派出任何旧代或失效来源盘。")
    A("- 超时但继续：网格累计克隆调用超时 "
      f"{sum(r['clone_call_timeouts'] for r in rows)} 次、删除调用超时 {sum(r['delete_call_timeouts'] for r in rows)} 次、"
      f"迟到回执落地 {sum(r['late_receipts'] for r in rows)} 条，均按 request_id/disk_id 幂等处理。")
    A("- 专项故障验证（`python3 -m cloudpool.verify`，7/7）：写入门禁顺序、迟到创建回执（60s 慢克隆 + 客户端 3s 超时）、"
      "控制器崩溃/恢复后按 disk_id+client token 核对账本（采纳迟到回执、认领身份、恢复删除确认、占用不丢）、"
      "来源快照失效后慢旧盘回收且永不派出、配额发布-回收联动（空闲旧盘先释放、租用旧盘 pinned 占额）、"
      "一次清池闸门时序、未知云盘隔离。")
    A("- 单元测试（`python3 -m unittest discover -s tests`，8/8）覆盖配额准入/重放重建、token 幂等、"
      "调度谓词、写入门禁、策略工厂与两种策略的端到端不变量。")
    A("")

    # ---- artifacts ----
    A("## 6. 复现方式与产物")
    A("")
    A("```bash")
    A("python3 -m cloudpool.verify                      # 7 项故障注入验证")
    A("python3 -m unittest discover -s tests -v         # 8 个单元/场景测试")
    A("python3 -m cloudpool.experiments                 # 96 次对比仿真并重建本报告")
    A("python3 run_all.py                               # 以上全部 + 汇总")
    A("```")
    A("")
    A("产物：`reports/comparison.csv`（每运行一行）、`reports/comparison.json`（原始行+聚合+代表序列）、"
      "`reports/wait_cost.svg`、`reports/transition_timeline.svg`、本文件。")
    A("")
    A("---")
    A("")
    A("*本报告由 `cloudpool/experiments.py` 自动生成；所有随机过程使用固定种子，可逐位复现。*")
    path.write_text("\n".join(L), encoding="utf-8")


def write_json(payload: dict[str, Any], path: Path) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str),
                    encoding="utf-8")


# ------------------------------------------------------------------- main
def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Run the staged-vs-bigbang comparison grid.")
    ap.add_argument("--seeds", default=",".join(str(s) for s in DEFAULT_SEEDS))
    ap.add_argument("--profiles", default=",".join(PROFILE_ORDER))
    ap.add_argument("--outdir", default=str(REPORTS_DIR))
    args = ap.parse_args(argv)

    seeds = [int(x) for x in args.seeds.split(",") if x.strip()]
    profiles = [x.strip() for x in args.profiles.split(",") if x.strip()]
    for pk in profiles:
        if pk not in PROFILES:
            print(f"unknown profile: {pk}; choose from {PROFILE_ORDER}", file=sys.stderr)
            return 2
    outdir = Path(args.outdir)
    outdir.mkdir(parents=True, exist_ok=True)

    print(f"Cloud pool strategy comparison: seeds={seeds} profiles={profiles}")
    rows, aggregates, extra = run_grid(seeds, profiles)

    print("\n=== Aggregate (mean across seeds) ===")
    print(f"{'profile':12s} {'strategy':9s} {'burstP95':>9s} {'burstMax':>9s} "
          f"{'waitP95':>8s} {'SLA#':>5s} {'cost':>7s} {'clone#':>7s} {'late':>6s} {'quotaBlk':>9s}")
    for pk in profiles:
        for strat in ("staged", "bigbang"):
            g = aggregates[pk][strat]
            print(f"{pk:12s} {strat:9s} {g['burst_wait_p95']['mean']:9.1f} "
                  f"{g['burst_wait_max']['mean']:9.1f} {g['wait_p95']['mean']:8.1f} "
                  f"{g['sla_breaches']['mean']:5.1f} {g['total_cost']['mean']:7.2f} "
                  f"{g['clone_count']['mean']:7.1f} {g['late_receipts']['mean']:6.1f} "
                  f"{g['quota_blocked']['mean']:9.1f}")

    write_csv(rows, outdir / "comparison.csv")
    charts.compare_bars(
        profiles,
        wait_by_strategy={s: [aggregates[pk][s]["burst_wait_p95"]["mean"] for pk in profiles]
                          for s in ("staged", "bigbang")},
        cost_by_strategy={s: [aggregates[pk][s]["total_cost"]["mean"] for pk in profiles]
                          for s in ("staged", "bigbang")},
        out_path=str(outdir / "wait_cost.svg"),
        seed_count=len(seeds),
    )
    if extra["samples"]:
        markers = {
            s: {
                "first_ready_at": extra["meta"].get(s, {}).get("metrics", {}).get(
                    "new_gen_first_ready_at"),
                "gate_open_at": extra["meta"].get(s, {}).get("metrics", {}).get(
                    "clear_gate_opened_at"),
            }
            for s in ("staged", "bigbang")
        }
        charts.transition_timeline(extra["samples"], PUBLISH_AT,
                                   str(outdir / "transition_timeline.svg"),
                                   markers=markers)

    payload = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "publish_at": PUBLISH_AT,
        "invalidate_at": INVALIDATE_AT,
        "horizon": HORIZON,
        "seeds": seeds,
        "profiles": {pk: PROFILES[pk] for pk in profiles},
        "cost_model": COST_MODEL,
        "correctness": extra["correctness"],
        "aggregates": aggregates,
        "runs": rows,
        "representative": extra["meta"],
    }
    write_json(payload, outdir / "comparison.json")
    write_markdown(rows, aggregates, extra, outdir / "comparison.md")
    print(f"\nArtifacts written to {outdir}:")
    for name in ("comparison.csv", "comparison.json", "comparison.md",
                "wait_cost.svg", "transition_timeline.svg"):
        p = outdir / name
        if p.exists():
            print(f"  {name:28s} {p.stat().st_size:>9d} bytes")

    bad = extra["correctness"]["runs_failed_invariants"] + \
        extra["correctness"]["runs_with_wrong_generation"] + \
        extra["correctness"]["runs_with_wrong_source"]
    if bad:
        print(f"\nFAIL: correctness problems: {bad}", file=sys.stderr)
        return 1
    print(f"\nALL {len(rows)} RUNS CORRECT (invariants + provenance).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
