"""Dependency-free SVG chart generation for the comparison report.

Follows the dataviz reference palette (validated for the two strategy series):
staged = blue #2a78d6, big-bang = orange #eb6834. Two measures never share an
axis: the wait/cost comparison is two small-multiple bar panels, and the
transition timeline is two stacked line panels (queue depth and cumulative
new-generation clone receipts) over the rollover window.
"""

from __future__ import annotations

import html
import math
from typing import Any, Optional, Sequence

# ---- design tokens (dataviz reference light palette) -----------------------
SURFACE = "#fcfcfb"
INK = "#0b0b0b"
INK_2 = "#52514e"
MUTED = "#898781"
GRID = "#e1e0d9"
AXIS = "#c3c2b7"
BLUE = "#2a78d6"      # 分段换代 staged (categorical slot 1)
ORANGE = "#eb6834"    # 一次清池 big-bang (categorical slot 2)
FONT = ("system-ui, -apple-system, 'Segoe UI', 'PingFang SC', "
        "'Microsoft YaHei', sans-serif")

STRATEGY_COLORS = {"staged": BLUE, "bigbang": ORANGE}
STRATEGY_LABELS = {"staged": "分段换代", "bigbang": "一次清池"}

PROFILE_LABELS = {
    "baseline": "基线负载",
    "slow_clone": "慢克隆",
    "tight_quota": "配额紧张",
    "heavy_wave": "高峰波",
}


def _esc(s: Any) -> str:
    return html.escape(str(s), quote=True)


def _nice_max(v: float, ticks: int = 4) -> float:
    """Smallest 'nice' axis maximum >= v that yields ``ticks`` equal steps."""
    if v <= 0:
        return 1.0
    raw_step = v / ticks
    mag = 10 ** int(math.floor(math.log10(raw_step)))
    for mult in (1, 2, 2.5, 5, 10):
        step = mult * mag
        if step * ticks >= v - 1e-9:
            return step * ticks
    return 10 * mag * ticks


def _text(x: float, y: float, s: str, size: float = 12, fill: str = INK_2,
          anchor: str = "start", weight: int = 400, opacity: float = 1.0,
          mono: bool = False) -> str:
    fam = FONT + (", ui-monospace, 'SF Mono', Menlo, monospace" if mono else "")
    return (f'<text x="{x:.1f}" y="{y:.1f}" font-family="{fam}" font-size="{size}" '
            f'fill="{fill}" text-anchor="{anchor}" font-weight="{weight}" '
            f'opacity="{opacity:.2f}">{_esc(s)}</text>')


def _halo_text(x: float, y: float, s: str, size: float = 11, fill: str = INK,
               anchor: str = "middle", weight: int = 700) -> str:
    """Label with a surface-colored halo so it stays legible over marks."""
    return (
        f'<text x="{x:.1f}" y="{y:.1f}" font-family="{FONT}" font-size="{size}" '
        f'fill="{fill}" text-anchor="{anchor}" font-weight="{weight}" '
        f'stroke="{SURFACE}" stroke-width="3.5" paint-order="stroke" '
        f'stroke-linejoin="round">{_esc(s)}</text>'
    )


def _svg_open(w: int, h: int, title: str, desc: str) -> str:
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" '
        f'viewBox="0 0 {w} {h}" role="img" aria-label="{_esc(title)}">\n'
        f'<title>{_esc(title)}</title>\n<desc>{_esc(desc)}</desc>\n'
        f'<rect width="{w}" height="{h}" fill="{SURFACE}"/>\n'
        f'<style>text {{ font-family: {FONT}; }}</style>\n'
    )


def _legend(x: float, y: float, items: Sequence[tuple[str, str]], size: float = 13) -> str:
    out = []
    cx = x
    for label, color in items:
        out.append(f'<rect x="{cx}" y="{y - 11}" width="14" height="14" rx="3" fill="{color}"/>')
        out.append(_text(cx + 20, y, label, size=size, fill=INK, weight=600))
        cx += 20 + len(label) * size + 34
    return "\n".join(out)


# ============================================================== bar chart
def compare_bars(
    profile_keys: Sequence[str],
    wait_by_strategy: dict[str, list[float]],
    cost_by_strategy: dict[str, list[float]],
    out_path: str,
    seed_count: int = 12,
) -> None:
    """Render the headline wait-vs-cost comparison as two bar panels."""
    W, H = 1040, 560
    parts = [_svg_open(
        W, H, "一次清池 vs 分段换代：等待与成本对比",
        "四个负载场景下两种换代策略的突发作业 P95 等待（秒）与平均总成本（抽象单位），"
        "每场景两根柱：蓝=分段换代，橙=一次清池。")]
    parts.append(_text(40, 38,
                       f"快照换代策略对比：等待与成本（{seed_count} 个随机种子均值）",
                       size=20, fill=INK, weight=700))
    parts.append(_legend(40, 66, [("分段换代 staged", BLUE), ("一次清池 big-bang", ORANGE)], size=13))

    panels = [
        dict(x0=56, y0=104, w=440, h=330,
             title="切换窗口突发作业 P95 等待（越高越差）",
             data=wait_by_strategy, fmt="{:.0f}", ylabel="突发 P95 等待 (s)"),
        dict(x0=560, y0=104, w=440, h=330,
             title="平均总成本（越低越省）",
             data=cost_by_strategy, fmt="{:.1f}", ylabel="成本（抽象货币单位）"),
    ]
    for p in panels:
        parts.append(_bar_panel(p["x0"], p["y0"], p["w"], p["h"], p["title"],
                               p["ylabel"], profile_keys, p["data"], p["fmt"]))
    parts.append(_text(56, H - 24,
                       "柱高为跨种子均值，柱顶直接标注数值；标准差与逐运行数据见 "
                       "reports/comparison.csv 与 comparison.md。"
                       "配色经色觉障碍校验（相邻对 CVD ΔE 24.7）。",
                       size=11, fill=MUTED))
    parts.append("</svg>")
    with open(out_path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(parts))


def _bar_panel(x0, y0, w, h, title, ylabel, profile_keys, data, fmt) -> str:
    out: list[str] = []
    out.append(_text(x0, y0 - 14, title, size=15, fill=INK, weight=700))
    px0, py0 = x0 + 52, y0 + 10
    pw, ph = w - 64, h - 78
    base_y = py0 + ph
    all_vals = [v for vals in data.values() for v in vals]
    ymax = _nice_max(max(all_vals) * 1.08 if all_vals else 1)
    for i in range(5):
        v = ymax * i / 4
        y = base_y - ph * i / 4
        out.append(f'<line x1="{px0}" y1="{y:.1f}" x2="{px0 + pw}" y2="{y:.1f}" '
                   f'stroke="{GRID}" stroke-width="1"/>')
        tick = fmt.format(v) if fmt.startswith("{:.0f}") else f"{v:.1f}"
        out.append(_text(px0 - 8, y + 4, tick, size=10.5, fill=MUTED,
                         anchor="end", mono=True))
    out.append(f'<line x1="{px0}" y1="{base_y}" x2="{px0 + pw}" y2="{base_y}" '
               f'stroke="{AXIS}" stroke-width="1.2"/>')
    out.append(
        f'<text x="{px0 - 46:.1f}" y="{py0 + ph / 2:.1f}" font-family="{FONT}" '
        f'font-size="11.5" fill="{INK_2}" text-anchor="middle" '
        f'transform="rotate(-90 {px0 - 46:.1f} {py0 + ph / 2:.1f})">'
        f'{_esc(ylabel)}</text>')

    n = len(profile_keys)
    group_band = pw / n
    bar_w = min(34, group_band * 0.30)
    gap = 4
    for gi, key in enumerate(profile_keys):
        gx = px0 + group_band * gi + group_band / 2
        for si, strat in enumerate(("staged", "bigbang")):
            vals = data[strat]
            v = vals[gi]
            bh = max(0.0, ph * v / ymax)
            bx = gx - (2 * bar_w + gap) / 2 + si * (bar_w + gap)
            by = base_y - bh
            color = STRATEGY_COLORS[strat]
            label = f"{PROFILE_LABELS.get(key, key)} / {STRATEGY_LABELS[strat]}: {fmt.format(v)}"
            out.append(
                f'<rect x="{bx:.1f}" y="{by:.1f}" width="{bar_w:.1f}" height="{bh:.1f}" '
                f'rx="3" fill="{color}"><title>{_esc(label)}</title></rect>')
            if bh > 14:
                out.append(_text(bx + bar_w / 2, by - 6, fmt.format(v), size=10.5,
                                 fill=INK_2, anchor="middle", weight=600, mono=True))
        out.append(_text(gx, base_y + 22, PROFILE_LABELS.get(key, key), size=12.5,
                         fill=INK, anchor="middle", weight=600))
    return "\n".join(out)


# ========================================================== timeline chart
def transition_timeline(
    samples: dict[str, list[dict[str, Any]]],
    publish_at: float,
    out_path: str,
    markers: Optional[dict[str, dict[str, Optional[float]]]] = None,
    x_min: float = 700.0,
    x_max: float = 1700.0,
) -> None:
    """Focused rollover-window timeline: queue depth + new-gen receipt steps."""
    markers = markers or {}
    W, H = 1040, 690
    parts = [_svg_open(
        W, H, "分段换代与一次清池的切换时间线（基线 seed=7）",
        "聚焦 t=700-1700s 切换窗口：t=900s 发布新快照。上图为等待队列长度，"
        "下图为新代快照克隆累计回执数。分段换代发布即重建新代；一次清池闸门"
        "在旧代租用盘归还后（约 t=1138s）才放行新代克隆。")]
    parts.append(_text(40, 38, "换代切换时间线：队列积压与新代容量落地（基线场景 seed=7）",
                       size=20, fill=INK, weight=700))
    parts.append(_legend(40, 66,
                         [("分段换代 staged", BLUE), ("一次清池 big-bang", ORANGE)], size=13))
    lx = 620
    parts.append(f'<line x1="{lx}" y1="59" x2="{lx + 26}" y2="59" stroke="{MUTED}" '
                 f'stroke-width="1.4" stroke-dasharray="6 5"/>')
    parts.append(_text(lx + 32, 63, "快照发布", size=12, fill=INK_2))
    parts.append(f'<line x1="{lx + 118}" y1="59" x2="{lx + 144}" y2="59" stroke="{ORANGE}" '
                 f'stroke-width="1.6" stroke-dasharray="2 5"/>')
    parts.append(_text(lx + 150, 63, "清池闸门打开（仅一次清池）", size=12, fill=INK_2))

    panels = [
        dict(title="等待作业队列长度（个）", field="queue", y0=112, h=205,
             mode="peak", step=False, show_x=False),
        dict(title="新代 v2 克隆累计回执数（块）", field="rollover_new_receipts",
             y0=408, h=205, mode="first", step=True, show_x=True),
    ]
    for p in panels:
        parts.append(_timeline_panel(W, p, samples, publish_at, markers, x_min, x_max))
    parts.append(_text(56, H - 18,
                       "曲线来自仿真逐事件采样；彩色圆点为关键标注点（悬停可见详情）。"
                       "96 次网格运行的逐次数据见 reports/comparison.csv 与 comparison.json。",
                       size=11, fill=MUTED))
    parts.append("</svg>")
    with open(out_path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(parts))


def _timeline_panel(W, p, samples, publish_at, markers, x_min, x_max) -> str:
    x0, w = 64, W - 120
    y0, h = p["y0"], p["h"]
    field, mode = p["field"], p["mode"]
    out = [_text(x0, y0 - 12, p["title"], size=15, fill=INK, weight=700)]
    py0 = y0 + 6
    base = py0 + h - 30
    top = py0 + 10
    span = base - top

    def in_win(t: float) -> bool:
        return x_min - 1e-9 <= t <= x_max + 1e-9

    series_pts: dict[str, list[tuple[float, float]]] = {}
    ymax = 1.0
    for strat in ("staged", "bigbang"):
        pts = sorted(
            ((float(s["t"]), float(s[field]))
             for s in samples.get(strat, []) if in_win(float(s["t"]))),
            key=lambda q: q[0])
        series_pts[strat] = pts
        for _, v in pts:
            ymax = max(ymax, v)
    ymax = _nice_max(ymax * 1.06, ticks=4)

    def X(t: float) -> float:
        return x0 + w * (t - x_min) / (x_max - x_min)

    def Y(v: float) -> float:
        return base - span * min(v, ymax) / ymax

    for i in range(5):
        v = ymax * i / 4
        y = base - span * i / 4
        out.append(f'<line x1="{x0}" y1="{y:.1f}" x2="{x0 + w}" y2="{y:.1f}" '
                   f'stroke="{GRID}" stroke-width="1"/>')
        out.append(_text(x0 - 8, y + 4, f"{v:.0f}", size=10.5, fill=MUTED,
                         anchor="end", mono=True))
    for xt in range(int(x_min), int(x_max) + 1, 100):
        x = X(xt)
        out.append(f'<line x1="{x:.1f}" y1="{top - 4}" x2="{x:.1f}" y2="{base}" '
                   f'stroke="{GRID}" stroke-width="1"/>')
        out.append(f'<line x1="{x:.1f}" y1="{base}" x2="{x:.1f}" y2="{base + 5}" '
                   f'stroke="{AXIS}"/>')
        if p["show_x"]:
            out.append(_text(x, base + 20, f"{xt}", size=10.5, fill=MUTED,
                             anchor="middle", mono=True))
    out.append(f'<line x1="{x0}" y1="{base}" x2="{x0 + w}" y2="{base}" '
               f'stroke="{AXIS}" stroke-width="1.2"/>')
    if p["show_x"]:
        out.append(_text(x0 + w, base + 40, "仿真时间 (s)", size=11, fill=INK_2,
                         anchor="end"))

    # publish marker
    px = X(publish_at)
    out.append(f'<line x1="{px:.1f}" y1="{top - 6}" x2="{px:.1f}" y2="{base}" '
               f'stroke="{MUTED}" stroke-width="1.4" stroke-dasharray="6 5"/>')
    out.append(_halo_text(px + 8, top + 11, f"新快照发布 t={publish_at:.0f}",
                          size=11.5, fill=INK_2, anchor="start", weight=600))

    # big-bang clear-gate marker
    gate_at = (markers.get("bigbang") or {}).get("gate_open_at")
    if gate_at is not None and in_win(float(gate_at)):
        gx = X(float(gate_at))
        out.append(f'<line x1="{gx:.1f}" y1="{top - 6}" x2="{gx:.1f}" y2="{base}" '
                   f'stroke="{ORANGE}" stroke-width="1.6" stroke-dasharray="2 5"/>')
        out.append(_halo_text(gx, top + 11, f"清池闸门打开 t={float(gate_at):.0f}",
                              size=11.5, fill=INK, anchor="middle", weight=700))

    # series paths
    for strat in ("staged", "bigbang"):
        pts = series_pts[strat]
        if not pts:
            continue
        color = STRATEGY_COLORS[strat]
        if p["step"]:
            d = [f"M {X(pts[0][0]):.1f},{Y(pts[0][1]):.1f}"]
            for i in range(1, len(pts)):
                t1, v1 = pts[i]
                d.append(f"H {X(t1):.1f}")
                d.append(f"V {Y(v1):.1f}")
            path = " ".join(d)
        else:
            path = "M " + " L ".join(
                f"{X(t):.1f},{Y(v):.1f}" for t, v in pts)
        out.append(
            f'<path d="{path}" fill="none" stroke="{color}" stroke-width="2.2" '
            f'stroke-linejoin="round" stroke-linecap="round">'
            f'<title>{_esc(STRATEGY_LABELS[strat])} · {_esc(p["title"])}</title></path>')

    # selective direct annotations (ink text; color lives on the marker/legend)
    if mode == "peak":
        for strat in ("staged", "bigbang"):
            pts = series_pts[strat]
            if not pts:
                continue
            t, v = max(pts, key=lambda q: q[1])
            if v <= 0:
                continue
            color = STRATEGY_COLORS[strat]
            cx, cy = X(t), Y(v)
            out.append(f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="4.5" fill="{color}" '
                       f'stroke="{SURFACE}" stroke-width="2">'
                       f'<title>{_esc(STRATEGY_LABELS[strat])} 队列峰值 {v:.0f} '
                       f'@ t={t:.0f}s</title></circle>')
            out.append(_halo_text(cx, cy - 12,
                                  f"{STRATEGY_LABELS[strat]} 峰值 {v:.0f}",
                                  size=11.5, fill=INK, anchor="middle"))
    elif mode == "first":
        for strat in ("staged", "bigbang"):
            pts = series_pts[strat]
            first = next(((t, v) for t, v in pts if v > 0), None)
            if first is None:
                continue
            t, v = first
            color = STRATEGY_COLORS[strat]
            cx, cy = X(t), Y(v)
            out.append(f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="4.5" fill="{color}" '
                       f'stroke="{SURFACE}" stroke-width="2">'
                       f'<title>{_esc(STRATEGY_LABELS[strat])} 新代首批回执 '
                       f'@ t={t:.0f}s</title></circle>')
            out.append(_halo_text(cx + 6, cy - 12,
                                  f"{STRATEGY_LABELS[strat]}首批回执 t={t:.0f}",
                                  size=11.5, fill=INK, anchor="middle"))
    return "\n".join(out)
