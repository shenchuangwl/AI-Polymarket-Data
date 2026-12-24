#!/usr/bin/env python3
"""复现验证：对一个钱包地址跑完整流程，并逐项检查是否达标。只读，不需要任何密钥。

用法（在仓库根目录，已 `pip install -e .`）：
  python scripts/verify_wallet.py                       # 默认验证地址见 DEFAULT_WALLET
  python scripts/verify_wallet.py --wallet 0x… --data-dir data --out my_summary.json

它依次执行 `pm-data doctor` 和 `pm-data run <钱包> --format csv,json,jsonl,parquet`，再读取数据目录里的报告，
按下面的清单判定。全部通过时退出码为 0，否则为 4；结果摘要（不含本机路径）写到 --out 指定的文件。
"""
from __future__ import annotations

import argparse
import json
import platform
import subprocess
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

DEFAULT_WALLET = "0x788f2cceaa0ff7d7039f1810a1659fe9efe4801b"
EXPORTS = ("trades", "transfers", "positions", "prices", "pnl_summary")
FORMATS = ("csv", "json", "jsonl", "parquet")
FIELDS = ("chain_id", "event_index", "maker", "taker", "source", "recon_status")


def run(args: list[str]) -> tuple[int, str]:
    p = subprocess.run([sys.executable, "-m", "pm_data", *args], capture_output=True, text=True)
    return p.returncode, p.stdout + p.stderr


def load(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def main() -> int:
    ap = argparse.ArgumentParser(description="对一个钱包地址做端到端的复现验证")
    ap.add_argument("--wallet", default=DEFAULT_WALLET)
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--seed", type=int, default=20261224)
    ap.add_argument("--out", default="verification_summary.json")
    a = ap.parse_args()
    wallet, data = a.wallet.lower(), Path(a.data_dir)
    base = ["--data-dir", str(data), "-q"]
    started = datetime.now(timezone.utc)
    checks: list[dict] = []

    def check(step: str, name: str, ok: bool, detail: str) -> None:
        checks.append({"step": step, "check": name, "passed": bool(ok), "detail": detail})
        print(f"  [{'通过' if ok else '未通过'}] {step} {name}：{detail}")

    code, out = run([*base, "doctor"])
    check("0 环境", "接口与节点可用", code == 0, f"pm-data doctor 退出码 {code}")
    code, out = run([*base, "run", wallet, "--seed", str(a.seed), "--format", ",".join(FORMATS)])
    print(out.strip())
    rep = data / "reports" / wallet
    try:
        integ, summ = load(rep / "data_integrity_report.json"), load(rep / "wallet_summary.json")
        cash, smp = load(rep / "cash_check.json"), load(rep / "chain_sample.json")
    except OSError as exc:
        print(f"没有生成报告：{exc}")
        return 4
    rec = load(rep / "reconcile.json") if (rep / "reconcile.json").exists() else None
    c, s = integ["counts"], integ["shares"]
    feeds = c["feed_rows"]
    check("1 全量获取", "三个数据流都拉取完成", all(v["status"] == "complete" for v in feeds.values()) and len(feeds) == 3,
          "；".join(f"{k} {v['stored']} 行" for k, v in sorted(feeds.items())))
    check("1 全量获取", "从最早的历史开始", all((v["covered_from"] or 0) <= 1 for v in feeds.values()),
          "覆盖起点为最早（start=1）")
    check("2 事件提取", "两个成交接口逐笔配对", c["feeds_agree"] and not integ["pairing"].get("unpaired_activity")
          and not integ["pairing"].get("unpaired_trades"),
          f"activity 的 TRADE {c['activity_trade_rows']} 行，trades {c['trades_rows']} 行，配不上 0 行")
    check("3 交易重建", "每笔成交都有角色", summ["taker_fills"] + summ["maker_fills"] == summ["fills"],
          f"成交 {summ['fills']} 笔：吃单 {summ['taker_fills']}，挂单 {summ['maker_fills']}")
    check("3 交易重建", "账本自检", summ["self_check_passed"], json.dumps(summ["self_checks"], ensure_ascii=False))
    official = c.get("official_trade_count")
    check("4 校验", "成交笔数对官方", official is not None and c["result"] in ("equal", "more"),
          f"我方 {c['stored_fills']}，官方 {official}")
    check("4 校验", "市场数对官方", str(c["markets"]) == str(c.get("official_markets")),
          f"我方 {c['markets']}，官方 {c.get('official_markets')}")
    check("4 校验", "份额核对", s["passed"], f"比较 {s['compared']} 个代币，一致 {s['ok']}，我方偏小 {len(s['ours_smaller'])}")
    check("4 校验", "现金余额核对（链上）", cash["status"] in ("passed", "explained"),
          f"{cash['status']}，{cash.get('points')} 个时间点，最大差额 {cash.get('max_abs_diff')} USDC")
    share = smp.get("ok_share")
    check("4 校验", "链上抽样", share is not None and share >= 0.98,
          f"抽 {smp['sampled']} 笔，一致 {smp['ok']}，节点失败 {smp['node_failed']}，角色 {smp['role_ok']}/{smp['role_checked']}")
    if rec is None:
        check("4 校验", "与官方逐市场对账", False, "没有对账结果（数据不完整或只拉了时间窗口）")
    else:
        t, m = rec["totals"], rec["all"]
        check("4 校验", "与官方逐市场对账", rec["passed"],
              f"{rec['verdict']}；{m['markets']} 个市场，差额 ≤1 USDC {m['share_le_1']:.2%}；我方盈亏 {t['ours_trading_pnl']}，"
              f"官方 position_pnl {t['official_position_pnl']}")
        fees_ok = t["official_fees_paid"] is None or abs(Decimal(str(t["ours_fees"])) - Decimal(str(
            t["official_fees_paid"]))) <= max(Decimal("0.01"), abs(Decimal(str(t["official_fees_paid"]))) * Decimal("0.005"))
        check("4 校验", "手续费对官方", fees_ok, f"我方 {t['ours_fees']}，官方 fees_paid {t['official_fees_paid']}")
    exp = data / "export" / wallet
    missing = [f"{n}.{f}" for n in EXPORTS for f in FORMATS if not (exp / f"{n}.{f}").exists()]
    check("5 输出文件", "五类文件 × 四种格式", not missing, "齐全" if not missing else "缺 " + ", ".join(missing))
    header = (exp / "trades.csv").read_text(encoding="utf-8").splitlines()[0] if (exp / "trades.csv").exists() else ""
    columns = [h.strip('"') for h in header.split(",")]
    check("6 字段", "标准字段", all(f in columns for f in FIELDS), "含 " + "、".join(FIELDS))
    manifests = sorted((data / "manifests").glob(f"*-{wallet[2:10]}.json"))
    check("6 字段", "运行清单", bool(manifests), manifests[-1].name if manifests else "没有运行清单")
    check("7 流程", "pm-data run 的退出码", code == 0, f"退出码 {code}")
    passed = all(x["passed"] for x in checks)
    import pm_data
    doc = {
        "wallet": wallet, "passed": passed, "started_at_utc": started.isoformat(timespec="seconds"),
        "finished_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "pm_data_version": pm_data.__version__, "python": platform.python_version(), "platform": platform.system(),
        "command": f"pm-data run {wallet} --seed {a.seed} --format {','.join(FORMATS)}", "exit_code": code,
        "numbers": {
            "fills": summ["fills"], "markets": summ["markets"], "official_trade_count": official,
            "official_markets": c.get("official_markets"), "fees_usdc": summ["fees_usdc"],
            "total_pnl_fifo": summ["total_pnl_fifo"], "income": summ["income"],
            "official_position_pnl": rec["totals"]["official_position_pnl"] if rec else None,
            "official_economic_pnl": rec["totals"]["official_economic_pnl"] if rec else None,
            "cash_check": cash["status"], "cash_check_points": cash.get("points"),
            "chain_sample_ok": smp["ok"], "chain_sample_checked": smp["checked"],
            "reconcile_verdict": rec["verdict"] if rec else None,
            "export_rows": {n: sum(1 for _ in open(exp / f"{n}.jsonl", encoding="utf-8")) for n in EXPORTS
                            if (exp / f"{n}.jsonl").exists()},
        },
        "checks": checks,
    }
    Path(a.out).write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n结论：{'全部通过' if passed else '有未通过的项目'}（{sum(x['passed'] for x in checks)}/{len(checks)}）。摘要已写入 {a.out}")
    return 0 if passed else 4


if __name__ == "__main__":
    sys.exit(main())
