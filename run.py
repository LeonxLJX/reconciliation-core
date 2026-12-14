"""P1 电商对账系统 / 账务正确性引擎 —— 一键入口.

    python run.py

生成数据 -> 摄入(只追加) -> 归因(5类) -> 幂等重放 -> 冲正 -> 6种故障注入
-> 真实指标计算 -> 打印 -> 写 results/ 下的结果文件.
零 pip 依赖 / 零联网 / 零 API key / 固定 seed / 全整数分.
"""
from __future__ import annotations

import json
import os
import sys
import time

from generator import build_dataset
from schema import CLOCK, KINDS, KIND_CN, connect, init_db, stable_hash
from ingest import ingest_events
from reconcile import run_all_batches, run_batch
from verify import (CLASSES, _events_from_conn, balance_summary, build_predictions,
                    canonical_bytes, compute_metrics, dst_check, evidence_replay_check,
                    fault_injections, full_run, record_balance, reversal_check, trap_check)

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "results")
LINES: list[str] = []


def say(line: str = "") -> None:
    print(line)
    LINES.append(line)


def dump_json(path: str, obj) -> None:
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2, sort_keys=True)
        f.write("\n")


def main() -> int:
    os.makedirs(RESULTS, exist_ok=True)
    say("=" * 72)
    say("P1 电商对账系统 · 账务正确性引擎 (stdlib + sqlite3 only)")
    say("=" * 72)

    dataset = build_dataset()
    cfg = dataset["config"]
    say(f"[1/6] 合成数据: seed={cfg['seed']} 主批次 {cfg['n_prod_txns']} 笔交易 / "
        f"{cfg['n_prod_events']} 条原始事件; 评测集 {cfg['n_eval_events']} 条事件, "
        f"{cfg['n_labeled_diffs']} 条带标签差异, {cfg['n_traps']} 条陷阱样本")
    dump_json(os.path.join(RESULTS, "dataset.json"), dataset)

    # ---- 主生产批次 ------------------------------------------------------- #
    main_db = os.path.join(RESULTS, "reconcile.db")
    if os.path.exists(main_db):
        os.remove(main_db)
    CLOCK.reset()
    conn = connect(main_db)
    init_db(conn)
    t0 = time.perf_counter()
    ingest_stats = ingest_events(conn, dataset["prod"]["events"])
    batches = run_all_batches(conn)
    elapsed = time.perf_counter() - t0
    record_balance(conn, "main_batch")
    canonical_run = {"canonical": {
        "biz_dates": [b["biz_date"] for b in batches],
        "batches": [{"biz_date": b["biz_date"], "input_hash": b["input_hash"],
                     "output_hash": b["output_hash"]} for b in batches],
        "discrepancies": [d for b in batches for d in b["output"]],
        "ingest_stats": ingest_stats,
        "counts": {
            "raw_events": conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0],
            "ledger_entries": conn.execute("SELECT COUNT(*) FROM ledger_entries").fetchone()[0],
            "discrepancies": conn.execute("SELECT COUNT(*) FROM discrepancies").fetchone()[0],
            "resolutions": conn.execute("SELECT COUNT(*) FROM resolutions").fetchone()[0],
        }}}
    say(f"[2/6] 摄入+对账: {elapsed:.3f}s; accepted={ingest_stats['accepted']} "
        f"duplicate_ignored={ingest_stats['duplicate_ignored']} "
        f"precision_repaired={ingest_stats['precision_repaired']}; "
        f"业务日={canonical_run['canonical']['biz_dates']}; "
        f"差异={canonical_run['canonical']['counts']['discrepancies']} 条")
    for b in batches:
        say(f"       biz_date={b['biz_date']} output_hash={b['output_hash'][:16]}... "
            f"discrepancies={len(b['output'])}")

    # ---- 幂等重放 --------------------------------------------------------- #
    before = {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in
              ("raw_events", "ledger_entries", "discrepancies", "resolutions", "settlement_batches")}
    replays = []
    for d in [b["biz_date"] for b in batches]:
        r = run_batch(conn, d)
        replays.append({"biz_date": d, "replay": r["replay"], "new_rows": r["new_rows"],
                        "output_hash": r["output_hash"]})
    after = {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in before}
    record_balance(conn, "same_db_replay")
    events_for_replay = _events_from_conn(conn)
    p1 = os.path.join(RESULTS, "_replay_a.db")
    p2 = os.path.join(RESULTS, "_replay_b.db")
    for p in (p1, p2):
        if os.path.exists(p):
            os.remove(p)
    r1 = full_run(p1, events_for_replay)
    r2 = full_run(p2, events_for_replay)
    b1, b2 = canonical_bytes(r1), canonical_bytes(r2)
    hash_a = stable_hash(json.loads(b1.decode("utf-8")))
    hash_b = stable_hash(json.loads(b2.decode("utf-8")))
    r1["conn"].close()
    r2["conn"].close()
    replay = {
        "hash_first_run": hash_a, "hash_second_run": hash_b,
        "two_independent_runs_byte_identical": b1 == b2,
        "two_run_bytes": len(b1),
        "same_db_replay_all_noop": (before == after) and all(x["replay"] for x in replays),
        "row_counts_before": before, "row_counts_after": after,
        "replayed_batches": replays,
    }
    say(f"[3/6] 幂等重放: 两次独立全量跑 canonical JSON 字节级一致={b1 == b2} "
        f"({len(b1)} bytes); hash_A={hash_a[:16]}... hash_B={hash_b[:16]}...; "
        f"同库按 biz_date 重跑全为 no-op={replay['same_db_replay_all_noop']}")

    # ---- 冲正 ------------------------------------------------------------- #
    reversal = reversal_check(conn)
    say(f"[4/6] 冲正(不 UPDATE): 原分录 {reversal['old_amount_minor']} 分 -> "
        f"反向记录 {reversal['reversal_amount_minor']} 分 + 新 adjustment 事件; "
        f"账本新增 {reversal['ledger_rows_added']} 行, 原始表新增 {reversal['raw_rows_added']} 行, "
        f"冲正后账平={reversal['balance_after']}")

    # ---- 评测集: 真实指标 -------------------------------------------------- #
    eval_db = os.path.join(RESULTS, "eval.db")
    if os.path.exists(eval_db):
        os.remove(eval_db)
    eval_run = full_run(eval_db, dataset["eval"]["events"])
    econn = eval_run["conn"]
    labels = dataset["eval"]["labels"]
    predictions = build_predictions(econn, list(labels.keys()))
    metrics = compute_metrics(labels, predictions)
    ev_replay = evidence_replay_check(econn)
    traps = trap_check(econn, dataset["traps"])
    say(f"[5/6] 归因评测: {metrics['n_cases']} 条带标签案例, "
        f"macro-F1(5类)={metrics['macro_f1_5class']:.4f}, "
        f"最差类={KIND_CN[metrics['worst_class']]}({metrics['worst_class']}) "
        f"recall={metrics['worst_class_recall']:.4f}")
    for cls in KINDS:
        v = metrics["per_class"][cls]
        say(f"       {KIND_CN[cls]:<8} {cls:<16} P={v['precision']:.4f} "
            f"R={v['recall']:.4f} F1={v['f1']:.4f} support={v['support']}")
    say("       混淆矩阵 (行=真值, 列=预测):")
    say("       " + " " * 18 + " ".join(f"{c[:6]:>7}" for c in CLASSES))
    for truth in CLASSES:
        say(f"       {truth:<18}" + " ".join(f"{metrics['confusion_matrix'][truth][p]:>7}"
                                             for p in CLASSES))
    say(f"       evidence_json 回放到原文: {ev_replay['passed']}/{ev_replay['checked']}")
    say(f"       陷阱样本(重复扣款 vs 2s真实复购): {traps['correct']}/{traps['n_traps']} "
        f"准确率={traps['trap_accuracy']:.4f}")
    for s in traps["samples"]:
        say(f"         · {s['scenario']} expected={s['expected']} predicted={s['predicted']} "
            f"依据: {s['decision_basis']}")

    # ---- 6 种故障注入 ------------------------------------------------------ #
    faults = fault_injections(dataset["prod"]["events"], dataset["dst_cases"])
    dst = dst_check(dataset["dst_cases"])
    say(f"[6/6] 故障注入 {faults['n_injections']} 种, 全部账平={faults['all_balanced']}; "
        f"DST 断言 {dst['passed']}/{dst['total']}")
    for r in faults["injections"]:
        extra = ""
        if r["scenario"] == "duplicate_push":
            extra = f" duplicate_ignored={r['duplicate_ignored_total']}"
        elif r["scenario"] == "precision_loss":
            extra = f" 精度修复={r['precision_repaired']}"
        elif r["scenario"] == "kill_midway":
            extra = f" 断点账平={r['partial_balance']} 重启后重复消费={r['restart_ingest']['duplicate_ignored']}"
        elif r["scenario"] == "clock_skew_dst":
            extra = f" 跨跳变两笔业务日={r['both_instants_biz_date']}"
        say(f"       {r['scenario']:<18} ledger={r['balance']['ledger_sum_minor']} "
            f"raw={r['balance']['raw_sum_minor']} 平={r['balance']['balanced']}{extra}")

    # ---- 汇总 -------------------------------------------------------------- #
    balance = balance_summary()
    final = {
        "config": cfg,
        "metrics": {
            "对账耗时_s": round(elapsed, 4),
            "macro_f1_5class": metrics["macro_f1_5class"],
            "worst_class": metrics["worst_class"],
            "worst_class_recall": metrics["worst_class_recall"],
            "per_class": metrics["per_class"],
            "confusion_matrix": metrics["confusion_matrix"],
            "accuracy_all_classes": metrics["accuracy_all_classes"],
            "n_eval_cases": metrics["n_cases"],
            "账平校验": balance,
            "重放一致性": replay,
            "冲正": reversal,
            "证据回放": {"passed": ev_replay["passed"], "checked": ev_replay["checked"]},
            "陷阱样本": {k: v for k, v in traps.items() if k != "samples"},
            "陷阱判定依据样例": traps["samples"],
            "DST": dst,
            "故障注入": {"n_injections": faults["n_injections"],
                        "all_balanced": faults["all_balanced"],
                        "details": [{k: v for k, v in r.items() if k != "ingest"}
                                    for r in faults["injections"]]},
            "counts": canonical_run["canonical"]["counts"],
            "ingest_stats": ingest_stats,
        },
        "canonical_hash": hash_a,
    }
    say("-" * 72)
    say(f"对账耗时 {elapsed:.3f}s | macro-F1 {metrics['macro_f1_5class']:.4f} | "
        f"最差类 recall {metrics['worst_class_recall']:.4f} | "
        f"账平 {balance['passed']}/{balance['total']} | "
        f"重放一致 {b1 == b2}")
    say("-" * 72)
    dump_json(os.path.join(RESULTS, "metrics.json"), final)
    with open(os.path.join(RESULTS, "run_output.md"), "w", encoding="utf-8") as f:
        f.write("# 实跑输出 / `python run.py`\n\n```text\n")
        f.write("\n".join(LINES))
        f.write("\n```\n")
    conn.close()
    econn.close()
    return 0 if (faults["all_balanced"] and b1 == b2
                 and balance["passed"] == balance["total"]) else 1


if __name__ == "__main__":
    sys.exit(main())
