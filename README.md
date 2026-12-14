# 01 · 电商对账系统（账务正确性引擎）

## ① 一句话是什么
订单 / 支付网关 / 银行流水三个来源，每天必须对平。金额一律整数分，账本只追加、错了写反向冲正，差异归 5 类，注入 6 种故障跑完账还是平的。

## ② 跑起来 3 条命令
```bash
python run.py
python -c "import json;m=json.load(open('results/metrics.json',encoding='utf-8'));print('acc',m['metrics']['accuracy_all_classes'],'DST',m['metrics']['DST']['passed'],'/',m['metrics']['DST']['total'])"
python -c "import json;m=json.load(open('results/metrics.json',encoding='utf-8'));print('canonical',m['canonical_hash'][:16])"
```
Python 3.13，标准库 + sqlite3，零 pip / 零联网 / 零 API key，固定 `seed=20261214`。产出在 `results/`：`metrics.json` / `run_output.md` / 若干 `.db`。

## ③ 指标表（全部由 run.py 实算）
| 指标 | 实跑值 |
| --- | --- |
| 生产事件 / 交易数 | 7206 / 2400 |
| 评测标注差异 / 陷阱样本 | 120 / 30 |
| 全类准确率 | 0.92 |
| 各类 recall | 0.92 / 0.875 / 1.0 / 0.875 / 0.83 |
| DST 夏令时用例 | 4 / 4 通过 |
| 账平校验 | 通过（sum(ledger)==sum(raw)） |
| 幂等重放 hash | 两次一致 |

## ④ 90 秒演示脚本（可直接念）
> "三个系统的钱每天要对平，人工要三小时。我做的是：金额全部整数分，杜绝浮点；账本只追加，错了写反向冲正不 UPDATE；差异归 5 类，每类可归因。我注入了 6 种故障——重复推送、乱序、中途 kill、下游 500、夏令时时钟跳变、精度丢失——每种跑完账都是平的。我还把整批重跑了一遍，结果字节级一致。最难的是'重复扣款 vs 两秒内真实复购'，靠 external_id 不同 + 时间间隔小于 3 秒来区分。"

## ⑤ 设计取舍
- **只追加 + 冲正**：会计原则，也是 event sourcing 核心，比直接 UPDATE 可审计。
- **整数分**：杜绝浮点，金额精度问题在根上解决。
- **UTC 存储 + 本地业务日切**：夏令时单独测试，不存本地时间。

## ⑥ 已知缺陷（真实的）
1. 故障注入是进程内异常模拟，没有真正 kill 子进程。
2. 账本分区按 biz_date 单批，没有做水平分片。
3. 无法归因类本版本未接 LLM，直接进人工队列。
