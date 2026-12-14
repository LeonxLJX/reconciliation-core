# 实跑输出 / `python run.py`

```text
========================================================================
P1 电商对账系统 · 账务正确性引擎 (stdlib + sqlite3 only)
========================================================================
[1/6] 合成数据: seed=20261214 主批次 2400 笔交易 / 7206 条原始事件; 评测集 446 条事件, 120 条带标签差异, 30 条陷阱样本
[2/6] 摄入+对账: 1.231s; accepted=7204 duplicate_ignored=2 precision_repaired=3; 业务日=['2026-03-08']; 差异=10 条
       biz_date=2026-03-08 output_hash=72326d52070c24ae... discrepancies=10
[3/6] 幂等重放: 两次独立全量跑 canonical JSON 字节级一致=True (6891 bytes); hash_A=af0a0d187f174f6e... hash_B=af0a0d187f174f6e...; 同库按 biz_date 重跑全为 no-op=True
[4/6] 冲正(不 UPDATE): 原分录 816457 分 -> 反向记录 -816457 分 + 新 adjustment 事件; 账本新增 2 行, 原始表新增 2 行, 冲正后账平=True
[5/6] 归因评测: 150 条带标签案例, macro-F1(5类)=0.9194, 最差类=无法归因(UNATTRIBUTED) recall=0.8333
       漏单       MISSING          P=0.8571 R=1.0000 F1=0.9231 support=24
       重单       DUPLICATE        P=1.0000 R=0.8750 F1=0.9333 support=24
       金额不符     AMOUNT_MISMATCH  P=0.8800 R=0.9167 F1=0.8980 support=24
       状态不一致    STATUS_MISMATCH  P=1.0000 R=0.8750 F1=0.9333 support=24
       无法归因     UNATTRIBUTED     P=1.0000 R=0.8333 F1=0.9091 support=24
       混淆矩阵 (行=真值, 列=预测):
                          MISSIN  DUPLIC  AMOUNT  STATUS  UNATTR    NONE
       MISSING                24       0       0       0       0       0
       DUPLICATE               0      21       0       0       0       3
       AMOUNT_MISMATCH         1       0      22       0       0       1
       STATUS_MISMATCH         3       0       0      21       0       0
       UNATTRIBUTED            0       0       3       0      20       1
       NONE                    0       0       0       0       0      30
       evidence_json 回放到原文: 115/115
       陷阱样本(重复扣款 vs 2s真实复购): 30/30 准确率=1.0000
         · repeat_charge expected=DUPLICATE predicted=['DUPLICATE'] 依据: (R1_idempotency_key_repeated) (source,external_id)=(gateway,GW-TR0000) 被重复消费 1 次，金额完全一致且间隔<3s；重复扣款不是新订单
         · repeat_charge expected=DUPLICATE predicted=['DUPLICATE'] 依据: (R1_idempotency_key_repeated) (source,external_id)=(gateway,GW-TR0001) 被重复消费 1 次，金额完全一致且间隔<3s；重复扣款不是新订单
         · real_repurchase expected=NONE predicted=['NONE', 'NONE'] 依据: 两笔 external_id 不同、金额同为 446330 分、间隔 2s < 3s；各自有三源记录且幂等键不同 → 判定为真实复购，不产生差异
         · real_repurchase expected=NONE predicted=['NONE', 'NONE'] 依据: 两笔 external_id 不同、金额同为 146642 分、间隔 2s < 3s；各自有三源记录且幂等键不同 → 判定为真实复购，不产生差异
[6/6] 故障注入 6 种, 全部账平=True; DST 断言 4/4
       duplicate_push     ledger=1313968124 raw=1313968124 平=True duplicate_ignored=62
       out_of_order       ledger=1313968124 raw=1313968124 平=True
       kill_midway        ledger=1313968124 raw=1313968124 平=True 断点账平=True 重启后重复消费=3603
       downstream_500     ledger=1313968124 raw=1313968124 平=True
       clock_skew_dst     ledger=1313968124 raw=1313968124 平=True 跨跳变两笔业务日=['2026-03-08', '2026-03-08']
       precision_loss     ledger=1313968124 raw=1313968124 平=True 精度修复=93
------------------------------------------------------------------------
对账耗时 1.231s | macro-F1 0.9194 | 最差类 recall 0.8333 | 账平 13/13 | 重放一致 True
------------------------------------------------------------------------
```
