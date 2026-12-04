# 契约与索引规格说明 (`airline_notam_index`)

## 1. 时区归一化与半开时间窗

1. **UTC 强制归一**：通告 `effective_at` / `expiry_at` 与飞行计划 `window_start` / `window_end` 必须携带明确时区偏移（`Z` 或 `±HH:MM`），缺失时区的本地裸时间直接拒绝。所有时刻在入库前转换为 UTC 整型秒戳与规范 `Z` 字符串，并按 `floor(epoch_s / (bucket_minutes * 60))` 划入 15 分钟时间桶。
2. **半开有效区间 `[start, end)`**：
   - 单时刻归属判定：`start_epoch_s <= t < end_epoch_s`；
   - 两个半开区间 `[a_start, a_end)` 与 `[b_start, b_end)` 的交集时长为 `max(0, min(a_end, b_end) - max(a_start, b_start))`；
   - 相邻衔接时段（如 `[00:00Z, 04:00Z)` 与 `[04:00Z, 08:00Z)`）在 `04:00Z` 处零重叠且不遗漏。
3. **脏数据隔离**：缺网格、非标准网格编码（`^G\d{2}[NS]-\d{3}[EW]-L\d{2}$`）、高度倒挂（`upper_m <= lower_m` 或超过 3000m）、空摘要或时间窗倒挂的报文移入 `quarantined` 列表并附完整原因码，不阻塞同批合法报文入库。

## 2. 世代账本、乐观锁与单调撤单回滚

1. **不可变世代快照**：`index_epochs`、`epoch_delta_items`、`epoch_active_snapshot` 在 SQLite WAL 模式下按 `epoch_id = 1, 2, 3, ...` 单调递增写入；每个世代附带规范排序后活动通告集的 SHA-256 `snapshot_digest`。
2. **乐观锁防覆写**：增量发布与撤单回滚必须在 `BEGIN IMMEDIATE` 事务中验证 `MAX(epoch_id) == expected_epoch`；落后提交立即回滚事务并抛出 `StaleEpochWriteError`（HTTP `409 Conflict`）。
3. **撤单回滚规则**：回滚某批增量或回退到历史 `target_epoch_id` 时，先对历史快照重新计算 SHA-256 核验未遭篡改，随后将目标快照与当前世代的差分记入新世代（`epoch_id = head + 1`，`operation_kind = ROLLBACK_EPOCH`），保留完整历史审计轨迹。

## 3. 倒排分段缓存与多路检索数学定义

1. **缓存失效签名**：
   `cache_signature = sha256(f"ep={epoch_id}|snap={snapshot_digest}|op={operation_kind}|cfg={config_fingerprint}|alt_step={alt_step_m}")[:24]`
   同时校验世代 `parent_epoch` 指针构成无环链（DAG），任意环指针抛出 `SegmentChainCycleError`。
2. **批不变评估**：`WindowValidityEvaluator.evaluate_batch` 对批内每条航线独立执行窗口与高度交集计算，严禁共享跨计划归一化统计量，`batch=1` 与 `batch=N` 最大绝对误差 `< 1e-9`。
3. **尺度不变多路融合**：空间网格邻近分、报文词项 IDF 分、高度层重叠率分别转为并列感知 1-based 秩 `r_c` 和 `[0, 1]` 分位数 `q_c`，按 `rrf_mix` 与 `quant_mix` 加权融合，并叠加严重度系数与曝光位置去偏因子；放大任一通道正倍数不改变融合排序。
4. **数值稳定 LogSumExp / Softmax**：
   - `logsumexp_stable(x) = m + ln(Σ exp(x_i - m))`，其中 `m = max(x)`；
   - `softmax_stable(x)_i = exp(x_i - logsumexp_stable(x))`；
   - 在 `±500` 极端 Logits 下零 `NaN`/`Inf`，与 50 位精度 `Decimal` 参考值最大绝对误差 `< 1e-6`。
5. **空结果与失衡安全语义**：当有效时间窗或空间/词项通道无命中时，返回 `status_code = "EMPTY_RESULT"` 与诊断码；离线评估函数 `evaluate_retrieval_metrics_safe` 对零正样本或零命中返回明确状态码及 `None`/`0.0`，杜绝 `0/0` 异常。

## 4. 隔离报文证据裁定与待核生命周期（M8）

1. **隔离登记持久化**：未通过完整校验的报文不进世代快照，但必须写入独立的 `quarantine_registry`（不随世代推进而丢失），保留原始报文、原因码与按维度提取的证据快照；全脏批次即使不产生新世代也必须登记。
2. **三维证据可信分级**：对每条隔离报文分别就空域网格、高度层、有效时段给出 `TRUSTED`（解析且本地校验通过）、`SUSPECT`（可解析但倒挂/越界）、`MISSING`（缺失或无法解析）。部分合法网格仍提取为可信空域证据，坏编码不污染合法编码。
3. **基于手头证据的逐航路裁定**（保守不漏警、不整片停签）：
   - 无可信空域证据（`SUSPECT/MISSING` 网格）→ 无法空间归因，不阻断该航路，但回执为 `INSUFFICIENT_DATA` 而非无禁飞；
   - 可信网格与航路不相交 → 该报文与本航路无关，不阻断；
   - 可信网格与航路相交时，高度/时段维度若为 `TRUSTED` 则要求正相交才算阻断，若为 `SUSPECT/MISSING`（未知）一律视为无法排除；当空域相交且其余维度均为正相交或未知时，裁定 `PENDING_VERIFICATION`；
   - 无任何待核报文且无确认命中时，方可裁定 `CLEAR_NO_RESTRICTION`。
4. **回执语义区分**：签派回执新增 `clearance_verdict` 与 `clearance`（含 `blocking_notam_ids`、逐报文 `reasons` 与人类可读 `rationale`）。检索 `status_code` 仍表达命中与否（`OK`/`EMPTY_RESULT`），签派结论由 `clearance_verdict` 表达，二者正交且向后兼容。
5. **补正仅解除对应报文**：补正批次中通过校验的报文按 `notam_id` 仅将各自登记行由 `PENDING` 置为 `CORRECTED` 并写入索引世代；仍不合格者重新隔离，绝不自动解除；未被本批覆盖的待核行保持不变。
6. **补正撤回恢复待核**：撤回补正先按单调新世代回滚索引增量，再把该补正覆盖且处于 `CORRECTED` 的登记行恢复为 `PENDING`（置 `correction_withdrawn=1`），下一张回执对相关航路重新给出待核结论。
7. **并发一致性**：发布、补正、撤回与航路出单在同一进程级闸门内串行；出单在闸门内快照当前 `PENDING` 登记后再裁定，保证出单前已入账的坏报文必被纳入，绝不因竞态漏判。
