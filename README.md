# LLM 网关词元对账系统

把"网关计费日志"与"限流器预扣"两路数据按客户、按 UTC 日对齐，将每个词元的
差额**逐项归因到具体请求编号和原因**，并核对账单、支持迟到更正。

- 业务背景与全部口径、架构、内存/性能论证见 **[`docs/design.md`](docs/design.md)**。
- 语义权威实现（oracle）在 **[`reference/`](reference/)**（纯 Python，零依赖）。
- 生产处理核在 **[`engine/`](engine/)**（Rust，纯 std，实测 82–89 万事件/秒）。
- 两套实现由 **差分测试**保证逐字节一致，且结果与行序、批次、线程数无关。

## 目录结构

```
reference/
  reconcile/engine.py        # 参考引擎：去重、六类归因、定点金额、版本化更正
  tests/test_engine.py       # 38 项单元测试（覆盖全部口径与极端情形）
  tests/differential_test.py # Python↔Rust 差分测试（随机数据 + 多哈希种子）
engine/
  src/lib.rs                 # 高性能引擎核心（含 11 项原生单元测试）
  src/bin/bench.rs           # 吞吐/内存基准
  src/bin/parity.rs          # 差分测试的 JSONL 入口
docs/design.md               # 设计文档（语义、架构、容量、极端情形对照）
run_all_tests.sh             # 一键全量校验
```

## 六个差额类别

| 类别 | 触发条件（固定优先级，见 design.md §2.5） |
| --- | --- |
| `cross_midnight` | 网关与限流归到不同 UTC 日（跨零点），优先级最高 |
| `no_counterpart` | 只有一侧有该请求（限流无网关 / 网关无限流） |
| `rate_limited` | 网关尝试全部为 429 |
| `upstream_failure` | 无成功终态且含 5xx |
| `retry_duplicate` | 多次尝试（如 5xx 后重试成功，预扣多次只计一次费） |
| `output_gap` | 取消、成功但实际输出少于声明上限、结束早于开始 |

每个客户日六类之和严格等于 `限流扣减合计 − 网关计费合计`，
同一请求编号每日至多归入一类（`verify_invariants` 自检）。

## 快速开始

```bash
# 1) 参考引擎测试（无需任何依赖）
cd reference && python3 -I -m unittest discover -s tests -v

# 2) 构建并测试高性能引擎
cd ../engine && cargo test --release

# 3) 差分测试（先确保已 cargo build --release）
cd ../reference && python3 -I tests/differential_test.py 60

# 4) 吞吐基准：事件总数 客户数 [parallel|serial] 分片数
../engine/target/release/reconcile-bench 20000000 1000000 parallel 8

# 或一键全跑
./run_all_tests.sh
```

### parity 二进制的 JSONL 输入

每行一个 JSON 对象，`type` 取 `gateway` / `limiter` / `price` / `bill`，
字段与 `reference/reconcile/engine.py` 的 dataclass 对应；stdout 输出与
Python `ReconciliationReport.canonical()` 同构的规范化 JSON。

## 金额口径（易错点）

客户日金额对**当天全部输入/输出词元合并后的精确值做一次四舍五入到分**，
不是输入、输出分别取整再相加（两者在 0.5 分边界不等价）。全程整数定点：
Python 用 `Decimal`，Rust 用 `i128`，最大中间值 3×10²³ 不溢出、无浮点。

## 确定性保证

幂等全字段去重 + 按客户确定性分片（分片间客户不相交，合并即精确求和）+
规范化全序输出。参考引擎在多个 `PYTHONHASHSEED` 下做差分，专门防
哈希随机化导致的不可复现（曾据此抓出并修复"结束早于开始"取首条不确定的缺陷）。
