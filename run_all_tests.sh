#!/usr/bin/env bash
# 一键跑全部校验：Python 参考引擎单测 + Rust 构建/单测 + 跨实现差分 + 吞吐基准。
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "== 1/4 Python 参考引擎单元测试 =="
(cd "$ROOT/reference" && python3 -I -m unittest discover -s tests -v)

echo "== 2/4 Rust 高性能引擎构建与单元测试 =="
(cd "$ROOT/engine" && cargo test --release)

echo "== 3/4 跨实现差分测试（60 随机种子，多哈希种子）=="
(cd "$ROOT/reference" && python3 -I tests/differential_test.py 60)
for hs in 1 2 999; do
  echo "   PYTHONHASHSEED=$hs"
  (cd "$ROOT/reference" && PYTHONHASHSEED=$hs python3 -I tests/differential_test.py 20)
done

echo "== 4/4 吞吐基准（200 万事件冒烟）=="
"$ROOT/engine/target/release/reconcile-bench" 2000000 200000

echo
echo "全部校验通过。"
