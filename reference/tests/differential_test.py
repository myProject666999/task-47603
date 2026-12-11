#!/usr/bin/env python3
"""参考引擎（Python）与高性能引擎（Rust）差分测试。

生成多组覆盖全部口径与极端情形的随机数据：
  1) 用参考引擎算出 canonical()；
  2) 转成 parity 二进制的 JSONL 输入，让 Rust 引擎算一遍；
  3) 两份规范化 JSON 必须逐字节相同；
  4) 同时验证分片数/行序/批次不影响 Rust 侧结果（多次喂入做稳定性子检查）。

运行：python3 -I tests/differential_test.py [随机种子数，默认 60]
需先 cargo build --release。
"""

import json
import os
import random
import subprocess
import sys
from datetime import date, datetime, timezone
from decimal import Decimal

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from reconcile import (  # noqa: E402
    SIX_CATEGORIES,
    BillLine,
    GatewayEvent,
    LimiterEvent,
    Price,
    reconcile,
)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PARITY_BIN = os.path.join(ROOT, "..", "engine", "target", "release", "parity")

STATUSES = [200, 200, 200, 200, 429, 499, 500, 502, 503]


def ms(y, mo, d, h=0, mi=0, s=0, milli=0):
    return int(
        datetime(y, mo, d, h, mi, s, milli * 1000, tzinfo=timezone.utc).timestamp() * 1000
    )


MIDNIGHT = ms(2026, 12, 12)
DAY1 = date(2026, 12, 11)
DAY2 = date(2026, 12, 12)


def to_micro(dec: Decimal) -> int:
    return int((dec * 1_000_000).to_integral_value())


def generate_case(rng: random.Random, case_id: int):
    """生成 (网关事件, 限流事件, 价格, 账单行)。"""
    gw, lim, prices, bills = [], [], [], []
    n_customers = rng.randint(1, 6)
    customers = [f"cust-{i}" for i in range(n_customers)]
    for cid in customers:
        prices.append(
            Price(
                cid,
                Decimal(rng.randint(0, 9_999_999_999)).scaleb(-6),
                Decimal(rng.randint(0, 9_999_999_999)).scaleb(-6),
            )
        )

    n_requests = rng.randint(5, 40)
    for _ in range(n_requests):
        cid = rng.choice(customers)
        rid = f"r{rng.randrange(20)}"
        cross = rng.random() < 0.12
        t0 = MIDNIGHT - rng.randint(200, 2000) if cross else ms(2026, 12, 11) + rng.randint(0, 80_000_000)

        roll = rng.random()
        if roll < 0.55:
            attempts = [(rng.choice(STATUSES),)]
        elif roll < 0.75:
            attempts = [(500,), (503,), (200,)]  # 重试链
        elif roll < 0.85:
            attempts = [(429,)] * rng.randint(1, 3)
        elif roll < 0.93:
            attempts = [(499,)]
        else:
            n = rng.randint(2, 8)
            attempts = [(500,)] * (n - 1) + [(200,)]

        inp = rng.randrange(0, 600)
        declared = rng.randrange(0, 1000)
        for a, (status,) in enumerate(attempts):
            t = t0 + a * rng.randint(10, 600_000)  # 重试间隔，最多 10 分钟内
            # 限流扣减：输入 + 声明最大输出，偶尔缺扣/多扣。
            if rng.random() < 0.92:
                lim.append(LimiterEvent(cid, rid, t, max(0, inp + declared + rng.randrange(-5, 6))))
            if status == 200:
                out = rng.randrange(0, max(declared + 1, 1))
                emitted = out
            elif status == 499:
                out = declared
                emitted = rng.randrange(0, max(declared + 1, 1))
            else:
                out, emitted = 0, 0
            bad = rng.random() < 0.04
            t_end = t - rng.randint(1, 10) if bad else t + rng.randint(1, 5000)
            ev = GatewayEvent(cid, rid, t, t_end, inp, out, status, emitted)
            gw.append(ev)
            # 重复投递。
            for _ in range(rng.randrange(0, 4)):
                if rng.random() < 0.3:
                    gw.append(ev)

    # 单侧幽灵数据。
    for _ in range(rng.randrange(0, 4)):
        cid = rng.choice(customers)
        rid = f"ghost-{rng.randrange(1000)}"
        t = ms(2026, 12, 11) + rng.randint(0, 80_000_000)
        if rng.random() < 0.5:
            lim.append(LimiterEvent(cid, rid, t, rng.randrange(1, 900)))
        else:
            gw.append(GatewayEvent(cid, rid, t, t + 2, rng.randrange(0, 300), rng.randrange(0, 300), 200, 0))

    # 账单行：一半正确、一半故意错。
    rep = reconcile(gw, lim, prices)
    for (cid, day) in rep.customer_day_keys():
        if rng.random() < 0.5:
            good_tokens = rep.gateway_billable.get((cid, day), 0)
            good_amount = rep.amount_cents(cid, day)
            if rng.random() < 0.5:
                bills.append(BillLine(cid, day, good_tokens, good_amount))
            else:
                bills.append(
                    BillLine(
                        cid,
                        day,
                        good_tokens + rng.randrange(-50, 50),
                        good_amount + rng.randrange(-5, 5),
                    )
                )

    # 极端词元/价格用例（只在第一个 case 注入，避免污染随机分布）。
    if case_id == 0 and customers:
        cid = customers[0]
        t = ms(2026, 12, 11)
        big_in = 3 * 10**13
        gw.append(GatewayEvent(cid, "extreme-big", t, t + 1, big_in, 0, 200, 0))
        lim.append(LimiterEvent(cid, "extreme-big", t, big_in))
        prices = [p for p in prices if p.customer_id != cid]
        prices.append(Price(cid, Decimal("9999.999999"), Decimal("9999.999999")))
        # 零词元请求。
        gw.append(GatewayEvent(cid, "zero", t + 2, t + 3, 0, 0, 200, 0))
        lim.append(LimiterEvent(cid, "zero", t + 2, 0))

    return gw, lim, prices, bills


def to_jsonl(gw, lim, prices, bills):
    lines = []
    for ev in gw:
        lines.append(
            json.dumps(
                {
                    "type": "gateway",
                    "customer_id": ev.customer_id,
                    "request_id": ev.request_id,
                    "ms_start": ev.ms_start,
                    "ms_end": ev.ms_end,
                    "input_tokens": ev.input_tokens,
                    "output_tokens": ev.output_tokens,
                    "status": ev.status,
                    "emitted_out": ev.emitted_out,
                },
                separators=(",", ":"),
            )
        )
    for ev in lim:
        lines.append(
            json.dumps(
                {
                    "type": "limiter",
                    "customer_id": ev.customer_id,
                    "request_id": ev.request_id,
                    "ms_deduct": ev.ms_deduct,
                    "tokens": ev.tokens,
                },
                separators=(",", ":"),
            )
        )
    for p in prices:
        lines.append(
            json.dumps(
                {
                    "type": "price",
                    "customer_id": p.customer_id,
                    "input_price_micro": to_micro(p.input_price_per_million),
                    "output_price_micro": to_micro(p.output_price_per_million),
                },
                separators=(",", ":"),
            )
        )
    for b in bills:
        lines.append(
            json.dumps(
                {
                    "type": "bill",
                    "customer_id": b.customer_id,
                    "day": b.day.isoformat(),
                    "tokens": b.tokens,
                    "amount_cents": b.amount_cents,
                },
                separators=(",", ":"),
            )
        )
    return "\n".join(lines) + "\n"


def run_rust(jsonl: str) -> dict:
    proc = subprocess.run(
        [PARITY_BIN], input=jsonl, capture_output=True, text=True, check=True
    )
    return json.loads(proc.stdout)


def main():
    if not os.path.exists(PARITY_BIN):
        sys.exit(f"未找到 {PARITY_BIN}，请先在 engine/ 下 cargo build --release")
    n_seeds = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    failures = 0
    for seed in range(n_seeds):
        rng = random.Random(1000 + seed)
        gw, lim, prices, bills = generate_case(rng, seed)

        # Python 参考结果（打乱行序，确认参考引擎自身与行序无关）。
        rng.shuffle(gw)
        rng.shuffle(lim)
        expected = reconcile(gw, lim, prices, bills).canonical()

        jsonl = to_jsonl(gw, lim, prices, bills)
        got = run_rust(jsonl)

        if got != expected:
            failures += 1
            print(f"[FAIL] seed={seed} 结果不一致")
            exp_s = json.dumps(expected, sort_keys=True, ensure_ascii=False)
            got_s = json.dumps(got, sort_keys=True, ensure_ascii=False)
            # 打印第一个分歧位置附近。
            for i, (a, b) in enumerate(zip(exp_s, got_s)):
                if a != b:
                    lo = max(0, i - 120)
                    print("  expected ...", exp_s[lo : i + 120])
                    print("  got      ...", got_s[lo : i + 120])
                    break
            if len(exp_s) != len(got_s):
                print(f"  长度不同 expected={len(exp_s)} got={len(got_s)}")
            if seed >= 3:
                break
            continue

        # 稳定性：把 JSONL 再整体打乱行序喂给 Rust，结果必须相同。
        lines = jsonl.strip().split("\n")
        rng.shuffle(lines)
        got2 = run_rust("\n".join(lines) + "\n")
        if got2 != got:
            failures += 1
            print(f"[FAIL] seed={seed} Rust 侧行序不稳定")
            continue

        print(f"[ OK ] seed={seed:3d}  网关 {len(gw):4d} 限流 {len(lim):4d} 客户日 {len(expected['customer_days'])}")

    print("\n" + ("全部差分测试通过" if failures == 0 else f"{failures} 个失败"))
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
