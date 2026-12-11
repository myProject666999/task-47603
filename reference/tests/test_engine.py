"""参考引擎完整测试：覆盖题面全部口径、六类归因、金额、确定性与极端情形。

运行：python3 -I -m unittest -v （在 reference/ 目录下）
"""

import json
import math
import os
import sys
import threading
import unittest
from datetime import date, datetime, timezone
from decimal import Decimal

# -I 隔离模式不读 PYTHONPATH、不加 cwd：按文件位置自举包路径。
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from reconcile import (
    BAD_TIMESTAMP_CATEGORY,
    SIX_CATEGORIES,
    BillLine,
    GatewayEvent,
    LimiterEvent,
    Price,
    Reconciler,
    ReportVersionStore,
    day_amount_cents,
    gateway_billable,
    money_cents,
    reconcile,
    shard_index,
    utc_day,
)

DAY = date(2026, 12, 11)
T0 = int(datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
# UTC 零点前 500ms。
MIDNIGHT = int(datetime(2026, 12, 12, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
DAY2 = date(2026, 12, 12)


def ms(y, mo, d, h=0, mi=0, s=0, ms_part=0):
    return int(
        datetime(y, mo, d, h, mi, s, ms_part * 1000, tzinfo=timezone.utc).timestamp()
        * 1000
    )


def canonical(report):
    return json.dumps(report.canonical(), sort_keys=True, ensure_ascii=False)


class GatewayBillableTests(unittest.TestCase):
    def test_status_rules(self):
        self.assertEqual(gateway_billable(GatewayEvent("c", "r", 0, 1, 100, 200, 200, 200)), 300)
        self.assertEqual(gateway_billable(GatewayEvent("c", "r", 0, 1, 80, 400, 499, 30)), 110)
        self.assertEqual(gateway_billable(GatewayEvent("c", "r", 0, 1, 100, 200, 429, 0)), 0)
        self.assertEqual(gateway_billable(GatewayEvent("c", "r", 0, 1, 100, 200, 500, 0)), 0)
        self.assertEqual(gateway_billable(GatewayEvent("c", "r", 0, 1, 100, 200, 503, 0)), 0)

    def test_zero_tokens(self):
        ev = GatewayEvent("c", "r", T0, T0 + 1, 0, 0, 200, 0)
        self.assertEqual(gateway_billable(ev), 0)


class UtcDayTests(unittest.TestCase):
    def test_floor_day(self):
        self.assertEqual(utc_day(0), date(1970, 1, 1))
        self.assertEqual(utc_day(MILLIS_PER_DAY - 1), date(1970, 1, 1))
        self.assertEqual(utc_day(MILLIS_PER_DAY), date(1970, 1, 2))
        # 负时间戳（1970 前）地板除仍正确。
        self.assertEqual(utc_day(-1), date(1969, 12, 31))

    def test_request_starting_before_midnight_ending_after(self):
        # 极端情形：零点前半秒开始，零点后结束。
        g = GatewayEvent("c", "r", MIDNIGHT - 500, MIDNIGHT + 500, 10, 20, 200, 20)
        self.assertEqual(utc_day(g.ms_start), DAY)
        self.assertEqual(utc_day(g.ms_end), DAY2)
        # 网关按结束时刻归日 -> DAY2；限流按扣减时刻 -> DAY。
        rep = reconcile([g], [LimiterEvent("c", "r", MIDNIGHT - 500, 430)])
        keys = rep.customer_day_keys()
        self.assertEqual(keys, [("c", DAY), ("c", DAY2)])
        self.assertEqual(rep.gateway_billable[("c", DAY2)], 30)
        self.assertEqual(rep.gateway_billable.get(("c", DAY), 0), 0)
        self.assertEqual(rep.limiter_total[("c", DAY)], 430)
        self.assertEqual(rep.limiter_total.get(("c", DAY2), 0), 0)
        # 该请求被识别为跨零点归日差。
        cats = {d.category for d in rep.details}
        self.assertEqual(cats, {"cross_midnight"})


MILLIS_PER_DAY = 86_400_000


class WorkedExampleTests(unittest.TestCase):
    """题面小例子：网关 510、限流 980。"""

    def setUp(self):
        self.gw = [
            GatewayEvent("c1", "r1", T0, T0 + 100, 100, 200, 200, 200),
            GatewayEvent("c1", "r2", T0, T0 + 50, 50, 0, 500, 0),
            GatewayEvent("c1", "r2", T0 + 60, T0 + 120, 50, 50, 200, 50),
            GatewayEvent("c1", "r3", T0, T0 + 30, 80, 400, 499, 30),
        ]
        self.lim = [
            LimiterEvent("c1", "r1", T0, 300),
            LimiterEvent("c1", "r2", T0, 100),
            LimiterEvent("c1", "r2", T0 + 60, 100),
            LimiterEvent("c1", "r3", T0, 480),
        ]
        self.rep = reconcile(self.gw, self.lim)

    def test_totals(self):
        self.assertEqual(self.rep.gateway_billable[("c1", DAY)], 510)
        self.assertEqual(self.rep.limiter_total[("c1", DAY)], 980)
        self.assertEqual(self.rep.total_diff("c1", DAY), 470)

    def test_attribution(self):
        cats = self.rep.category_breakdown("c1", DAY)
        self.assertEqual(cats["retry_duplicate"], 100)   # r2: 200-100
        self.assertEqual(cats["output_gap"], 370)        # r3: 480-110
        self.assertEqual(cats["upstream_failure"], 0)
        self.assertEqual(cats["rate_limited"], 0)
        self.assertEqual(cats["cross_midnight"], 0)
        self.assertEqual(cats["no_counterpart"], 0)

    def test_invariants(self):
        self.assertEqual(self.rep.verify_invariants(), [])


class DedupTests(unittest.TestCase):
    def _row(self):
        return GatewayEvent("c", "r", T0, T0 + 5, 10, 20, 200, 20)

    def test_identical_rows_count_once(self):
        rows = [self._row() for _ in range(5000)]  # 极端：重复投递 5000 次
        rep = reconcile(rows, [LimiterEvent("c", "r", T0, 100)])
        self.assertEqual(rep.gateway_billable[("c", DAY)], 30)
        # 去重后仍只产生一条明细（diff=70），不会因重复投递出现 5000 条。
        d = rep.details_for("c", DAY)
        self.assertEqual(len(d), 1)
        self.assertEqual(d[0].diff, 70)

    def test_distinct_rows_kept(self):
        # 字段任何不同即不同行（不同重试）。
        r1 = GatewayEvent("c", "r", T0, T0 + 5, 10, 0, 500, 0)
        r2 = GatewayEvent("c", "r", T0 + 10, T0 + 15, 10, 10, 200, 10)
        rep = reconcile([r1, r2], [
            LimiterEvent("c", "r", T0, 510),
            LimiterEvent("c", "r", T0 + 10, 510),
        ])
        self.assertEqual(rep.gateway_billable[("c", DAY)], 20)
        self.assertEqual(rep.limiter_total[("c", DAY)], 1020)

    def test_limiter_identical_dedup(self):
        evs = [LimiterEvent("c", "r", T0, 100) for _ in range(100)]
        rep = reconcile([], evs)
        self.assertEqual(rep.limiter_total[("c", DAY)], 100)


class CategoryTests(unittest.TestCase):
    def test_retry_1000_attempts_billed_once(self):
        # 极端：同一请求编号重试 1000 次，仍只收一次钱。
        gw = [GatewayEvent("c", "r", T0 + i, T0 + i + 1, 5, 0, 500, 0) for i in range(999)]
        gw.append(GatewayEvent("c", "r", T0 + 1000, T0 + 1001, 5, 7, 200, 7))
        lim = [LimiterEvent("c", "r", T0 + i, 105) for i in range(1000)]
        rep = reconcile(gw, lim)
        self.assertEqual(rep.gateway_billable[("c", DAY)], 12)       # 只对成功那次计费
        self.assertEqual(rep.limiter_total[("c", DAY)], 105_000)
        d = rep.details_for("c", DAY)
        self.assertEqual(len(d), 1)
        self.assertEqual(d[0].category, "retry_duplicate")
        self.assertEqual(d[0].diff, 105_000 - 12)
        self.assertEqual(rep.verify_invariants(), [])

    def test_upstream_failure_no_success(self):
        gw = [
            GatewayEvent("c", "r", T0, T0 + 1, 10, 0, 500, 0),
            GatewayEvent("c", "r", T0 + 2, T0 + 3, 10, 0, 503, 0),
        ]
        lim = [LimiterEvent("c", "r", T0, 110), LimiterEvent("c", "r", T0 + 2, 110)]
        rep = reconcile(gw, lim)
        d = rep.details_for("c", DAY)
        self.assertEqual(len(d), 1)
        self.assertEqual(d[0].category, "upstream_failure")
        self.assertEqual(d[0].diff, 220)

    def test_rate_limited(self):
        gw = [GatewayEvent("c", "r", T0, T0 + 1, 10, 0, 429, 0)]
        lim = [LimiterEvent("c", "r", T0, 110)]
        rep = reconcile(gw, lim)
        d = rep.details_for("c", DAY)
        self.assertEqual(d[0].category, "rate_limited")
        self.assertEqual(d[0].diff, 110)

    def test_rate_limited_multiple_deductions_still_one_category(self):
        gw = [GatewayEvent("c", "r", T0 + i, T0 + i + 1, 10, 0, 429, 0) for i in range(3)]
        lim = [LimiterEvent("c", "r", T0 + i, 110) for i in range(3)]
        rep = reconcile(gw, lim)
        d = rep.details_for("c", DAY)
        self.assertEqual(len(d), 1)
        self.assertEqual(d[0].category, "rate_limited")  # 全 429 优先于重试
        self.assertEqual(d[0].diff, 330)

    def test_output_gap_success_under_declared_max(self):
        gw = [GatewayEvent("c", "r", T0, T0 + 1, 100, 200, 200, 200)]
        lim = [LimiterEvent("c", "r", T0, 600)]  # 声明最大输出 500
        rep = reconcile(gw, lim)
        d = rep.details_for("c", DAY)
        self.assertEqual(d[0].category, "output_gap")
        self.assertEqual(d[0].diff, 300)

    def test_output_gap_cancel(self):
        gw = [GatewayEvent("c", "r", T0, T0 + 1, 80, 400, 499, 30)]
        lim = [LimiterEvent("c", "r", T0, 480)]
        rep = reconcile(gw, lim)
        d = rep.details_for("c", DAY)
        self.assertEqual(d[0].category, "output_gap")
        self.assertEqual(d[0].diff, 370)

    def test_no_counterpart_limiter_only(self):
        lim = [LimiterEvent("c", "r", T0, 250), LimiterEvent("c", "r", T0 + 9, 250)]
        rep = reconcile([], lim)
        d = rep.details_for("c", DAY)
        self.assertEqual(len(d), 1)
        self.assertEqual(d[0].category, "no_counterpart")
        self.assertEqual(d[0].limiter_tokens, 500)
        self.assertEqual(d[0].gateway_tokens, 0)
        self.assertEqual(d[0].diff, 500)

    def test_no_counterpart_gateway_only_negative(self):
        gw = [GatewayEvent("c", "r", T0, T0 + 1, 60, 40, 200, 40)]
        rep = reconcile(gw, [])
        d = rep.details_for("c", DAY)
        self.assertEqual(d[0].category, "no_counterpart")
        self.assertEqual(d[0].diff, -100)
        self.assertEqual(rep.total_diff("c", DAY), -100)

    def test_request_id_unique_per_customer_only(self):
        # 两个客户用同一请求编号，互不干扰。
        gw = [
            GatewayEvent("cA", "r", T0, T0 + 1, 10, 10, 200, 10),
            GatewayEvent("cB", "r", T0, T0 + 1, 20, 20, 200, 20),
        ]
        lim = [
            LimiterEvent("cA", "r", T0, 20),
            LimiterEvent("cB", "r", T0, 40),
        ]
        rep = reconcile(gw, lim)
        self.assertEqual(rep.gateway_billable[("cA", DAY)], 20)
        self.assertEqual(rep.gateway_billable[("cB", DAY)], 40)
        # 两侧完全匹配，无差额明细。
        self.assertEqual(rep.details, [])


class CrossMidnightTests(unittest.TestCase):
    def test_limiter_before_midnight_gateway_after(self):
        g = GatewayEvent("c", "r", MIDNIGHT - 500, MIDNIGHT + 500, 100, 200, 200, 200)
        l = LimiterEvent("c", "r", MIDNIGHT - 500, 600)
        rep = reconcile([g], [l])
        # DAY: 限流 600、网关 0；DAY2: 限流 0、网关 300。
        d1 = rep.details_for("c", DAY)
        d2 = rep.details_for("c", DAY2)
        self.assertEqual(len(d1), 1)
        self.assertEqual(len(d2), 1)
        self.assertEqual(d1[0].category, "cross_midnight")
        self.assertEqual(d2[0].category, "cross_midnight")
        self.assertEqual(d1[0].diff, 600)
        self.assertEqual(d2[0].diff, -300)
        # 跨日两行之和仍是该请求的真实差额 300。
        self.assertEqual(d1[0].diff + d2[0].diff, 300)
        self.assertEqual(rep.verify_invariants(), [])

    def test_cross_midnight_takes_precedence_over_other_reasons(self):
        # 既是取消（输出口径差），又跨零点 —— 归跨零点。
        g = GatewayEvent("c", "r", MIDNIGHT - 500, MIDNIGHT + 500, 80, 400, 499, 30)
        l = LimiterEvent("c", "r", MIDNIGHT - 500, 480)
        rep = reconcile([g], [l])
        for d in rep.details:
            self.assertEqual(d.category, "cross_midnight")
        self.assertEqual(rep.verify_invariants(), [])


class BadTimestampTests(unittest.TestCase):
    def test_end_before_start_reported_and_categorized(self):
        g = GatewayEvent("c", "r", T0 + 1000, T0, 50, 50, 200, 50)
        l = LimiterEvent("c", "r", T0, 200)
        rep = reconcile([g], [l])
        kinds = [i.kind for i in rep.issues]
        self.assertIn("end_before_start", kinds)
        d = rep.details_for("c", DAY)
        self.assertEqual(len(d), 1)
        self.assertEqual(d[0].category, BAD_TIMESTAMP_CATEGORY)
        # 仍然是六类之一，不变量成立。
        self.assertEqual(rep.verify_invariants(), [])


class MoneyTests(unittest.TestCase):
    def test_half_up_rounding(self):
        # 金额（分）= tokens * price / 10_000，对精确值一次四舍五入。
        # 1 词元 @500/百万 = 0.0005 元 = 0.05 分 -> 0 分（四舍）。
        self.assertEqual(money_cents(1, Decimal("500.000000")), 0)
        # 9 词元 -> 0.45 分 -> 0。
        self.assertEqual(money_cents(9, Decimal("500.000000")), 0)
        # 10 词元 -> 0.5 分 -> 五入为 1 分（ROUND_HALF_UP 边界）。
        self.assertEqual(money_cents(10, Decimal("500.000000")), 1)
        # 1 词元 @9999.999999 ≈ 0.9999999999 分 -> 1 分。
        self.assertEqual(money_cents(1, Decimal("9999.999999")), 1)
        # 0 词元恒为 0。
        self.assertEqual(money_cents(0, Decimal("9999.999999")), 0)

    def test_day_amount_separate_prices(self):
        p = Price("c", Decimal("2.000000"), Decimal("8.000000"))
        # (1e6*2 + 2e6*8) / 1e4 = 1800 分。
        self.assertEqual(day_amount_cents(1_000_000, 2_000_000, p), 1800)

    def test_extreme_no_overflow(self):
        # 极端：词元 3e13、价格顶格 9999.999999。
        p = Price("c", Decimal("9999.999999"), Decimal("9999.999999"))
        cents = day_amount_cents(3 * 10**13, 0, p)
        # 精确值 = 3e13 * 9999.999999 / 1e4 ≈ 2.9999999997e13 分。
        self.assertGreater(cents, 29_000_000_000_000)
        self.assertLess(cents, 31_000_000_000_000)
        expected = int(
            (
                Decimal(3 * 10**13) * Decimal("9999.999999") / Decimal(10_000)
            ).quantize(Decimal("1"))
        )
        self.assertEqual(cents, expected)

    def test_single_rounding_not_sum_of_roundings(self):
        # 题面要求等价于"全部词元一次精确计算后取整"。
        # 构造 0.5 分 + 0.5 分：分别取整会得 1+1=2 分，合并取整必须得 1 分。
        p = Price("c", Decimal("2.000000"), Decimal("2.000000"))
        tin = tout = 2_500  # 各自精确值 = 2500*2/1e4 = 0.5 分
        self.assertEqual(money_cents(tin, p.input_price_per_million), 1)
        self.assertEqual(day_amount_cents(tin, tout, p), 1)  # round(0.5+0.5)=round(1.0)

    def test_equivalent_to_single_exact_calculation(self):
        p = Price("c", Decimal("123.456789"), Decimal("987.654321"))
        tin, tout = 12_345_678, 87_654_321
        got = day_amount_cents(tin, tout, p)
        total = (
            (
                Decimal(tin) * p.input_price_per_million
                + Decimal(tout) * p.output_price_per_million
            )
            / Decimal(10_000)
        ).quantize(Decimal("1"))
        self.assertEqual(got, int(total))


class BillMismatchTests(unittest.TestCase):
    def test_mismatch_listed(self):
        gw = [GatewayEvent("c", "r", T0, T0 + 1, 100, 200, 200, 200)]
        price = Price("c", Decimal("10.000000"), Decimal("20.000000"))
        # 网关 300：精确金额 = (100*10 + 200*20)/1e4 = 0.5 分 -> 五入为 1 分。
        good = BillLine("c", DAY, 300, 1)
        bad = BillLine("c2", DAY, 999, 99)
        rep = reconcile(gw, [], [price], [good, bad])
        mm = rep.bill_mismatches
        self.assertEqual(len(mm), 1)  # 仅 c2 对不上（c 正确不列出）
        self.assertEqual(mm[0].customer_id, "c2")
        self.assertEqual(mm[0].computed_gateway_tokens, 0)
        self.assertEqual(mm[0].computed_amount_cents, 0)

    def test_correct_bill_not_listed(self):
        gw = [GatewayEvent("c", "r", T0, T0 + 1, 100, 200, 200, 200)]
        price = Price("c", Decimal("10.000000"), Decimal("20.000000"))
        line = BillLine("c", DAY, 300, 1)
        rep = reconcile(gw, [], [price], [line])
        self.assertEqual(rep.bill_mismatches, [])


class DeterminismTests(unittest.TestCase):
    def setUp(self):
        self.gw = [
            GatewayEvent("c1", "r1", T0, T0 + 100, 100, 200, 200, 200),
            GatewayEvent("c1", "r2", T0, T0 + 50, 50, 0, 500, 0),
            GatewayEvent("c1", "r2", T0 + 60, T0 + 120, 50, 50, 200, 50),
            GatewayEvent("c1", "r3", T0, T0 + 30, 80, 400, 499, 30),
            GatewayEvent("c2", "r9", T0, T0 + 5, 10, 0, 429, 0),
            GatewayEvent("c2", "rx", MIDNIGHT - 500, MIDNIGHT + 500, 10, 10, 200, 10),
        ]
        self.lim = [
            LimiterEvent("c1", "r1", T0, 300),
            LimiterEvent("c1", "r2", T0, 100),
            LimiterEvent("c1", "r2", T0 + 60, 100),
            LimiterEvent("c1", "r3", T0, 480),
            LimiterEvent("c2", "r9", T0, 510),
            LimiterEvent("c2", "rx", MIDNIGHT - 500, 100),
            LimiterEvent("c3", "ghost", T0, 77),
        ]
        self.prices = [
            Price("c1", Decimal("3.141592"), Decimal("9.999999")),
            Price("c2", Decimal("0.000001"), Decimal("0.000002")),
        ]

    def _canonical(self, gw, lim, prices=()):
        return canonical(reconcile(gw, lim, prices))

    def test_row_order_independent(self):
        import random
        rng = random.Random(42)
        base = self._canonical(self.gw, self.lim, self.prices)
        for _ in range(5):
            g2 = self.gw[:]
            l2 = self.lim[:]
            rng.shuffle(g2)
            rng.shuffle(l2)
            self.assertEqual(self._canonical(g2, l2, self.prices), base)

    def test_batching_equivalent(self):
        base = self._canonical(self.gw, self.lim, self.prices)
        # 拆成大小不一的批次，随到随算并入。
        r = Reconciler()
        batch = []
        for ev in self.gw + self.lim:
            batch.append(ev)
            if len(batch) == 3:
                r.add_batch(batch)
                batch = []
        r.add_batch(batch)
        for p in self.prices:
            r.set_price(p)
        self.assertEqual(canonical(r.build_report()), base)

    def test_shard_merge_equivalent(self):
        base = self._canonical(self.gw, self.lim, self.prices)
        for n in (1, 2, 3, 7):
            shards = [Reconciler() for _ in range(n)]
            for ev in self.gw:
                shards[shard_index(ev.customer_id, n)].add_gateway(ev)
            for ev in self.lim:
                shards[shard_index(ev.customer_id, n)].add_limiter(ev)
            merged = Reconciler()
            for s in shards:
                merged.merge(s)
            for p in self.prices:
                merged.set_price(p)
            self.assertEqual(canonical(merged.build_report()), base, f"n_shards={n}")

    def test_concurrent_ingest_equivalent(self):
        base = self._canonical(self.gw, self.lim, self.prices)
        r = Reconciler()
        errors = []

        def worker(events):
            try:
                r.add_batch(events)
            except Exception as e:  # pragma: no cover
                errors.append(e)

        threads = []
        chunks = [self.gw[:2], self.gw[2:4], self.gw[4:], self.lim[:3], self.lim[3:5], self.lim[5:]]
        for ch in chunks:
            t = threading.Thread(target=worker, args=(ch,))
            threads.append(t)
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        for p in self.prices:
            r.set_price(p)
        self.assertEqual(canonical(r.build_report()), base)

    def test_merge_idempotent_with_duplicates(self):
        r1, r2 = Reconciler(), Reconciler()
        for ev in self.gw:
            r1.add_gateway(ev)
            r2.add_gateway(ev)  # 完全重复的一片
        r1.merge(r2)
        base = self._canonical(self.gw, self.lim, self.prices)
        for ev in self.lim:
            r1.add_limiter(ev)
        for p in self.prices:
            r1.set_price(p)
        self.assertEqual(canonical(r1.build_report()), base)


class CorrectionTests(unittest.TestCase):
    def test_late_event_correction(self):
        # 首报：只有成功请求。
        r = Reconciler()
        g = GatewayEvent("c", "r", T0, T0 + 1, 100, 200, 200, 200)
        r.add_gateway(g)
        r.add_limiter(LimiterEvent("c", "r", T0, 600))
        store = ReportVersionStore()
        rep1 = r.build_report()
        c1 = store.publish(rep1, "c", DAY)
        self.assertEqual(c1.version, 1)
        self.assertTrue(c1.changed)
        self.assertEqual(c1.before, None)

        # 迟到 5 小时的限流重复扣减（重试）到达后更正。
        late = T0 + 5 * 3600 * 1000
        r.add_limiter(LimiterEvent("c", "r2", late, 300))
        r.add_gateway(GatewayEvent("c", "r2", late, late + 10, 50, 0, 429, 0))
        rep2 = r.build_report()
        c2 = store.publish(rep2, "c", DAY)
        self.assertEqual(c2.version, 2)
        self.assertTrue(c2.changed)
        self.assertNotEqual(c2.before, c2.after)
        # 更正前后变化可追溯。
        self.assertEqual(c2.before["limiter_tokens"], 600)
        self.assertEqual(c2.after["limiter_tokens"], 900)

        # 幂等重发：无新数据时版本号上涨但 changed=False。
        c3 = store.publish(r.build_report(), "c", DAY)
        self.assertEqual(c3.version, 3)
        self.assertFalse(c3.changed)

    def test_correction_history_ordered(self):
        r = Reconciler()
        store = ReportVersionStore()
        r.add_gateway(GatewayEvent("c", "r", T0, T0 + 1, 10, 10, 200, 10))
        store.publish(r.build_report(), "c", DAY)
        r.add_limiter(LimiterEvent("c", "r", T0, 50))
        store.publish(r.build_report(), "c", DAY)
        corrections = store.corrections("c")
        self.assertEqual([c.version for c in corrections], [1, 2])
        self.assertEqual([c.changed for c in corrections], [True, True])


class InvariantFuzzTests(unittest.TestCase):
    """随机化压力：任意输入下六类之和恒等于总差额、每请求每日至多一类。"""

    def test_random_invariants(self):
        import random
        rng = random.Random(7)
        statuses = [200, 200, 200, 429, 499, 500, 503]
        for trial in range(40):
            r = Reconciler()
            n_customers = rng.randint(1, 5)
            for _ in range(rng.randint(10, 80)):
                cid = f"c{rng.randrange(n_customers)}"
                rid = f"r{rng.randrange(12)}"
                t = T0 + rng.randrange(-2000, 2000)
                roll = rng.random()
                if roll < 0.55:
                    st = rng.choice(statuses)
                    inp = rng.randrange(0, 500)
                    out = rng.randrange(0, 500)
                    emitted = rng.randrange(0, out + 1) if st == 499 else out
                    end = t + rng.randrange(-2, 50)  # 偶尔 end < start
                    r.add_gateway(GatewayEvent(cid, rid, t, end, inp, out, st, emitted))
                else:
                    r.add_limiter(LimiterEvent(cid, rid, t, rng.randrange(0, 1000)))
            rep = r.build_report()
            errors = rep.verify_invariants()
            self.assertEqual(errors, [], f"trial {trial}: {errors}")
            # 每个客户日的六类值之和必须等于总差额。
            for cid, day in rep.customer_day_keys():
                cats = rep.category_breakdown(cid, day)
                self.assertEqual(sum(cats.values()), rep.total_diff(cid, day))


class ShardTests(unittest.TestCase):
    def test_deterministic_and_balanced(self):
        # 同一客户永远落同片。
        for n in (2, 4, 16, 64):
            self.assertEqual(shard_index("customer-1", n), shard_index("customer-1", n))
        # 大流量下分片大致均衡（最大客户 12% 由二级子分片处理，见 design.md）。
        counts = [0] * 16
        for i in range(100_000):
            counts[shard_index(f"cust-{i}", 16)] += 1
        mean = 100_000 / 16
        for c in counts:
            self.assertLess(abs(c - mean) / mean, 0.05)


if __name__ == "__main__":
    unittest.main(verbosity=2)
