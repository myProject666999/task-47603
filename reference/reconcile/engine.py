"""LLM 网关对账系统 —— 参考引擎（语义标准答案）。

本模块是对账口径的权威实现（oracle），设计目标：
  * 零第三方依赖、纯整数/Decimal 精确运算；
  * 确定性：同一批数据，无论按什么行序、批次大小、线程分片喂入，
    生成的对账结果逐字节一致；
  * 可被高性能实现（Rust）差分测试。

口径速览（详见 design.md）：
  网关计费词元  billable(g):
      200 -> in + out；499 -> in + emitted_out；429 / 5xx -> 0
  限流扣减词元  limiter(l): 每条扣减记录的 tokens 之和，不退。
  客户日总差额 = 限流扣减合计 - 网关侧计费合计。
  每个 (客户, 请求编号) 在它触及的每个 UTC 日上至多归入一个差额类别，
  六类明细之和严格等于总差额。
"""

from __future__ import annotations

import hashlib
import threading
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

STATUS_OK = 200
STATUS_RATE_LIMITED = 429
STATUS_CLIENT_CANCEL = 499
# 5xx 按区间判定，不枚举具体码。

# 六个差额类别（SIX_CATEGORIES 顺序即对外规范顺序）。
CAT_CROSS_MIDNIGHT = "cross_midnight"        # 跨零点归日差
CAT_NO_COUNTERPART = "no_counterpart"        # 无对应请求
CAT_RATE_LIMITED = "rate_limited"            # 被限流
CAT_UPSTREAM_FAILURE = "upstream_failure"    # 上游失败
CAT_RETRY_DUPLICATE = "retry_duplicate"      # 重试重复
CAT_OUTPUT_GAP = "output_gap"                # 输出口径差（取消 / 输出少于声明上限）

# 数据质量问题的标记码（不是第七类；命中的请求仍按下方优先级归入六类之一，
# 保证六类之和严格等于总差额，同时在 issues 出口单独报出）。
ISSUE_END_BEFORE_START = "end_before_start"

# 结束早于开始的请求在六类中的归口：它不是独立的金额差额来源，
# 归入输出口径差，并在数据质量出口单独标记。
BAD_TIMESTAMP_CATEGORY = CAT_OUTPUT_GAP

SIX_CATEGORIES: Tuple[str, ...] = (
    CAT_RETRY_DUPLICATE,
    CAT_UPSTREAM_FAILURE,
    CAT_OUTPUT_GAP,
    CAT_CROSS_MIDNIGHT,
    CAT_RATE_LIMITED,
    CAT_NO_COUNTERPART,
)

# 分类冲突时的固定优先级（同日请求）。跨零点在归日判定阶段优先处理。
CATEGORY_PRECEDENCE: Tuple[str, ...] = (
    CAT_NO_COUNTERPART,
    CAT_RATE_LIMITED,
    CAT_UPSTREAM_FAILURE,
    CAT_RETRY_DUPLICATE,
    CAT_OUTPUT_GAP,
)

MILLIS_PER_DAY = 86_400_000
# UTC 1970-01-01 的序数（date(1970,1,1).toordinal()），避免重复计算。
_EPOCH_ORDINAL = date(1970, 1, 1).toordinal()


# ---------------------------------------------------------------------------
# 输入记录（不可变 dataclass，天然可哈希，去重直接用 set）
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class GatewayEvent:
    """网关日志一行。

    request_id 仅在客户内唯一，因此所有归属键都带 customer_id。
    ms_start/ms_end 为 Unix 毫秒时间戳；emitted_out 为取消请求的已输出词元，
    其余状态下应等于 out（参考引擎不强制，按字段值参与计费）。
    """

    customer_id: str
    request_id: str
    ms_start: int
    ms_end: int
    input_tokens: int
    output_tokens: int
    status: int
    emitted_out: int = 0

    def dedup_key(self) -> tuple:
        """完全相同的日志行只算一条 —— 全字段构成去重键。"""
        return (
            "g",
            self.customer_id,
            self.request_id,
            self.ms_start,
            self.ms_end,
            self.input_tokens,
            self.output_tokens,
            self.status,
            self.emitted_out,
        )


@dataclass(frozen=True)
class LimiterEvent:
    """限流扣减一条。同一请求可有多条（重试各扣一次），不退。"""

    customer_id: str
    request_id: str
    ms_deduct: int
    tokens: int

    def dedup_key(self) -> tuple:
        return (
            "l",
            self.customer_id,
            self.request_id,
            self.ms_deduct,
            self.tokens,
        )


@dataclass(frozen=True)
class Price:
    """每客户每百万词元价格，输入/输出分别计价，6 位小数。"""

    customer_id: str
    input_price_per_million: Decimal
    output_price_per_million: Decimal


@dataclass(frozen=True)
class BillLine:
    """账单行：客户 + UTC 日的词元汇总与金额，口径为网关侧计费词元。"""

    customer_id: str
    day: date
    tokens: int
    amount_cents: int

    def dedup_key(self) -> tuple:
        return ("b", self.customer_id, self.day, self.tokens, self.amount_cents)


# ---------------------------------------------------------------------------
# 输出记录
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DiffDetail:
    """一条逐请求归因明细。每个词元的差异都落到这里的某一行。"""

    customer_id: str
    day: date
    request_id: str
    category: str
    gateway_tokens: int
    limiter_tokens: int

    @property
    def diff(self) -> int:
        return self.limiter_tokens - self.gateway_tokens


@dataclass(frozen=True)
class DataQualityIssue:
    """数据质量问题（不计入六类，单独出口）。"""

    customer_id: str
    request_id: str
    kind: str
    detail: str


@dataclass(frozen=True)
class BillMismatch:
    """账单行与网关侧汇总不一致的客户日。"""

    customer_id: str
    day: date
    bill_tokens: int
    computed_gateway_tokens: int
    bill_amount_cents: int
    computed_amount_cents: int


@dataclass(frozen=True)
class Correction:
    """日报更正记录：同一客户日同一版本号只发一次。"""

    customer_id: str
    day: date
    version: int
    changed: bool
    before: Optional[dict]
    after: dict


# ---------------------------------------------------------------------------
# 基础函数
# ---------------------------------------------------------------------------


def utc_day(ms: int) -> date:
    """毫秒时间戳 -> 其所在 UTC 日（地板除，负时间戳同样正确）。"""
    day_index = ms // MILLIS_PER_DAY
    return date.fromordinal(_EPOCH_ORDINAL + day_index)


def is_5xx(status: int) -> bool:
    return 500 <= status <= 599


def gateway_billable(ev: GatewayEvent) -> int:
    """单行网关日志的计费词元。"""
    if ev.status == STATUS_OK:
        return ev.input_tokens + ev.output_tokens
    if ev.status == STATUS_CLIENT_CANCEL:
        return ev.input_tokens + ev.emitted_out
    # 429 与 5xx（以及任何未定义状态）一律 0。
    if ev.status == STATUS_RATE_LIMITED or is_5xx(ev.status):
        return 0
    return 0


def money_cents(tokens: int, price_per_million: Decimal) -> int:
    """按每百万词元单价计算金额，四舍五入到分（ROUND_HALF_UP）。

    金额（分）= tokens * price / 1_000_000 元 * 100 = tokens * price / 10_000，
    对精确值一次取整。价格 6 位小数、词元非负。
    上限场景：tokens=3e13、price=9999.999999 -> 约 3e13 分；
    参考引擎用 Python 大整数，Rust 实现用 i128（中间值约 6e23），均不溢出。
    """
    if tokens == 0:
        return 0
    amount = (
        Decimal(tokens)
        * price_per_million
        / Decimal(10_000)
    ).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return int(amount)


def day_amount_cents(in_tokens: int, out_tokens: int, price: Price) -> int:
    """客户日金额：当天全部输入/输出词元合并成一个精确值后一次四舍五入到分。

    题面要求该结果与"对当天全部词元一次精确计算后再取整"严格相同。
    注意不能对输入、输出分别取整再相加 —— 一般情况下
    round(a) + round(b) != round(a + b)（如 0.5 + 0.5），必须先加后取整。
    """
    if in_tokens == 0 and out_tokens == 0:
        return 0
    exact = (
        Decimal(in_tokens) * price.input_price_per_million
        + Decimal(out_tokens) * price.output_price_per_million
    ) / Decimal(10_000)
    return int(exact.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def shard_index(customer_id: str, n_shards: int) -> int:
    """确定性分片：同一 (客户[, 请求]) 永远落同一分片，与线程数无关。"""
    h = hashlib.blake2b(customer_id.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(h, "little") % n_shards


# ---------------------------------------------------------------------------
# 分组视图
# ---------------------------------------------------------------------------


@dataclass
class GroupView:
    """一个 (客户, 请求编号) 下的全部去重后记录。"""

    customer_id: str
    request_id: str
    gateway: List[GatewayEvent] = field(default_factory=list)
    limiter: List[LimiterEvent] = field(default_factory=list)

    @property
    def key(self) -> Tuple[str, str]:
        return (self.customer_id, self.request_id)

    def gateway_days(self) -> set:
        return {utc_day(g.ms_end) for g in self.gateway}

    def limiter_days(self) -> set:
        return {utc_day(l.ms_deduct) for l in self.limiter}

    def limiter_tokens_on(self, day: date) -> int:
        return sum(l.tokens for l in self.limiter if utc_day(l.ms_deduct) == day)

    def gateway_tokens_on(self, day: date) -> int:
        return sum(
            gateway_billable(g) for g in self.gateway if utc_day(g.ms_end) == day
        )

    def has_bad_timestamp(self) -> bool:
        return any(g.ms_end < g.ms_start for g in self.gateway)


# ---------------------------------------------------------------------------
# 核心引擎
# ---------------------------------------------------------------------------


class Reconciler:
    """增量对账引擎。

    线程模型：内部状态由锁保护；生产场景下推荐按 shard_index 分片、
    各分片单线程累积后 merge（merge 满足结合律/交换律），本类的
    add_* 与 merge 都可并发调用且结果与串行完全一致。
    """

    def __init__(self) -> None:
        self._gateway: set = set()
        self._limiter: set = set()
        self._bills: set = set()
        self._prices: Dict[str, Price] = {}
        self._lock = threading.RLock()

    # ---- 摄入 -------------------------------------------------------------

    def add_gateway(self, ev: GatewayEvent) -> bool:
        with self._lock:
            k = ev.dedup_key()
            if k in self._gateway:
                return False
            self._gateway.add(ev)
            return True

    def add_limiter(self, ev: LimiterEvent) -> bool:
        with self._lock:
            k = ev.dedup_key()
            if k in self._limiter:
                return False
            self._limiter.add(ev)
            return True

    def add_bill(self, line: BillLine) -> None:
        with self._lock:
            self._bills.add(line)

    def set_price(self, price: Price) -> None:
        with self._lock:
            # 同客户价格重复投递视为同一配置（幂等覆盖）。
            self._prices[price.customer_id] = price

    def add_batch(self, events: Iterable) -> int:
        """混合摄入一批网关/限流事件，返回新增（非重复）条数。"""
        n = 0
        for ev in events:
            if isinstance(ev, GatewayEvent):
                n += int(self.add_gateway(ev))
            elif isinstance(ev, LimiterEvent):
                n += int(self.add_limiter(ev))
            else:
                raise TypeError(f"未知事件类型: {type(ev)!r}")
        return n

    def merge(self, other: "Reconciler") -> None:
        """合并另一个分片引擎的状态。重复行天然被 set 吞掉。"""
        with self._lock, other._lock:
            self._gateway |= other._gateway
            self._limiter |= other._limiter
            self._bills |= other._bills
            for cid, p in other._prices.items():
                self._prices.setdefault(cid, p)

    # ---- 分组 -------------------------------------------------------------

    def _group_views(self) -> Dict[Tuple[str, str], GroupView]:
        groups: Dict[Tuple[str, str], GroupView] = {}
        for ev in self._gateway:
            v = groups.setdefault(
                (ev.customer_id, ev.request_id),
                GroupView(ev.customer_id, ev.request_id),
            )
            v.gateway.append(ev)
        for ev in self._limiter:
            v = groups.setdefault(
                (ev.customer_id, ev.request_id),
                GroupView(ev.customer_id, ev.request_id),
            )
            v.limiter.append(ev)
        return groups

    # ---- 分类 -------------------------------------------------------------

    @staticmethod
    def _classify_same_day(v: GroupView) -> str:
        """网关与限流落在同一 UTC 日时的分类（优先级见 CATEGORY_PRECEDENCE）。"""
        g = v.gateway
        l = v.limiter

        # 1) 只有一侧有数据 —— 无对应请求（差额可正可负）。
        if not g or not l:
            return CAT_NO_COUNTERPART

        statuses = [e.status for e in g]
        status_set = set(statuses)

        # 2) 全部网关尝试都是 429 —— 被限流。
        if status_set and all(s == STATUS_RATE_LIMITED for s in status_set):
            return CAT_RATE_LIMITED

        # 3) 没有任何成功终态（无 200），且含 5xx —— 上游失败。
        if STATUS_OK not in status_set and any(is_5xx(s) for s in status_set):
            return CAT_UPSTREAM_FAILURE

        # 4) 多次尝试 —— 重试重复。
        #    典型：5xx 后重试 200（限流两次扣减、网关只收一次钱）；
        #    取消后重试、429 后重试成功等多尝试场景同样归此。
        n_limiter_attempts = len({(x.ms_deduct, x.tokens) for x in l})
        if len(g) > 1 or n_limiter_attempts > 1:
            return CAT_RETRY_DUPLICATE

        # 5) 结束早于开始的数据质量异常 —— 归口输出口径差，issues 里单独报。
        if v.has_bad_timestamp():
            return BAD_TIMESTAMP_CATEGORY

        # 6) 兜底：单次成功/取消，实际输出少于声明最大输出等口径差。
        return CAT_OUTPUT_GAP

    def _iter_details(self) -> List[DiffDetail]:
        details: List[DiffDetail] = []
        groups = self._group_views()
        for v in groups.values():
            g_days = v.gateway_days()
            l_days = v.limiter_days()
            all_days = g_days | l_days

            if g_days and l_days and g_days != l_days:
                # 两侧归日不一致：触及的每个 UTC 日都记跨零点归日差。
                category = CAT_CROSS_MIDNIGHT
                for day in all_days:
                    gt = v.gateway_tokens_on(day)
                    lt = v.limiter_tokens_on(day)
                    if lt - gt != 0:
                        details.append(
                            DiffDetail(
                                v.customer_id, day, v.request_id, category, gt, lt
                            )
                        )
                continue

            # 同日（或只有一侧）：整组一个类别，按日落明细。
            category = self._classify_same_day(v)
            for day in all_days:
                gt = v.gateway_tokens_on(day)
                lt = v.limiter_tokens_on(day)
                if lt - gt != 0:
                    details.append(
                        DiffDetail(
                            v.customer_id, day, v.request_id, category, gt, lt
                        )
                    )

        # 规范序：客户、日、请求、类别 —— 与摄入行序完全解耦。
        details.sort(key=lambda d: (d.customer_id, d.day, d.request_id, d.category))
        return details

    # ---- 汇总 -------------------------------------------------------------

    def _customer_day_totals(self):
        """返回 (网关输入, 网关输出, 网关计费合计, 限流合计) 按客户日聚合。"""
        gw_in: Dict[Tuple[str, date], int] = defaultdict(int)
        gw_out: Dict[Tuple[str, date], int] = defaultdict(int)
        gw_bill: Dict[Tuple[str, date], int] = defaultdict(int)
        lim: Dict[Tuple[str, date], int] = defaultdict(int)

        for ev in self._gateway:
            day = utc_day(ev.ms_end)
            k = (ev.customer_id, day)
            gw_bill[k] += gateway_billable(ev)
            if ev.status == STATUS_OK:
                gw_in[k] += ev.input_tokens
                gw_out[k] += ev.output_tokens
            elif ev.status == STATUS_CLIENT_CANCEL:
                gw_in[k] += ev.input_tokens
                gw_out[k] += ev.emitted_out
            # 429/5xx 计 0，不参与计价词元。

        for ev in self._limiter:
            lim[(ev.customer_id, utc_day(ev.ms_deduct))] += ev.tokens

        return gw_in, gw_out, gw_bill, lim

    def build_report(self) -> "ReconciliationReport":
        """基于当前全部已摄入数据，确定性地生成完整对账报告。"""
        details = self._iter_details()
        gw_in, gw_out, gw_bill, lim = self._customer_day_totals()

        cat: Dict[Tuple[str, date], Dict[str, int]] = defaultdict(
            lambda: {c: 0 for c in SIX_CATEGORIES}
        )
        for d in details:
            cat[(d.customer_id, d.day)][d.category] += d.diff

        # 数据质量：结束早于开始。同一请求有多条异常行时，
        # 确定性地取 (ms_start, ms_end) 字典序最小的一条（与摄入行序、
        # set 哈希随机化均无关），保证 canonical 输出可复现。
        issues: List[DataQualityIssue] = []
        first_bad: Dict[Tuple[str, str], Tuple[int, int]] = {}
        for ev in self._gateway:
            if ev.ms_end < ev.ms_start:
                key = (ev.customer_id, ev.request_id)
                cand = (ev.ms_start, ev.ms_end)
                if key not in first_bad or cand < first_bad[key]:
                    first_bad[key] = cand
        for (cid, rid), (s, e) in sorted(first_bad.items()):
            issues.append(
                DataQualityIssue(
                    cid,
                    rid,
                    ISSUE_END_BEFORE_START,
                    f"ms_end={e} < ms_start={s}",
                )
            )

        # 账单核对。
        mismatches: List[BillMismatch] = []
        bills_by_key = {(b.customer_id, b.day): b for b in self._bills}
        all_keys = set(gw_bill) | set(bills_by_key)
        for k in sorted(all_keys):
            cid, day = k
            computed_tokens = gw_bill.get(k, 0)
            price = self._prices.get(cid)
            computed_amount = (
                day_amount_cents(gw_in.get(k, 0), gw_out.get(k, 0), price)
                if price is not None
                else 0
            )
            line = bills_by_key.get(k)
            bill_tokens = line.tokens if line else 0
            bill_amount = line.amount_cents if line else 0
            if bill_tokens != computed_tokens or bill_amount != computed_amount:
                mismatches.append(
                    BillMismatch(
                        cid,
                        day,
                        bill_tokens,
                        computed_tokens,
                        bill_amount,
                        computed_amount,
                    )
                )

        return ReconciliationReport(
            details=details,
            category_totals=dict(cat),
            gateway_input=dict(gw_in),
            gateway_output=dict(gw_out),
            gateway_billable=dict(gw_bill),
            limiter_total=dict(lim),
            issues=issues,
            bill_mismatches=mismatches,
            prices=dict(self._prices),
        )


# ---------------------------------------------------------------------------
# 报告对象 + 版本化更正
# ---------------------------------------------------------------------------


class ReconciliationReport:
    def __init__(
        self,
        details: List[DiffDetail],
        category_totals: Dict[Tuple[str, date], Dict[str, int]],
        gateway_input: Dict[Tuple[str, date], int],
        gateway_output: Dict[Tuple[str, date], int],
        gateway_billable: Dict[Tuple[str, date], int],
        limiter_total: Dict[Tuple[str, date], int],
        issues: List[DataQualityIssue],
        bill_mismatches: List[BillMismatch],
        prices: Dict[str, Price],
    ) -> None:
        self.details = details
        self.category_totals = category_totals
        self.gateway_input = gateway_input
        self.gateway_output = gateway_output
        self.gateway_billable = gateway_billable
        self.limiter_total = limiter_total
        self.issues = issues
        self.bill_mismatches = bill_mismatches
        self._prices = prices

    # -- 客户日视图 ----------------------------------------------------------

    def customer_day_keys(self) -> List[Tuple[str, date]]:
        keys = set(self.gateway_billable) | set(self.limiter_total)
        return sorted(keys)

    def total_diff(self, customer_id: str, day: date) -> int:
        k = (customer_id, day)
        return self.limiter_total.get(k, 0) - self.gateway_billable.get(k, 0)

    def category_breakdown(self, customer_id: str, day: date) -> Dict[str, int]:
        return dict(self.category_totals.get((customer_id, day), {c: 0 for c in SIX_CATEGORIES}))

    def details_for(self, customer_id: str, day: date) -> List[DiffDetail]:
        return [
            d
            for d in self.details
            if d.customer_id == customer_id and d.day == day
        ]

    def amount_cents(self, customer_id: str, day: date) -> int:
        price = self._prices.get(customer_id)
        if price is None:
            return 0
        k = (customer_id, day)
        return day_amount_cents(
            self.gateway_input.get(k, 0), self.gateway_output.get(k, 0), price
        )

    # -- 不变量校验（测试与自检用）-------------------------------------------

    def verify_invariants(self) -> List[str]:
        """返回违反的不变量描述列表；空列表表示全部成立。"""
        errors: List[str] = []
        # 1) 六类之和 == 总差额（逐客户日）。
        sums: Dict[Tuple[str, date], int] = defaultdict(int)
        for d in self.details:
            sums[(d.customer_id, d.day)] += d.diff
        for k in self.customer_day_keys():
            if sums.get(k, 0) != self.total_diff(*k):
                errors.append(
                    f"{k}: 类别合计 {sums.get(k, 0)} != 总差额 {self.total_diff(*k)}"
                )
        # 2) 同一请求编号在同一客户日至多归入一类。
        seen: Dict[Tuple[str, date, str], set] = defaultdict(set)
        for d in self.details:
            seen[(d.customer_id, d.day, d.request_id)].add(d.category)
        for key, cats in seen.items():
            if len(cats) > 1:
                errors.append(f"{key}: 同一请求归入多类 {cats}")
        # 3) 每个类别键都在六类之内（bad_timestamp 不是第七类，只走 issues）。
        for d in self.details:
            if d.category not in SIX_CATEGORIES:
                errors.append(f"{d}: 未知类别 {d.category}")
        return errors

    # -- 规范化序列化（更正对比与跨实现一致性都靠它）--------------------------

    def canonical_customer_day(self, customer_id: str, day: date) -> dict:
        k = (customer_id, day)
        return {
            "customer_id": customer_id,
            "day": day.isoformat(),
            "gateway_billable_tokens": self.gateway_billable.get(k, 0),
            "limiter_tokens": self.limiter_total.get(k, 0),
            "total_diff": self.total_diff(customer_id, day),
            "category_totals": {
                c: self.category_breakdown(customer_id, day).get(c, 0)
                for c in SIX_CATEGORIES
            },
            "amount_cents": self.amount_cents(customer_id, day),
            "details": [
                {
                    "request_id": d.request_id,
                    "category": d.category,
                    "gateway_tokens": d.gateway_tokens,
                    "limiter_tokens": d.limiter_tokens,
                    "diff": d.diff,
                }
                for d in self.details_for(customer_id, day)
            ],
        }

    def canonical(self) -> dict:
        return {
            "customer_days": [
                self.canonical_customer_day(cid, day)
                for cid, day in self.customer_day_keys()
            ],
            "data_quality_issues": [
                {
                    "customer_id": i.customer_id,
                    "request_id": i.request_id,
                    "kind": i.kind,
                    "detail": i.detail,
                }
                for i in self.issues
            ],
            "bill_mismatches": [
                {
                    "customer_id": m.customer_id,
                    "day": m.day.isoformat(),
                    "bill_tokens": m.bill_tokens,
                    "computed_gateway_tokens": m.computed_gateway_tokens,
                    "bill_amount_cents": m.bill_amount_cents,
                    "computed_amount_cents": m.computed_amount_cents,
                }
                for m in self.bill_mismatches
            ],
        }


class ReportVersionStore:
    """日报版本与更正管理。

    事件最多迟到 6 小时：客户日在 watermark 越过次日 06:00 前可反复重算。
    每次 publish 生成一个新版本；与上一版规范化结果不同则 changed=True 并
    记录更正前后的变化，相同则只涨版本号（幂等重发）。
    """

    def __init__(self) -> None:
        self._versions: Dict[Tuple[str, date], List[dict]] = {}
        self._lock = threading.RLock()

    def publish(
        self, report: ReconciliationReport, customer_id: str, day: date
    ) -> Correction:
        with self._lock:
            snapshot = report.canonical_customer_day(customer_id, day)
            history = self._versions.setdefault((customer_id, day), [])
            version = len(history) + 1
            before = history[-1] if history else None
            changed = before != snapshot
            history.append(snapshot)
            return Correction(customer_id, day, version, changed, before, snapshot)

    def latest(self, customer_id: str, day: date) -> Optional[dict]:
        with self._lock:
            h = self._versions.get((customer_id, day))
            return h[-1] if h else None

    def corrections(self, customer_id: Optional[str] = None) -> List[Correction]:
        with self._lock:
            out: List[Correction] = []
            for (cid, day), history in self._versions.items():
                if customer_id is not None and cid != customer_id:
                    continue
                prev = None
                for idx, snap in enumerate(history, start=1):
                    out.append(
                        Correction(cid, day, idx, snap != prev, prev, snap)
                    )
                    prev = snap
            out.sort(key=lambda c: (c.customer_id, c.day, c.version))
            return out


# ---------------------------------------------------------------------------
# 便捷函数：一把算完（纯函数，等价于空引擎摄入全部事件后 build_report）
# ---------------------------------------------------------------------------


def reconcile(
    gateway_events: Sequence[GatewayEvent],
    limiter_events: Sequence[LimiterEvent],
    prices: Sequence[Price] = (),
    bills: Sequence[BillLine] = (),
) -> ReconciliationReport:
    r = Reconciler()
    for ev in gateway_events:
        r.add_gateway(ev)
    for ev in limiter_events:
        r.add_limiter(ev)
    for p in prices:
        r.set_price(p)
    for b in bills:
        r.add_bill(b)
    return r.build_report()
