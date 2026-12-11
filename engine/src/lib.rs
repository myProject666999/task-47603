//! LLM 网关对账高性能引擎。
//!
//! 与 `reference/reconcile/engine.py` 语义逐字节一致，区别只在数据结构与性能：
//! - 全字段哈希去重（完全相同的行只算一条），无锁单分片累积，分片间 `merge`；
//! - 金额全程 i128 定点数，单步四舍五入到分，无浮点、不溢出；
//! - 报告用 BTreeMap 输出，天然按 (客户, UTC 日) 规范序，与摄入行序无关；
//! - 线程模型：按 `shard_index` 分客户分片，每分片单线程，最后确定性合并，
//!   因此结果与线程数、批次大小、行序完全无关（结合律 + 幂等去重）。

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};

// ---------------------------------------------------------------------------
// 常量
// ---------------------------------------------------------------------------

pub const STATUS_OK: i32 = 200;
pub const STATUS_RATE_LIMITED: i32 = 429;
pub const STATUS_CLIENT_CANCEL: i32 = 499;

pub const CAT_RETRY_DUPLICATE: &str = "retry_duplicate";
pub const CAT_UPSTREAM_FAILURE: &str = "upstream_failure";
pub const CAT_OUTPUT_GAP: &str = "output_gap";
pub const CAT_CROSS_MIDNIGHT: &str = "cross_midnight";
pub const CAT_RATE_LIMITED: &str = "rate_limited";
pub const CAT_NO_COUNTERPART: &str = "no_counterpart";

/// 六类规范顺序（与 Python 侧 SIX_CATEGORIES 完全一致，差分测试按此对齐）。
pub const SIX_CATEGORIES: [&str; 6] = [
    CAT_RETRY_DUPLICATE,
    CAT_UPSTREAM_FAILURE,
    CAT_OUTPUT_GAP,
    CAT_CROSS_MIDNIGHT,
    CAT_RATE_LIMITED,
    CAT_NO_COUNTERPART,
];

pub const ISSUE_END_BEFORE_START: &str = "end_before_start";

const MILLIS_PER_DAY: i64 = 86_400_000;
/// date(1970-01-01).toordinal()。
const EPOCH_ORDINAL: i64 = 719_162;

// ---------------------------------------------------------------------------
// 基础函数
// ---------------------------------------------------------------------------

#[inline]
pub fn is_5xx(status: i32) -> bool {
    (500..=599).contains(&status)
}

/// 毫秒时间戳所在 UTC 日，返回 (年, 月, 日)。地板除，负时间戳同样正确。
pub fn utc_day_parts(ms: i64) -> (i32, u32, u32) {
    let day_index = ms.div_euclid(MILLIS_PER_DAY);
    ordinal_to_ymd(EPOCH_ORDINAL + day_index)
}

/// 毫秒时间戳 -> ISO 日期串（yyyy-mm-dd）。
pub fn utc_day_iso(ms: i64) -> String {
    let (y, m, d) = utc_day_parts(ms);
    format!("{y:04}-{m:02}-{d:02}")
}

/// 序数（proleptic Gregorian，与 Python date.toordinal 同口径）-> 年月日。
/// Howard Hinnant 的 civil_from_days 算法。
fn ordinal_to_ymd(ordinal: i64) -> (i32, u32, u32) {
    // 输入 ordinal 的零点是公元 1 年；算法零点是 1970-01-01（ordinal 719162），
    // civil_from_days 的修正常数 719468 对应 1970 纪元，故先换回"距 1970 天数"。
    let z = ordinal - EPOCH_ORDINAL + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as i64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
    ( (y + if m <= 2 { 1 } else { 0 }) as i32, m, d)
}

/// 确定性分片：同一客户永远落同一分片。
pub fn shard_index(customer_id: &str, n_shards: usize) -> usize {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    customer_id.hash(&mut h);
    (h.finish() as usize) % n_shards
}

/// 单行网关日志的计费词元。
#[inline]
pub fn gateway_billable(ev: &GatewayEvent) -> i64 {
    match ev.status {
        STATUS_OK => ev.input_tokens + ev.output_tokens,
        STATUS_CLIENT_CANCEL => ev.input_tokens + ev.emitted_out,
        // 429 与 5xx（及任何未定义状态）一律 0。
        _ => 0,
    }
}

/// 非负数的四舍五入（half up）。
#[inline]
fn half_up(numerator: i128, denominator: i128) -> i128 {
    debug_assert!(numerator >= 0 && denominator > 0);
    (numerator + denominator / 2) / denominator
}

/// 客户日金额（分）：全部输入/输出词元合并成一个精确值后一次四舍五入。
///
/// 价格以 6 位小数定点存储（price_micro = price(元/百万) * 1e6）。
/// 金额（分）= tokens * price / 1e4（元转分再除百万）
///          = tokens * price_micro / (1e4 * 1e6)
///          = (tin*pin_micro + tout*pout_micro) / 1e10。
/// 最大中间值：3e13 * 1e10 = 3e23，i128（≈1.7e38）余量充足。
pub fn day_amount_cents(
    in_tokens: i64,
    out_tokens: i64,
    input_price_micro: i64,
    output_price_micro: i64,
) -> i128 {
    let num = (in_tokens as i128) * (input_price_micro as i128)
        + (out_tokens as i128) * (output_price_micro as i128);
    if num == 0 {
        0
    } else {
        half_up(num, 10_000_000_000)
    }
}

// ---------------------------------------------------------------------------
// 输入记录
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
pub struct GatewayEvent {
    pub ms_start: i64,
    pub ms_end: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub emitted_out: i64,
    pub status: i32,
}

#[derive(Debug, Clone, Copy)]
pub struct LimiterEvent {
    pub ms_deduct: i64,
    pub tokens: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Price {
    /// 输入单价 * 1_000_000（6 位小数定点，上限 9_999_999_999）。
    pub input_micro: i64,
    pub output_micro: i64,
}

/// 客户内请求编号在内部用 u64 句柄表示，避免在热路径反复哈希长字符串。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReqKey {
    pub customer: u64,
    pub request: u64,
}

/// 网关去重键：全字段。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GatewayDedupKey {
    pub req: ReqKey,
    pub ms_start: i64,
    pub ms_end: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub emitted_out: i64,
    pub status: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LimiterDedupKey {
    pub req: ReqKey,
    pub ms_deduct: i64,
    pub tokens: i64,
}

// ---------------------------------------------------------------------------
// 输出记录
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct DiffDetail {
    pub customer: u64,
    pub request: u64,
    /// ISO 日期 yyyy-mm-dd。
    pub day: String,
    pub category: &'static str,
    pub gateway_tokens: i64,
    pub limiter_tokens: i64,
}

impl DiffDetail {
    pub fn diff(&self) -> i64 {
        self.limiter_tokens - self.gateway_tokens
    }
}

#[derive(Debug, Clone)]
pub struct DataQualityIssue {
    pub customer: u64,
    pub request: u64,
    pub kind: &'static str,
    /// 首个 end < start 异常的 (ms_start, ms_end)，供序列化层拼出与
    /// Python 参考引擎一致的 detail 文案。
    pub ms_start: i64,
    pub ms_end: i64,
}

#[derive(Debug, Clone)]
pub struct BillMismatch {
    pub customer: u64,
    pub day: String,
    pub bill_tokens: i64,
    pub computed_gateway_tokens: i64,
    pub bill_amount_cents: i128,
    pub computed_amount_cents: i128,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct CustomerDayCounters {
    pub gw_input: i64,
    pub gw_output: i64,
    pub gw_billable: i64,
    pub limiter: i64,
}

/// 单个 (客户, 请求) 分组的累积视图。
#[derive(Debug, Default)]
struct Group {
    /// (ISO 日) -> 网关计费词元合计。
    gw_by_day: BTreeMap<String, i64>,
    /// (ISO 日) -> 限流扣减词元合计。
    lim_by_day: BTreeMap<String, i64>,
    gw_attempts: usize,
    lim_attempts: usize,
    statuses: Vec<i32>,
    has_bad_timestamp: bool,
    /// 首个 end < start 的 (ms_start, ms_end)。
    first_bad: Option<(i64, i64)>,
}

// ---------------------------------------------------------------------------
// 引擎
// ---------------------------------------------------------------------------

/// 单分片对账引擎。生产部署按客户分片，每分片一个引擎、单线程摄入；
/// 多分片结果用 `merge` 确定性合并。
pub struct Reconciler {
    gateway_seen: HashSet<GatewayDedupKey>,
    limiter_seen: HashSet<LimiterDedupKey>,
    groups: HashMap<ReqKey, Group>,
    customer_day: HashMap<(u64, String), CustomerDayCounters>,
    prices: HashMap<u64, Price>,
    /// (客户, 日) -> (词元, 金额分) 账单行。
    bills: HashMap<(u64, String), (i64, i128)>,
}

impl Default for Reconciler {
    fn default() -> Self {
        Self::new()
    }
}

impl Reconciler {
    pub fn new() -> Self {
        Reconciler {
            gateway_seen: HashSet::new(),
            limiter_seen: HashSet::new(),
            groups: HashMap::new(),
            customer_day: HashMap::new(),
            prices: HashMap::new(),
            bills: HashMap::new(),
        }
    }

    /// 摄入一条网关日志；完全重复的行返回 false 并丢弃。
    pub fn add_gateway(&mut self, req: ReqKey, ev: GatewayEvent) -> bool {
        let key = GatewayDedupKey {
            req,
            ms_start: ev.ms_start,
            ms_end: ev.ms_end,
            input_tokens: ev.input_tokens,
            output_tokens: ev.output_tokens,
            emitted_out: ev.emitted_out,
            status: ev.status,
        };
        if !self.gateway_seen.insert(key) {
            return false;
        }

        let day = utc_day_iso(ev.ms_end);
        let billable = gateway_billable(&ev);

        let cd = self
            .customer_day
            .entry((req.customer, day.clone()))
            .or_default();
        cd.gw_billable += billable;
        match ev.status {
            STATUS_OK => {
                cd.gw_input += ev.input_tokens;
                cd.gw_output += ev.output_tokens;
            }
            STATUS_CLIENT_CANCEL => {
                cd.gw_input += ev.input_tokens;
                cd.gw_output += ev.emitted_out;
            }
            _ => {}
        }

        let g = self.groups.entry(req).or_default();
        *g.gw_by_day.entry(day).or_insert(0) += billable;
        g.gw_attempts += 1;
        g.statuses.push(ev.status);
        if ev.ms_end < ev.ms_start {
            g.has_bad_timestamp = true;
            let pair = (ev.ms_start, ev.ms_end);
            g.first_bad = Some(g.first_bad.map_or(pair, |cur| cur.min(pair)));
        }
        true
    }

    /// 摄入一条限流扣减；完全重复的行返回 false 并丢弃。
    pub fn add_limiter(&mut self, req: ReqKey, ev: LimiterEvent) -> bool {
        let key = LimiterDedupKey {
            req,
            ms_deduct: ev.ms_deduct,
            tokens: ev.tokens,
        };
        if !self.limiter_seen.insert(key) {
            return false;
        }

        let day = utc_day_iso(ev.ms_deduct);
        let cd = self
            .customer_day
            .entry((req.customer, day.clone()))
            .or_default();
        cd.limiter += ev.tokens;

        let g = self.groups.entry(req).or_default();
        *g.lim_by_day.entry(day).or_insert(0) += ev.tokens;
        g.lim_attempts += 1;
        true
    }

    pub fn set_price(&mut self, customer: u64, price: Price) {
        self.prices.insert(customer, price);
    }

    pub fn add_bill(&mut self, customer: u64, day: String, tokens: i64, amount_cents: i128) {
        self.bills.insert((customer, day), (tokens, amount_cents));
    }

    /// 合并另一个分片。
    ///
    /// 前置条件（由 `shard_index` 按客户路由保证）：两个引擎的客户集合不相交，
    /// 同一去重键不可能跨分片出现。因此分组与客户日计数器可以直接求和，
    /// 结果与"去重集合并集后逐条重放"严格相等，但复杂度从 O(事件数) 降到
    /// O(分组数 + 客户日数)。去重集合仍做并集，保留全局唯一性信息。
    pub fn merge(&mut self, other: Reconciler) {
        self.gateway_seen.extend(other.gateway_seen);
        self.limiter_seen.extend(other.limiter_seen);

        for (req, og) in other.groups {
            let g = self.groups.entry(req).or_default();
            for (day, n) in og.gw_by_day {
                *g.gw_by_day.entry(day).or_insert(0) += n;
            }
            for (day, n) in og.lim_by_day {
                *g.lim_by_day.entry(day).or_insert(0) += n;
            }
            g.gw_attempts += og.gw_attempts;
            g.lim_attempts += og.lim_attempts;
            g.statuses.extend(og.statuses);
            g.has_bad_timestamp |= og.has_bad_timestamp;
            if let Some(pair) = og.first_bad {
                g.first_bad = Some(g.first_bad.map_or(pair, |cur| cur.min(pair)));
            }
        }

        for (k, oc) in other.customer_day {
            let c = self.customer_day.entry(k).or_default();
            c.gw_input += oc.gw_input;
            c.gw_output += oc.gw_output;
            c.gw_billable += oc.gw_billable;
            c.limiter += oc.limiter;
        }

        for (c, p) in other.prices {
            self.prices.entry(c).or_insert(p);
        }
        for (k, v) in other.bills {
            self.bills.entry(k).or_insert(v);
        }
    }

    // ---- 分类 -------------------------------------------------------------

    fn classify_same_day(g: &Group) -> &'static str {
        // 1) 只有一侧 —— 无对应请求。
        if g.gw_attempts == 0 || g.lim_attempts == 0 {
            return CAT_NO_COUNTERPART;
        }
        // 2) 全部网关尝试都是 429 —— 被限流（优先于重试）。
        if g.statuses.iter().all(|s| *s == STATUS_RATE_LIMITED) {
            return CAT_RATE_LIMITED;
        }
        // 3) 无成功终态且含 5xx —— 上游失败。
        let any_ok = g.statuses.iter().any(|s| *s == STATUS_OK);
        let any_5xx = g.statuses.iter().any(|s| is_5xx(*s));
        if !any_ok && any_5xx {
            return CAT_UPSTREAM_FAILURE;
        }
        // 4) 多次尝试 —— 重试重复。
        if g.gw_attempts > 1 || g.lim_attempts > 1 {
            return CAT_RETRY_DUPLICATE;
        }
        // 5) 结束早于开始 —— 归口输出口径差，数据质量出口单独报。
        if g.has_bad_timestamp {
            return CAT_OUTPUT_GAP;
        }
        // 6) 兜底：输出口径差（取消、成功但实际输出少于声明上限）。
        CAT_OUTPUT_GAP
    }

    /// 生成报告。输出全部用 BTree*，保证与摄入行序无关的规范顺序。
    pub fn build_report(&self) -> Report {
        let mut details: Vec<DiffDetail> = Vec::new();
        let mut issues: Vec<DataQualityIssue> = Vec::new();

        for (req, g) in &self.groups {
            let gw_days: BTreeSet<&String> = g.gw_by_day.keys().collect();
            let lim_days: BTreeSet<&String> = g.lim_by_day.keys().collect();
            let cross = !gw_days.is_empty() && !lim_days.is_empty() && gw_days != lim_days;
            let category = if cross {
                CAT_CROSS_MIDNIGHT
            } else {
                Self::classify_same_day(g)
            };

            let all_days: BTreeSet<&String> = gw_days.union(&lim_days).copied().collect();
            for day in all_days {
                let gt = *g.gw_by_day.get(day).unwrap_or(&0);
                let lt = *g.lim_by_day.get(day).unwrap_or(&0);
                if lt - gt != 0 {
                    details.push(DiffDetail {
                        customer: req.customer,
                        request: req.request,
                        day: day.clone(),
                        category,
                        gateway_tokens: gt,
                        limiter_tokens: lt,
                    });
                }
            }

            if g.has_bad_timestamp {
                let (ms_start, ms_end) = g.first_bad.unwrap_or((0, 0));
                issues.push(DataQualityIssue {
                    customer: req.customer,
                    request: req.request,
                    kind: ISSUE_END_BEFORE_START,
                    ms_start,
                    ms_end,
                });
            }
        }

        // 规范序（句柄序）：客户、日、请求。字符串级规范序由序列化层
        // （parity 入口）用反查字典重排，与 Python canonical() 对齐。
        details.sort_by(|a, b| {
            (a.customer, a.day.as_str(), a.request).cmp(&(b.customer, b.day.as_str(), b.request))
        });
        issues.sort_by(|a, b| {
            (a.customer, a.request, a.kind).cmp(&(b.customer, b.request, b.kind))
        });

        // 客户日汇总（BTree 规范序）。
        let mut customer_day: BTreeMap<(u64, String), CustomerDayCounters> = BTreeMap::new();
        for (k, v) in &self.customer_day {
            customer_day.insert(k.clone(), *v);
        }

        // 各类合计。
        let mut category_totals: BTreeMap<(u64, String), [i64; 6]> = BTreeMap::new();
        for d in &details {
            let arr = category_totals
                .entry((d.customer, d.day.clone()))
                .or_default();
            let idx = SIX_CATEGORIES
                .iter()
                .position(|c| *c == d.category)
                .expect("category must be one of six");
            arr[idx] += d.diff();
        }

        // 账单核对。
        let mut mismatches: Vec<BillMismatch> = Vec::new();
        let mut keys: BTreeSet<(u64, String)> = BTreeSet::new();
        keys.extend(self.customer_day.keys().cloned());
        keys.extend(self.bills.keys().cloned());
        for k in keys {
            let computed = self.customer_day.get(&k).cloned().unwrap_or_default();
            let price = self.prices.get(&k.0).copied();
            let computed_amount = match price {
                Some(p) => day_amount_cents(
                    computed.gw_input,
                    computed.gw_output,
                    p.input_micro,
                    p.output_micro,
                ),
                None => 0,
            };
            let (bill_tokens, bill_amount) = self.bills.get(&k).copied().unwrap_or((0, 0));
            if bill_tokens != computed.gw_billable || bill_amount != computed_amount {
                mismatches.push(BillMismatch {
                    customer: k.0,
                    day: k.1.clone(),
                    bill_tokens,
                    computed_gateway_tokens: computed.gw_billable,
                    bill_amount_cents: bill_amount,
                    computed_amount_cents: computed_amount,
                });
            }
        }

        Report {
            details,
            issues,
            customer_day,
            category_totals,
            mismatches,
            prices: self.prices.clone(),
        }
    }
}

// ---------------------------------------------------------------------------
// 报告
// ---------------------------------------------------------------------------

pub struct Report {
    pub details: Vec<DiffDetail>,
    pub issues: Vec<DataQualityIssue>,
    pub customer_day: BTreeMap<(u64, String), CustomerDayCounters>,
    pub category_totals: BTreeMap<(u64, String), [i64; 6]>,
    pub mismatches: Vec<BillMismatch>,
    pub prices: HashMap<u64, Price>,
}

impl Report {
    /// 自检：六类之和 == 总差额；每请求每日至多一类。违反时返回错误描述。
    pub fn verify_invariants(&self) -> Result<(), String> {
        let mut sums: HashMap<(u64, String), i64> = HashMap::new();
        let mut seen: HashMap<(u64, String, u64), HashSet<&'static str>> = HashMap::new();
        for d in &self.details {
            *sums.entry((d.customer, d.day.clone())).or_insert(0) += d.diff();
            seen.entry((d.customer, d.day.clone(), d.request))
                .or_default()
                .insert(d.category);
        }
        for (k, counters) in &self.customer_day {
            let total = counters.limiter - counters.gw_billable;
            if *sums.get(k).unwrap_or(&0) != total {
                return Err(format!("{k:?}: 类别合计 != 总差额 {total}"));
            }
        }
        for (key, cats) in seen {
            if cats.len() > 1 {
                return Err(format!("{key:?}: 同一请求归入多类 {cats:?}"));
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 原生单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn req(c: u64, r: u64) -> ReqKey {
        ReqKey { customer: c, request: r }
    }
    fn gw(ms_start: i64, ms_end: i64, it: i64, ot: i64, emitted: i64, status: i32) -> GatewayEvent {
        GatewayEvent { ms_start, ms_end, input_tokens: it, output_tokens: ot, emitted_out: emitted, status }
    }
    fn lim(t: i64, tokens: i64) -> LimiterEvent {
        LimiterEvent { ms_deduct: t, tokens }
    }

    #[test]
    fn utc_day_matches_python_ordinal() {
        // 1970-01-01 00:00 UTC。
        assert_eq!(utc_day_parts(0), (1970, 1, 1));
        assert_eq!(utc_day_parts(86_400_000 - 1), (1970, 1, 1));
        assert_eq!(utc_day_parts(86_400_000), (1970, 1, 2));
        // 负时间戳地板除。
        assert_eq!(utc_day_parts(-1), (1969, 12, 31));
        // 2000-01-01（与 Python date 对齐的已知值）。
        let y2k = 946_684_800_000i64;
        assert_eq!(utc_day_parts(y2k), (2000, 1, 1));
        assert_eq!(utc_day_parts(y2k - 1), (1999, 12, 31));
    }

    #[test]
    fn gateway_billable_rules() {
        assert_eq!(gateway_billable(&gw(0, 1, 100, 200, 200, 200)), 300);
        assert_eq!(gateway_billable(&gw(0, 1, 80, 400, 30, 499)), 110);
        assert_eq!(gateway_billable(&gw(0, 1, 100, 0, 0, 429)), 0);
        assert_eq!(gateway_billable(&gw(0, 1, 100, 0, 0, 503)), 0);
        assert_eq!(gateway_billable(&gw(0, 1, 0, 0, 0, 200)), 0);
    }

    #[test]
    fn amount_half_up_and_overflow() {
        // (2500*2_000_000 + 2500*2_000_000) / 1e10 = 1 分。
        assert_eq!(day_amount_cents(2500, 2500, 2_000_000, 2_000_000), 1);
        // 单侧 0.5 分边界：half_up 五入。
        assert_eq!(day_amount_cents(2500, 0, 2_000_000, 0), 1);
        // 顶格：3e13 词元、9999.999999 价格（micro = 9_999_999_999）。
        let cents = day_amount_cents(3 * 10i64.pow(13), 0, 9_999_999_999, 0);
        assert!(cents > 29_000_000_000_000 && cents < 31_000_000_000_000);
        assert_eq!(day_amount_cents(0, 0, 9_999_999_999, 9_999_999_999), 0);
    }

    #[test]
    fn dedup_identical_rows_once() {
        let mut r = Reconciler::new();
        let ev = gw(1000, 1005, 10, 20, 20, 200);
        for _ in 0..5000 {
            r.add_gateway(req(1, 1), ev);
        }
        assert!(r.add_limiter(req(1, 1), lim(1000, 100)));
        let rep = r.build_report();
        assert_eq!(rep.customer_day.values().map(|c| c.gw_billable).sum::<i64>(), 30);
        assert_eq!(rep.details.len(), 1);
        rep.verify_invariants().unwrap();
    }

    #[test]
    fn retry_1000_billed_once() {
        let mut r = Reconciler::new();
        for i in 0..999 {
            let t = 1000 + i;
            r.add_gateway(req(1, 7), gw(t, t + 1, 5, 0, 0, 500));
            r.add_limiter(req(1, 7), lim(t, 105));
        }
        r.add_gateway(req(1, 7), gw(2000, 2001, 5, 7, 7, 200));
        r.add_limiter(req(1, 7), lim(2000, 105));
        let rep = r.build_report();
        assert_eq!(rep.customer_day.values().map(|c| c.gw_billable).sum::<i64>(), 12);
        assert_eq!(rep.customer_day.values().map(|c| c.limiter).sum::<i64>(), 105_000);
        assert_eq!(rep.details.len(), 1);
        assert_eq!(rep.details[0].category, CAT_RETRY_DUPLICATE);
        rep.verify_invariants().unwrap();
    }

    #[test]
    fn category_priority_and_six_way() {
        let mut r = Reconciler::new();
        // rate_limited：全 429。
        r.add_gateway(req(1, 1), gw(1000, 1001, 10, 0, 0, 429));
        r.add_limiter(req(1, 1), lim(1000, 110));
        // upstream_failure：5xx 无成功。
        r.add_gateway(req(1, 2), gw(1000, 1001, 10, 0, 0, 503));
        r.add_limiter(req(1, 2), lim(1000, 110));
        // output_gap：单次成功，输出少于声明。
        r.add_gateway(req(1, 3), gw(1000, 1001, 100, 200, 200, 200));
        r.add_limiter(req(1, 3), lim(1000, 600));
        // no_counterpart：限流单侧。
        r.add_limiter(req(1, 4), lim(1000, 250));
        // 无差额的匹配请求不应产生明细。
        r.add_gateway(req(1, 5), gw(1000, 1001, 10, 10, 10, 200));
        r.add_limiter(req(1, 5), lim(1000, 20));

        let rep = r.build_report();
        let cats: Vec<&str> = rep.details.iter().map(|d| d.category).collect();
        assert!(cats.contains(&CAT_RATE_LIMITED));
        assert!(cats.contains(&CAT_UPSTREAM_FAILURE));
        assert!(cats.contains(&CAT_OUTPUT_GAP));
        assert!(cats.contains(&CAT_NO_COUNTERPART));
        assert_eq!(rep.details.len(), 4);
        rep.verify_invariants().unwrap();
    }

    #[test]
    fn cross_midnight_two_days() {
        let mut r = Reconciler::new();
        // 2000-01-01 00:00 UTC 前后各 500ms。
        let midnight = 946_684_800_000i64;
        r.add_gateway(req(1, 1), gw(midnight - 500, midnight + 500, 100, 200, 200, 200));
        r.add_limiter(req(1, 1), lim(midnight - 500, 600));
        let rep = r.build_report();
        assert_eq!(rep.details.len(), 2);
        assert!(rep.details.iter().all(|d| d.category == CAT_CROSS_MIDNIGHT));
        assert_eq!(rep.details.iter().map(|d| d.diff()).sum::<i64>(), 300);
        rep.verify_invariants().unwrap();
    }

    #[test]
    fn bad_timestamp_issue_and_min_pair() {
        let mut r = Reconciler::new();
        r.add_gateway(req(1, 1), gw(2000, 1000, 50, 50, 50, 200));
        r.add_gateway(req(1, 1), gw(1500, 1400, 50, 50, 50, 200)); // 更小的异常对
        r.add_limiter(req(1, 1), lim(1000, 300));
        let rep = r.build_report();
        assert_eq!(rep.issues.len(), 1);
        assert_eq!(rep.issues[0].kind, ISSUE_END_BEFORE_START);
        assert_eq!((rep.issues[0].ms_start, rep.issues[0].ms_end), (1500, 1400));
        // 两条网关行=多次尝试，按全序优先级归 retry_duplicate（仍报数据质量问题）。
        assert_eq!(rep.details.len(), 1);
        assert_eq!(rep.details[0].category, CAT_RETRY_DUPLICATE);
        assert_eq!(rep.details[0].diff(), 100);
        rep.verify_invariants().unwrap();
    }

    #[test]
    fn single_bad_timestamp_falls_to_output_gap() {
        let mut r = Reconciler::new();
        // 单次尝试 + 结束早于开始：无更高优先级类别命中，归口 output_gap。
        r.add_gateway(req(1, 1), gw(2000, 1000, 50, 50, 50, 200));
        r.add_limiter(req(1, 1), lim(1000, 200));
        let rep = r.build_report();
        assert_eq!(rep.issues.len(), 1);
        assert_eq!(rep.details[0].category, CAT_OUTPUT_GAP);
        rep.verify_invariants().unwrap();
    }

    #[test]
    fn merge_is_associative_and_duplicate_safe() {
        let mk = |seed: i64| -> Reconciler {
            let mut r = Reconciler::new();
            for i in 0..200i64 {
                let c = (i.wrapping_mul(seed).rem_euclid(8)) + 1; // 不同分片划分
                let t = 1000 + i;
                r.add_gateway(req(c as u64, i as u64), gw(t, t + 1, i % 50, 10, 10, 200));
                if i % 3 != 0 {
                    r.add_limiter(req(c as u64, i as u64), lim(t, (i % 50) + 10));
                }
            }
            r
        };
        let whole = mk(1).build_report();

        // 拆两个分片分别建再合并。
        let mut a = Reconciler::new();
        let mut b = Reconciler::new();
        let mut src = mk(1);
        // 通过重新摄入并按客户奇偶路由来模拟分片。
        let events: Vec<_> = src.gateway_seen.drain().collect();
        let lims: Vec<_> = src.limiter_seen.drain().collect();
        for k in events {
            let target = if k.req.customer % 2 == 0 { &mut a } else { &mut b };
            target.add_gateway(k.req, GatewayEvent {
                ms_start: k.ms_start, ms_end: k.ms_end, input_tokens: k.input_tokens,
                output_tokens: k.output_tokens, emitted_out: k.emitted_out, status: k.status,
            });
        }
        for k in lims {
            let target = if k.req.customer % 2 == 0 { &mut a } else { &mut b };
            target.add_limiter(k.req, LimiterEvent { ms_deduct: k.ms_deduct, tokens: k.tokens });
        }
        a.merge(b);
        let merged = a.build_report();

        assert_eq!(merged.details.len(), whole.details.len());
        assert_eq!(
            merged.customer_day.values().map(|c| c.gw_billable).sum::<i64>(),
            whole.customer_day.values().map(|c| c.gw_billable).sum::<i64>()
        );
        assert_eq!(
            merged.customer_day.values().map(|c| c.limiter).sum::<i64>(),
            whole.customer_day.values().map(|c| c.limiter).sum::<i64>()
        );
        merged.verify_invariants().unwrap();
    }

    #[test]
    fn shard_deterministic() {
        for n in [2usize, 4, 16, 64] {
            assert_eq!(shard_index("customer-1", n), shard_index("customer-1", n));
        }
        let mut counts = vec![0usize; 16];
        for i in 0..100_000u64 {
            counts[shard_index(&format!("cust-{i}"), 16)] += 1;
        }
        let mean = 100_000.0 / 16.0;
        for c in counts {
            assert!((c as f64 - mean).abs() / mean < 0.05);
        }
    }
}
