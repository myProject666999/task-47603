//! 差分测试入口：stdin 读 JSONL 事件/价格/账单，stdout 输出规范化 JSON，
//! 与 Python 参考引擎的 ReconciliationReport.canonical() 逐字节比对。
//!
//! 输入行（每行一个 JSON 对象，type 区分）：
//!   {"type":"gateway","customer_id":"c","request_id":"r",
//!    "ms_start":..,"ms_end":..,"input_tokens":..,"output_tokens":..,
//!    "status":..,"emitted_out":..}
//!   {"type":"limiter","customer_id":"c","request_id":"r",
//!    "ms_deduct":..,"tokens":..}
//!   {"type":"price","customer_id":"c",
//!    "input_price_micro":..,"output_price_micro":..}
//!   {"type":"bill","customer_id":"c","day":"yyyy-mm-dd",
//!    "tokens":..,"amount_cents":..}
//!
//! 为保持纯 std，这里实现一个仅覆盖上述形态的最小 JSON 解析/输出器。

use reconcile_engine::{
    day_amount_cents, GatewayEvent, LimiterEvent, Price, Reconciler, ReqKey, SIX_CATEGORIES,
};
use std::collections::HashMap;
use std::io::{self, Read};

// ---- 最小 JSON 值模型 -------------------------------------------------------

#[allow(dead_code)] // Null/Bool/Arr 为完整性保留，本输入形态不一定全部出现
#[derive(Debug, Clone)]
enum Json {
    Null,
    Bool(bool),
    Num(i64),
    Str(String),
    Arr(Vec<Json>),
    Obj(Vec<(String, Json)>),
}

impl Json {
    fn get(&self, key: &str) -> Option<&Json> {
        if let Json::Obj(fields) = self {
            fields.iter().find(|(k, _)| k == key).map(|(_, v)| v)
        } else {
            None
        }
    }
    fn as_i64(&self) -> i64 {
        match self {
            Json::Num(n) => *n,
            _ => panic!("期望整数，得到 {self:?}"),
        }
    }
    fn as_str(&self) -> &str {
        match self {
            Json::Str(s) => s,
            _ => panic!("期望字符串，得到 {self:?}"),
        }
    }
}

struct Parser<'a> {
    b: &'a [u8],
    i: usize,
}

impl<'a> Parser<'a> {
    fn new(s: &'a str) -> Self {
        Parser { b: s.as_bytes(), i: 0 }
    }
    fn skip_ws(&mut self) {
        while self.i < self.b.len() && matches!(self.b[self.i], b' ' | b'\t' | b'\n' | b'\r') {
            self.i += 1;
        }
    }
    fn parse(&mut self) -> Json {
        self.skip_ws();
        if self.i >= self.b.len() {
            return Json::Null;
        }
        match self.b[self.i] {
            b'{' => self.parse_obj(),
            b'[' => self.parse_arr(),
            b'"' => Json::Str(self.parse_str()),
            b't' | b'f' => self.parse_bool(),
            b'n' => {
                self.i += 4;
                Json::Null
            }
            b'-' | b'0'..=b'9' => self.parse_num(),
            c => panic!("意外字符 {} @ {}", c as char, self.i),
        }
    }
    fn parse_obj(&mut self) -> Json {
        self.i += 1;
        let mut fields = Vec::new();
        loop {
            self.skip_ws();
            if self.b[self.i] == b'}' {
                self.i += 1;
                return Json::Obj(fields);
            }
            let key = self.parse_str();
            self.skip_ws();
            assert_eq!(self.b[self.i], b':');
            self.i += 1;
            let val = self.parse();
            fields.push((key, val));
            self.skip_ws();
            match self.b[self.i] {
                b',' => {
                    self.i += 1;
                }
                b'}' => {
                    self.i += 1;
                    return Json::Obj(fields);
                }
                c => panic!("对象分隔符异常 {c}"),
            }
        }
    }
    fn parse_arr(&mut self) -> Json {
        self.i += 1;
        let mut items = Vec::new();
        loop {
            self.skip_ws();
            if self.b[self.i] == b']' {
                self.i += 1;
                return Json::Arr(items);
            }
            items.push(self.parse());
            self.skip_ws();
            match self.b[self.i] {
                b',' => {
                    self.i += 1;
                }
                b']' => {
                    self.i += 1;
                    return Json::Arr(items);
                }
                c => panic!("数组分隔符异常 {c}"),
            }
        }
    }
    fn parse_str(&mut self) -> String {
        assert_eq!(self.b[self.i], b'"');
        self.i += 1;
        let mut out = String::new();
        while self.b[self.i] != b'"' {
            let c = self.b[self.i];
            if c == b'\\' {
                self.i += 1;
                match self.b[self.i] {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'n' => out.push('\n'),
                    b't' => out.push('\t'),
                    b'r' => out.push('\r'),
                    b'u' => {
                        let hex = std::str::from_utf8(&self.b[self.i + 1..self.i + 5]).unwrap();
                        let cp = u32::from_str_radix(hex, 16).unwrap();
                        self.i += 4;
                        out.push(char::from_u32(cp).unwrap());
                    }
                    c => panic!("未知转义 \\{c}"),
                }
                self.i += 1;
            } else {
                // 输入为 UTF-8，按字节收集到字符串边界。
                let start = self.i;
                while self.b[self.i] != b'"' && self.b[self.i] != b'\\' {
                    self.i += 1;
                }
                out.push_str(std::str::from_utf8(&self.b[start..self.i]).unwrap());
            }
        }
        self.i += 1;
        out
    }
    fn parse_bool(&mut self) -> Json {
        if self.b[self.i] == b't' {
            self.i += 4;
            Json::Bool(true)
        } else {
            self.i += 5;
            Json::Bool(false)
        }
    }
    fn parse_num(&mut self) -> Json {
        let start = self.i;
        if self.b[self.i] == b'-' {
            self.i += 1;
        }
        while self.i < self.b.len() && self.b[self.i].is_ascii_digit() {
            self.i += 1;
        }
        let s = std::str::from_utf8(&self.b[start..self.i]).unwrap();
        Json::Num(s.parse().unwrap())
    }
}

// ---- 字符串句柄字典 ---------------------------------------------------------

struct Interner {
    map: HashMap<String, u64>,
    next: u64,
}
impl Interner {
    fn new() -> Self {
        Interner { map: HashMap::new(), next: 0 }
    }
    fn intern(&mut self, s: &str) -> u64 {
        if let Some(id) = self.map.get(s) {
            *id
        } else {
            let id = self.next;
            self.next += 1;
            self.map.insert(s.to_string(), id);
            id
        }
    }
    fn resolve(&self, id: u64) -> &str {
        self.map
            .iter()
            .find(|(_, v)| **v == id)
            .map(|(k, _)| k.as_str())
            .unwrap()
    }
}

// ---- 输出：手工 JSON 转义 ---------------------------------------------------

fn json_escape(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

fn main() {
    let mut input = String::new();
    io::stdin().read_to_string(&mut input).unwrap();

    let mut reconciler = Reconciler::new();
    let mut customers = Interner::new();
    let mut requests = Interner::new();

    for line in input.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let v = Parser::new(line).parse();
        let cid = v.get("customer_id").unwrap().as_str().to_string();
        let c = customers.intern(&cid);
        match v.get("type").unwrap().as_str() {
            "gateway" => {
                let r = requests.intern(v.get("request_id").unwrap().as_str());
                reconciler.add_gateway(
                    ReqKey { customer: c, request: r },
                    GatewayEvent {
                        ms_start: v.get("ms_start").unwrap().as_i64(),
                        ms_end: v.get("ms_end").unwrap().as_i64(),
                        input_tokens: v.get("input_tokens").unwrap().as_i64(),
                        output_tokens: v.get("output_tokens").unwrap().as_i64(),
                        emitted_out: v.get("emitted_out").unwrap().as_i64(),
                        status: v.get("status").unwrap().as_i64() as i32,
                    },
                );
            }
            "limiter" => {
                let r = requests.intern(v.get("request_id").unwrap().as_str());
                reconciler.add_limiter(
                    ReqKey { customer: c, request: r },
                    LimiterEvent {
                        ms_deduct: v.get("ms_deduct").unwrap().as_i64(),
                        tokens: v.get("tokens").unwrap().as_i64(),
                    },
                );
            }
            "price" => reconciler.set_price(
                c,
                Price {
                    input_micro: v.get("input_price_micro").unwrap().as_i64(),
                    output_micro: v.get("output_price_micro").unwrap().as_i64(),
                },
            ),
            "bill" => reconciler.add_bill(
                c,
                v.get("day").unwrap().as_str().to_string(),
                v.get("tokens").unwrap().as_i64(),
                v.get("amount_cents").unwrap().as_i64() as i128,
            ),
            t => panic!("未知 type {t}"),
        }
    }

    let report = reconciler.build_report();
    report.verify_invariants().expect("invariants");

    // 组装与 Python canonical() 同构的结构，键顺序固定。
    let mut out = String::new();
    out.push_str("{\"customer_days\":[");

    // 按 (客户字符串, 日) 排序，匹配 Python 的 (customer_id, day) 规范序。
    let mut keys: Vec<(String, String, u64)> = report
        .customer_day
        .keys()
        .map(|(c, d)| (customers.resolve(*c).to_string(), d.clone(), *c))
        .collect();
    keys.sort();

    for (idx, (cid, day, chandle)) in keys.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let counters = report.customer_day.get(&(*chandle, day.clone())).unwrap();
        let price = report.prices.get(chandle).copied();
        let amount = match price {
            Some(p) => day_amount_cents(
                counters.gw_input,
                counters.gw_output,
                p.input_micro,
                p.output_micro,
            ),
            None => 0,
        };
        let cats: [i64; 6] = report
            .category_totals
            .get(&(*chandle, day.clone()))
            .copied()
            .unwrap_or([0; 6]);

        out.push('{');
        out.push_str("\"customer_id\":");
        json_escape(cid, &mut out);
        out.push_str(",\"day\":");
        json_escape(day, &mut out);
        out.push_str(&format!(
            ",\"gateway_billable_tokens\":{},\"limiter_tokens\":{},\"total_diff\":{}",
            counters.gw_billable,
            counters.limiter,
            counters.limiter - counters.gw_billable
        ));
        out.push_str(",\"category_totals\":{");
        for (i, cat) in SIX_CATEGORIES.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            json_escape(cat, &mut out);
            out.push(':');
            out.push_str(&cats[i].to_string());
        }
        out.push_str("},\"amount_cents\":");
        out.push_str(&amount.to_string());

        // 明细。
        out.push_str(",\"details\":[");
        let mut day_details: Vec<&reconcile_engine::DiffDetail> = report
            .details
            .iter()
            .filter(|d| d.customer == *chandle && d.day == *day)
            .collect();
        day_details.sort_by(|a, b| requests.resolve(a.request).cmp(requests.resolve(b.request)));
        for (i, d) in day_details.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push('{');
            out.push_str("\"request_id\":");
            json_escape(requests.resolve(d.request), &mut out);
            out.push_str(",\"category\":");
            json_escape(d.category, &mut out);
            out.push_str(&format!(
                ",\"gateway_tokens\":{},\"limiter_tokens\":{},\"diff\":{}",
                d.gateway_tokens,
                d.limiter_tokens,
                d.diff()
            ));
            out.push('}');
        }
        out.push_str("]}");
    }
    out.push_str("],\"data_quality_issues\":[");
    // Python 侧按 (客户字符串, 请求字符串, kind) 排序，这里用反查字典重排。
    let mut issues_sorted: Vec<&reconcile_engine::DataQualityIssue> = report.issues.iter().collect();
    issues_sorted.sort_by(|a, b| {
        (
            customers.resolve(a.customer),
            requests.resolve(a.request),
            a.kind,
        )
            .cmp(&(
                customers.resolve(b.customer),
                requests.resolve(b.request),
                b.kind,
            ))
    });
    for (i, iss) in issues_sorted.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let detail = format!("ms_end={} < ms_start={}", iss.ms_end, iss.ms_start);
        out.push_str("{\"customer_id\":");
        json_escape(customers.resolve(iss.customer), &mut out);
        out.push_str(",\"request_id\":");
        json_escape(requests.resolve(iss.request), &mut out);
        out.push_str(",\"kind\":");
        json_escape(iss.kind, &mut out);
        out.push_str(",\"detail\":");
        json_escape(&detail, &mut out);
        out.push('}');
    }
    out.push_str("],\"bill_mismatches\":[");
    // Python 侧按 (客户字符串, 日字符串) 排序。
    let mut mm_sorted: Vec<&reconcile_engine::BillMismatch> = report.mismatches.iter().collect();
    mm_sorted.sort_by(|a, b| {
        (customers.resolve(a.customer), a.day.as_str())
            .cmp(&(customers.resolve(b.customer), b.day.as_str()))
    });
    for (i, m) in mm_sorted.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str("{\"customer_id\":");
        json_escape(customers.resolve(m.customer), &mut out);
        out.push_str(",\"day\":");
        json_escape(&m.day, &mut out);
        out.push_str(&format!(
            ",\"bill_tokens\":{},\"computed_gateway_tokens\":{},\
             \"bill_amount_cents\":{},\"computed_amount_cents\":{}}}",
            m.bill_tokens,
            m.computed_gateway_tokens,
            m.bill_amount_cents,
            m.computed_amount_cents
        ));
    }
    out.push_str("]}");

    println!("{out}");
}
