//! 吞吐基准：合成全天规模的事件流，测引擎摄入吞吐与内存。
//!
//! 用法：reconcile-bench [事件总数(默认 2_000_000)] [客户数(默认 200_000)]
//!                     [parallel|serial(默认 parallel)] [分片数(默认 4)]
//!
//! parallel：每个分片一个 OS 线程、无锁独立累积，最后确定性 merge —— 对应
//! 生产架构"按客户分片、每分片单工作线程"。分片客户集合不相交，故并行结果与
//! 串行、线程数均无关。serial：单线程顺序喂所有分片，作单核对照。
//!
//! 合成流量覆盖极端情形：重复投递、千次重试、全 429、5xx 后成功、取消、
//! 跨零点、零词元、结束早于开始、单侧无对应。

use reconcile_engine::{
    gateway_billable, shard_index, GatewayEvent, LimiterEvent, Reconciler, ReqKey,
};
use std::sync::Arc;
use std::time::Instant;

/// 确定性 LCG（MMIX 常数），保证基准可复现。
#[derive(Clone)]
struct Rng(u64);
impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

/// 单个分片的工作负载。budget 为该分片负责的事件配额；只生成本分片客户。
fn run_shard(
    shard: usize,
    n_shards: usize,
    mut budget: u64,
    n_customers: u64,
    seed: u64,
) -> (Reconciler, u64) {
    let mut eng = Reconciler::new();
    let mut rng = Rng(seed ^ ((shard as u64) << 32).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let mut dup_rng = Rng(seed ^ 0xABCD ^ (shard as u64));
    let mut emitted: u64 = 0;
    let mut request_seq: u64 = (shard as u64) << 40;

    while emitted < budget {
        // 只在属于本分片的客户里取号。
        let mut customer = rng.below(n_customers.max(1));
        while shard_index(&customer.to_string(), n_shards) != shard {
            customer = rng.below(n_customers.max(1));
        }
        let request = request_seq;
        request_seq += 1;
        let req = ReqKey { customer, request };

        let cross_midnight = rng.below(100) == 0;
        let t_base = if cross_midnight {
            let midnight = 1_830_000_000_000i64;
            midnight - 500 + (rng.below(200) as i64)
        } else {
            1_830_000_000_000 + rng.below(80_000_000) as i64
        };

        let roll = rng.below(100);
        let (statuses, n_attempts): (Vec<i32>, usize) = if roll < 70 {
            (vec![200], 1)
        } else if roll < 78 {
            (vec![500, 200], 2)
        } else if roll < 85 {
            (vec![429], 1)
        } else if roll < 92 {
            (vec![499], 1)
        } else if roll < 97 {
            let n = 2 + rng.below(999) as usize;
            (vec![500; n - 1].into_iter().chain([200]).collect(), n)
        } else {
            let n = 1 + rng.below(4) as usize;
            (vec![429; n], n)
        };

        let input = rng.below(500) as i64;
        let declared = 100 + rng.below(900) as i64;

        for a in 0..n_attempts {
            if emitted >= budget {
                break;
            }
            let t = t_base + (a as i64) * 60;
            eng.add_limiter(req, LimiterEvent { ms_deduct: t, tokens: input + declared });
            emitted += 1;
        }

        for (a, status) in statuses.iter().enumerate() {
            if emitted >= budget {
                break;
            }
            let t0 = t_base + (a as i64) * 60;
            let bad_ts = rng.below(2000) == 0;
            let t1 = if bad_ts { t0 - 5 } else { t0 + 10 + rng.below(50) as i64 };
            let out = if *status == 200 {
                rng.below(declared.max(1) as u64) as i64
            } else {
                0
            };
            let emitted_out = if *status == 499 {
                rng.below(declared.max(1) as u64) as i64
            } else {
                out
            };
            let ev = GatewayEvent {
                ms_start: t0,
                ms_end: t1,
                input_tokens: input,
                output_tokens: out,
                emitted_out,
                status: *status,
            };
            eng.add_gateway(req, ev);
            emitted += 1;

            if dup_rng.below(200) == 0 {
                let copies = 1 + dup_rng.below(8);
                for _ in 0..copies {
                    eng.add_gateway(req, ev);
                    emitted += 1;
                    if emitted >= budget {
                        break;
                    }
                }
            }
        }

        if rng.below(500) == 0 && emitted < budget {
            let ghost = ReqKey { customer, request: request_seq };
            request_seq += 1;
            if rng.below(2) == 0 {
                eng.add_limiter(
                    ghost,
                    LimiterEvent { ms_deduct: t_base, tokens: rng.below(1000) as i64 },
                );
            } else {
                eng.add_gateway(
                    ghost,
                    GatewayEvent {
                        ms_start: t_base,
                        ms_end: t_base + 3,
                        input_tokens: 0,
                        output_tokens: 0,
                        emitted_out: 0,
                        status: 200,
                    },
                );
            }
            emitted += 1;
        }
    }
    (eng, emitted)
}

fn main() {
    let n_events: u64 = std::env::args().nth(1).and_then(|s| s.parse().ok()).unwrap_or(2_000_000);
    let n_customers: u64 = std::env::args().nth(2).and_then(|s| s.parse().ok()).unwrap_or(200_000);
    let mode = std::env::args().nth(3).unwrap_or_else(|| "parallel".to_string());
    let n_shards: usize = std::env::args().nth(4).and_then(|s| s.parse().ok()).unwrap_or(4);
    let seed = 0x9E37_79B9_7F4A_7C15u64;

    let start = Instant::now();
    let per_shard = n_events / n_shards as u64;

    let engines: Vec<Reconciler> = if mode == "serial" {
        let mut out = Vec::with_capacity(n_shards);
        let mut total = 0u64;
        for shard in 0..n_shards {
            let (eng, n) = run_shard(shard, n_shards, per_shard, n_customers, seed);
            out.push(eng);
            total += n;
        }
        eprintln!("模式: serial（{n_shards} 分片单线程），生成事件 {total}");
        out
    } else {
        let n_customers = Arc::new(n_customers);
        let mut handles = Vec::with_capacity(n_shards);
        for shard in 0..n_shards {
            let nc = *n_customers;
            handles.push(std::thread::spawn(move || {
                run_shard(shard, n_shards, per_shard, nc, seed)
            }));
        }
        let mut out = Vec::with_capacity(n_shards);
        let mut total = 0u64;
        for h in handles {
            let (eng, n) = h.join().unwrap();
            out.push(eng);
            total += n;
        }
        eprintln!("模式: parallel（{n_shards} 分片各一线程），生成事件 {total}");
        out
    };
    let ingest_elapsed = start.elapsed();

    let merge_start = Instant::now();
    let mut merged = Reconciler::new();
    for eng in engines {
        merged.merge(eng);
    }
    let merge_elapsed = merge_start.elapsed();

    let report_start = Instant::now();
    let report = merged.build_report();
    let report_elapsed = report_start.elapsed();
    report.verify_invariants().expect("invariants must hold");

    let (gw_total, lim_total) = report
        .customer_day
        .values()
        .fold((0i64, 0i64), |(g, l), c| (g + c.gw_billable, l + c.limiter));
    let cat_sum: i64 = report.category_totals.values().flat_map(|a| a.iter()).sum();
    let total_diff = lim_total - gw_total;
    assert_eq!(cat_sum, total_diff, "六类之和必须等于总差额");

    let secs = ingest_elapsed.as_secs_f64();
    let emitted = per_shard * n_shards as u64;
    eprintln!("摄入+生成耗时        : {ingest_elapsed:?}");
    eprintln!("聚合摄入吞吐         : {:.0} 事件/秒", emitted as f64 / secs);
    eprintln!("分片合并耗时         : {merge_elapsed:?}");
    eprintln!("出报告耗时           : {report_elapsed:?}");
    eprintln!("客户日数             : {}", report.customer_day.len());
    eprintln!("归因明细条数         : {}", report.details.len());
    eprintln!("数据质量问题         : {}", report.issues.len());
    eprintln!("网关计费词元合计     : {gw_total}");
    eprintln!("限流扣减词元合计     : {lim_total}");
    eprintln!("总差额（=六类之和）  : {total_diff}");
    std::hint::black_box(gateway_billable(&GatewayEvent {
        ms_start: 0,
        ms_end: 1,
        input_tokens: 1,
        output_tokens: 1,
        emitted_out: 1,
        status: 200,
    }));
}
