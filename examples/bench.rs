//! cargo run --release --example bench -- file.csv
use std::time::Instant;
use timeline_explorer_rs::engine::*;
fn rss_mb() -> u64 {
    std::fs::read_to_string("/proc/self/status").ok().and_then(|s| s.lines().find(|l| l.starts_with("VmHWM")).and_then(|l| l.split_whitespace().nth(1)?.parse::<u64>().ok())).unwrap_or(0) / 1024
}
fn main() {
    let p = std::path::PathBuf::from(std::env::args().nth(1).unwrap());
    let t = Instant::now();
    let mut e = Engine::open(&p, &Settings::default(), &|s| eprintln!("  {s}")).unwrap();
    println!("open+import: {:?}  rows={}  peakRSS={}MB", t.elapsed(), e.total, rss_mb());
    let t = Instant::now();
    let r = e.fetch(e.total / 2, 50, &[]).unwrap();
    println!("fetch middle (identity): {:?} first={:?}", t.elapsed(), r[0].cells.get(0));
    let mut spec = ViewSpec { col_filters: vec![ColFilter::None; e.columns.len()], ..Default::default() };
    spec.col_filters[2] = "=DC01".into();
    spec.col_filters[3] = "svc".into();
    let t = Instant::now();
    let n = e.set_view(&spec).unwrap().visible;
    println!("filter host=DC01 user~svc: {:?} -> {n} rows  peakRSS={}MB", t.elapsed(), rss_mb());
    let t = Instant::now();
    let r = e.fetch(n / 2, 50, &[]).unwrap();
    println!("fetch deep page: {:?} ({} rows)", t.elapsed(), r.len());
    spec.sort = vec![(5, true)];
    let t = Instant::now();
    let n = e.set_view(&spec).unwrap().visible;
    println!("+ sort Bytes desc: {:?} -> {n} rows peakRSS={}MB", t.elapsed(), rss_mb());
    let t = Instant::now();
    let r = e.fetch(n / 2, 50, &[]).unwrap();
    println!("fetch deep page (sorted): {:?} ({} rows)", t.elapsed(), r.len());
    spec = ViewSpec { search: "hello\" #12345".into(), col_filters: vec![ColFilter::None; e.columns.len()], ..Default::default() };
    let t = Instant::now();
    let n = e.set_view(&spec).unwrap().visible;
    println!("global search: {:?} -> {n} rows peakRSS={}MB", t.elapsed(), rss_mb());
    let spec = ViewSpec { query: "[Host] = 'DC01' AND Contains([Message], '#4999') AND [Bytes] > 1000".into(), col_filters: vec![ColFilter::None; e.columns.len()], ..Default::default() };
    let t = Instant::now();
    let n = e.set_view(&spec).unwrap().visible;
    println!("query language: {:?} -> {n} rows peakRSS={}MB", t.elapsed(), rss_mb());
    let spec = ViewSpec { group: vec![2], col_filters: vec![ColFilter::None; e.columns.len()], ..Default::default() };
    let t = Instant::now();
    let n = e.set_view(&spec).unwrap();
    println!("group by Host: {:?} -> {} lines ({} rows) peakRSS={}MB", t.elapsed(), n.visible, n.matching, rss_mb());
    let t = Instant::now();
    let h = e.fetch(0, 5, &[]).unwrap();
    let n = e.toggle_group(h[0].group.as_ref().unwrap().gpos).unwrap();
    println!("expand first group: {:?} -> {} lines", t.elapsed(), n.visible);
    let t = Instant::now();
    let r = e.fetch(5_000_000, 50, &["[Bytes] > 90000".into()]).unwrap();
    println!("deep fetch in group w/ rule: {:?} ({} rows)", t.elapsed(), r.len());
}
