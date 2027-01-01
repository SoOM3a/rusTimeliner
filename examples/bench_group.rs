//! cargo run --release --example bench_group -- file.csv <column index>
use std::sync::mpsc::channel;
use std::time::Instant;
use timeline_explorer_rs::engine::*;
fn main() {
    let a: Vec<String> = std::env::args().collect();
    let mut e = Engine::open(std::path::Path::new(&a[1]), &Settings::default(), &|_| {}).unwrap();
    let col: usize = a[2].parse().unwrap();
    let mut s = ViewSpec { col_filters: vec![ColFilter::None; e.columns.len()], ..Default::default() };
    s.group = vec![col];
    for run in 1..=2 {
        let t = Instant::now();
        if let Prepared::Job(job) = e.begin_view(&s).unwrap() {
            let id = job.id;
            let (tx, rx) = channel();
            std::thread::spawn(move || { let r = job.execute(|b| { let _ = tx.send(b); }); if let Err(e) = r { eprintln!("ERR {e}"); } });
            for b in rx {
                let i = e.install_view(id, b).unwrap().unwrap();
                let r = e.fetch(0, 30, &[]).unwrap();
                println!("group by col {col} run {run}: {:?} -> {} groups, first page {} rows", t.elapsed(), i.visible, r.len());
            }
        }
    }
}
