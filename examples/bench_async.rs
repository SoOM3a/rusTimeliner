//! cargo run --release --example bench_async -- file.csv   (time to first rows vs. complete view; group-by)
use std::sync::mpsc::channel;
use std::time::Instant;
use timeline_explorer_rs::engine::*;

/// Run a started view/group/expand job the way the worker does; print when each stage becomes usable.
fn drive(e: &mut Engine, label: &str, p: Prepared, t: Instant) {
    match p {
        Prepared::Done(i) => println!("{label}: instant, {} lines", i.visible),
        Prepared::Job(job) => {
            let id = job.id;
            let (tx, rx) = channel();
            std::thread::spawn(move || {
                if let Err(er) = job.execute(|b| { let _ = tx.send(b); }) { eprintln!("JOB ERROR: {er:#}"); }
            });
            for b in rx {
                let i = e.install_view(id, b).unwrap().unwrap();
                let rows = e.fetch(0, 50, &[]).unwrap();
                println!("{label}: {} after {:?}  ({} lines, matching {}, first page {} rows)", if i.complete { "COMPLETE" } else { "first rows" }, t.elapsed(), i.visible, i.matching, rows.len());
            }
        }
    }
}

fn main() {
    let p = std::path::PathBuf::from(std::env::args().nth(1).unwrap());
    let mut e = Engine::open(&p, &Settings::default(), &|_| {}).unwrap();
    let n = e.columns.len();
    let base = ViewSpec { col_filters: vec![ColFilter::None; n], ..Default::default() };
    let mut s = base.clone(); s.col_filters[2] = "=DC01".into();
    let t = Instant::now(); let pr = e.begin_view(&s).unwrap(); drive(&mut e, "Host = DC01", pr, t);
    let mut s = base.clone(); s.sort = vec![(5, true)];
    let t = Instant::now(); let pr = e.begin_view(&s).unwrap(); drive(&mut e, "sort Bytes desc", pr, t);
    let mut s = base.clone(); s.query = "Contains([Message], '#4999')".into();
    let t = Instant::now(); let pr = e.begin_view(&s).unwrap(); drive(&mut e, "query Contains(Message,'#4999')", pr, t);
    for (name, col) in [("Host", 2usize), ("EventId", 1), ("User", 3)] {
        let mut s = base.clone(); s.group = vec![col];
        for run in 1..=2 {
            let t = Instant::now(); let pr = e.begin_view(&s).unwrap(); drive(&mut e, &format!("group by {name} (run {run})"), pr, t);
        }
        let t = Instant::now(); let pr = e.begin_expand(Some(0), false).unwrap(); drive(&mut e, "  expand first group", pr, t);
        let t = Instant::now(); let pr = e.begin_expand(Some(0), false).unwrap(); drive(&mut e, "  collapse it", pr, t);
    }
    let mut s = base.clone(); s.group = vec![2, 3, 1];
    let t = Instant::now(); let pr = e.begin_view(&s).unwrap(); drive(&mut e, "nested Host > User > EventId", pr, t);
    let t = Instant::now(); let pr = e.begin_expand(Some(e.fetch(0,1,&[]).unwrap()[0].group.as_ref().unwrap().gpos), false).unwrap(); drive(&mut e, "  open Host #1", pr, t);
    let t = Instant::now(); let pr = e.begin_expand(Some(e.fetch(1,1,&[]).unwrap()[0].group.as_ref().unwrap().gpos), false).unwrap(); drive(&mut e, "  open its first User", pr, t);
    let t = Instant::now(); let pr = e.begin_expand(Some(e.fetch(2,1,&[]).unwrap()[0].group.as_ref().unwrap().gpos), false).unwrap(); drive(&mut e, "  open its first EventId (leaf, rows)", pr, t);
    let t = Instant::now(); let pr = e.begin_expand(None, true).unwrap(); drive(&mut e, "  EXPAND ALL (50M rows)", pr, t);
    let t = Instant::now(); let pr = e.begin_expand(None, false).unwrap(); drive(&mut e, "  collapse all", pr, t);
    let mut s = base.clone(); s.group = vec![2]; s.col_filters[3] = "svc".into();
    let t = Instant::now(); let pr = e.begin_view(&s).unwrap(); drive(&mut e, "group by Host + filter User~svc", pr, t);
}
