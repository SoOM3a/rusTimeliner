//! cargo run --release --example gen_csv -- out.csv 50000000
use std::io::{BufWriter, Write};
fn main() {
    let a: Vec<String> = std::env::args().collect();
    let out = &a[1];
    let n: u64 = a[2].parse().unwrap();
    let mut w = BufWriter::new(std::fs::File::create(out).unwrap());
    writeln!(w, "Timestamp,EventId,Host,User,Message,Bytes").unwrap();
    let hosts = ["DC01", "WS-1042", "SRV-SQL", "WS-0007", "FS02"];
    let users = ["alice", "bob", "SYSTEM", "svc_backup", "carol"];
    let mut s: u64 = 88172645463325252;
    for i in 0..n {
        s ^= s << 13; s ^= s >> 7; s ^= s << 17;
        let t = 1_700_000_000 + i * 2;
        let (d, h, m, sec) = (t / 86400, (t / 3600) % 24, (t / 60) % 60, t % 60);
        // crude day -> date (good enough for synthetic data)
        let (y, mo, da) = (2023 + (d - 19675) / 365, ((d - 19675) % 365) / 31 + 1, ((d - 19675) % 31) + 1);
        writeln!(w, "{y:04}-{mo:02}-{da:02} {h:02}:{m:02}:{sec:02},{},{},{},\"Event {} said, \"\"hello\"\" #{}\",{}",
            4600 + s % 40, hosts[(s >> 8) as usize % 5], users[(s >> 16) as usize % 5], s % 1000, i, s % 100000).unwrap();
    }
}
