//! Generate a very large test CSV by replaying real sample CSVs (same header, same kind of data).
//!
//!   cargo run --release --example gen_from_sample -- <dir-or-csv>... --out big.csv --gb 100
//!
//! Pass 0 of every input is copied verbatim. Later passes are mutated so the data stays
//! realistic but is not an exact duplicate: `host` gets a `-rNN` suffix (and `evidence` follows),
//! `time_created` is shifted forward (the 1980-01-01 sentinel is kept) and numeric `meta` is offset.
//! Inputs are only read. One thread per input file; one writer thread. Memory use is small.
use std::{
    fs::File,
    io::{BufWriter, Write},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        mpsc::sync_channel,
        Arc,
    },
    time::Instant,
};

const BLOCK: usize = 4 << 20;
const TIME: usize = 0;
const HOST: usize = 1;
const META: usize = 11;
const EVIDENCE: usize = 13;

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}
fn num(b: &[u8]) -> Option<i64> {
    if b.is_empty() || !b.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(b).ok()?.parse().ok()
}
/// Shift "YYYY-MM-DDTHH:MM:SS[.frac]Z" by `secs`. None if it doesn't parse.
fn shift_time(t: &[u8], secs: i64) -> Option<Vec<u8>> {
    if t.len() < 20 || t[4] != b'-' || t[7] != b'-' || t[10] != b'T' || t[13] != b':' || t[16] != b':' {
        return None;
    }
    let (y, mo, d) = (num(&t[0..4])?, num(&t[5..7])?, num(&t[8..10])?);
    let (h, mi, s) = (num(&t[11..13])?, num(&t[14..16])?, num(&t[17..19])?);
    let total = days_from_civil(y, mo, d) * 86400 + h * 3600 + mi * 60 + s + secs;
    let (days, rem) = (total.div_euclid(86400), total.rem_euclid(86400));
    let (y, mo, d) = civil_from_days(days);
    let mut out = format!("{y:04}-{mo:02}-{d:02}T{:02}:{:02}:{:02}", rem / 3600, rem % 3600 / 60, rem % 60).into_bytes();
    out.extend_from_slice(&t[19..]);
    Some(out)
}

fn mutate(rec: &csv::ByteRecord, pass: u64) -> csv::ByteRecord {
    let mut out = csv::ByteRecord::new();
    let host = rec.get(HOST).unwrap_or(b"");
    let new_host = [host, format!("-r{pass:02}").as_bytes()].concat();
    for (i, f) in rec.iter().enumerate() {
        match i {
            TIME if f != b"1980-01-01T00:00:00Z" => {
                let secs = (pass * (7 * 86400 + pass * 37)) as i64;
                out.push_field(&shift_time(f, secs).unwrap_or_else(|| f.to_vec()));
            }
            HOST => out.push_field(&new_host),
            META => match num(f) {
                Some(n) => out.push_field((n + (pass as i64) * 10_000_000).to_string().as_bytes()),
                None => out.push_field(f),
            },
            EVIDENCE if !host.is_empty() && f.starts_with(host) => {
                out.push_field(&[&new_host[..], &f[host.len()..]].concat())
            }
            _ => out.push_field(f),
        }
    }
    out
}

fn main() -> anyhow::Result<()> {
    let mut inputs = vec![];
    let (mut out, mut gb) = (PathBuf::from("test_data.csv"), 1.0f64);
    let mut a = std::env::args().skip(1);
    while let Some(x) = a.next() {
        match x.as_str() {
            "--out" => out = a.next().expect("--out path").into(),
            "--gb" => gb = a.next().expect("--gb N").parse()?,
            p => {
                let p = PathBuf::from(p);
                if p.is_dir() {
                    let mut v: Vec<_> = std::fs::read_dir(&p)?
                        .filter_map(|e| e.ok().map(|e| e.path()))
                        .filter(|p| p.extension().is_some_and(|e| e.eq_ignore_ascii_case("csv")))
                        .collect();
                    v.sort();
                    inputs.extend(v);
                } else {
                    inputs.push(p);
                }
            }
        }
    }
    anyhow::ensure!(!inputs.is_empty(), "no input CSV files");
    let target = (gb * 1e9) as u64;
    let header = csv::ReaderBuilder::new().from_path(&inputs[0])?.byte_headers()?.clone();
    let mut w = BufWriter::with_capacity(8 << 20, File::create(&out)?);
    {
        let mut hw = csv::Writer::from_writer(vec![]);
        hw.write_byte_record(&header)?;
        w.write_all(&hw.into_inner()?)?;
    }
    eprintln!("inputs: {inputs:#?}\noutput: {} target {:.1} GB", out.display(), gb);

    let total = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = sync_channel::<Vec<u8>>(16);
    let mut hs = vec![];
    for path in inputs {
        let (tx, total, stop) = (tx.clone(), total.clone(), stop.clone());
        hs.push(std::thread::spawn(move || -> anyhow::Result<()> {
            let mut pass = 0u64;
            let mut buf = csv::Writer::from_writer(Vec::with_capacity(BLOCK + (1 << 16)));
            loop {
                let mut rd = csv::ReaderBuilder::new().flexible(true).from_path(&path)?;
                let mut rec = csv::ByteRecord::new();
                let mut n = 0u64;
                while rd.read_byte_record(&mut rec)? {
                    n += 1;
                    if pass == 0 { buf.write_byte_record(&rec)? } else { buf.write_byte_record(&mutate(&rec, pass))? }
                    if buf.get_ref().len() >= BLOCK {
                        buf.flush()?;
                        let old = std::mem::replace(&mut buf, csv::Writer::from_writer(Vec::with_capacity(BLOCK + (1 << 16))));
                        let blk = old.into_inner().map_err(|e| anyhow::anyhow!(e.to_string()))?;
                        total.fetch_add(blk.len() as u64, Relaxed);
                        if tx.send(blk).is_err() || stop.load(Relaxed) {
                            return Ok(());
                        }
                    }
                }
                if n == 0 {
                    anyhow::bail!("{} has no data rows", path.display());
                }
                pass += 1;
            }
        }));
    }
    drop(tx);
    let t0 = Instant::now();
    let (mut written, mut next_report) = (0u64, 1_000_000_000u64);
    for blk in rx {
        w.write_all(&blk)?;
        written += blk.len() as u64;
        if written >= next_report {
            eprintln!("{:6.1} GB  {:6.0} MB/s", written as f64 / 1e9, written as f64 / 1e6 / t0.elapsed().as_secs_f64());
            next_report += 1_000_000_000;
        }
        if written >= target {
            stop.store(true, Relaxed);
            break;
        }
    }
    w.flush()?;
    for h in hs {
        let _ = h.join();
    }
    eprintln!("done: {:.2} GB in {:.0}s -> {}", written as f64 / 1e9, t0.elapsed().as_secs_f64(), out.display());
    Ok(())
}
