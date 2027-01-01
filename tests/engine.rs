use timeline_explorer_rs::engine::*;

fn setup(dir: &std::path::Path, csv: &str) -> Engine {
    let f = dir.join("t.csv");
    std::fs::write(&f, csv).unwrap();
    let s = Settings { cache_dir: dir.join("cache"), ..Default::default() };
    Engine::open(&f, &s, &|m| eprintln!("PHASE {m}")).unwrap()
}

#[test]
fn import_filter_sort_tag_export() {
    let d = std::env::temp_dir().join(format!("tlx-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let mut e = setup(&d, "Time,Host,N,Msg\n2024-01-02 10:00:00,A,5,\"he said, \"\"hi\"\"\"\n2024-01-01 09:00:00,B,10,plain\n2024-01-03 11:00:00,A,2,\n");
    assert_eq!(e.total, 3);
    assert_eq!(e.columns.len(), 4);

    let r = e.fetch(0, 10, &[]).unwrap();
    assert_eq!(r.len(), 3);
    assert_eq!(r[0].cells[3].as_deref(), Some("he said, \"hi\""));
    assert_eq!(r[2].cells[3], None);

    let mut spec = ViewSpec { col_filters: vec![ColFilter::None; 4], ..Default::default() };
    spec.col_filters[1] = "=a".into();
    assert_eq!(e.set_view(&spec).unwrap().visible, 2);
    spec.col_filters[2] = ">3".into();
    assert_eq!(e.set_view(&spec).unwrap().visible, 1);
    spec.col_filters[2] = ColFilter::None;
    spec.col_filters[1] = ColFilter::None;
    spec.sort = vec![(2, true)]; // N desc: 10,5,2
    assert_eq!(e.set_view(&spec).unwrap().visible, 3);
    let r = e.fetch(0, 3, &[]).unwrap();
    assert_eq!(r.iter().map(|x| x.cells[2].clone().unwrap()).collect::<Vec<_>>(), ["10", "5", "2"]);
    let r = e.fetch(1, 1, &[]).unwrap();
    assert_eq!(r[0].cells[2].as_deref(), Some("5"));

    // typed filters
    spec.col_filters[2] = ColFilter::Num { op: CmpOp::Between, a: "3".into(), b: "10".into() };
    assert_eq!(e.set_view(&spec).unwrap().visible, 2); // 5 and 10
    spec.col_filters[2] = ColFilter::Values(vec![Some("2".into()), Some("10".into())]);
    assert_eq!(e.set_view(&spec).unwrap().visible, 2);
    spec.col_filters[2] = ColFilter::None;
    spec.col_filters[0] = ColFilter::Time { op: CmpOp::Ge, a: "2024-01-02".into(), b: String::new() };
    assert_eq!(e.set_view(&spec).unwrap().visible, 2);
    spec.col_filters[0] = ColFilter::Time { op: CmpOp::Between, a: "2024-01-01 08:00:00".into(), b: "2024-01-01 23:59:59".into() };
    assert_eq!(e.set_view(&spec).unwrap().visible, 1);
    spec.col_filters[0] = ColFilter::OnDate("2024-01-03".into());
    assert_eq!(e.set_view(&spec).unwrap().visible, 1);
    spec.col_filters[0] = ColFilter::None;
    spec.col_filters[1] = ColFilter::Text { op: TextOp::StartsWith, value: "a".into() };
    assert_eq!(e.set_view(&spec).unwrap().visible, 2);
    spec.col_filters[1] = ColFilter::None;
    let dv = e.distinct_values(1, "", 10).unwrap();
    assert_eq!(dv[0], (Some("A".to_string()), 2));
    assert!(valid_timestamp("2024-03-01 13:45:00") && !valid_timestamp("2024-13-01") && !valid_timestamp("x"));
    // query language
    let q = |e: &mut Engine, spec: &ViewSpec, text: &str| { let mut sp = spec.clone(); sp.query = text.into(); e.set_view(&sp).map(|i| i.visible) };
    assert_eq!(q(&mut e, &spec, "[Host] = 'A' AND [N] > 3").unwrap(), 1);
    assert_eq!(q(&mut e, &spec, "[Host] == 'A' OR [N] = 10").unwrap(), 3);
    assert_eq!(q(&mut e, &spec, "Contains([Msg], 'HI') And Not StartsWith([Host],'b')").unwrap(), 1);
    assert_eq!(q(&mut e, &spec, "IsNullOrEmpty([Msg])").unwrap(), 1);
    assert_eq!(q(&mut e, &spec, "[Time] BETWEEN '2024-01-01' AND '2024-01-02 23:00:00'").unwrap(), 2);
    assert_eq!(q(&mut e, &spec, "regexp_matches([Msg], '^he')").unwrap(), 1);
    assert_eq!(q(&mut e, &spec, "[N] IN (2, 5)").unwrap(), 2);
    for bad in ["1=1; DROP TABLE data", "[Nope] = 1", "[N] > 1 -- x", "N IN (SELECT * FROM read_csv('x'))", "(1=1", "[N] >"] {
        assert!(q(&mut e, &spec, bad).is_err(), "should reject {bad}");
    }
    // a failed query must leave the previous view intact
    assert_eq!(q(&mut e, &spec, "[N] > 3").unwrap(), 2);
    assert!(q(&mut e, &spec, "[Nope] = 1").is_err());
    assert_eq!(e.fetch(0, 10, &[]).unwrap().len(), 2);
    spec.sort.clear();
    spec.col_filters[3] = "empty".into();
    assert_eq!(e.set_view(&spec).unwrap().visible, 1);
    spec.col_filters[3] = ColFilter::None;
    spec.search = "PLAIN".into();
    assert_eq!(e.set_view(&spec).unwrap().visible, 1);
    spec.search = "o'; DROP TABLE data;--".into(); // injection safety
    assert_eq!(e.set_view(&spec).unwrap().visible, 0);
    spec.search.clear();

    e.set_tag(r[0].rid, true).unwrap();
    spec.tagged_only = true;
    assert_eq!(e.set_view(&spec).unwrap().visible, 1);
    spec.tagged_only = false;
    e.set_view(&spec).unwrap().visible;

    // grouping
    let gspec = ViewSpec { group: vec![1], col_filters: vec![ColFilter::None; 4], ..Default::default() };
    let info = e.set_view(&gspec).unwrap();
    assert_eq!((info.visible, info.matching), (2, 3)); // headers A, B (collapsed)
    let r = e.fetch(0, 10, &[]).unwrap();
    let h = r[0].group.as_ref().unwrap();
    assert_eq!((h.label.as_str(), h.count, h.expanded), ("A", 2, false));
    let info = e.toggle_group(h.gpos).unwrap();
    assert_eq!(info.visible, 4); // A header + 2 rows + B header
    let r = e.fetch(0, 10, &[]).unwrap();
    assert!(r[0].group.is_some() && r[1].rid >= 0 && r[2].rid >= 0 && r[3].group.is_some());
    assert_eq!(e.set_all_groups(true).unwrap().visible, 5);
    assert_eq!(e.set_all_groups(false).unwrap().visible, 2);
    // colour rules + range tagging + copy
    e.set_view(&spec).unwrap();
    let r = e.fetch(0, 10, &["[N] > 4".into(), "[Host] = 'A'".into()]).unwrap();
    assert_eq!(r.iter().map(|x| x.rule).collect::<Vec<_>>(), [1, 1, 2]);
    assert!(e.fetch(0, 10, &["[Nope] = 1".into()]).is_err());
    e.tag_range(0, 2, true).unwrap();
    assert_eq!(e.tagged().unwrap().len(), 2);
    e.tag_range(0, 3, false).unwrap();
    assert_eq!(e.tagged().unwrap().len(), 0);
    let txt = e.copy_text(0, 2, &[1, 2], true).unwrap();
    assert_eq!(txt.lines().next(), Some("Host\tN"));
    assert_eq!(txt.lines().count(), 3);

    let out = d.join("out.csv");
    e.export(&spec, &[0, 1, 2, 3], &out).unwrap();
    assert!(std::fs::read_to_string(out).unwrap().lines().count() == 4);
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn bad_late_row_falls_back_to_text() {
    let d = std::env::temp_dir().join(format!("tlx-test2-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let mut csv = String::from("a,b\n");
    for i in 0..200_000 { csv.push_str(&format!("{i},x\n")); }
    csv.push_str("notanumber,y\n");
    let e = setup(&d, &csv);
    assert_eq!(e.total, 200_001);
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn nested_groups() {
    let d = std::env::temp_dir().join(format!("tlx-nest-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    // Host, User, N
    let csv = "Host,User,N\nA,x,1\nB,x,2\nA,y,3\nA,x,4\nB,z,5\nA,x,6\n";
    let mut e = setup(&d, csv);
    let mut spec = ViewSpec { group: vec![0, 1], col_filters: vec![ColFilter::None; 3], ..Default::default() };
    let info = e.set_view(&spec).unwrap();
    assert_eq!((info.visible, info.matching), (2, 6)); // headers A, B
    let r = e.fetch(0, 20, &[]).unwrap();
    let a = r[0].group.clone().unwrap();
    assert_eq!((a.label.as_str(), a.level, a.count), ("A", 0, 4));
    // open A -> sub-groups x (3), y (1) appear under it, before B
    assert_eq!(e.toggle_group(a.gpos).unwrap().visible, 4);
    let r = e.fetch(0, 20, &[]).unwrap();
    let labels: Vec<_> = r.iter().map(|x| x.group.as_ref().map(|g| (g.label.clone(), g.level))).collect();
    assert_eq!(labels, vec![Some(("A".into(), 0)), Some(("x".into(), 1)), Some(("y".into(), 1)), Some(("B".into(), 0))]);
    // open A/x -> its 3 data rows (N = 1, 4, 6) follow the header
    let x = r[1].group.clone().unwrap();
    assert_eq!(x.count, 3);
    assert_eq!(e.toggle_group(x.gpos).unwrap().visible, 7);
    let r = e.fetch(0, 20, &[]).unwrap();
    let ns: Vec<_> = r.iter().filter(|x| x.group.is_none()).map(|x| x.cells[2].clone().unwrap()).collect();
    assert_eq!(ns, ["1", "4", "6"]);
    assert!(r[1].group.is_some() && r[2].rid >= 0 && r[5].group.is_some()); // A, x, 3 rows, y, B
    // collapsing A hides everything below it but remembers the open state of A/x
    assert_eq!(e.toggle_group(a.gpos).unwrap().visible, 2);
    assert_eq!(e.toggle_group(a.gpos).unwrap().visible, 7);
    // expand all / collapse all
    assert_eq!(e.set_all_groups(true).unwrap().visible, 2 + 4 + 6 /* A,B + A/x,A/y,B/x,B/z + all rows */);
    assert_eq!(e.set_all_groups(false).unwrap().visible, 2);
    // descending sort of the group column + filter keeps nesting consistent
    spec.sort = vec![(0, true)];
    spec.col_filters[2] = ">2".into();
    let info = e.set_view(&spec).unwrap();
    assert_eq!((info.visible, info.matching), (2, 4)); // B, A ; rows 3,4,5,6
    let r = e.fetch(0, 5, &[]).unwrap();
    assert_eq!(r[0].group.as_ref().unwrap().label, "B");
    // three levels
    let spec3 = ViewSpec { group: vec![0, 1, 2], col_filters: vec![ColFilter::None; 3], ..Default::default() };
    e.set_view(&spec3).unwrap();
    let all = e.set_all_groups(true).unwrap();
    assert_eq!(all.visible, 2 + 4 + 6 + 6); // A,B + 4 user groups + 6 N groups + their 6 rows
}

#[test]
fn multiline_values_and_ragged_rows() {
    // 1. complete rows with a quoted newline deep in a big file (this broke with null_padding + the parallel reader)
    let d = std::env::temp_dir().join(format!("tlx-ml-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let mut csv = String::from("a,b,c\n");
    for i in 0..400_000 {
        if i == 333_000 {
            csv.push_str("x,\"line1\nline2\",z\n");
        } else {
            csv.push_str(&format!("{i},v{i},w\n"));
        }
    }
    let e = setup(&d, &csv);
    assert_eq!(e.total, 400_000);
    let r = e.fetch(333_000, 1, &[]).unwrap();
    assert_eq!(r[0].cells[1].as_deref(), Some("line1\nline2"));

    // 2. rows with too few columns are padded with NULL
    let d2 = d.join("ragged");
    std::fs::create_dir_all(&d2).unwrap();
    let e = setup(&d2, "a,b,c\n1,2,3\n4,5\n6\n");
    assert_eq!(e.total, 3);
    let r = e.fetch(1, 2, &[]).unwrap();
    assert_eq!((r[0].cells[2].clone(), r[1].cells[1].clone()), (None, None));
}

#[test]
fn invalid_utf8_bytes() {
    // binary garbage deep inside a CSV used to abort the import ("This file is not utf-8 encoded")
    let d = std::env::temp_dir().join(format!("tlx-u8-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let mut bytes = b"id;name\r\n".to_vec();
    for i in 0..150_000 {
        if i == 120_000 {
            bytes.extend_from_slice(b"120000;\xA3f3\xFF\xFE\x80ab\r\n");
        } else {
            bytes.extend_from_slice(format!("{i};caf\u{e9} {i}\r\n").as_bytes());
        }
    }
    let f = d.join("bin.csv");
    std::fs::write(&f, &bytes).unwrap();
    let s = timeline_explorer_rs::engine::Settings { cache_dir: d.join("cache"), ..Default::default() };
    let e = Engine::open(&f, &s, &|_| {}).unwrap();
    assert_eq!(e.total, 150_000);
    let r = e.fetch(120_000, 1, &[]).unwrap();
    assert!(r[0].cells[1].as_deref().unwrap().contains('\u{FFFD}'));
    let r = e.fetch(5, 1, &[]).unwrap();
    assert_eq!(r[0].cells[1].as_deref(), Some("café 5")); // valid UTF-8 is untouched

    // UTF-16 with BOM
    let mut u16 = vec![0xFFu8, 0xFE];
    for c in "id;name\r\n1;caf\u{e9}\r\n2;x\r\n".encode_utf16() {
        u16.extend_from_slice(&c.to_le_bytes());
    }
    let f2 = d.join("u16.csv");
    std::fs::write(&f2, &u16).unwrap();
    let e = Engine::open(&f2, &s, &|_| {}).unwrap();
    assert_eq!(e.total, 2);
}

#[test]
fn random_binary_csv_imports() {
    // random bytes (stray CR / LF / NUL, mixed line endings) must import after the repair step
    let d = std::env::temp_dir().join(format!("tlx-bin-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let mut x: u64 = 12345;
    let mut b = b"id;name\r\n".to_vec();
    for i in 0..30000 {
        b.extend_from_slice(format!("{i};").as_bytes());
        for _ in 0..60 {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let c = (x >> 33) as u8;
            if c != b';' && c != b'"' {
                b.push(c);
            }
        }
        b.extend_from_slice(b"\r\n");
    }
    let f = d.join("bin.csv");
    std::fs::write(&f, &b).unwrap();
    let s = timeline_explorer_rs::engine::Settings { cache_dir: d.join("cache"), ..Default::default() };
    let e = Engine::open(&f, &s, &|_| {}).unwrap();
    assert!(e.total >= 30000);
}

#[test]
fn junk_with_quotes_imports() {
    let d = std::env::temp_dir().join(format!("tlx-junk-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let mut x: u64 = 777;
    let mut b = b"id;name;note\r\n".to_vec();
    for i in 0..20000 {
        b.extend_from_slice(format!("{i};").as_bytes());
        for _ in 0..50 {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            b.push((x >> 33) as u8); // includes quotes, ';', CR, LF, NUL
        }
        b.extend_from_slice(b"\r\n");
    }
    let f = d.join("junk.csv");
    std::fs::write(&f, &b).unwrap();
    let s = timeline_explorer_rs::engine::Settings { cache_dir: d.join("cache"), ..Default::default() };
    let e = Engine::open(&f, &s, &|m| eprintln!("{m}")).unwrap();
    assert!(e.total > 10000);
}

#[test]
fn very_long_row() {
    let d = std::env::temp_dir().join(format!("tlx-long-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let mut t = String::from("ts,path,data\n");
    for i in 0..5000 {
        let blob = if i == 3000 { "QUJD".repeat(700_000) } else { "QUJD".to_string() };
        t.push_str(&format!("2026-12-09T23:04:49.946+0300,/a/{i}.log,{blob}\n"));
    }
    let f = d.join("long.csv");
    std::fs::write(&f, t).unwrap();
    let s = timeline_explorer_rs::engine::Settings { cache_dir: d.join("cache"), ..Default::default() };
    let e = Engine::open(&f, &s, &|_| {}).unwrap();
    assert_eq!(e.total, 5000);
}

#[test]
fn quoted_multiline_giant_field_keeps_columns() {
    // log export: ts,path,b64,"decoded text with newlines, ""quotes"" and commas" ; one decoded field is > 2 MB
    let d = std::env::temp_dir().join(format!("tlx-q-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let mut t = String::from("_time,fileName,fileContent,decoded_content\r\n");
    for i in 0..4000 {
        let body = if i == 2500 { "<a x=\"\"1\"\">\n  line, with comma\n".repeat(90_000) } else { "<host xmlns=\"\"urn\"\">\n  <b/>\n".to_string() };
        t.push_str(&format!("2026-12-12T13:07:03.208+0300,../../etc/h{i},YW5iLWRybC1jYnhhcDIuYW5i,\"{body}\"\r\n"));
    }
    let f = d.join("q.csv");
    std::fs::write(&f, t).unwrap();
    let s = timeline_explorer_rs::engine::Settings { cache_dir: d.join("cache"), ..Default::default() };
    let e = Engine::open(&f, &s, &|m| eprintln!("{m}")).unwrap();
    assert_eq!(e.total, 4000);
    assert_eq!(e.columns.len(), 4);
}

#[test]
fn full_row_is_untruncated() {
    let d = std::env::temp_dir().join(format!("tlx-full-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let big = format!("{}cbx_cc", "x".repeat(10_000));
    std::fs::write(d.join("f.csv"), format!("a,b\n1,{big}\n2,short\n")).unwrap();
    let s = timeline_explorer_rs::engine::Settings { cache_dir: d.join("cache"), ..Default::default() };
    let e = Engine::open(&d.join("f.csv"), &s, &|_| {}).unwrap();
    let rows = e.fetch(0, 2, &[]).unwrap();
    assert!(rows[0].cells[1].as_ref().unwrap().len() <= 4096); // grid preview is clipped
    let full = e.full_row(rows[0].rid).unwrap();
    assert_eq!(full[1].as_deref(), Some(big.as_str()));
}
