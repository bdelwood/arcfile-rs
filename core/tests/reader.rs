use arcfile::arcfile::{ArcFile, ArcFileLoader, ReadBatch, ReadStatus, list_and_sort};
use arcfile::register::RegValues;
use arcfile::regmap::{Endianness, parse_regmap};
use flate2::{Compression, GzBuilder, write::GzEncoder};
use jiff::Timestamp;
use std::io::Write;
use tempfile::NamedTempFile;

fn make_loader(filters: &[&str]) -> ArcFileLoader {
    ArcFileLoader::new(Timestamp::MIN..=Timestamp::MAX, filters).unwrap()
}

// Self-contained archive with implicit frame board + 3-channel, 2-sample fast u32 register.
fn fixture(nframes: usize) -> (Vec<u8>, usize, usize) {
    let mut map = Vec::new();
    for name in ["array", "mce", "data"] {
        map.extend(1u16.to_le_bytes());
        map.extend((name.len() as u16).to_le_bytes());
        map.extend(name.as_bytes());
    }
    for word in [0x20000u32 | 0x200000 | 0x0c, 0x0f, 0, 0, 3, 2] {
        map.extend(word.to_le_bytes());
    }
    map.extend([0; 16]);
    let regs = parse_regmap(&map, Endianness::Little).unwrap();
    let frame_len = 8 + regs.iter().map(|r| r.frame_size()).sum::<usize>();
    let data_ofs = regs.iter().find(|r| r.block_name == "data").unwrap().ofs;
    let header_len = 24 + map.len();
    let mut bytes: Vec<u8> = [
        12,
        0,
        (frame_len + 8) as u32,
        (header_len - 12) as u32,
        1,
        1,
    ]
    .into_iter()
    .flat_map(u32::to_le_bytes)
    .collect();
    bytes.extend(map);
    for k in 0..nframes {
        let mut frame = vec![0; frame_len];
        frame[..4].copy_from_slice(&(frame_len as u32).to_le_bytes());
        frame[4..8].copy_from_slice(&2u32.to_le_bytes());
        for ch in 0..3 {
            for sample in 0..2 {
                let i = data_ofs + (ch * 2 + sample) * 4;
                frame[i..i + 4]
                    .copy_from_slice(&((100 * k + 10 * ch + sample) as u32).to_le_bytes());
            }
        }
        bytes.extend(frame);
    }
    (bytes, header_len, frame_len)
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut enc = GzBuilder::new()
        .filename("test.dat")
        .comment("split header")
        .write(Vec::new(), Compression::default());
    enc.write_all(data).unwrap();
    enc.finish().unwrap()
}

fn bzip2(data: &[u8]) -> Vec<u8> {
    let mut enc = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::default());
    enc.write_all(data).unwrap();
    enc.finish().unwrap()
}

fn file(suffix: &str, bytes: &[u8]) -> NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(suffix).tempfile().unwrap();
    file.write_all(bytes).unwrap();
    file
}

fn data(mut af: ArcFile) -> (usize, usize, Vec<u32>) {
    let reg = af.into_tree()["array"]["mce"].swap_remove("data").unwrap();
    let (nchan, nsamp) = (reg.nchan, reg.nsamp);
    let RegValues::U32(values) = reg.into_values() else {
        panic!("wrong type");
    };
    (nchan, nsamp, values)
}

fn drain(loader: &mut ArcFileLoader, limit: usize) -> (Vec<ArcFile>, usize, ReadStatus) {
    let (mut batches, mut nframes) = (Vec::new(), 0);
    loop {
        let batch = loader.poll(limit).unwrap();
        assert!(batch.nframes <= limit);
        nframes += batch.nframes;
        if batch.nframes > 0 {
            batches.push(batch.data);
        }
        if batch.status != ReadStatus::More {
            return (batches, nframes, batch.status);
        }
    }
}

fn poll_ready(loader: &mut ArcFileLoader, limit: usize) -> arcfile::error::ArcResult<ReadBatch> {
    for _ in 0..10_000 {
        match loader.poll(limit) {
            Ok(batch) if batch.status == ReadStatus::Pending => std::thread::yield_now(),
            other => return other,
        }
    }
    panic!("parallel poll did not make progress");
}

#[test]
fn formats_and_filters_match_full_load() {
    let (raw, _, _) = fixture(5);
    for (suffix, bytes) in [
        (".dat", raw.clone()),
        (".gz", gzip(&raw)),
        (".bz2", bzip2(&raw)),
    ] {
        let source = file(suffix, &bytes);
        let mut loader = make_loader(&["array.mce.data"]);
        let expected = data(loader.load(&[source.path().to_owned()]).unwrap());
        loader.open(&[source.path()], false).unwrap();
        let (batches, nframes, status) = drain(&mut loader, 2);
        assert_eq!((nframes, status), (5, ReadStatus::Finished));
        assert_eq!(data(ArcFile::concatenate(batches).unwrap()), expected);
    }
    let source = file(".dat", &raw);
    for filters in [vec!["array.mce.data[0,2]"], vec!["array.mce.data[]", "*"]] {
        let mut loader = make_loader(&filters);
        let expected = data(loader.load(&[source.path().to_owned()]).unwrap());
        loader.open(&[source.path()], false).unwrap();
        let (batches, nframes, status) = drain(&mut loader, 2);
        assert_eq!((nframes, status), (5, ReadStatus::Finished));
        assert_eq!(data(ArcFile::concatenate(batches).unwrap()), expected);
    }
    // Out-of-bounds channel selection fails on first read.
    let mut bad_ch = make_loader(&["array.mce.data[3]"]);
    bad_ch.open(&[source.path()], false).unwrap();
    assert!(bad_ch.poll(10).is_err());
}

#[test]
fn all_formats_resume_byte_by_byte_and_finite_rejects_truncation() {
    let (raw, _, _) = fixture(3);
    let expected = data(
        make_loader(&[])
            .load(&[file(".dat", &raw).path().to_owned()])
            .unwrap(),
    );
    for (suffix, bytes) in [
        (".dat", raw.clone()),
        (".gz", gzip(&raw)),
        (".bz2", bzip2(&raw)),
    ] {
        let mut trunc = file(suffix, &bytes[..bytes.len() - 1]);
        let mut finite = make_loader(&[]);
        finite.open(&[trunc.path()], false).unwrap();
        assert!(finite.poll(10).is_err());
        trunc.write_all(&bytes[bytes.len() - 1..]).unwrap();
        assert!(finite.poll(10).is_err());

        let mut target = file(suffix, &[]);
        let mut loader = make_loader(&[]);
        loader.open(&[target.path()], true).unwrap();
        assert_eq!(loader.poll(1).unwrap().status, ReadStatus::Pending);
        let (mut nframes, mut batches) = (0, Vec::new());
        for byte in &bytes {
            target.write_all(&[*byte]).unwrap();
            let (part, n, _) = drain(&mut loader, 1);
            nframes += n;
            batches.extend(part);
        }
        assert_eq!(nframes, 3);
        assert_eq!(data(ArcFile::concatenate(batches).unwrap()), expected);
        let tail = loader.poll(1).unwrap();
        let expected_tail = if suffix == ".dat" {
            ReadStatus::Pending
        } else {
            ReadStatus::Finished
        };
        assert_eq!((tail.nframes, tail.status), (0, expected_tail));
    }
}

#[test]
fn flushed_gzip_part_streams_and_dir_scan_skips_part() {
    let (raw, header, frame) = fixture(3);
    let dir = tempfile::tempdir().unwrap();
    let sealed_path = dir.path().join("20240102_000000.dat.gz");
    let part_path = dir.path().join("20240102_000500.dat.gz.part");
    std::fs::write(&sealed_path, gzip(&raw)).unwrap();
    let mut part_file = std::fs::File::create(&part_path).unwrap();

    let mut loader = make_loader(&[]);
    loader.open(&[&part_path], true).unwrap();

    let mut enc = GzEncoder::new(&mut part_file, Compression::default());
    enc.write_all(&raw[..header + frame / 2]).unwrap();
    enc.flush().unwrap();
    let b0 = loader.poll(10).unwrap();
    assert_eq!((b0.nframes, b0.status), (0, ReadStatus::Pending));

    enc.write_all(&raw[header + frame / 2..header + frame])
        .unwrap();
    enc.flush().unwrap();
    let b1 = loader.poll(10).unwrap();
    assert_eq!((b1.nframes, b1.status), (1, ReadStatus::Pending));
    assert_eq!(data(b1.data), (3, 2, vec![0, 1, 10, 11, 20, 21]));

    enc.write_all(&raw[header + frame..]).unwrap();
    enc.finish().unwrap();
    let b2 = loader.poll(10).unwrap();
    assert_eq!((b2.nframes, b2.status), (2, ReadStatus::Finished));
    assert_eq!(
        data(loader.load(std::slice::from_ref(&part_path)).unwrap()).1,
        6
    );

    // Directory discovery must include the sealed archive and exclude the timestamped .part file.
    let listed = list_and_sort(dir.path(), &(Timestamp::MIN..=Timestamp::MAX)).unwrap();
    assert_eq!(listed, vec![sealed_path]);
}

#[test]
fn parallel_streaming_cancellation_and_error_recovery() {
    let first = file(".gz", &gzip(&fixture(5).0));
    let second = file(".gz", &gzip(&fixture(3).0));
    let paths = [first.path().to_owned(), second.path().to_owned()];
    let mut loader = make_loader(&["array.mce.data[0]"]);
    let expected: Vec<_> = paths
        .iter()
        .map(|p| data(loader.load(std::slice::from_ref(p)).unwrap()).2)
        .collect();

    loader.open(&paths, false).unwrap();
    assert!(loader.open(&paths, true).is_err());
    assert!(loader.open(&[] as &[std::path::PathBuf], false).is_err());

    let mut observed = [Vec::new(), Vec::new()];
    let mut file_finished = [false, false];
    let mut checked_invariants = false;
    loop {
        let batch = poll_ready(&mut loader, 2).unwrap();
        if !checked_invariants {
            // Mismatched max_frames fails without closing; concurrent load() must not deadlock.
            assert!(loader.poll(3).is_err());
            assert_eq!(
                data(loader.load(std::slice::from_ref(&paths[0])).unwrap()).2,
                expected[0]
            );
            checked_invariants = true;
        }
        if batch.status == ReadStatus::Finished {
            break;
        }
        let idx = batch.source_index.expect("parallel batch source");
        if batch.nframes > 0 {
            observed[idx].extend(data(batch.data).2);
        }
        if batch.status == ReadStatus::FileFinished {
            file_finished[idx] = true;
        }
    }
    assert_eq!(file_finished, [true, true]);
    assert_eq!(observed.to_vec(), expected);
    assert_eq!(loader.poll(2).unwrap().status, ReadStatus::Finished);

    // Mid-stream close() cancels and joins workers cleanly without leaking stale batches.
    loader.open(&paths, false).unwrap();
    let _ = poll_ready(&mut loader, 1).unwrap();
    loader.close();
    assert!(loader.poll(1).is_err());

    // Corrupt archive terminates the parallel read until reopened.
    let corrupt = file(".gz", b"not a gzip stream");
    loader.open(&[first.path(), corrupt.path()], false).unwrap();
    assert!((0..10).any(|_| poll_ready(&mut loader, 2).is_err()));
    assert!(loader.poll(2).is_err());
    loader.open(&[first.path()], false).unwrap();
    let single = loader.poll(2).unwrap();
    assert_eq!((single.nframes, single.source_index), (2, None));
}

#[test]
fn malformed_corrupt_and_lifecycle_edge_cases() {
    let (raw, header, frame) = fixture(3);
    let to_bytes = |w: [u32; 6]| w.into_iter().flat_map(u32::to_le_bytes).collect::<Vec<_>>();
    for bad in [
        &raw[..12],
        &raw[..header - 1],
        &raw[..header + frame - 1],
        &to_bytes([12, 0, 20, 0, 1, 1]),
        &to_bytes([12, 0, 32, 100, 1, 1]),
    ] {
        let source = file(".gz", &gzip(bad));
        let mut loader = make_loader(&[]);
        loader.open(&[source.path()], false).unwrap();
        assert!(loader.poll(10).is_err());
        assert!(loader.poll(10).is_err());
    }

    // Flipped gzip CRC fails terminally even after earlier frames were returned.
    let mut bad_crc = gzip(&raw);
    let crc = bad_crc.len() - 8;
    bad_crc[crc] ^= 1;
    let crc_source = file(".gz", &bad_crc);
    for follow in [false, true] {
        let mut loader = make_loader(&[]);
        loader.open(&[crc_source.path()], follow).unwrap();
        assert!((0..5).any(|_| loader.poll(1).is_err()));
        assert!(loader.poll(100).is_err());
    }

    // Independent loaders, invalid limits, failed open preservation, close(), 0-frame & unmatched.
    let source = file(".gz", &gzip(&raw));
    let mut a = make_loader(&["array.mce.data[0,2]"]);
    let mut b = make_loader(&["array.mce.data[0,2]"]);
    assert!(a.poll(1).is_err());

    a.open(&[source.path()], true).unwrap();
    b.open(&[source.path()], false).unwrap();
    assert!(a.poll(0).is_err());
    let first = data(a.poll(1).unwrap().data);
    assert_eq!(first, (2, 2, vec![0, 1, 20, 21]));
    assert_eq!(data(b.poll(1).unwrap().data), first);

    let dir = tempfile::tempdir().unwrap();
    assert!(a.open(&[dir.path()], false).is_err());
    assert!(
        a.open(&[source.path().with_file_name("missing.dat.gz")], false)
            .is_err()
    );
    assert_eq!(data(a.load(&[source.path().to_owned()]).unwrap()).1, 6);
    assert_eq!(data(a.poll(1).unwrap().data).2, vec![100, 101, 120, 121]);

    a.close();
    a.close();
    assert!(a.poll(1).is_err());

    let zero = file(".gz", &gzip(&fixture(0).0));
    assert!(
        !make_loader(&[])
            .load(&[zero.path().to_owned()])
            .unwrap()
            .registers
            .is_empty()
    );
    let mut z = make_loader(&[]);
    z.open(&[zero.path()], true).unwrap();
    assert_eq!(z.poll(1).unwrap().status, ReadStatus::Finished);

    let mut unmatched = make_loader(&["missing"]);
    unmatched.open(&[source.path()], true).unwrap();
    let batch = unmatched.poll(10).unwrap();
    assert_eq!((batch.nframes, batch.status), (3, ReadStatus::Finished));
    assert!(batch.data.registers.is_empty());

    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ArcFileLoader>();
}
