import bz2
from datetime import datetime, timezone
import gzip
import struct
import threading
import time
import zlib

import numpy as np
import pytest
from arcfile import ArcFile


def make_archive(nframes: int, start: int = 1) -> tuple[bytes, int, int]:
    """Build a minimal valid arcfile with implicit array.frame.record = start..start+nframes."""
    header = struct.pack("<6I", 12, 0, 49, 23, 1, 1)
    regmap = struct.pack("<2H", 1, 5) + b"array" + struct.pack("<H", 0)
    frames = b"".join(
        struct.pack("<3IB7I", 41, 2, 0, 0, 0, start + i, 0, 0, 0, 0, 0)
        for i in range(nframes)
    )
    return header + regmap + frames, len(header) + len(regmap), 41


def make_multichannel_archive(nframes: int, start_frame: int = 0) -> bytes:
    """Build a valid arcfile with a 3-channel, 2-sample/frame u32 register array.mce.data."""
    regmap = bytearray()
    for name in (b"array", b"mce", b"data"):
        regmap += struct.pack("<2H", 1, len(name)) + name
    # RegType::UInt | FAST | RW, nchan=3, spf=2
    regmap += struct.pack("<6I", 0x20000 | 0x200000 | 0x0C, 0x0F, 0, 0, 3, 2)
    regmap += bytes(16)

    # 8-byte record header + 33-byte implicit array.frame + 4-byte implicit mce.status = 45,
    # followed by 3 channels * 2 samples/frame * 4 bytes = 24 bytes.
    data_ofs = 45
    frame_len = data_ofs + 3 * 2 * 4
    header_len = 24 + len(regmap)
    out = bytearray(
        struct.pack("<6I", 12, 0, frame_len + 8, header_len - 12, 1, 1) + regmap
    )
    for k in range(start_frame, start_frame + nframes):
        frame = bytearray(frame_len)
        struct.pack_into("<2I", frame, 0, frame_len, 2)
        struct.pack_into("<I", frame, 17, k + 1)
        for ch in range(3):
            for s in range(2):
                ofs = data_ofs + (ch * 2 + s) * 4
                struct.pack_into("<I", frame, ofs, 100 * k + 10 * ch + s)
        out += frame
    return bytes(out)


def expected_multichannel(nframes: int, start_frame: int = 0) -> np.ndarray:
    rows = []
    for k in range(start_frame, start_frame + nframes):
        for s in range(2):
            rows.append([100 * k + 10 * ch + s for ch in range(3)])
    return np.array(rows, dtype=np.uint32)


@pytest.mark.parametrize(
    ("suffix", "encode"),
    [
        (".dat", lambda b: b),
        (".dat.gz", gzip.compress),
        (".dat.bz2", bz2.compress),
    ],
)
def test_load_and_finite_stream_parity(tmp_path, suffix, encode):
    raw, _, _ = make_archive(5)
    path = tmp_path / f"fixture{suffix}"
    path.write_bytes(encode(raw))

    filters = ["array.frame.record"]
    expected = ArcFile.load(path, filters=filters)
    assert np.array_equal(
        expected["array"]["frame"]["record"], np.arange(1, 6, dtype=np.uint32)
    )

    with ArcFile.stream(path, filters=filters, batch_size=2) as stream:
        chunks = [chunk["array"]["frame"]["record"] for chunk in stream]
        assert stream.finished
        assert stream.poll() is None
    assert [len(c) for c in chunks] == [2, 2, 1]
    assert np.array_equal(np.concatenate(chunks), expected["array"]["frame"]["record"])


def test_growing_plain_and_flushed_gzip_part(tmp_path):
    raw, hdr_len, frame_len = make_archive(3)

    # Non-blocking poll() on a growing plain file written across split frame boundaries.
    plain = tmp_path / "live.dat"
    plain.write_bytes(raw[:10])
    with ArcFile.stream(plain, filters=["array.frame.record"], batch_size=4, follow=True) as stream:
        assert stream.poll() is None
        assert not stream.finished

        with plain.open("ab") as f:
            f.write(raw[10 : hdr_len + frame_len + 7])
        c1 = stream.poll()
        assert c1 is not None
        assert c1.paths == [plain]
        assert np.array_equal(c1["array"]["frame"]["record"], np.array([1], dtype=np.uint32))
        assert not stream.finished

        with plain.open("ab") as f:
            f.write(raw[hdr_len + frame_len + 7 :])
        c2 = stream.poll()
        assert c2 is not None
        assert np.array_equal(c2["array"]["frame"]["record"], np.array([2, 3], dtype=np.uint32))
        assert stream.poll() is None

    # Blocking iterator on a flushed .dat.gz.part stream written concurrently.
    part = tmp_path / "20240102_000500.dat.gz.part"
    comp = zlib.compressobj(wbits=16 + zlib.MAX_WBITS)
    part.write_bytes(
        comp.compress(raw[: hdr_len + frame_len]) + comp.flush(zlib.Z_SYNC_FLUSH)
    )

    def finish_writer():
        time.sleep(0.03)
        with part.open("ab") as f:
            f.write(comp.compress(raw[hdr_len + frame_len :]) + comp.flush(zlib.Z_FINISH))

    writer = threading.Thread(target=finish_writer)
    writer.start()
    try:
        with ArcFile.stream(
            part, filters=["array.frame.record"], batch_size=4, follow=True, poll_interval=0.005
        ) as stream:
            chunks = [chunk["array"]["frame"]["record"] for chunk in stream]
            assert stream.finished
    finally:
        writer.join()
    assert np.array_equal(np.concatenate(chunks), np.array([1, 2, 3], dtype=np.uint32))


def test_directory_stream_and_time_window(tmp_path):
    f0 = tmp_path / "20240102_000000.dat.gz"
    f1 = tmp_path / "20240102_000500.dat.gz"
    part = tmp_path / "20240102_001000.dat.gz.part"
    f0.write_bytes(gzip.compress(make_archive(2, start=10)[0]))
    f1.write_bytes(gzip.compress(make_archive(2, start=20)[0]))
    part.write_bytes(gzip.compress(make_archive(2, start=30)[0]))

    # Directory stream skips .part and yields both sealed files in parallel.
    by_path: dict[object, list[np.ndarray]] = {f0: [], f1: []}
    with ArcFile.stream(tmp_path, filters=["array.frame.record"], batch_size=2) as stream:
        for chunk in stream:
            assert len(chunk.paths) == 1
            by_path[chunk.paths[0]].append(chunk["array"]["frame"]["record"])
    assert np.array_equal(np.concatenate(by_path[f0]), np.array([10, 11], dtype=np.uint32))
    assert np.array_equal(np.concatenate(by_path[f1]), np.array([20, 21], dtype=np.uint32))

    # Out-of-range time window produces an empty finished stream.
    with ArcFile.stream(
        tmp_path,
        t1=datetime(2000, 1, 1, tzinfo=timezone.utc),
        t2=datetime(2000, 1, 2, tzinfo=timezone.utc),
        filters=["array.frame.record"],
    ) as empty:
        assert empty.finished
        assert list(empty) == []


def test_parallel_stream_concurrent_load_and_cancel(tmp_path):
    p0 = tmp_path / "a.dat"
    p1 = tmp_path / "b.dat.gz"
    p0.write_bytes(make_archive(4, start=1)[0])
    p1.write_bytes(gzip.compress(make_archive(3, start=101)[0]))

    by_path: dict[object, list[np.ndarray]] = {p0: [], p1: []}
    loaded_during_stream = False

    with ArcFile.stream([p0, p1], filters=["array.frame.record"], batch_size=2) as stream:
        for chunk in stream:
            assert len(chunk.paths) == 1
            by_path[chunk.paths[0]].append(chunk["array"]["frame"]["record"])
            if not loaded_during_stream:
                solo = ArcFile.load(p0, filters=["array.frame.record"])
                assert np.array_equal(
                    solo["array"]["frame"]["record"], np.arange(1, 5, dtype=np.uint32)
                )
                loaded_during_stream = True
        assert stream.finished

    assert np.array_equal(np.concatenate(by_path[p0]), np.arange(1, 5, dtype=np.uint32))
    assert np.array_equal(np.concatenate(by_path[p1]), np.arange(101, 104, dtype=np.uint32))

    # Mid-stream cancellation via close() / __exit__ cleanly tears down Rayon pool.
    with ArcFile.stream([p0, p1], filters=["array.frame.record"], batch_size=1) as stream:
        first = next(stream)
        assert len(first["array"]["frame"]["record"]) == 1
        stream.close()
        assert stream.finished
        assert list(stream) == []


def test_errors_and_validation(tmp_path):
    raw, _, _ = make_archive(3)
    good = tmp_path / "good.dat"
    good.write_bytes(raw)
    trunc = tmp_path / "trunc.dat"
    trunc.write_bytes(raw[:-5])

    with pytest.raises(ValueError):
        ArcFile.stream([])
    with pytest.raises(ValueError):
        ArcFile.stream([good, good], follow=True)
    with pytest.raises(ValueError):
        ArcFile.stream(good, batch_size=0)
    with pytest.raises(ValueError):
        ArcFile.stream(good, poll_interval=-0.1)
    with pytest.raises(ValueError):
        ArcFile.stream(good, poll_interval=float("nan"))
    with pytest.raises(OSError):
        ArcFile.stream(tmp_path / "missing.dat")

    # Truncated finite file errors with OSError and marks the stream finished.
    with ArcFile.stream(trunc, filters=["array.frame.record"], batch_size=10) as stream:
        with pytest.raises(OSError):
            list(stream)
        assert stream.finished

    # Out-of-bounds channel filter raises ValueError on first read.
    with ArcFile.stream(good, filters=["array.frame.record[5]"], batch_size=1) as bad_ch:
        with pytest.raises(ValueError):
            next(bad_ch)
        assert bad_ch.finished


def test_multichannel_load_and_stream_layout(tmp_path):
    p0 = tmp_path / "20240102_000000.dat"
    p1 = tmp_path / "20240102_000500.dat.gz"
    p0.write_bytes(make_multichannel_archive(4, start_frame=0))
    p1.write_bytes(gzip.compress(make_multichannel_archive(3, start_frame=4)))

    exp0 = expected_multichannel(4, start_frame=0)
    exp1 = expected_multichannel(3, start_frame=4)
    exp_both = np.concatenate([exp0, exp1], axis=0)
    filters = ["array.mce.data"]

    # Original ArcFile.load: single file, single-channel, channel subset, and multi-file.
    af0 = ArcFile.load(p0, filters=filters)
    assert np.array_equal(af0["array"]["mce"]["data"], exp0)
    for ch in range(3):
        solo = ArcFile.load(p0, filters=[f"array.mce.data[{ch}]"])
        assert np.array_equal(solo["array"]["mce"]["data"], exp0[:, ch])
    subset = ArcFile.load(p0, filters=["array.mce.data[2,0]"])
    assert np.array_equal(subset["array"]["mce"]["data"], exp0[:, [0, 2]])
    af_both = ArcFile.load([p0, p1], filters=filters)
    assert np.array_equal(af_both["array"]["mce"]["data"], exp_both)

    # New ArcFile.stream: single file, multi-file parallel, and directory.
    with ArcFile.stream(p0, filters=filters, batch_size=2) as stream:
        chunks = [chunk["array"]["mce"]["data"] for chunk in stream]
    assert np.array_equal(np.concatenate(chunks, axis=0), exp0)

    by_path: dict[object, list[np.ndarray]] = {p0: [], p1: []}
    with ArcFile.stream(tmp_path, filters=filters, batch_size=2) as stream:
        for chunk in stream:
            by_path[chunk.paths[0]].append(chunk["array"]["mce"]["data"])
    assert np.array_equal(np.concatenate(by_path[p0], axis=0), exp0)
    assert np.array_equal(np.concatenate(by_path[p1], axis=0), exp1)
