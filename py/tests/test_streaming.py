import bz2
import gzip
import struct
import time
import zlib

import numpy as np
import pytest
from arcfile import ArcFile, ArcFileLoader, ReadStatus


def make_archive(nframes: int, start: int = 1) -> tuple[bytes, int, int]:
    """Build a minimal valid arcfile with implicit array.frame.record = start..start+nframes."""
    header = struct.pack("<6I", 12, 0, 49, 23, 1, 1)
    regmap = struct.pack("<2H", 1, 5) + b"array" + struct.pack("<H", 0)
    frames = b"".join(
        struct.pack("<3IB7I", 41, 2, 0, 0, 0, start + i, 0, 0, 0, 0, 0)
        for i in range(nframes)
    )
    return header + regmap + frames, len(header) + len(regmap), 41


def collect_records(
    loader: ArcFileLoader, max_frames: int
) -> tuple[np.ndarray, int, ReadStatus]:
    chunks = []
    nframes = 0
    while True:
        batch = loader.poll(max_frames)
        assert batch.nframes <= max_frames
        nframes += batch.nframes
        if batch.nframes > 0:
            chunks.append(batch.data["array"]["frame"]["record"])
        if batch.status != ReadStatus.More:
            arr = np.concatenate(chunks) if chunks else np.array([], dtype=np.uint32)
            return arr, nframes, batch.status


@pytest.mark.parametrize(
    ("suffix", "encode"),
    [
        (".dat", lambda b: b),
        (".dat.gz", gzip.compress),
        (".dat.bz2", bz2.compress),
    ],
)
def test_load_and_finite_poll_parity(tmp_path, suffix, encode):
    raw, _, _ = make_archive(5)
    path = tmp_path / f"fixture{suffix}"
    path.write_bytes(encode(raw))

    filters = ["array.frame.record"]
    expected = ArcFile.load(path, filters=filters)
    assert np.array_equal(
        expected["array"]["frame"]["record"], np.arange(1, 6, dtype=np.uint32)
    )

    with ArcFileLoader(filters=filters) as loader:
        assert np.array_equal(
            loader.load(path)["array"]["frame"]["record"],
            expected["array"]["frame"]["record"],
        )
        loader.open(path)
        records, nframes, status = collect_records(loader, 2)
        assert (nframes, status) == (5, ReadStatus.Finished)
        assert np.array_equal(records, expected["array"]["frame"]["record"])
        # Subsequent polls on a finished archive stay empty and Finished.
        tail = loader.poll(2)
        assert (tail.nframes, tail.status, tail.source_index) == (
            0,
            ReadStatus.Finished,
            None,
        )
        assert len(tail.data) == 0


def test_growing_plain_and_flushed_gzip_part(tmp_path):
    raw, hdr_len, frame_len = make_archive(3)

    # Plain file written across split header/frame boundaries.
    plain = tmp_path / "live.dat"
    plain.write_bytes(raw[:10])
    with ArcFileLoader(filters=["array.frame.record"]) as loader:
        loader.open(plain, follow=True)
        b0 = loader.poll(4)
        assert (b0.nframes, b0.status) == (0, ReadStatus.Pending)
        assert b0.data.paths == [plain]

        with plain.open("ab") as f:
            f.write(raw[10 : hdr_len + frame_len + 7])
        b1 = loader.poll(4)
        assert (b1.nframes, b1.status) == (1, ReadStatus.Pending)
        assert np.array_equal(
            b1.data["array"]["frame"]["record"], np.array([1], dtype=np.uint32)
        )

        with plain.open("ab") as f:
            f.write(raw[hdr_len + frame_len + 7 :])
        b2 = loader.poll(4)
        assert (b2.nframes, b2.status) == (2, ReadStatus.Pending)
        assert np.array_equal(
            b2.data["array"]["frame"]["record"], np.array([2, 3], dtype=np.uint32)
        )

    # Flushed .dat.gz.part stream + directory scan skips .part.
    sealed = tmp_path / "20240102_000000.dat.gz"
    sealed.write_bytes(gzip.compress(make_archive(2, start=10)[0]))
    part = tmp_path / "20240102_000500.dat.gz.part"

    comp = zlib.compressobj(wbits=16 + zlib.MAX_WBITS)
    part.write_bytes(
        comp.compress(raw[: hdr_len + frame_len]) + comp.flush(zlib.Z_SYNC_FLUSH)
    )

    with ArcFileLoader(filters=["array.frame.record"]) as loader:
        dir_af = loader.load(tmp_path)
        assert np.array_equal(
            dir_af["array"]["frame"]["record"], np.array([10, 11], dtype=np.uint32)
        )

        loader.open(part, follow=True)
        first = loader.poll(4)
        assert (first.nframes, first.status) == (1, ReadStatus.Pending)
        assert np.array_equal(
            first.data["array"]["frame"]["record"], np.array([1], dtype=np.uint32)
        )

        with part.open("ab") as f:
            f.write(
                comp.compress(raw[hdr_len + frame_len :]) + comp.flush(zlib.Z_FINISH)
            )
        rest = loader.poll(4)
        assert (rest.nframes, rest.status) == (2, ReadStatus.Finished)
        assert np.array_equal(
            rest.data["array"]["frame"]["record"], np.array([2, 3], dtype=np.uint32)
        )


def test_parallel_poll_concurrent_load_and_cancel(tmp_path):
    p0 = tmp_path / "a.dat"
    p1 = tmp_path / "b.dat.gz"
    p0.write_bytes(make_archive(4, start=1)[0])
    p1.write_bytes(gzip.compress(make_archive(3, start=101)[0]))

    with ArcFileLoader(filters=["array.frame.record"]) as loader:
        loader.open([p0, p1])
        by_src: dict[int, list[np.ndarray]] = {0: [], 1: []}
        finished_files = set()
        loaded_during_poll = False

        deadline = time.monotonic() + 10.0
        while True:
            batch = loader.poll(2)
            if batch.status == ReadStatus.Pending:
                assert time.monotonic() < deadline
                assert batch.data.paths == []
                time.sleep(0.002)
                continue
            if batch.status == ReadStatus.Finished:
                assert (batch.nframes, batch.source_index) == (0, None)
                break
            idx = batch.source_index
            assert idx in (0, 1)
            assert batch.data.paths == [[p0, p1][idx]]
            if batch.nframes:
                by_src[idx].append(batch.data["array"]["frame"]["record"])
            if not loaded_during_poll:
                # Independent load() must not deadlock with active parallel workers.
                solo = loader.load(p0)
                assert np.array_equal(
                    solo["array"]["frame"]["record"], np.arange(1, 5, dtype=np.uint32)
                )
                loaded_during_poll = True
            if batch.status == ReadStatus.FileFinished:
                finished_files.add(idx)

        assert finished_files == {0, 1}
        assert np.array_equal(
            np.concatenate(by_src[0]), np.arange(1, 5, dtype=np.uint32)
        )
        assert np.array_equal(
            np.concatenate(by_src[1]), np.arange(101, 104, dtype=np.uint32)
        )

        # Mid-stream cancellation via close() / __exit__ cleanly tears down Rayon pool.
        loader.open([p0, p1])
        _ = loader.poll(1)
        loader.close()
        with pytest.raises(ValueError):
            loader.poll(1)


def test_errors_and_reopen_invariants(tmp_path):
    raw, _, _ = make_archive(3)
    good = tmp_path / "good.dat"
    good.write_bytes(raw)
    trunc = tmp_path / "trunc.dat"
    trunc.write_bytes(raw[:-5])

    with ArcFileLoader(filters=["array.frame.record"]) as loader:
        with pytest.raises(ValueError):
            loader.open([])
        with pytest.raises(ValueError):
            loader.open([good, good], follow=True)
        with pytest.raises(ValueError):
            loader.poll(1)

        loader.open(good)
        b1 = loader.poll(1)
        assert b1.nframes == 1

        # Invalid max_frames and failed reopen leave the active read intact.
        with pytest.raises(ValueError):
            loader.poll(0)
        with pytest.raises(OSError):
            loader.open(tmp_path / "missing.dat")

        b2 = loader.poll(5)
        assert (b2.nframes, b2.status) == (2, ReadStatus.Finished)

        # Truncated finite file errors with OSError and closes the read.
        loader.open(trunc)
        with pytest.raises(OSError):
            loader.poll(10)
        with pytest.raises(ValueError):
            loader.poll(1)

        # Changing max_frames mid-parallel read raises ValueError without closing.
        loader.open([good, good])
        _ = loader.poll(2)
        with pytest.raises(ValueError):
            loader.poll(1)

    # Out-of-bounds channel filter raises ValueError.
    with ArcFileLoader(filters=["array.frame.record[5]"]) as bad_ch:
        bad_ch.open(good)
        with pytest.raises(ValueError):
            bad_ch.poll(1)
