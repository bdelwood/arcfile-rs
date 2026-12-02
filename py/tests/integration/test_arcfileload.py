import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pytest

from arcfile import ArcFile


try:
    TEST_DIR = os.environ["ARCFILE_TEST_DIR"]
except KeyError as e:
    raise RuntimeError(
        "Required environment variable ARCFILE_TEST_DIR is not set"
    ) from e

logging.basicConfig(level=logging.DEBUG)


@pytest.fixture()
def load():
    def _load(t1=None, t2=None, filters=None):
        return ArcFile.load(TEST_DIR, t1, t2, filters)

    return _load


def parse_iso(s):
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)


def test_load_no_args(load):
    af = load()

    # len is number of top-level maps
    assert len(af) == 6

    reg = af["mce0"]["data"]["fb"]
    assert reg.ndim == 2
    assert len(reg) > 0


def test_load_with_filter(load):
    filt1 = "array.frame.utc"
    filt2 = "antenna0.pmac.fast_enc_pos"
    filt_wildcard = "mce*.data.fb"
    filt_chsel = "mce0.data.fb[1]"
    filt_chsel_repeat = "mce0.data.fb[1,2,1]"

    # should only have 2 registers
    af = load(None, None, filters=[filt1, filt2])
    assert len(af) == 2
    value = af
    for key in filt1.split("."):
        value = value[key]
        assert value is not None

    # just mce registers
    af = load(None, None, [filt_wildcard])
    assert len(af) == 4
    af = af.to_dict()
    assert all(key.startswith("mce") for key in af.keys())

    # now check chsel works
    af = load(None, None, [filt_chsel])
    assert len(af) == 1
    value = af
    for key in filt_chsel.split("."):
        value = value[key.split("[", 1)[0]]
        assert value is not None
    assert value.shape == (60,)
    ch1 = value

    # repeat channels in filter should be deduped and preserve column layout
    af = load(None, None, [filt_chsel_repeat])
    assert len(af) == 1
    value = af
    for key in filt_chsel_repeat.split("."):
        value = value[key.split("[", 1)[0]]
        assert value is not None
    assert value.shape == (60, 2)
    ch2 = load(None, None, ["mce0.data.fb[2]"])["mce0"]["data"]["fb"]
    assert (value[:, 0] == ch1).all()
    assert (value[:, 1] == ch2).all()


def test_load_with_filter_exclusion(load):
    # The first matching filter selects zero err channels and keeps all sample rows.
    af = load(None, None, ["mce*.data.err[]", "*"])
    assert len(af) > 0
    assert af["mce0"]["data"]["err"].shape == (60, 0)
    assert af["mce0"]["data"]["fb"] is not None
    assert len(af["mce0"]["data"]["fb"]) > 0

    # Select zero err channels, five fb channels, and all remaining registers.
    af = load(None, None, ["mce*.data.err[]", "mce0.data.fb[0:4]", "*"])
    assert af["mce0"]["data"]["err"].shape == (60, 0)
    fb = af["mce0"]["data"]["fb"]
    assert fb.shape[1] == 5  # channels 0,1,2,3,4
    assert af["array"]["frame"]["utc"] is not None


def test_load_with_single_time_bound(load):
    tearly = parse_iso("2000-01-01T00:00:00Z")
    tlate = parse_iso("2099-01-01T00:00:00Z")

    # start time bound: file is in range
    af = load(tearly, None, None)
    assert af.to_dict()

    # start time bound: file too far in past, returns empty
    af = load(tlate, None, None)
    assert not af.to_dict()

    # end time bound: file is in range
    af = load(None, tlate, None)
    assert af.to_dict()

    # start > end should error
    with pytest.raises(OSError):
        load(
            parse_iso("2026-01-01T00:00:00Z"),
            parse_iso("2000-01-01T00:00:00Z"),
            None,
        )


def test_load_with_both_bounds(load):
    t1 = parse_iso("2018-01-01T00:00:00Z")
    t2 = parse_iso("2050-01-02T00:00:00Z")
    af = load(t1, t2, None)

    nsamp_bounded = len(af["mce0"]["data"]["fb"])

    # wider window
    af = load(None, None, None)
    nsamp_all = len(af["mce0"]["data"]["fb"])

    assert nsamp_bounded <= nsamp_all
    assert nsamp_bounded > 0


def test_load_with_both_bounds_and_filter(load):
    # out-of-range times: returns empty, not error
    af = load(
        parse_iso("2024-01-01T00:00:00Z"),
        parse_iso("2024-01-02T00:00:00Z"),
        ["mce0.data.fb[0:5]"],
    )
    assert not af.to_dict()

    af = load(
        parse_iso("2018-01-01T00:00:00Z"),
        parse_iso("2024-01-02T00:00:00Z"),
        ["mce0.data.fb[0:5]"],
    )

    (nsamp, nchan) = af["mce0"]["data"]["fb"].shape
    assert nsamp > 0
    assert nchan == 6


def test_load_out_of_range_returns_empty(load):
    # dates far in the past: no files match, returns empty
    af = load(
        parse_iso("2000-01-01T00:00:00Z"),
        parse_iso("2000-01-02T00:00:00Z"),
        None,
    )
    assert not af.to_dict()

    # dates far in the future: same
    af = load(
        parse_iso("2099-01-01T00:00:00Z"),
        parse_iso("2099-01-02T00:00:00Z"),
        None,
    )
    assert not af.to_dict()


def test_stream_matches_load_filtered():
    # Use filtered registers on the first arcfile so memory stays bounded on large files.
    first_file = sorted(
        p for p in Path(TEST_DIR).iterdir() if ".dat" in p.name and not p.name.endswith(".part")
    )[0]
    filters = ["array.frame.utc", "mce0.data.fb[0:3]"]

    expected = ArcFile.load(first_file, filters=filters)
    fb = expected["mce0"]["data"]["fb"]
    assert fb.ndim == 2 and fb.shape[0] > 0 and fb.shape[1] == 4

    # Verify multi-channel columns match single-channel reads.
    for ch in range(4):
        col = ArcFile.load(first_file, filters=[f"mce0.data.fb[{ch}]"])["mce0"]["data"]["fb"]
        assert np.array_equal(fb[:, ch], col)

    # Verify ArcFile.stream yields identical data to ArcFile.load.
    with ArcFile.stream(first_file, filters=filters, batch_size=100) as stream:
        chunks_fb = [chunk["mce0"]["data"]["fb"] for chunk in stream]
        assert stream.finished
    assert np.array_equal(np.concatenate(chunks_fb, axis=0), fb)
