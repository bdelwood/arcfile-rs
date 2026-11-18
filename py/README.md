# Python bindings (`arcfile`)

Python bindings for `arcfile-rs` built with PyO3 and `numpy`.

## Complete load

```python
from arcfile import ArcFile

af = ArcFile.load("/path/to/arcs", t1=None, t2=None, filters=["array.frame.utc"])
utc = af["array"]["frame"]["utc"]
```

## Streaming and parallel polling

`ArcFileLoader` shares filters and time range across `load`, growing-file streaming, and parallel multi-file reads, and supports context-manager cleanup:

```python
from arcfile import ArcFileLoader, ReadStatus

with ArcFileLoader(filters=["array.frame.record"]) as loader:
    loader.open("live.dat.gz.part", follow=True)
    while True:
        batch = loader.poll(64)
        if batch.nframes:
            rec = batch.data["array"]["frame"]["record"]
        if batch.status == ReadStatus.Finished:
            break
```

- `open(path, follow=False)`: opens one file (optionally following as it grows) or a list of complete regular files for parallel reading. A failed `open` leaves any previous read intact.
- `poll(max_frames)`: returns a `ReadBatch(data, nframes, status, source_index)` without blocking on writers; `status` is one of `ReadStatus.More`, `Pending`, `FileFinished`, or `Finished`.
- `close()`: releases any open file or parallel Rayon worker pool (also called on context-manager exit).
- `load(path)`: loads complete files/directories independently of any active `open` read.

## Building & stubs

```bash
uv build py/
cargo run --manifest-path py/Cargo.toml --bin stub_gen
```
