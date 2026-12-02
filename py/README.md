# Python bindings (`arcfile`)

Python bindings for `arcfile-rs` built with PyO3 and `numpy`.

## Complete load

```python
from arcfile import ArcFile

af = ArcFile.load("/path/to/arcs", t1=None, t2=None, filters=["array.frame.utc"])
utc = af["array"]["frame"]["utc"]
```

## Streaming and parallel reading

`ArcFile.stream` shares the same `path`, `t1`, `t2`, and `filters` arguments as `ArcFile.load` and yields `ArcFile` chunks as an iterator and context manager:

```python
from arcfile import ArcFile

# Chunked reading of a file, list of files, or directory
with ArcFile.stream("/path/to/arcs", filters=["mce0.data.fb[0:3]"], batch_size=64) as stream:
    for chunk in stream:
        fb = chunk["mce0"]["data"]["fb"]  # chunk.paths identifies the source file

# Live tailing of a growing .dat.gz.part file
with ArcFile.stream("live.dat.gz.part", filters=["array.frame.record"], follow=True) as stream:
    for chunk in stream:
        rec = chunk["array"]["frame"]["record"]
```

- `ArcFile.stream(path, t1=None, t2=None, filters=None, *, batch_size=64, follow=False, poll_interval=0.05)`: opens one file (optionally following as it grows), a list of files, or a directory filtered by `t1`/`t2` for parallel chunked reading.
- `ArcStream` yields `ArcFile` chunks in `for chunk in stream:` loops, sleeping up to `poll_interval` seconds while waiting for new frames or parallel workers (handling Ctrl-C cleanly).
- For non-blocking GUI or event-loop callers, `stream.poll()` returns the next available `ArcFile` chunk or `None` without waiting, and `stream.finished` reports when the stream is exhausted or closed.
- `stream.close()` (also called on context-manager exit) releases any open file or parallel Rayon worker pool.

## Building & stubs

```bash
uv build py/
cargo run --manifest-path py/Cargo.toml --bin stub_gen
```
