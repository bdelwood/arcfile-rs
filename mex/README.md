# MATLAB interface

Put the built `readarc_rs` MEX on your MATLAB path. For pipeline channel
conventions (`(...)` 1-based indexing) and UTC unpacking, wrap `readarc_rs`
through `load_arc(..., 'USE_RUST', true)` or `ArcLoader`.

## Operations

- **Complete load (default):** operation is optional (`'load'` as 5th argument):
  ```matlab
  data = readarc_rs(path);
  data = readarc_rs(path, t1, t2, filters);
  data = readarc_rs(path, t1, t2, filters, 'load');
  ```
- **Streaming a single file (`.dat`, `.gz`, `.bz2`, or `.part`):**
  `'open'` ignores `t1`/`t2` (those only apply to directory scans in `'load'`).
  ```matlab
  h = readarc_rs(path, [], [], filters, 'open', true);  % follow=true for growing file
  cleanup = onCleanup(@() readarc_rs(h, 'close'));
  while true
      [data, status, nframes] = readarc_rs(h, 64, 'poll');
      % Process data for every status, including 'pending' and 'finished'.
      if strcmp(status, 'finished')
          break
      elseif strcmp(status, 'pending')
          pause(0.1)
      end
  end
  clear cleanup
  ```
- **Parallel multi-file polling:** pass a cell array of complete files to `'open'`
  (`follow=false`, the default). The 4th output `source` is the 1-based file
  index (`0` when no file produced a batch); `'file_finished'` marks one file's
  end and `'finished'` ends the set. Keep `max_frames` fixed after the first poll.
- **Reopen:** reuse an existing handle via
  `h = readarc_rs(path, [], [], {}, 'open', h, follow)` (slots 2–4 are ignored
  on reopen; the handle keeps its original filters).
- **Lifecycle:** active handles lock the MEX (including after a terminal `'poll'`
  error) until closed with `readarc_rs(h, 'close')` or `onCleanup`.

## Tests

With `readarc_rs` on your MATLAB path:

```matlab
assertSuccess(runtests('mex/tests'));
```
