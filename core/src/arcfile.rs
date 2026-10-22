mod read;

use self::read::{OpenFile, ReadState, init_rayon_pool};
use crate::error::{ArcError, ArcResult};
use crate::register::{RegData, RegValues};
use crate::regmap::{Endianness, RegBlockSpec};
use indexmap::IndexMap;
use jiff::{Timestamp, ToSpan, civil::DateTime, tz::TimeZone};
use log::{debug, info, trace};
use rayon::prelude::*;
use std::fs;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Instant;

pub use crate::regmap::RegType;

#[derive(Clone, Copy, Default)]
pub struct ArcHeader {
    pub frame_len: usize,
    pub frame0_ofs: usize,
    arrmap_rev: u32,
    endianness: Endianness,
    raw: [u32; 6],
}

#[derive(Default)]
pub struct ArcFile {
    pub header: ArcHeader,
    pub registers: IndexMap<String, Register>,
}

pub struct Register {
    pub spec: RegBlockSpec,
    data: Option<RegData<RegValues>>,
}

impl Register {
    pub fn data(&self) -> Option<&RegData<RegValues>> {
        self.data.as_ref()
    }
}

#[derive(Debug, Clone)]
enum FileType {
    Plain,
    Gzip,
    Bzip2,
}

#[derive(Debug, Clone)]
pub struct FilterSpec {
    map: Option<String>,
    board: Option<String>,
    block: Option<String>,
    channels: Option<Vec<usize>>,
}

impl FilterSpec {
    pub fn matches(&self, r: &RegBlockSpec) -> bool {
        // Match on all parts
        part_match(&r.map_name, self.map.as_deref())
            && part_match(&r.board_name, self.board.as_deref())
            && part_match(&r.block_name, self.block.as_deref())
    }
}

// copy C behavior wrt wildcards and missing values
fn part_match(value: &str, filt: Option<&str>) -> bool {
    // If this filter part is missing, match all
    let Some(f) = filt else { return true };
    // If it is an empty string, match all
    if f.is_empty() {
        return true;
    };

    // Look for requested filter before *
    if let Some(prefix) = f.strip_suffix("*") {
        // match on prefix
        return value.starts_with(prefix);
    }

    // exact match for what is left
    value == f
}

/// Parse channel selection filter
///
/// eg board.map.block[1:2]
/// board.map.block[1,2,3]
fn parse_chsel(chsel: &str) -> ArcResult<Vec<usize>> {
    let mut channels = Vec::new();

    for part in chsel.split(",") {
        let part = part.trim();
        // If split_once is not None, we have a range of channel
        // use parse to parse string into usize
        if let Some((start, end)) = part.split_once(":") {
            let start: usize = start.trim().parse().map_err(|_| {
                ArcError::InvalidInput(format!("invalid channel range start: {}", start))
            })?;
            let end: usize = end.trim().parse().map_err(|_| {
                ArcError::InvalidInput(format!("invalid channel range end: {}", end))
            })?;

            // slight change from C implementation
            // instead of silently ignoring, raise error
            if start > end {
                return Err(ArcError::InvalidInput("invalid channel selector".into()));
            }
            channels.extend(start..=end);
        // otherwise, we have a single channel
        } else {
            let idx: usize = part
                .parse()
                .map_err(|_| ArcError::InvalidInput(format!("invalid channel index: {part}")))?;
            channels.push(idx);
        };
    }

    channels.sort_unstable();
    channels.dedup();
    Ok(channels)
}

/// Enable conversion from string to typed FilterSpec
impl FromStr for FilterSpec {
    type Err = ArcError;

    fn from_str(s: &str) -> ArcResult<Self> {
        // split parts, map.board.block
        // where block has optional channel selection: `[:]`
        let mut parts = s.split('.');

        // step through map, board, block and convert to string
        let map = parts.next().filter(|p| !p.is_empty()).map(str::to_string);
        let board = parts.next().filter(|p| !p.is_empty()).map(str::to_string);
        let block_with_chsel = parts.next().filter(|p| !p.is_empty());

        // parse block and ch
        let (block, channels) = match block_with_chsel {
            // pattern match to Some block
            Some(b) => {
                if let Some((name, rest)) = b.split_once('[') {
                    let rest = rest.strip_suffix(']').ok_or_else(|| {
                        // NB: this is a divergence in behavior from the C implementation
                        // arguably it's a bug to accept chsel strings that are malformed
                        ArcError::InvalidInput("missing closing ']'".into())
                    })?;

                    // not sure this is needed, but check if empty
                    let name = if name.is_empty() {
                        None
                    } else {
                        Some(name.to_string())
                    };

                    let channels = if rest.is_empty() {
                        // handle channel selection filters like []
                        Some(vec![])
                    } else {
                        // otherwise, extract channel selection into vec of usize
                        Some(parse_chsel(rest)?)
                    };

                    // "rest" is everything outside of name
                    // parse using
                    (name, channels)
                } else {
                    (Some(b.to_string()), None)
                }
            }
            // If no block, no channel sel either
            None => (None, None),
        };

        Ok(Self {
            map,
            board,
            block,
            channels,
        })
    }
}

impl TryFrom<&Path> for FileType {
    type Error = ArcError;

    fn try_from(path: &Path) -> Result<Self, Self::Error> {
        let mut ext = path.extension().and_then(|e| e.to_str());
        if ext == Some("part") {
            ext = path
                .file_stem()
                .and_then(|s| Path::new(s).extension())
                .and_then(|e| e.to_str());
        }
        let ext = ext.ok_or_else(|| {
            ArcError::Format(format!("missing file extension: \"{}\"", path.display()))
        })?;
        match ext {
            "gz" => Ok(Self::Gzip),
            "bz2" => Ok(Self::Bzip2),
            "dat" => Ok(Self::Plain),
            _ => Err(ArcError::Format(format!(
                "unknown extension .{ext}: \"{}\"",
                path.display()
            ))),
        }
    }
}

pub fn list_and_sort(path: &Path, range: &RangeInclusive<Timestamp>) -> ArcResult<Vec<PathBuf>> {
    let mut entries: Vec<_> = fs::read_dir(path)?
        .filter_map(|res| {
            // Handle any DirEntries that are Err
            let path = res.ok()?.path();
            let name = path.file_name()?.to_str()?;
            // Filter out incomplete .part files and non-arcfiles
            if name.ends_with(".part") || !name.contains(".dat") {
                return None;
            }
            // skip files with unknown extensions
            if FileType::try_from(path.as_path()).is_err() {
                return None;
            }

            // parse date from filename
            let time = DateTime::strptime("%Y%m%d_%H%M%S", path.file_prefix()?.to_str()?)
                .ok()
                // if datetime conversion worked, convert to timestamp
                .and_then(|dt| TimeZone::UTC.to_timestamp(dt).ok())
                // if conversion fails, skip by returning None to filter_map
                .or_else(|| {
                    trace!("Skipping {:?}", name);
                    None
                })?;

            // Map to timestamp, pathbuf tuple
            Some((time, path))
        })
        .collect();

    // sort by timestamp parsed from filename
    entries.sort_by_key(|(t, _)| *t);

    // Get the first file before the time range
    // exclude if over a day ago
    // Matches C impl, `fileset.c`, line 175
    // find stops at first
    let pre: Option<PathBuf> = entries
        .iter()
        .rev()
        .find(|(t, _)| (t < range.start()) && (*t > *range.start() - 24.hours()))
        .map(|(_, p)| p.clone());

    // Exclude any files outside of requested date range
    let fis: Vec<_> = pre
        .into_iter()
        .chain(
            entries
                .into_iter()
                .filter(|(t, _)| range.contains(t))
                .map(|(_, p)| p),
        )
        .collect();

    Ok(fis)
}

// Nested map to represent arcfile hierarchy
type RegisterTree = IndexMap<String, IndexMap<String, IndexMap<String, RegData<RegValues>>>>;

/// Loader for ArcFiles
/// Keeps track of requested filters, file search time range, and any ongoing read.
pub struct ArcFileLoader {
    filters: Vec<FilterSpec>,
    timerange: RangeInclusive<Timestamp>,
    read_state: ReadState,
}

impl ArcFileLoader {
    pub fn new(timerange: RangeInclusive<Timestamp>, filters: &[&str]) -> ArcResult<Self> {
        if timerange.start() > timerange.end() {
            return Err(ArcError::Format("start time is after end time".into()));
        }
        let filters: Vec<FilterSpec> = filters
            .iter()
            .map(|f| f.parse())
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            filters,
            timerange,
            read_state: ReadState::Closed,
        })
    }

    /// Open one file (optionally following as it grows) or several complete files for polling.
    /// Replaces any previous read only if opening succeeds.
    pub fn open<P: AsRef<Path>>(&mut self, paths: &[P], follow: bool) -> ArcResult<()> {
        self.read_state.open(paths, follow)
    }

    /// Read up to `max_frames` newly complete frames without waiting for a writer.
    /// Input/format errors close the read; invalid limits leave it usable.
    pub fn poll(&mut self, max_frames: usize) -> ArcResult<ReadBatch> {
        self.read_state.poll(max_frames, &self.filters)
    }

    /// Release any open file or parallel workers, retaining loader settings.
    pub fn close(&mut self) {
        self.read_state = ReadState::Closed;
    }

    /// Load complete files independently of any file opened for polling.
    pub fn load(&self, paths: &[PathBuf]) -> ArcResult<ArcFile> {
        init_rayon_pool();
        let t0 = Instant::now();

        // flatten paths
        let paths: Vec<PathBuf> = paths
            .iter()
            .map(|p| {
                // if the directory/path doesn't exist, error out
                if !p.exists() {
                    return Err(ArcError::Io(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        format!("path does not exist: {}", p.display()),
                    )));
                }
                // if directory, list and sort, trim to within timerange
                if p.is_dir() {
                    list_and_sort(p, &self.timerange)

                // otherwise, for individual files, just stuff into Vec
                } else {
                    Ok(vec![p.clone()])
                }
            })
            .collect::<ArcResult<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect();

        debug!(
            "list_and_sort: {:.2}s, {} files",
            t0.elapsed().as_secs_f64(),
            paths.len()
        );
        let t1 = std::time::Instant::now();

        if paths.is_empty() {
            info!("Selected zero files.");
            return Ok(ArcFile::default());
        }

        // parallel open
        let filters = &self.filters;
        let afs = paths
            .par_iter()
            .map(|p| ArcFile::open(p, filters))
            .collect::<ArcResult<Vec<_>>>()?;

        trace!("par_iter open: {:.2}s", t1.elapsed().as_secs_f64());
        let t2 = std::time::Instant::now();

        // merge individual arcfiles into one virtual arcfile
        let af = ArcFile::concatenate(afs)?;

        trace!("concatenate: {:.2}s", t2.elapsed().as_secs_f64());

        Ok(af)
    }
}

/// The condition that stopped a bounded read. A pending batch can contain frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadStatus {
    /// The requested frame limit was reached; poll again to check for more data.
    More,
    /// No more batches are ready right now (writer has not flushed or parallel workers are busy).
    Pending,
    /// One source file ended; other files may still be active.
    FileFinished,
    /// The archive ended cleanly. Subsequent polls return an empty finished batch.
    Finished,
}

/// Newly completed frames and the reason polling stopped.
pub struct ReadBatch {
    pub data: ArcFile,
    /// Number of complete frames consumed, even when no registers matched.
    pub nframes: usize,
    pub status: ReadStatus,
    /// Zero-based source file index for a parallel read; absent for one file.
    pub source_index: Option<usize>,
}

impl ReadBatch {
    pub(super) fn empty(status: ReadStatus) -> Self {
        Self {
            data: ArcFile::default(),
            nframes: 0,
            status,
            source_index: None,
        }
    }
}

impl ArcFile {
    pub fn open(path: &Path, filters: &[FilterSpec]) -> ArcResult<Self> {
        let fname = path.file_name().and_then(|f| f.to_str()).unwrap_or("?");
        info!("Opening arcfile {:?}.", fname);
        let t0 = Instant::now();
        let result = OpenFile::open(path, false)
            .and_then(|mut f| f.read_batch(None, filters))
            .map(|b| b.data);
        debug!("[{}] total open: {:.2}s", fname, t0.elapsed().as_secs_f64());
        result
    }

    /// Organize registers into a map.board.block tree.
    /// Data is already unpacked
    /// This should just reorganize ownership.
    pub fn into_tree(&mut self) -> RegisterTree {
        // Build nested IndexMap
        let mut root = RegisterTree::new();

        // Loop over register indexmap items
        for (name, reg) in self.registers.iter_mut() {
            let parts: Vec<&str> = name.split('.').collect();
            // ignore registers which don't have map.board.block
            // Should this raise an error?
            if parts.len() < 3 {
                continue;
            }

            // extract actual data and build nested IndexMap
            if let Some(data) = reg.data.take() {
                root.entry(parts[0].to_string())
                    .or_default()
                    .entry(parts[1].to_string())
                    .or_default()
                    .insert(parts[2].to_string(), data);
            }
        }
        root
    }

    /// Take individually loaded arcfiles
    /// and concatenate them into a single, contiguous "virtual" arcfile.
    pub fn concatenate(files: Vec<Self>) -> ArcResult<Self> {
        let mut all_files: Vec<Self> = files.into_iter().collect();

        // belt-and-suspenders check
        // we shouldn't reach here normally, as we return an empty/default ArcFile when no files are found
        if all_files.is_empty() {
            return Err(ArcError::Format("No files.".to_string()));
        }
        if all_files.len() == 1 {
            // unwrap should be fine here, as all_files should not be empty
            return Ok(all_files.pop().unwrap());
        }

        // build virtual arcfile header
        let header = ArcHeader {
            frame_len: all_files[0].header.frame_len,
            frame0_ofs: all_files[0].header.frame0_ofs,
            arrmap_rev: all_files[0].header.arrmap_rev,
            endianness: all_files[0].header.endianness,
            raw: all_files[0].header.raw,
        };

        // For each register, collect data from all files then concatenate
        // in one allocation. Like C's pre-allocate-for-total approach.
        // collect parts sequentially
        // just moves pointers by using take
        let reg_names: Vec<String> = all_files[0].registers.keys().cloned().collect();
        let parts_by_reg: Vec<(String, RegBlockSpec, Vec<RegData<RegValues>>)> = reg_names
            .into_iter()
            .filter_map(|name| {
                let parts: Vec<RegData<RegValues>> = all_files
                    .iter_mut()
                    .filter_map(|af| af.registers.get_mut(&name)?.data.take())
                    .collect();

                // return early if we've got nothing
                if parts.is_empty() {
                    return None;
                }

                // reconstruct spec
                let spec = all_files
                    .iter()
                    .find_map(|af| af.registers.get(&name).map(|r| r.spec.clone()))
                    .unwrap();

                Some((name, spec, parts))
            })
            .collect();

        // do actual concatenation
        // by stuffing virtual arcfile into IndexMap
        // we've got rayon in scope, might as well use it
        let registers: IndexMap<String, Register> = parts_by_reg
            .into_par_iter()
            .map(|(name, spec, parts)| {
                let data = if parts.len() == 1 {
                    parts.into_iter().next().unwrap()
                } else {
                    RegData::concatenate(parts)
                };
                (
                    name,
                    Register {
                        spec,
                        data: Some(data),
                    },
                )
            })
            .collect();

        Ok(ArcFile { header, registers })
    }

    // Methods for interfacing with flat register map
    pub fn get(&self, name: &str) -> ArcResult<&Register> {
        self.registers
            .get(name)
            .ok_or_else(|| ArcError::RegMap(name.to_string()))
    }
    pub fn get_mut(&mut self, name: &str) -> ArcResult<&mut Register> {
        self.registers
            .get_mut(name)
            .ok_or_else(|| ArcError::RegMap(name.to_string()))
    }

    /// List register names.
    pub fn register_names(&self) -> Vec<&String> {
        self.registers.keys().collect()
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn list_and_sort_includes_file_before_range_start() {
        // use tempfile
        let dir = tempfile::tempdir().unwrap();

        // create empty files with arcfile-style names
        // intentionally out of order
        let names = [
            "20240103_000000.dat",
            "20240101_000000.dat",
            "20240102_120000.dat",
            "20240102_000000.dat",
            "20240104_000000.dat",
            "readme.txt",              // should be ignored
            "20240104_000000.dat.zip", // should also be ignored
        ];
        for name in &names {
            std::fs::File::create(dir.path().join(name)).unwrap();
        }

        // set up list_and_sort
        let start = Timestamp::from_str("2024-01-02T12:00:00Z").unwrap();
        let end = Timestamp::from_str("2024-01-03T23:59:59Z").unwrap();
        let range = start..=end;

        let files = list_and_sort(dir.path(), &range).unwrap();
        // unpack file stems
        let stems: Vec<&str> = files
            .iter()
            .filter_map(|p| p.file_name()?.to_str())
            .collect();

        // Jan 1 is before range and excluded because it's over a day before
        assert!(!stems.contains(&"20240101_000000.dat"));
        // Jan 2 midnight is before range and is included as the "pre" file
        assert!(stems.contains(&"20240102_000000.dat"));
        // Jan 2 and 3 are in range
        assert!(stems.contains(&"20240102_120000.dat"));
        assert!(stems.contains(&"20240103_000000.dat"));
        // Jan 4 is after range
        assert!(!stems.contains(&"20240104_000000.dat"));
        // non-arcfiles excluded
        assert!(!stems.contains(&"readme.txt"));
        assert!(!stems.contains(&"20240104_000000.dat.zip"));
    }

    #[test]
    fn part_match_handles_edge_cases() {
        // None filter matches anything
        assert!(part_match("mce0", None));
        assert!(part_match("anything", None));

        // empty string matches anything
        assert!(part_match("mce0", Some("")));

        // exact match
        assert!(part_match("mce0", Some("mce0")));
        assert!(!part_match("mce01", Some("mce0")));

        // wildcard prefix
        assert!(part_match("mce0", Some("mce*")));
        assert!(part_match("mce12", Some("mce*")));
        assert!(!part_match("antenna", Some("mce*")));

        // bare * matches everything
        assert!(part_match("anything", Some("*")));
    }

    #[test]
    fn concatenate_single_file_returns_as_is() {
        // build a minimal ArcFile with one register
        // Mock indexmap and spec
        let mut registers = IndexMap::new();
        let tw = 0x2000 | 0x20000C;
        let spec = RegBlockSpec::new(
            "t".into(),
            "b".into(),
            "r".into(),
            [tw, 0x0F, 0, 0, 2, 1],
            0,
        )
        .unwrap();

        registers.insert(
            "t.b.r".to_string(),
            Register {
                spec,
                data: Some(RegData {
                    nchan: 2,
                    nsamp: 3,
                    reg_type: RegType::UChar,
                    storage: RegValues::U8(vec![1, 2, 3, 10, 20, 30]),
                }),
            },
        );

        // manually construct Arcfile
        let af = ArcFile {
            header: ArcHeader {
                frame_len: 100,
                frame0_ofs: 24,
                arrmap_rev: 0,
                endianness: Endianness::Little,
                raw: [0; 6],
            },
            registers,
        };

        // Check that concatenating a single file returns itself
        let merged = ArcFile::concatenate(vec![af]).unwrap();

        // should pass through without extra allocation
        let reg = merged.get("t.b.r").unwrap();
        let data = reg.data.as_ref().unwrap();
        assert_eq!(data.nsamp, 3);
        assert_eq!(data.nchan, 2);

        match &data.storage {
            RegValues::U8(v) => assert_eq!(v, &vec![1, 2, 3, 10, 20, 30]),
            _ => panic!("expected U8"),
        }
    }
}
