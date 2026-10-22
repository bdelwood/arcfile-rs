//! File decoding, incremental polling, and parallel streaming state for `ArcFileLoader`.

use super::{ArcFile, ArcHeader, FileType, FilterSpec, ReadBatch, ReadStatus, Register};
use crate::MAX_RAYON_THREADS;
use crate::error::{ArcError, ArcResult};
use crate::register::{Buffer, RegData};
use crate::regmap::{Endianness, RegBlockSpec, parse_regmap};
use bzip2::bufread::BzDecoder;
use flate2::bufread::GzDecoder;
use log::{debug, info, warn};
use rayon::prelude::*;
use std::fs::{self, File};
use std::io::{BufReader, ErrorKind, Read, Seek, SeekFrom};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::mpsc::{Receiver, TryRecvError, sync_channel};
use std::thread::{self, JoinHandle};

const CHUNK_FRAMES: usize = 64;
const HEADER_LEN: usize = 24;

#[repr(u32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArchiveRecordType {
    Size = 0,
    ArrayMap = 1,
    Frame = 2,
}

impl TryFrom<u32> for ArchiveRecordType {
    type Error = ArcError;

    fn try_from(v: u32) -> Result<Self, Self::Error> {
        match v {
            0 => Ok(ArchiveRecordType::Size),
            1 => Ok(ArchiveRecordType::ArrayMap),
            2 => Ok(ArchiveRecordType::Frame),
            _ => Err(ArcError::Format(format!("Unknown record type: {v}"))),
        }
    }
}

pub(crate) fn init_rayon_pool() {
    rayon::ThreadPoolBuilder::new()
        .num_threads(MAX_RAYON_THREADS)
        .build_global()
        .ok();
}

type ParallelMessage = (usize, ArcResult<ReadBatch>);

pub(crate) struct ParallelRead {
    // Mutex keeps ArcFileLoader: Sync (required by callers like PyO3 py.detach).
    receiver: Option<Mutex<Receiver<ParallelMessage>>>,
    pool: Option<rayon::ThreadPool>,
    handles: Vec<JoinHandle<()>>,
    max_frames: usize,
    remaining: usize,
}

impl Drop for ParallelRead {
    fn drop(&mut self) {
        // Disconnect channel to wake blocked senders, terminate pool, then join OS threads.
        self.receiver.take();
        self.pool.take();
        for handle in self.handles.drain(..) {
            let _ = handle.join();
        }
    }
}

pub(crate) enum ReadState {
    Closed,
    Single(OpenFile),
    ParallelReady(Vec<PathBuf>),
    ParallelReading(ParallelRead),
}

impl ReadState {
    pub(crate) fn open<P: AsRef<Path>>(&mut self, paths: &[P], follow: bool) -> ArcResult<()> {
        match paths {
            [] => Err(ArcError::InvalidInput(
                "open needs at least one file".into(),
            )),
            [path] => {
                *self = Self::Single(OpenFile::open(path.as_ref(), follow)?);
                Ok(())
            }
            _ if follow => Err(ArcError::InvalidInput(
                "following requires exactly one file".into(),
            )),
            paths => {
                let paths = paths
                    .iter()
                    .map(|p| {
                        let p = p.as_ref();
                        if p.extension() == Some("part".as_ref()) || !fs::metadata(p)?.is_file() {
                            return Err(ArcError::InvalidInput(format!(
                                "parallel reading needs complete regular files: {}",
                                p.display()
                            )));
                        }
                        FileType::try_from(p)?;
                        Ok(p.to_owned())
                    })
                    .collect::<ArcResult<Vec<_>>>()?;
                *self = Self::ParallelReady(paths);
                Ok(())
            }
        }
    }

    pub(crate) fn poll(
        &mut self,
        max_frames: usize,
        filters: &[FilterSpec],
    ) -> ArcResult<ReadBatch> {
        if max_frames == 0 {
            return Err(ArcError::InvalidInput("max_frames must be positive".into()));
        }
        if let Self::ParallelReady(paths) = self {
            let paths = std::mem::take(paths);
            match start_parallel(paths, filters.to_vec(), max_frames) {
                Ok(parallel) => *self = Self::ParallelReading(parallel),
                Err(err) => {
                    *self = Self::Closed;
                    return Err(err);
                }
            }
        }
        let res = match self {
            Self::Closed => return Err(ArcError::InvalidInput("no file is open".into())),
            Self::Single(file) => file.read_batch(Some(max_frames), filters),
            Self::ParallelReading(p) if p.max_frames != max_frames => {
                return Err(ArcError::InvalidInput(
                    "keep the frame limit fixed during a parallel read".into(),
                ));
            }
            Self::ParallelReading(p) => poll_parallel(p),
            Self::ParallelReady(_) => unreachable!(),
        };
        if res.is_err() {
            *self = Self::Closed;
        }
        res
    }
}

/// Run parallel multi-file streaming on a dedicated Rayon pool so blocked channel
/// sends cannot deadlock concurrent `load()` calls and Drop joins all workers.
fn start_parallel(
    paths: Vec<PathBuf>,
    filters: Vec<FilterSpec>,
    max_frames: usize,
) -> ArcResult<ParallelRead> {
    let remaining = paths.len();
    let nworkers = remaining.min(MAX_RAYON_THREADS);
    let (sender, receiver) = sync_channel(2 * nworkers);
    let mut parallel = ParallelRead {
        receiver: Some(Mutex::new(receiver)),
        pool: None,
        handles: Vec::with_capacity(nworkers),
        max_frames,
        remaining,
    };
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(nworkers)
        .panic_handler(|_| {})
        .spawn_handler(|thread| {
            let handle = thread::Builder::new().spawn(move || thread.run())?;
            parallel.handles.push(handle);
            Ok(())
        })
        .build()
        .map_err(std::io::Error::other)?;

    debug!("Starting parallel read of {remaining} arcfiles ({nworkers} workers)");
    pool.spawn(move || {
        let _ =
            paths
                .into_par_iter()
                .enumerate()
                .try_for_each_with(sender, |sender, (index, path)| {
                    let fname = path.file_name().and_then(|f| f.to_str()).unwrap_or("?");
                    info!("Opening arcfile {fname:?}.");
                    OpenFile::open(&path, false)
                        .and_then(|mut file| {
                            loop {
                                let batch = file.read_batch(Some(max_frames), &filters)?;
                                let done = batch.status == ReadStatus::Finished;
                                if sender.send((index, Ok(batch))).is_err() {
                                    return Ok(ControlFlow::Break(()));
                                }
                                if done {
                                    return Ok(ControlFlow::Continue(()));
                                }
                            }
                        })
                        .unwrap_or_else(|err| {
                            warn!("[{fname}] failed reading arcfile: {err}");
                            let _ = sender.send((index, Err(err)));
                            ControlFlow::Break(())
                        })
                });
    });
    parallel.pool = Some(pool);
    Ok(parallel)
}

fn poll_parallel(parallel: &mut ParallelRead) -> ArcResult<ReadBatch> {
    if parallel.remaining == 0 {
        return Ok(ReadBatch::empty(ReadStatus::Finished));
    }
    let receiver = parallel
        .receiver
        .as_mut()
        .expect("receiver present until Drop")
        .get_mut()
        .unwrap_or_else(|e| e.into_inner());
    match receiver.try_recv() {
        Ok((index, Ok(mut batch))) => {
            batch.source_index = Some(index);
            if batch.status == ReadStatus::Finished {
                batch.status = ReadStatus::FileFinished;
                parallel.remaining -= 1;
            }
            Ok(batch)
        }
        Ok((_, Err(error))) => Err(error),
        Err(TryRecvError::Empty) => Ok(ReadBatch::empty(ReadStatus::Pending)),
        Err(TryRecvError::Disconnected) => Err(ArcError::Format(format!(
            "parallel read ended with {} unfinished archive(s)",
            parallel.remaining
        ))),
    }
}

/// Parse the fixed 24-byte arcfile header.
fn read_header(buf: &[u8; HEADER_LEN]) -> ArcResult<ArcHeader> {
    let mut header: [u32; 6] =
        std::array::from_fn(|i| u32::from_le_bytes(buf[i * 4..(i + 1) * 4].try_into().unwrap()));

    // Like in RWO's implementation, if we're le, this will be small.
    let header_endian = if header[0] <= 0x00010000 {
        Endianness::native()
    } else {
        header.iter_mut().for_each(|h| *h = h.swap_bytes());
        Endianness::native().swap()
    };

    let ArchiveRecordType::Size = ArchiveRecordType::try_from(header[1])? else {
        return Err(ArcError::Corrupted(
            "Malformed arcfile: size should be first record.".to_string(),
        ));
    };
    let ArchiveRecordType::ArrayMap = ArchiveRecordType::try_from(header[4])? else {
        return Err(ArcError::Corrupted(
            "Malformed arcfile: array map should be second record.".to_string(),
        ));
    };
    if header[0] != 12 || header[2] < 16 || !(12..=u32::MAX - 12).contains(&header[3]) {
        return Err(ArcError::Corrupted("invalid archive lengths".into()));
    }
    Ok(ArcHeader {
        frame_len: (header[2] - 8) as usize,
        frame0_ofs: (header[3] + 12) as usize,
        endianness: header_endian,
        arrmap_rev: header[1],
        raw: header,
    })
}

/// Read the uncompressed size from a gzip file's 4-byte trailer (<4 GiB only).
fn gz_uncompressed_size(path: &Path) -> Option<usize> {
    let mut f = File::open(path).ok()?;
    f.seek(SeekFrom::End(-4)).ok()?;
    let mut buf = [0u8; 4];
    f.read_exact(&mut buf).ok()?;
    Some(u32::from_le_bytes(buf) as usize)
}

/// Estimate nframes for pre-allocation (exact for plain/gz, 4x heuristic for bz2).
fn estimate_nframes(path: &Path, header: &ArcHeader) -> usize {
    if path.extension() == Some("part".as_ref()) {
        return CHUNK_FRAMES;
    }
    let fsize = fs::metadata(path).map(|m| m.len() as usize).unwrap_or(0);
    match FileType::try_from(path).ok() {
        Some(FileType::Gzip) if fsize > u32::MAX as usize / 4 => 3000,
        Some(FileType::Gzip) => gz_uncompressed_size(path)
            .and_then(|size| size.checked_sub(header.frame0_ofs))
            .filter(|&rem| rem > 0)
            .map_or(CHUNK_FRAMES, |rem| rem / header.frame_len),
        Some(FileType::Bzip2) if fsize > header.frame0_ofs => {
            ((fsize - header.frame0_ofs) * 4 / header.frame_len).max(1)
        }
        _ if fsize > header.frame0_ofs => (fsize - header.frame0_ofs) / header.frame_len,
        _ => CHUNK_FRAMES,
    }
}

struct FileInput(File, bool);

/// Keep temporary EOF distinct from decoder completion while following.
impl Read for FileInput {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self.0.read(buf)? {
            0 if !buf.is_empty() && self.1 => Err(ErrorKind::WouldBlock.into()),
            count => Ok(count),
        }
    }
}

struct Selection {
    spec: RegBlockSpec,
    channels: Option<Vec<usize>>,
}

enum Phase {
    Header,
    RegMap(ArcHeader),
    Frames {
        header: ArcHeader,
        selection: Vec<Selection>,
        est: usize,
    },
    Finished,
}

/// Persistent decoding state shared by complete loads and polling.
/// Following assumes append-only input and a single compression member.
pub(crate) struct OpenFile {
    reader: Box<dyn Read + Send + Sync>,
    path: PathBuf,
    follow: bool,
    phase: Phase,
    buf: Vec<u8>,
    pos: usize,
}

impl OpenFile {
    pub(crate) fn open(path: &Path, follow: bool) -> ArcResult<Self> {
        let fi_type = FileType::try_from(path)?;
        let file = File::open(path)?;
        if !file.metadata()?.is_file() {
            return Err(ArcError::InvalidInput(format!(
                "expected a regular file: {}",
                path.display()
            )));
        }
        let r = BufReader::with_capacity(32 * 1024, FileInput(file, follow));
        let reader: Box<dyn Read + Send + Sync> = match fi_type {
            FileType::Gzip => Box::new(GzDecoder::new(r)),
            FileType::Bzip2 => Box::new(BzDecoder::new(r)),
            FileType::Plain => Box::new(r),
        };
        Ok(Self {
            reader,
            path: path.to_owned(),
            follow,
            phase: Phase::Header,
            buf: vec![0; HEADER_LEN],
            pos: 0,
        })
    }

    /// Read frames from the open archive (`None` reads the complete file; `Some` bounds a poll).
    pub(crate) fn read_batch(
        &mut self,
        max_frames: Option<usize>,
        filters: &[FilterSpec],
    ) -> ArcResult<ReadBatch> {
        if matches!(self.phase, Phase::Finished) {
            return Ok(ReadBatch::empty(ReadStatus::Finished));
        }
        if !self.prepare(filters)? {
            return Ok(ReadBatch::empty(ReadStatus::Pending));
        }
        let Phase::Frames {
            header,
            selection,
            est,
        } = &self.phase
        else {
            unreachable!("prepare guarantees Frames phase");
        };
        let alloc = |cap| -> Vec<RegData<Buffer>> {
            selection
                .iter()
                .map(|r| {
                    RegData::new(
                        &r.spec,
                        r.channels.clone(),
                        if r.spec.do_arc() { cap } else { 0 },
                    )
                })
                .collect()
        };

        let limit = max_frames.unwrap_or(usize::MAX);
        let mut buffers: Option<Vec<RegData<Buffer>>> = None;
        let mut nframes = 0;
        let mut status = ReadStatus::More;
        while nframes < limit {
            match fill(self.reader.as_mut(), &mut self.buf, &mut self.pos)? {
                Fill::Ready => {
                    let buffers = buffers.get_or_insert_with(|| {
                        alloc(max_frames.map_or(*est, |n| n.min((*est).max(1))))
                    });
                    for (r, reg_data) in selection.iter().zip(buffers) {
                        if r.spec.do_arc() {
                            reg_data.scatter_frame(&self.buf);
                        }
                    }
                    nframes += 1;
                    self.pos = 0;
                }
                Fill::Pending => {
                    status = ReadStatus::Pending;
                    break;
                }
                Fill::End if self.pos == 0 => {
                    status = ReadStatus::Finished;
                    break;
                }
                Fill::End => {
                    return Err(ArcError::Corrupted(
                        "archive ended with an incomplete frame".into(),
                    ));
                }
            }
        }
        // Preserve the ordinary loader's empty register arrays for a completed zero-frame file.
        if max_frames.is_none() && status == ReadStatus::Finished && buffers.is_none() {
            buffers = Some(alloc(0));
        }
        let data = buffers.map_or_else(ArcFile::default, |buffers| ArcFile {
            header: *header,
            registers: selection
                .iter()
                .zip(buffers)
                .map(|(r, reg_data)| {
                    (
                        r.spec.full_name(),
                        Register {
                            spec: r.spec.clone(),
                            data: Some(reg_data.finish()),
                        },
                    )
                })
                .collect(),
        });
        if status == ReadStatus::Finished {
            self.phase = Phase::Finished;
            self.buf = Vec::new();
        }
        Ok(ReadBatch {
            data,
            nframes,
            status,
            source_index: None,
        })
    }

    /// Parse and validate the header and register map once, retaining partial reads.
    fn prepare(&mut self, filters: &[FilterSpec]) -> ArcResult<bool> {
        while matches!(self.phase, Phase::Header | Phase::RegMap(_)) {
            match fill(self.reader.as_mut(), &mut self.buf, &mut self.pos)? {
                Fill::Pending => return Ok(false),
                Fill::End => {
                    return Err(ArcError::Corrupted(
                        "archive ended with an incomplete header or register map".into(),
                    ));
                }
                Fill::Ready => {}
            }
            self.phase = match self.phase {
                Phase::Header => {
                    let header = read_header(self.buf.as_slice().try_into().unwrap())?;
                    self.buf = vec![0; header.frame0_ofs - HEADER_LEN];
                    Phase::RegMap(header)
                }
                Phase::RegMap(header) => {
                    let selection = select_registers(&self.buf, &header, filters)?;
                    let est = if self.follow {
                        CHUNK_FRAMES
                    } else {
                        estimate_nframes(&self.path, &header)
                    };
                    self.buf = vec![0; header.frame_len];
                    Phase::Frames {
                        header,
                        selection,
                        est,
                    }
                }
                Phase::Frames { .. } | Phase::Finished => unreachable!(),
            };
            self.pos = 0;
        }
        Ok(true)
    }
}

fn select_registers(
    buf: &[u8],
    header: &ArcHeader,
    filters: &[FilterSpec],
) -> ArcResult<Vec<Selection>> {
    let mut selection = Vec::new();
    for spec in parse_regmap(buf, header.endianness)? {
        if spec
            .ofs
            .checked_add(spec.frame_size())
            .is_none_or(|end| end > header.frame_len)
        {
            return Err(ArcError::Corrupted(format!(
                "register {} extends beyond the frame",
                spec.full_name()
            )));
        }
        let channels = if filters.is_empty() {
            None
        } else if let Some(filter) = filters.iter().find(|f| f.matches(&spec)) {
            if filter
                .channels
                .as_deref()
                .is_some_and(|ch| ch.iter().any(|&c| c >= spec.nchan))
            {
                return Err(ArcError::InvalidInput(format!(
                    "channel outside register {}",
                    spec.full_name()
                )));
            }
            filter.channels.clone()
        } else {
            continue;
        };
        selection.push(Selection { spec, channels });
    }
    Ok(selection)
}

enum Fill {
    Ready,
    Pending,
    End,
}

/// Unlike `read_exact`, retain `pos` when a read returns `WouldBlock`.
fn fill(reader: &mut dyn Read, buf: &mut [u8], pos: &mut usize) -> ArcResult<Fill> {
    while *pos < buf.len() {
        match reader.read(&mut buf[*pos..]) {
            Ok(0) => return Ok(Fill::End),
            Ok(count) => *pos += count,
            Err(error) if error.kind() == ErrorKind::WouldBlock => return Ok(Fill::Pending),
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Ok(Fill::Ready)
}
