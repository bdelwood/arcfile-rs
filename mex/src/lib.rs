mod error;
mod loader;
mod logging;

use std::ffi::{CStr, CString};
use std::path::PathBuf;
use std::time::Instant;

use arcfile_core::arcfile::{ArcFile, ArcFileLoader};
use arcfile_core::register::{RegData, RegValues};
use jiff::{Timestamp, civil::DateTime, tz::TimeZone};
use log::{debug, info, trace};
use rustmex::cell::CellArray;
use rustmex::convert::FromMatlab;
use rustmex::numeric::Numeric;
use rustmex::prelude::*;
use rustmex::structs::{ScalarStruct, Struct};
use rustmex::{MatlabClass, NewEmpty};

use error::{MexResult, mex_err};
use logging::init_logger;

/// Route MATLAB-compatible alignments (<=8) to `mxAlloc` for zero-copy `mxSetData`
/// handoff, and over-aligned allocations (e.g. Rayon/crossbeam) to `System` because
/// `mxMalloc` ignores `layout.align()`.
#[cfg(not(test))]
mod alloc {
    use std::alloc::{GlobalAlloc, Layout, System};

    struct AlignedMxAlloc;

    #[global_allocator]
    static ALLOCATOR: AlignedMxAlloc = AlignedMxAlloc;

    unsafe impl GlobalAlloc for AlignedMxAlloc {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            if layout.align() <= 8 {
                unsafe { rustmex::alloc::mxAlloc.alloc(layout) }
            } else {
                unsafe { System.alloc(layout) }
            }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            if layout.align() <= 8 {
                unsafe { rustmex::alloc::mxAlloc.dealloc(ptr, layout) }
            } else {
                unsafe { System.dealloc(ptr, layout) }
            }
        }
    }
}

#[rustmex::entrypoint]
fn readarc_rs(lhs: Lhs, rhs: Rhs) -> rustmex::Result<()> {
    init_logger();
    trace!("readarc_rs called");

    // Poll/close pass a handle first and the operation name last (2 or 3 args).
    let handle_op = matches!(rhs.len(), 2 | 3)
        && rhs
            .last()
            .and_then(|mx| CString::from_matlab(mx).ok())
            .is_some_and(|op| matches!(op.as_bytes(), b"poll" | b"close"));
    if handle_op || rhs.first().is_some_and(|mx| u64::from_matlab(mx).is_ok()) {
        let Some((op_mx, args)) = rhs.split_last() else {
            unreachable!();
        };
        if args.is_empty() {
            return Err(mex_err("readarc:operation", "Missing operation name"));
        }
        return match parse_operation(op_mx)?.as_bytes() {
            b"poll" => loader::poll(lhs, args),
            b"close" => loader::close(args),
            _ => Err(mex_err(
                "readarc:operation",
                "Unknown operation; expected poll or close",
            )),
        };
    }

    // Load/open place the operation after path, t1, t2, and filters.
    if rhs.len() > 4 {
        return match parse_operation(rhs[4])?.as_bytes() {
            b"load" if rhs.len() == 5 => load_arcfiles(lhs, &rhs[..4]),
            b"load" => Err(mex_err(
                "readarc:arguments",
                "Load accepts path, t1, t2, and filters",
            )),
            b"open" => loader::open(lhs, &rhs[..4], &rhs[5..]),
            _ => Err(mex_err(
                "readarc:operation",
                "Unknown operation; expected load, open, poll, or close",
            )),
        };
    }

    load_arcfiles(lhs, rhs)
}

fn parse_operation(mx: &mxArray) -> rustmex::Result<CString> {
    CString::from_matlab(mx).mex_err("readarc:operation", "Operation must be a char array")
}

fn load_arcfiles(lhs: Lhs, rhs: Rhs) -> rustmex::Result<()> {
    let t_total = Instant::now();
    let paths = parse_paths(rhs)?;
    let loader = parse_loader(rhs)?;
    let t_open = Instant::now();
    let af = loader
        .load(&paths)
        .mex_err("readarc:load", "Failed to load")?;
    debug!(
        "File open completed in {:.2}s",
        t_open.elapsed().as_secs_f64()
    );
    set_arcfile_output(lhs, af)?;
    info!(
        "readarc_rs completed successfully in {:.2}s",
        t_total.elapsed().as_secs_f64()
    );
    Ok(())
}

/// Parse a MATLAB char array or cell array of char arrays into `Vec<String>`.
fn parse_strings(
    mx: &mxArray,
    id: &'static str,
    msg: &'static str,
) -> rustmex::Result<Vec<String>> {
    if let Ok(cell) = CellArray::from_mx_array(mx) {
        (0..cell.numel())
            .flat_map(|i| cell.get(i).ok().flatten())
            .map(|item| {
                let s = CString::from_matlab(item).mex_err(id, "Cell elements must be strings.")?;
                Ok(s.to_string_lossy().into_owned())
            })
            .collect()
    } else if let Ok(s) = CString::from_matlab(mx) {
        Ok(vec![s.to_string_lossy().into_owned()])
    } else {
        Err(mex_err(id, msg))
    }
}

/// Parse filename or cell array of filenames from `rhs[0]`.
pub(crate) fn parse_paths(rhs: Rhs) -> rustmex::Result<Vec<PathBuf>> {
    let filename_mx = rhs
        .first()
        .error_if_missing("readarc:no_file", "Missing filename")?;
    let paths: Vec<PathBuf> = parse_strings(
        filename_mx,
        "readarc:bad_type",
        "Filename must be a char array or cell array of char arrays.",
    )?
    .into_iter()
    .map(PathBuf::from)
    .collect();
    debug!("Parsed {} path(s)", paths.len());
    Ok(paths)
}

/// Parse `t1`, `t2`, and `filters` from `rhs[1..4]` into an `ArcFileLoader`.
pub(crate) fn parse_loader(rhs: Rhs) -> rustmex::Result<ArcFileLoader> {
    // C impl expects %Y-%b-%d:%T; [], '' mean unbounded.
    let t1 = match rhs.get(1) {
        Some(&ts_mex) if !ts_mex.is_empty() => parse_timestamp(ts_mex)?,
        _ => Timestamp::MIN,
    };
    let t2 = match rhs.get(2) {
        Some(&ts_mex) if !ts_mex.is_empty() => parse_timestamp(ts_mex)?,
        _ => Timestamp::MAX,
    };
    debug!("Parsed time range: {t1:?}..={t2:?}");

    let filters = match rhs.get(3) {
        None => vec![],
        Some(&mx) => parse_strings(
            mx,
            "readarc:bad_filter",
            "Filter must be char or cell array.",
        )?,
    };
    debug!("Parsed {} filter(s)", filters.len());

    let filters_ref: Vec<&str> = filters.iter().map(String::as_str).collect();
    ArcFileLoader::new(t1..=t2, &filters_ref).mex_err("readarc:loader", "Failed to make loader")
}

/// Convert decoded registers to MATLAB values and set the first output argument.
pub(crate) fn set_arcfile_output(lhs: Lhs, mut af: ArcFile) -> rustmex::Result<()> {
    // If the ArcFile is empty, return an empty struct (matches mex_readarc.c line 47).
    if af.registers.is_empty() {
        let empty = Struct::new_empty();
        if let Some(ret) = lhs.get_mut(0) {
            ret.replace(empty.into_inner());
        }
        return Ok(());
    }

    let t_convert = Instant::now();
    // Like Python bindings: avoid copying, let mex take ownership.
    let regtree = af.into_tree();
    trace!("into_tree: {:.3}s", t_convert.elapsed().as_secs_f64());

    let t_mx = Instant::now();
    let mut map_struct = make_scalar_struct(regtree.keys())?;
    for (map_name, boards) in regtree {
        let mut board_struct = make_scalar_struct(boards.keys())?;
        for (board_name, blocks) in boards {
            let mut block_struct = make_scalar_struct(blocks.keys())?;
            for (block_name, block) in blocks {
                let mx = block.into_mex()?;
                block_struct.set(to_cstring(&block_name)?.as_c_str(), mx)?;
            }
            board_struct.set(
                to_cstring(&board_name)?.as_c_str(),
                block_struct.into_inner(),
            )?;
        }
        map_struct.set(to_cstring(&map_name)?.as_c_str(), board_struct.into_inner())?;
    }
    trace!(
        "MATLAB struct assembly: {:.3}s",
        t_mx.elapsed().as_secs_f64()
    );

    if let Some(ret) = lhs.get_mut(0) {
        trace!("Writing output to lhs[0]");
        ret.replace(map_struct.into_inner());
    }

    Ok(())
}

// Conversion from Rust representation to Mex.
trait ToMex {
    fn into_mex(self) -> rustmex::Result<MxArray>;
}

impl ToMex for RegData<RegValues> {
    fn into_mex(self) -> rustmex::Result<MxArray> {
        let nsamp = self.nsamp;
        let nchan = if nsamp != 0 {
            self.nchan
        // mimics C behavior where empty registers return [0,0] sized arrays
        } else {
            0
        };

        macro_rules! make_numeric {
            ($v:expr) => {{
                let mx = Numeric::new($v.into_boxed_slice(), &[nsamp, nchan])
                    .mex_err("readarc:alloc", "Failed to create array")?;
                Ok(mx.into_inner())
            }};
        }

        match self.into_values() {
            RegValues::U8(v) => make_numeric!(v),
            RegValues::I8(v) => make_numeric!(v),
            RegValues::U16(v) => make_numeric!(v),
            RegValues::I16(v) => make_numeric!(v),
            RegValues::U32(v) => make_numeric!(v),
            RegValues::I32(v) => make_numeric!(v),
            RegValues::F32(v) => make_numeric!(v),
            RegValues::F64(v) => make_numeric!(v),
            RegValues::Bool(v) => make_numeric!(v),

            // Utc is Vec<[u32; 2]>; MATLAB expects (MJD, time of day) packed into uint64.
            RegValues::Utc(v) => {
                let n = v.len();
                let packed: Vec<u64> = v
                    .iter()
                    .map(|p| (p[0] as u64) | ((p[1] as u64) << 32))
                    .collect();

                let mx = Numeric::new(packed.into_boxed_slice(), &[n, 1])
                    .mex_err("readarc:alloc", "Failed to create array")?;

                Ok(mx.into_inner())
            }
        }
    }
}

fn parse_timestamp(ts_mex: &mxArray) -> rustmex::Result<Timestamp> {
    let char_str = CString::from_matlab(ts_mex)
        .mex_err("readarc:bad_time", "Time must be a char array")?
        .to_string_lossy()
        .into_owned();
    let time = DateTime::strptime("%Y-%b-%d:%T", char_str)
        .mex_err("readarc:bad_time", "Unable to parse datetime string")?;
    TimeZone::UTC
        .to_timestamp(time)
        .mex_err("readarc:bad_time", "Unable to convert")
}

fn to_cstring(s: &str) -> rustmex::Result<CString> {
    CString::new(s).mex_err("readarc:cstring", "Name contains null byte")
}

fn make_scalar_struct<'a, K: Iterator<Item = &'a String>>(
    keys: K,
) -> rustmex::Result<ScalarStruct<MxArray>> {
    let cstring: Vec<CString> = keys
        .map(|k| to_cstring(k))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let refs: Vec<&CStr> = cstring.iter().map(|s| s.as_c_str()).collect();
    Ok(Struct::new(&[1, 1], &refs).into_scalar().unwrap())
}
