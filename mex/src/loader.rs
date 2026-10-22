//! Persistent `ArcFileLoader` handle table and streaming MEX operations.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, OnceLock};

use arcfile_core::arcfile::{ArcFileLoader, ReadStatus};
use rustmex::convert::{FromMatlab, ToMatlab};
use rustmex::prelude::*;

use crate::error::{MexResult, mex_err};
use crate::{parse_loader, parse_paths, set_arcfile_output};

// rustmex selects the MATLAB 800 ABI but does not re-export these lifecycle calls.
unsafe extern "C" {
    fn mexAtExit_800(callback: Option<unsafe extern "C" fn()>) -> std::ffi::c_int;
    fn mexIsLocked_800() -> bool;
    fn mexLock_800();
    fn mexUnlock_800();
    fn mxCreateString_800(text: *const std::ffi::c_char) -> *mut mxArray;
}

struct Loaders {
    next_id: u64,
    entries: BTreeMap<u64, ArcFileLoader>,
}

static LOADERS: OnceLock<Mutex<Loaders>> = OnceLock::new();

unsafe extern "C" fn cleanup_loaders() {
    let _ = std::panic::catch_unwind(|| {
        if let Some(loaders) = LOADERS.get() {
            loaders
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .clear();
        }
    });
}

fn lock_loaders() -> MutexGuard<'static, Loaders> {
    let loaders = LOADERS.get_or_init(|| {
        // MATLAB invokes entrypoints and exit callbacks on its calling thread.
        unsafe {
            mexAtExit_800(Some(cleanup_loaders));
        }
        Mutex::new(Loaders {
            next_id: 1,
            entries: BTreeMap::new(),
        })
    });
    loaders.lock().unwrap_or_else(|e| e.into_inner())
}

fn parse_handle(mx: &mxArray) -> rustmex::Result<u64> {
    u64::from_matlab(mx).mex_err(
        "readarc:reader_handle",
        "Reader handle must be a scalar uint64",
    )
}

/// Open a new streaming handle or reopen an existing one (`'open'`).
pub(crate) fn open(lhs: Lhs, request_rhs: Rhs, op_rhs: Rhs) -> rustmex::Result<()> {
    let (reopen_id, follow) = match op_rhs {
        [] => (None, false),
        [follow_mx] => (
            None,
            bool::from_matlab(follow_mx)
                .mex_err("readarc:reader_mode", "Follow must be a scalar logical")?,
        ),
        [handle_mx, follow_mx] => (
            Option::<u64>::from_matlab(handle_mx).mex_err(
                "readarc:reader_handle",
                "Reader handle must be a scalar uint64",
            )?,
            bool::from_matlab(follow_mx)
                .mex_err("readarc:reader_mode", "Follow must be a scalar logical")?,
        ),
        _ => {
            return Err(mex_err(
                "readarc:arguments",
                "Wrong number of arguments for operation",
            ));
        }
    };

    let ret = lhs
        .get_mut(0)
        .error_if_missing("readarc:reader_output", "Assign the returned reader handle")?;
    let paths = parse_paths(request_rhs)?;

    // Reopen preserves the handle and its original filter/time range.
    if let Some(id) = reopen_id {
        let mut loaders = lock_loaders();
        let reader = loaders
            .entries
            .get_mut(&id)
            .ok_or_else(|| mex_err("readarc:reader_handle", "Unknown or closed reader handle"))?;
        reader
            .open(&paths, follow)
            .mex_err("readarc:reader_open", "Could not open file(s)")?;
        ret.replace(id.to_matlab());
        return Ok(());
    }

    let mut loader = parse_loader(request_rhs)?;
    loader
        .open(&paths, follow)
        .mex_err("readarc:reader_open", "Could not open file(s)")?;

    let mut loaders = lock_loaders();
    let id = loaders.next_id;
    loaders.next_id = id
        .checked_add(1)
        .ok_or_else(|| mex_err("readarc:reader_id", "Reader handles exhausted"))?;
    loaders.entries.insert(id, loader);
    if !unsafe { mexIsLocked_800() } {
        // Prevent clearing/reloading the MEX while live handles exist.
        unsafe {
            mexLock_800();
        }
    }
    ret.replace(id.to_matlab());
    Ok(())
}

/// Poll up to `max_frames` newly decoded frames (`'poll'`).
pub(crate) fn poll(lhs: Lhs, rhs: Rhs) -> rustmex::Result<()> {
    if rhs.len() != 2 {
        return Err(mex_err(
            "readarc:arguments",
            "Wrong number of arguments for operation",
        ));
    }
    if lhs.is_empty() {
        return Err(mex_err(
            "readarc:reader_output",
            "Assign the returned batch before advancing the reader",
        ));
    }
    let id = parse_handle(rhs[0])?;
    let max_frames = f64::from_matlab(rhs[1]).mex_err(
        "readarc:reader_limit",
        "Frame limit must be a scalar double",
    )?;
    if !max_frames.is_finite()
        || max_frames < 1.0
        || max_frames >= usize::MAX as f64
        || max_frames.fract() != 0.0
    {
        return Err(mex_err(
            "readarc:reader_limit",
            "Frame limit must be a positive integer representable as usize",
        ));
    }
    let batch = lock_loaders()
        .entries
        .get_mut(&id)
        .ok_or_else(|| mex_err("readarc:reader_handle", "Unknown or closed reader handle"))?
        .poll(max_frames as usize)
        .mex_err("readarc:reader_poll", "Could not read frames")?;

    // Populate the fallible data struct first so errors never leave partial outputs.
    set_arcfile_output(lhs, batch.data)?;
    if let Some(ret) = lhs.get_mut(1) {
        let status = match batch.status {
            ReadStatus::More => c"more",
            ReadStatus::Pending => c"pending",
            ReadStatus::FileFinished => c"file_finished",
            ReadStatus::Finished => c"finished",
        };
        let ptr = unsafe { mxCreateString_800(status.as_ptr()) };
        let status_mx = unsafe { ptr.as_mut() }
            .ok_or_else(|| mex_err("readarc:alloc", "Could not allocate reader status"))?;
        ret.replace(unsafe { MxArray::assume_responsibility(status_mx) });
    }
    if let Some(ret) = lhs.get_mut(2) {
        ret.replace((batch.nframes as u64).to_matlab());
    }
    if let Some(ret) = lhs.get_mut(3) {
        ret.replace((batch.source_index.map_or(0, |index| index + 1) as u64).to_matlab());
    }
    Ok(())
}

/// Close and remove a streaming handle (`'close'`).
pub(crate) fn close(rhs: Rhs) -> rustmex::Result<()> {
    if rhs.len() != 1 {
        return Err(mex_err(
            "readarc:arguments",
            "Wrong number of arguments for operation",
        ));
    }
    let id = parse_handle(rhs[0])?;
    let mut loaders = lock_loaders();
    // Dropping the removed loader joins any parallel workers before unlocking the MEX.
    loaders
        .entries
        .remove(&id)
        .ok_or_else(|| mex_err("readarc:reader_handle", "Unknown or closed reader handle"))?;
    if loaders.entries.is_empty() && unsafe { mexIsLocked_800() } {
        unsafe {
            mexUnlock_800();
        }
    }
    Ok(())
}
