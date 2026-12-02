use arcfile_core::arcfile::{ArcFile, ArcFileLoader, ReadStatus, list_and_sort};
use arcfile_core::error::ArcError;
use arcfile_core::register::{RegData, RegValues};
use jiff::Timestamp;
use log::{debug, info};
use numpy::npyffi::NPY_ORDER;
use numpy::{PyArray1, PyArrayMethods};
use pyo3::exceptions::{PyIOError, PyKeyError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDateTime, PyDict};
use pyo3_stub_gen::derive::*;
use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::time::{Duration, Instant};

// generate stubs with `cargo run --manifest-path py/Cargo.toml --bin stub_gen`
pyo3_stub_gen::define_stub_info_gatherer!(stub_info);

#[pyo3::pymodule]
mod arcfile {
    use super::*;

    #[pymodule_init]
    fn init(_m: &Bound<'_, PyModule>) -> PyResult<()> {
        // default logger max log level is debug
        // need to set it here to trace
        pyo3_log::Logger::new(_m.py(), pyo3_log::Caching::LoggersAndLevels)?
            .filter(log::LevelFilter::Trace)
            .install()
            .ok();
        Ok(())
    }

    #[gen_stub_pyclass]
    #[pyclass(name = "ArcFile")]
    struct PyArcFile {
        #[pyo3(get)]
        paths: Vec<PathBuf>,
        dict: Py<PyDict>,
    }

    #[gen_stub_pymethods]
    #[pymethods]
    impl PyArcFile {
        #[staticmethod]
        #[pyo3(signature = (path, t1=None, t2=None, filters=None))]
        fn load<'py>(
            py: Python<'py>,
            path: Bound<'py, PyAny>,
            t1: Option<Bound<'py, PyDateTime>>,
            t2: Option<Bound<'py, PyDateTime>>,
            filters: Option<Vec<String>>,
        ) -> PyResult<Self> {
            let t_total = Instant::now();
            let (loader, _) = build_loader(t1, t2, filters)?;
            let paths = parse_paths(&path)?;
            debug!("Parsed {} path(s)", paths.len());

            let t_open = Instant::now();
            let af = py.detach(|| loader.load(&paths)).map_err(arc_err_to_py)?;
            debug!(
                "File open completed in {:.2}s",
                t_open.elapsed().as_secs_f64()
            );

            let result = arcfile_to_py(py, paths, af)?;
            info!(
                "ArcFile.load completed in {:.2}s",
                t_total.elapsed().as_secs_f64()
            );
            Ok(result)
        }

        #[staticmethod]
        #[pyo3(signature = (path, t1=None, t2=None, filters=None, *, batch_size=64, follow=false, poll_interval=0.05))]
        #[allow(clippy::too_many_arguments)]
        fn stream<'py>(
            py: Python<'py>,
            path: Bound<'py, PyAny>,
            t1: Option<Bound<'py, PyDateTime>>,
            t2: Option<Bound<'py, PyDateTime>>,
            filters: Option<Vec<String>>,
            batch_size: usize,
            follow: bool,
            poll_interval: f64,
        ) -> PyResult<PyArcStream> {
            if batch_size == 0 {
                return Err(PyValueError::new_err("batch_size must be at least 1"));
            }
            if !poll_interval.is_finite() || poll_interval < 0.0 {
                return Err(PyValueError::new_err(
                    "poll_interval must be a finite non-negative number",
                ));
            }

            let (mut loader, timerange) = build_loader(t1, t2, filters)?;
            let raw_paths = parse_paths(&path)?;
            if raw_paths.is_empty() {
                return Err(PyValueError::new_err("path list must not be empty"));
            }

            // Expand directories for finite streams just like ArcFile.load.
            let open_paths = if follow {
                raw_paths
            } else {
                resolve_stream_paths(&raw_paths, &timerange).map_err(arc_err_to_py)?
            };

            if open_paths.is_empty() {
                return Ok(PyArcStream {
                    inner: loader,
                    open_paths,
                    batch_size,
                    poll_interval: Duration::from_secs_f64(poll_interval),
                    finished: true,
                });
            }

            py.detach(|| loader.open(&open_paths, follow))
                .map_err(arc_err_to_py)?;

            Ok(PyArcStream {
                inner: loader,
                open_paths,
                batch_size,
                poll_interval: Duration::from_secs_f64(poll_interval),
                finished: false,
            })
        }

        fn to_dict<'py>(&self, py: Python<'py>) -> Bound<'py, PyDict> {
            self.dict.bind(py).clone()
        }

        fn __getitem__<'py>(&self, py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyAny>> {
            self.dict
                .bind(py)
                .get_item(name)?
                .ok_or_else(|| PyErr::new::<PyKeyError, _>(name.to_string()))
        }

        fn __len__<'py>(&self, py: Python<'py>) -> PyResult<usize> {
            Ok(self.dict.bind(py).len())
        }

        fn keys<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
            self.dict.bind(py).call_method0("keys")
        }
    }

    #[gen_stub_pyclass]
    #[pyclass(name = "ArcStream")]
    struct PyArcStream {
        inner: ArcFileLoader,
        open_paths: Vec<PathBuf>,
        batch_size: usize,
        poll_interval: Duration,
        #[pyo3(get)]
        finished: bool,
    }

    #[gen_stub_pymethods]
    #[pymethods]
    impl PyArcStream {
        fn __iter__(slf: Py<Self>) -> Py<Self> {
            slf
        }

        fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<PyArcFile>> {
            loop {
                if self.finished {
                    return Ok(None);
                }

                let batch = self.poll_inner(py)?;
                let paths = self.batch_paths(batch.source_index);
                let status = batch.status;
                let nframes = batch.nframes;

                if status == ReadStatus::Finished {
                    self.finish_stream(py);
                }

                if nframes > 0 {
                    return Ok(Some(arcfile_to_py(py, paths, batch.data)?));
                }

                match status {
                    ReadStatus::Finished => return Ok(None),
                    ReadStatus::More | ReadStatus::FileFinished => continue,
                    ReadStatus::Pending => sleep_interruptible(py, self.poll_interval)?,
                }
            }
        }

        /// Perform a single non-blocking poll, returning an ArcFile chunk or None if no frames are ready.
        fn poll(&mut self, py: Python<'_>) -> PyResult<Option<PyArcFile>> {
            if self.finished {
                return Ok(None);
            }

            let batch = self.poll_inner(py)?;
            let paths = self.batch_paths(batch.source_index);
            let nframes = batch.nframes;

            if batch.status == ReadStatus::Finished {
                self.finish_stream(py);
            }

            if nframes > 0 {
                Ok(Some(arcfile_to_py(py, paths, batch.data)?))
            } else {
                Ok(None)
            }
        }

        fn close(&mut self, py: Python<'_>) {
            self.finish_stream(py);
        }

        fn __enter__(slf: Py<Self>) -> Py<Self> {
            slf
        }

        fn __exit__(
            &mut self,
            py: Python<'_>,
            _exc_type: Option<Bound<'_, PyAny>>,
            _exc_value: Option<Bound<'_, PyAny>>,
            _traceback: Option<Bound<'_, PyAny>>,
        ) {
            self.close(py);
        }
    }

    impl PyArcStream {
        fn poll_inner(&mut self, py: Python<'_>) -> PyResult<arcfile_core::arcfile::ReadBatch> {
            py.detach(|| self.inner.poll(self.batch_size))
                .map_err(|err| {
                    self.finish_stream(py);
                    arc_err_to_py(err)
                })
        }

        fn batch_paths(&self, source_index: Option<usize>) -> Vec<PathBuf> {
            match source_index {
                Some(idx) => self.open_paths.get(idx).cloned().into_iter().collect(),
                None if self.open_paths.len() == 1 => self.open_paths.clone(),
                None => Vec::new(),
            }
        }

        fn finish_stream(&mut self, py: Python<'_>) {
            py.detach(|| self.inner.close());
            self.open_paths.clear();
            self.finished = true;
        }
    }

    fn arcfile_to_py(py: Python<'_>, paths: Vec<PathBuf>, mut af: ArcFile) -> PyResult<PyArcFile> {
        let t_convert = Instant::now();
        let regtree = af.into_tree();
        debug!("into_tree: {:.3}s", t_convert.elapsed().as_secs_f64());

        let t_dict = Instant::now();
        let map_dict = PyDict::new(py);
        for (map_name, boards) in regtree {
            let board_dict = PyDict::new(py);
            for (board_name, blocks) in boards {
                let block_dict = PyDict::new(py);
                for (block_name, data) in blocks {
                    block_dict.set_item(&block_name, data.into_numpy(py)?)?;
                }
                board_dict.set_item(&board_name, block_dict)?;
            }
            map_dict.set_item(&map_name, board_dict)?;
        }
        debug!("Dict assembly: {:.3}s", t_dict.elapsed().as_secs_f64());

        Ok(PyArcFile {
            paths,
            dict: map_dict.unbind(),
        })
    }
}

fn sleep_interruptible(py: Python<'_>, duration: Duration) -> PyResult<()> {
    py.check_signals()?;
    if duration.is_zero() {
        py.detach(std::thread::yield_now);
        return Ok(());
    }
    let slice = Duration::from_millis(50);
    let mut remaining = duration;
    while !remaining.is_zero() {
        let step = remaining.min(slice);
        py.detach(|| std::thread::sleep(step));
        py.check_signals()?;
        remaining = remaining.saturating_sub(step);
    }
    Ok(())
}

fn resolve_stream_paths(
    paths: &[PathBuf],
    timerange: &RangeInclusive<Timestamp>,
) -> arcfile_core::error::ArcResult<Vec<PathBuf>> {
    let mut out = Vec::new();
    for p in paths {
        if !p.exists() {
            return Err(ArcError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("path does not exist: {}", p.display()),
            )));
        }
        if p.is_dir() {
            out.extend(list_and_sort(p, timerange)?);
        } else {
            out.push(p.clone());
        }
    }
    Ok(out)
}

fn parse_paths(path: &Bound<'_, PyAny>) -> PyResult<Vec<PathBuf>> {
    if let Ok(s) = path.extract::<PathBuf>() {
        Ok(vec![s])
    } else if let Ok(v) = path.extract::<Vec<PathBuf>>() {
        Ok(v)
    } else {
        Err(PyIOError::new_err(
            "path must be a string, a Path, a list of strings, or a list of Paths",
        ))
    }
}

fn build_loader(
    t1: Option<Bound<'_, PyDateTime>>,
    t2: Option<Bound<'_, PyDateTime>>,
    filters: Option<Vec<String>>,
) -> PyResult<(ArcFileLoader, RangeInclusive<Timestamp>)> {
    let filters = filters.unwrap_or_default();
    let filter_refs: Vec<&str> = filters.iter().map(|s| s.as_str()).collect();
    debug!("Parsed {} filter(s)", filters.len());

    let ts1 = match t1 {
        Some(s) => parse_timestamp(&s)?,
        None => Timestamp::MIN,
    };
    let ts2 = match t2 {
        Some(s) => parse_timestamp(&s)?,
        None => Timestamp::MAX,
    };
    debug!("Time range: {:?}..={:?}", ts1, ts2);

    let timerange = ts1..=ts2;
    let loader = ArcFileLoader::new(timerange.clone(), &filter_refs).map_err(arc_err_to_py)?;
    Ok((loader, timerange))
}

fn arc_err_to_py(err: ArcError) -> PyErr {
    match err {
        ArcError::InvalidInput(msg) => PyValueError::new_err(msg),
        other => PyIOError::new_err(other.to_string()),
    }
}

// Take approach that bindings just implement the trait they need
// to pass off the data from Rust.
trait ToNumpy {
    fn into_numpy<'py>(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>>;
}

impl ToNumpy for RegData<RegValues> {
    fn into_numpy<'py>(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let nchan = self.nchan;
        let nsamp = self.nsamp;

        macro_rules! make_array {
            ($v:expr) => {{
                let arr = PyArray1::from_vec(py, $v);
                if nchan == 1 {
                    Ok(arr.into_any())
                } else {
                    // arcfile-core stores multi-channel registers in channel-major (Fortran) order.
                    Ok(arr
                        .reshape_with_order((nsamp, nchan), NPY_ORDER::NPY_FORTRANORDER)?
                        .into_any())
                }
            }};
        }

        match self.into_values() {
            RegValues::U8(v) => make_array!(v),
            RegValues::I8(v) => make_array!(v),
            RegValues::U16(v) => make_array!(v),
            RegValues::I16(v) => make_array!(v),
            RegValues::U32(v) => make_array!(v),
            RegValues::I32(v) => make_array!(v),
            RegValues::F32(v) => make_array!(v),
            RegValues::F64(v) => make_array!(v),
            RegValues::Bool(v) => make_array!(v),
            RegValues::Utc(v) => {
                let flat: Vec<u32> = v.iter().flat_map(|p| *p).collect();
                let arr = PyArray1::from_vec(py, flat);
                arr.call_method1("reshape", ((nsamp, 2_usize),))
            }
        }
    }
}

fn parse_timestamp(dt: &Bound<'_, PyDateTime>) -> PyResult<Timestamp> {
    let secs: f64 = dt.call_method0("timestamp")?.extract()?;
    Timestamp::from_millisecond((secs * 1e3) as i64)
        .map_err(|e| PyValueError::new_err(format!("Timestamp conversion: {}", e)))
}
