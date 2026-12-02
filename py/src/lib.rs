use arcfile_core::arcfile::{ArcFile, ArcFileLoader, ReadStatus};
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
use std::path::PathBuf;
use std::time::Instant;

// generate stubs with `cargo run --release --bin stub_gen`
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
            let loader = build_loader(t1, t2, filters)?;
            load_with(py, &loader, path)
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

    #[gen_stub_pyclass_enum]
    #[pyclass(name = "ReadStatus", eq, eq_int)]
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum PyReadStatus {
        More,
        Pending,
        FileFinished,
        Finished,
    }

    impl From<ReadStatus> for PyReadStatus {
        fn from(status: ReadStatus) -> Self {
            match status {
                ReadStatus::More => Self::More,
                ReadStatus::Pending => Self::Pending,
                ReadStatus::FileFinished => Self::FileFinished,
                ReadStatus::Finished => Self::Finished,
            }
        }
    }

    #[gen_stub_pyclass]
    #[pyclass(name = "ReadBatch")]
    struct PyReadBatch {
        data: Py<PyArcFile>,
        #[pyo3(get)]
        nframes: usize,
        #[pyo3(get)]
        status: PyReadStatus,
        #[pyo3(get)]
        source_index: Option<usize>,
    }

    #[gen_stub_pymethods]
    #[pymethods]
    impl PyReadBatch {
        #[getter]
        fn data<'py>(&self, py: Python<'py>) -> Py<PyArcFile> {
            self.data.clone_ref(py)
        }
    }

    #[gen_stub_pyclass]
    #[pyclass(name = "ArcFileLoader")]
    struct PyArcFileLoader {
        inner: ArcFileLoader,
        open_paths: Vec<PathBuf>,
    }

    #[gen_stub_pymethods]
    #[pymethods]
    impl PyArcFileLoader {
        #[new]
        #[pyo3(signature = (t1=None, t2=None, filters=None))]
        fn new(
            t1: Option<Bound<'_, PyDateTime>>,
            t2: Option<Bound<'_, PyDateTime>>,
            filters: Option<Vec<String>>,
        ) -> PyResult<Self> {
            Ok(Self {
                inner: build_loader(t1, t2, filters)?,
                open_paths: Vec::new(),
            })
        }

        fn load<'py>(&self, py: Python<'py>, path: Bound<'py, PyAny>) -> PyResult<PyArcFile> {
            load_with(py, &self.inner, path)
        }

        #[pyo3(signature = (path, follow=false))]
        fn open<'py>(
            &mut self,
            py: Python<'py>,
            path: Bound<'py, PyAny>,
            follow: bool,
        ) -> PyResult<()> {
            let paths = parse_paths(&path)?;
            py.detach(|| self.inner.open(&paths, follow))
                .map_err(arc_err_to_py)?;
            self.open_paths = paths;
            Ok(())
        }

        fn poll<'py>(&mut self, py: Python<'py>, max_frames: usize) -> PyResult<PyReadBatch> {
            let batch = py.detach(|| self.inner.poll(max_frames)).map_err(|err| {
                if !matches!(err, ArcError::InvalidInput(_)) {
                    self.open_paths.clear();
                }
                arc_err_to_py(err)
            })?;
            let paths = match batch.source_index {
                Some(idx) => self.open_paths.get(idx).cloned().into_iter().collect(),
                None if self.open_paths.len() == 1 => self.open_paths.clone(),
                None => Vec::new(),
            };
            let data = Py::new(py, arcfile_to_py(py, paths, batch.data)?)?;
            Ok(PyReadBatch {
                data,
                nframes: batch.nframes,
                status: batch.status.into(),
                source_index: batch.source_index,
            })
        }

        fn close(&mut self, py: Python<'_>) {
            py.detach(|| self.inner.close());
            self.open_paths.clear();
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

    fn load_with<'py>(
        py: Python<'py>,
        loader: &ArcFileLoader,
        path: Bound<'py, PyAny>,
    ) -> PyResult<PyArcFile> {
        let t_total = Instant::now();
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
) -> PyResult<ArcFileLoader> {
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

    ArcFileLoader::new(ts1..=ts2, &filter_refs).map_err(arc_err_to_py)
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
