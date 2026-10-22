pub(crate) fn mex_err(id: &'static str, msg: &'static str) -> rustmex::Error {
    rustmex::message::AdHoc(id, msg).into()
}

pub(crate) trait MexResult<T> {
    fn mex_err(self, id: &'static str, msg: &str) -> rustmex::Result<T>;
}

impl<T, E: std::fmt::Display> MexResult<T> for Result<T, E> {
    fn mex_err(self, id: &'static str, msg: &str) -> rustmex::Result<T> {
        self.map_err(|e| rustmex::message::AdHoc(id, format!("{e}\n{msg}")).into())
    }
}
