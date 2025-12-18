pub(crate) type Error = Box<dyn std::error::Error + Send + Sync>;

pub(crate) const ERR_CODE_UNSUPPORTED_VERSION: i16 = 35;
