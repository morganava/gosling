#[derive(Clone, Debug, PartialEq)]
pub enum ProtocolErrorCode {
    /// Invalid error code
    Zero,
    /// Failure to parse a received BSON document.
    BsonParseFailed,
    /// Received message document was too big; the default maximum message size
    /// is 4096 bytes, but can be adjusted.
    MessageTooBig,
    /// Received message document missing required fields.
    MessageParseFailed,
    /// Received message contained version the receiver cannot handle.
    MessageVersionIncompatible,
    /// Section in received message contains unknown id.
    SectionIdUnknown,
    /// Section in received message missing required field, or provided
    /// field is wrong datatype.
    SectionParseFailed,
    /// Provided request cookie is already in use.
    RequestCookieInvalid,
    /// Provided request namespace does not exist.
    RequestNamespaceInvalid,
    /// Provided request function does not exist within the provided namespace.
    RequestFunctionInvalid,
    /// Provided request version does not exist.
    RequestVersionInvalid,
    /// Provided response cookie is not recognized.
    ResponseCookieInvalid,
    /// Provided response state is not valid.
    ResponseStateInvalid,
    /// Provided (runtime) error cookie is not recognized
    ErrorCookieInvalid,
    /// Represents an unknown error with a specific error code.
    Unknown(i32),
}

#[derive(Clone, Debug, Eq, Ord, PartialOrd, PartialEq)]
pub struct RuntimeErrorCode {
    value: i32,
}

impl RuntimeErrorCode {
    pub const fn new<const VALUE: i32>() -> Self {
        const {
            assert!(VALUE > 0);
        }
        Self { value: VALUE }
    }
}

#[derive(Debug, PartialEq)]
pub enum ErrorCode {
    // application errors
    Runtime(RuntimeErrorCode),
    // fatal protocol error odes
    Protocol(ProtocolErrorCode),
}

impl From<i32> for ErrorCode {
    fn from(value: i32) -> ErrorCode {
        use ProtocolErrorCode::*;
        match value {
            1i32.. => ErrorCode::Runtime(RuntimeErrorCode { value }),
            0i32 => ErrorCode::Protocol(Zero),
            -1i32 => ErrorCode::Protocol(BsonParseFailed),
            -2i32 => ErrorCode::Protocol(MessageTooBig),
            -3i32 => ErrorCode::Protocol(MessageParseFailed),
            -4i32 => ErrorCode::Protocol(MessageVersionIncompatible),
            -5i32 => ErrorCode::Protocol(SectionIdUnknown),
            -6i32 => ErrorCode::Protocol(SectionParseFailed),
            -7i32 => ErrorCode::Protocol(RequestCookieInvalid),
            -8i32 => ErrorCode::Protocol(RequestNamespaceInvalid),
            -9i32 => ErrorCode::Protocol(RequestFunctionInvalid),
            -10i32 => ErrorCode::Protocol(RequestVersionInvalid),
            -11i32 => ErrorCode::Protocol(ResponseCookieInvalid),
            -12i32 => ErrorCode::Protocol(ResponseStateInvalid),
            -13i32 => ErrorCode::Protocol(ErrorCookieInvalid),
            value => ErrorCode::Protocol(Unknown(value)),
        }
    }
}

impl From<ProtocolErrorCode> for ErrorCode {
    fn from(value: ProtocolErrorCode) -> ErrorCode {
        ErrorCode::Protocol(value)
    }
}

impl From<RuntimeErrorCode> for ErrorCode {
    fn from(value: RuntimeErrorCode) -> ErrorCode {
        ErrorCode::Runtime(value)
    }
}

impl From<ErrorCode> for i32 {
    fn from(err: ErrorCode) -> Self {
        use ProtocolErrorCode::*;
        match err {
            ErrorCode::Runtime(val) => val.value,
            ErrorCode::Protocol(Zero) => 0i32,
            ErrorCode::Protocol(BsonParseFailed) => -1i32,
            ErrorCode::Protocol(MessageTooBig) => -2i32,
            ErrorCode::Protocol(MessageParseFailed) => -3i32,
            ErrorCode::Protocol(MessageVersionIncompatible) => -4i32,
            ErrorCode::Protocol(SectionIdUnknown) => -5i32,
            ErrorCode::Protocol(SectionParseFailed) => -6i32,
            ErrorCode::Protocol(RequestCookieInvalid) => -7i32,
            ErrorCode::Protocol(RequestNamespaceInvalid) => -8i32,
            ErrorCode::Protocol(RequestFunctionInvalid) => -9i32,
            ErrorCode::Protocol(RequestVersionInvalid) => -10i32,
            ErrorCode::Protocol(ResponseCookieInvalid) => -11i32,
            ErrorCode::Protocol(ResponseStateInvalid) => -12i32,
            ErrorCode::Protocol(ErrorCookieInvalid) => -13i32,
            ErrorCode::Protocol(Unknown(val)) => val,
        }
    }
}
