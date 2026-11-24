// crate
use crate::error_code::{ProtocolErrorCode, RuntimeErrorCode};
use crate::packet::Cookie;

#[derive(thiserror::Error, Debug, PartialEq)]
pub enum Error {
    #[error("failed to write bson document to Writer: {0:?}")]
    BsonDocumentWriteFailed(bson::Document),

    #[error("cannot further split Honk-RPC message; sections: {0:?}")]
    MessageSplitFailed(Vec<bson::Bson>),

    #[error("received fatal protocol error code: {{ error: {0:?}, cookie: {1:?}, message: {2:?}, data: {3:?} }}")]
    FatalProtocolErrorCodeReceived(
        ProtocolErrorCode,
        Option<Cookie>,
        Option<String>,
        Option<bson::Bson>,
    ),

    #[error("received fatal runtime error code: {{ error: {0:?}, cookie: {1:?}, message: {2:?}, data: {3:?} }}")]
    FatalRuntimeErrorCodeReceived(
        RuntimeErrorCode,
        Option<Cookie>,
        Option<String>,
        Option<bson::Bson>,
    ),

    #[error("received invalid request: {{ cookie: {0:?}, namespace: {1:?}, function: {2:?}, version: {3:?} }}")]
    InvalidRequestReceived(Option<Cookie>, String, String, i32),

    #[error("received invalid pending response: {{ cookie: {0:?} }}")]
    InvalidPendingResponseReceived(Cookie),

    #[error("received invalid complete respond: {{ cookie: {0:?}, result: {1:?} }}")]
    InvalidCompleteResponseReceived(Cookie, Option<bson::Bson>),

    #[error("received invalid runtime error: {{ cookie {0:?}, error: {1:?}, message: {2:?}, data: {3:?} }}")]
    InvalidRuntimeErrorReceived(Cookie, RuntimeErrorCode, Option<String>, Option<bson::Bson>),

    #[error("not implemented")]
    NotImplemented,
}
