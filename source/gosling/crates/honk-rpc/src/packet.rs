// crate
use crate::error_code::*;

#[derive(Debug, PartialEq)]
pub enum Packet {
    Error {
        cookie: Option<i64>,
        code: ErrorCode,
        message: Option<String>,
        data: Option<bson::Bson>,
    },
    Request {
        cookie: Option<i64>,
        namespace: String,
        function: String,
        version: i32,
        arguments: bson::document::Document,
    },
    ResponsePending {
        cookie: i64,
    },
    ResponseComplete {
        cookie: i64,
        result: Option<bson::Bson>,
    },
}
