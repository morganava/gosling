// crate
use crate::error_code::*;
use crate::*;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Cookie(pub(crate) i64);

impl Cookie {
    pub(crate) fn next(&mut self) -> Self {
        let result = Cookie(self.0);
        self.0 += 1i64;
        result
    }
}

impl From<Cookie> for bson::Bson {
    fn from(value: Cookie) -> bson::Bson {
        bson::Bson::Int64(value.0)
    }
}

#[derive(Debug, PartialEq)]
pub enum Packet {
    Error {
        cookie: Option<Cookie>,
        code: ErrorCode,
        message: Option<String>,
        data: Option<bson::Bson>,
    },
    Request {
        cookie: Option<Cookie>,
        namespace: String,
        function: String,
        version: i32,
        arguments: bson::document::Document,
    },
    ResponsePending {
        cookie: Cookie,
    },
    ResponseComplete {
        cookie: Cookie,
        result: Option<bson::Bson>,
    },
}

// conversion from a Packet to a Section bson document
impl From<Packet> for bson::Document {
    fn from(value: Packet) -> bson::Document {
        match value {
            Packet::Error {
                cookie,
                code,
                message,
                data,
            } => {
                let mut section = bson::doc! {
                    "id" : ERROR_SECTION_ID,
                    "code" : i32::from(code),
                };

                if let Some(cookie) = cookie {
                    let _ = section.insert("cookie", cookie);
                }
                if let Some(message) = message {
                    let _ = section.insert("message", message);
                }
                if let Some(data) = data {
                    let _ = section.insert("data", data);
                }
                section
            }
            Packet::Request {
                cookie,
                namespace,
                function,
                version,
                arguments,
            } => {
                let mut section = bson::doc! {
                    "id" : REQUEST_SECTION_ID,
                    "function" : function,
                };

                if let Some(cookie) = cookie {
                    let _ = section.insert("cookie", cookie);
                }
                if !namespace.is_empty() {
                    let _ = section.insert("namespace", namespace);
                }
                if version != 0 {
                    let _ = section.insert("version", version);
                }
                if !arguments.is_empty() {
                    let _ = section.insert("arguments", arguments);
                }
                section
            }
            Packet::ResponsePending { cookie } => bson::doc! {
                "id" : RESPONSE_SECTION_ID,
                "cookie" : cookie,
                "state" : PENDING_REQUEST_STATE,
            },
            Packet::ResponseComplete { cookie, result } => {
                let mut section = bson::doc! {
                    "id" : RESPONSE_SECTION_ID,
                    "cookie" : cookie,
                    "state" : COMPLETE_REQUEST_STATE,
                };

                if let Some(result) = result {
                    let _ = section.insert("result", result);
                }
                section
            }
        }
    }
}

#[test]
fn test_from_packet_for_bson_document() -> anyhow::Result<()> {
    let packets = [
        // Error packets
        (
            Packet::Error {
                cookie: Some(Cookie(1i64)),
                code: ErrorCode::from(1i32),
                message: None,
                data: None,
            },
            bson::doc! {"id": ERROR_SECTION_ID, "cookie": 1i64, "code": 1i32},
        ),
        (
            Packet::Error {
                cookie: None,
                code: ErrorCode::from(1i32),
                message: Some("error!".to_string()),
                data: None,
            },
            bson::doc! {"id": ERROR_SECTION_ID, "code": 1i32, "message" : "error!"},
        ),
        (
            Packet::Error {
                cookie: None,
                code: ErrorCode::from(1i32),
                message: None,
                data: Some(bson::doc! {}.into()),
            },
            bson::doc! {"id": ERROR_SECTION_ID, "code": 1i32, "data" : {}},
        ),
        // Request packets
        (
            Packet::Request {
                cookie: None,
                namespace: "".to_string(),
                function: "test".to_string(),
                version: 0i32,
                arguments: bson::doc! {},
            },
            bson::doc! {"id": REQUEST_SECTION_ID, "function" : "test"},
        ),
        (
            Packet::Request {
                cookie: Some(Cookie(1i64)),
                namespace: "".to_string(),
                function: "test".to_string(),
                version: 0i32,
                arguments: bson::doc! {},
            },
            bson::doc! {"id": REQUEST_SECTION_ID, "cookie" : 1i64, "function" : "test"},
        ),
        (
            Packet::Request {
                cookie: None,
                namespace: "honk".to_string(),
                function: "test".to_string(),
                version: 0i32,
                arguments: bson::doc! {},
            },
            bson::doc! {"id": REQUEST_SECTION_ID, "namespace" : "honk", "function" : "test"},
        ),
        (
            Packet::Request {
                cookie: None,
                namespace: "".to_string(),
                function: "test".to_string(),
                version: 1i32,
                arguments: bson::doc! {},
            },
            bson::doc! {"id": REQUEST_SECTION_ID, "function" : "test", "version": 1i32},
        ),
        (
            Packet::Request {
                cookie: None,
                namespace: "".to_string(),
                function: "test".to_string(),
                version: 0i32,
                arguments: bson::doc! {"value" : 1.0f64},
            },
            bson::doc! {"id": REQUEST_SECTION_ID, "function" : "test", "arguments" : {"value" : 1.0f64}},
        ),
        // Response packets
        (
            Packet::ResponsePending {
                cookie: Cookie(1i64),
            },
            bson::doc! {"id" : RESPONSE_SECTION_ID, "cookie" : 1i64, "state" : PENDING_REQUEST_STATE},
        ),
        (
            Packet::ResponseComplete {
                cookie: Cookie(1i64),
                result: None,
            },
            bson::doc! {"id" : RESPONSE_SECTION_ID, "cookie" : 1i64, "state" : COMPLETE_REQUEST_STATE},
        ),
        (
            Packet::ResponseComplete {
                cookie: Cookie(1i64),
                result: Some(bson::doc! {}.into()),
            },
            bson::doc! {"id" : RESPONSE_SECTION_ID, "cookie" : 1i64, "state" : COMPLETE_REQUEST_STATE, "result": {}},
        ),
    ];

    for (packet, document) in packets {
        // println!("packet: {packet:?}, document: {document:?}");
        assert_eq!(bson::Document::from(packet), document);
    }

    Ok(())
}
