// std
use std::collections::VecDeque;
use std::io::Cursor;

// extern

// crate
use crate::error_code::ProtocolErrorCode::*;
use crate::error_code::*;
use crate::packet::Packet;
use crate::*;

//
// PacketParser
//

pub struct PacketParser {
    // maximum number of bytes we're willing to read per-message
    max_message_size: usize,
    // packet buffer
    packet_buffer: Vec<Packet>,
}

impl Default for PacketParser {
    fn default() -> Self {
        Self::new(MAX_MESSAGE_SIZE)
    }
}

impl PacketParser {
    pub fn new(max_message_size: usize) -> Self {
        Self {
            max_message_size,
            packet_buffer: Default::default(),
        }
    }

    // attempt to read packets from byte buffer
    // returned value is number of bytes consumed
    // to parse the packets written to out_packets
    // will consume all availabe Honk-RPC Messages available
    // in `bytes`
    pub fn try_parse_packets(
        &mut self,
        bytes: &[u8],
        out_packets: &mut VecDeque<Packet>,
    ) -> Result<usize, ErrorCode> {
        let mut total_offset = 0usize;
        let mut bytes: &[u8] = bytes;
        // repeatedly try to read a Message's worth of packets until we run out of bytes
        loop {
            let size =
                Self::try_parse_packet(bytes, self.max_message_size, &mut self.packet_buffer)?;
            // not enough bytes available to read
            if size == 0usize {
                break;
            }

            total_offset += size;
            bytes = &bytes[size..];
        }

        // finally, move our new packets to the provided buffer
        for packet in self.packet_buffer.drain(..) {
            out_packets.push_back(packet);
        }

        Ok(total_offset)
    }

    fn try_parse_packet(
        bytes: &[u8],
        max_message_size: usize,
        out_packets: &mut Vec<Packet>,
    ) -> Result<usize, ErrorCode> {
        let header_bytes: &[u8; std::mem::size_of::<i32>()] =
            if bytes.len() >= std::mem::size_of::<i32>() {
                &bytes[0..std::mem::size_of::<i32>()].try_into().unwrap()
            } else {
                return Ok(0usize);
            };

        // read the size of this message presuming it is a bson document
        let size = Self::try_parse_size_header(header_bytes, max_message_size)?;

        // try and read bson document
        let mut message = Self::try_parse_bson_document(bytes)?;

        // now try and convert this bson document to a list of packets
        Self::try_parse_message_bson(&mut message, out_packets)?;

        Ok(size)
    }

    fn try_parse_size_header(
        bytes: &[u8; std::mem::size_of::<i32>()],
        max_message_size: usize,
    ) -> Result<usize, ErrorCode> {
        // have not read enough bytes to read size header
        let size = i32::from_le_bytes(*bytes);

        // size should be at least larger than the bytes required for size header
        if size <= std::mem::size_of::<i32>() as i32 {
            return Err(ErrorCode::Protocol(BsonParseFailed));
        }

        // we now know size is not negative so promote to usize
        let size = size as usize;

        // ensure we aren't exceeding the specified max message size
        if size > max_message_size {
            return Err(ErrorCode::Protocol(MessageTooBig));
        }
        Ok(size)
    }

    // try read bson document from provided buffer
    fn try_parse_bson_document(bytes: &[u8]) -> Result<bson::document::Document, ErrorCode> {
        let mut cursor = Cursor::new(bytes);
        if let Ok(mut bson) = bson::document::Document::from_reader(&mut cursor) {
            Ok(std::mem::take(&mut bson))
        } else {
            Err(ErrorCode::Protocol(BsonParseFailed))
        }
    }

    // map bson document to a list of Packets
    fn try_parse_message_bson(
        message: &mut bson::document::Document,
        out_packets: &mut Vec<Packet>,
    ) -> Result<(), ErrorCode> {
        // ensure version is valid
        match message.get("honk_rpc") {
            Some(bson::Bson::Int32(HONK_RPC_VERSION)) => (),
            Some(bson::Bson::Int32(honk_rpc)) => {
                return if i32_to_semver(*honk_rpc).is_some() {
                    // some other semver we cannot handle
                    Err(ErrorCode::Protocol(MessageVersionIncompatible))
                } else {
                    // an invalid semver
                    Err(ErrorCode::Protocol(MessageParseFailed))
                };
            }
            _ => return Err(ErrorCode::Protocol(MessageParseFailed)),
        }

        // read sections and build packets
        match message.get_mut("sections") {
            Some(bson::Bson::Array(sections)) => {
                // messages must have at least 1 section
                if sections.is_empty() {
                    return Err(ErrorCode::Protocol(MessageParseFailed));
                }

                // parse each section and convert to a packet
                for section in sections.iter_mut() {
                    // each section must be a bson document
                    let section = if let bson::Bson::Document(section) = section {
                        section
                    } else {
                        return Err(ErrorCode::Protocol(SectionParseFailed));
                    };

                    let packet = Self::try_parse_section(section)?;
                    out_packets.push(packet);
                }
            }
            _ => return Err(ErrorCode::Protocol(MessageParseFailed)),
        }

        Ok(())
    }

    fn try_parse_section(section: &mut bson::document::Document) -> Result<Packet, ErrorCode> {
        match section.get("id") {
            Some(bson::Bson::Int32(ERROR_SECTION_ID)) => Self::try_parse_error_section(section),
            Some(bson::Bson::Int32(REQUEST_SECTION_ID)) => Self::try_parse_request_section(section),
            Some(bson::Bson::Int32(RESPONSE_SECTION_ID)) => {
                Self::try_parse_response_section(section)
            }
            Some(bson::Bson::Int32(_)) => Err(ErrorCode::Protocol(SectionIdUnknown)),
            _ => Err(ErrorCode::Protocol(SectionParseFailed)),
        }
    }

    fn try_parse_error_section(
        section: &mut bson::document::Document,
    ) -> Result<Packet, ErrorCode> {
        let cookie = match section.get("cookie") {
            Some(bson::Bson::Int64(cookie)) => Some(*cookie),
            None => None,
            Some(_) => return Err(ErrorCode::Protocol(SectionParseFailed)),
        };

        let code = match section.get("code") {
            Some(bson::Bson::Int32(code)) => ErrorCode::from(*code),
            _ => return Err(ErrorCode::Protocol(SectionParseFailed)),
        };

        let message = match section.get_mut("message") {
            Some(bson::Bson::String(message)) => Some(std::mem::take(message)),
            None => None,
            Some(_) => return Err(ErrorCode::Protocol(SectionParseFailed)),
        };

        let data = section.get_mut("data").map(std::mem::take);

        Ok(Packet::Error {
            cookie,
            code,
            message,
            data,
        })
    }

    fn try_parse_request_section(
        section: &mut bson::document::Document,
    ) -> Result<Packet, ErrorCode> {
        let cookie = match section.get("cookie") {
            Some(bson::Bson::Int64(cookie)) => Some(*cookie),
            None => None,
            Some(_) => return Err(ErrorCode::Protocol(SectionParseFailed)),
        };

        let namespace = match section.get_mut("namespace") {
            Some(bson::Bson::String(namespace)) => std::mem::take(namespace),
            None => Default::default(),
            Some(_) => return Err(ErrorCode::Protocol(SectionParseFailed)),
        };

        let function = match section.get_mut("function") {
            Some(bson::Bson::String(function)) => std::mem::take(function),
            _ => return Err(ErrorCode::Protocol(SectionParseFailed)),
        };

        let version = match section.get("version") {
            Some(bson::Bson::Int32(version)) => *version,
            None => 0i32,
            Some(_) => return Err(ErrorCode::Protocol(SectionParseFailed)),
        };

        let arguments = match section.get_mut("arguments") {
            Some(bson::Bson::Document(arguments)) => std::mem::take(arguments),
            None => bson::document::Document::new(),
            Some(_) => return Err(ErrorCode::Protocol(SectionParseFailed)),
        };

        Ok(Packet::Request {
            cookie,
            namespace,
            function,
            version,
            arguments,
        })
    }

    fn try_parse_response_section(
        section: &mut bson::document::Document,
    ) -> Result<Packet, ErrorCode> {
        let cookie = match section.get("cookie") {
            Some(bson::Bson::Int64(cookie)) => *cookie,
            _ => return Err(ErrorCode::Protocol(SectionParseFailed)),
        };

        let result = section.get_mut("result").map(std::mem::take);

        match section.get("state") {
            Some(bson::Bson::Int32(PENDING_REQUEST_STATE)) => {
                if result.is_some() {
                    Err(ErrorCode::Protocol(SectionParseFailed))
                } else {
                    Ok(Packet::ResponsePending { cookie })
                }
            }
            Some(bson::Bson::Int32(COMPLETE_REQUEST_STATE)) => {
                Ok(Packet::ResponseComplete { cookie, result })
            }
            Some(bson::Bson::Int32(_state)) => Err(ErrorCode::Protocol(ResponseStateInvalid)),
            _ => Err(ErrorCode::Protocol(SectionParseFailed)),
        }
    }
}

#[test]
fn test_try_parse_packets() -> anyhow::Result<()> {
    let mut parser = PacketParser::default();

    let valid_message_bytes: Vec<u8> = bson::doc!{"honk_rpc" : HONK_RPC_VERSION, "sections" : [{"id" : ERROR_SECTION_ID, "code" : i32::from(ErrorCode::Runtime(1i32))}]}.to_vec().unwrap();

    let packet_buffers = [
        // not enough bytes
        (vec![], vec![], Ok(0usize)),
        // a valid message
        (
            valid_message_bytes.clone(),
            vec![Packet::Error {
                cookie: None,
                code: ErrorCode::Runtime(1i32),
                message: None,
                data: None,
            }],
            Ok(60usize),
        ),
        // a two valid messages
        (
            [valid_message_bytes.clone(), valid_message_bytes.clone()].concat(),
            vec![
                Packet::Error {
                    cookie: None,
                    code: ErrorCode::Runtime(1i32),
                    message: None,
                    data: None,
                },
                Packet::Error {
                    cookie: None,
                    code: ErrorCode::Runtime(1i32),
                    message: None,
                    data: None,
                },
            ],
            Ok(120usize),
        ),
    ];

    let mut packet_buffer: VecDeque<Packet> = Default::default();
    for (bytes, packets, result) in packet_buffers {
        packet_buffer.clear();
        // println!("bytes: {bytes:?}, expected result: {result:?}");
        assert_eq!(
            parser.try_parse_packets(bytes.as_slice(), &mut packet_buffer),
            result
        );
        assert_eq!(packet_buffer, packets);
    }

    Ok(())
}

#[test]
fn test_try_parse_packet() -> anyhow::Result<()> {
    let packet_buffers = [
        // not enough bytes
        (vec!{}, vec!{}, Ok(0usize)),
        // a valid message
        (bson::doc!{"honk_rpc" : HONK_RPC_VERSION, "sections" : [{"id" : ERROR_SECTION_ID, "code" : i32::from(ErrorCode::Runtime(1i32))}]}.to_vec().unwrap(), vec!{Packet::Error{cookie: None, code: ErrorCode::Runtime(1i32), message: None, data: None}}, Ok(60usize)),
    ];

    let mut packet_buffer: Vec<Packet> = Default::default();
    for (bytes, packets, result) in packet_buffers {
        packet_buffer.clear();
        // println!("{bytes:?}");
        assert_eq!(
            PacketParser::try_parse_packet(bytes.as_slice(), MAX_MESSAGE_SIZE, &mut packet_buffer),
            result
        );
        assert_eq!(packet_buffer, packets);
    }

    Ok(())
}

#[test]
fn test_try_parse_size_header() -> anyhow::Result<()> {
    // read size is smaller than required
    assert_eq!(
        PacketParser::try_parse_size_header(&(-1i32).to_le_bytes(), MAX_MESSAGE_SIZE),
        Err(ErrorCode::Protocol(BsonParseFailed))
    );
    assert_eq!(
        PacketParser::try_parse_size_header(&(0i32).to_le_bytes(), MAX_MESSAGE_SIZE),
        Err(ErrorCode::Protocol(BsonParseFailed))
    );
    assert_eq!(
        PacketParser::try_parse_size_header(&(1i32).to_le_bytes(), MAX_MESSAGE_SIZE),
        Err(ErrorCode::Protocol(BsonParseFailed))
    );
    assert_eq!(
        PacketParser::try_parse_size_header(&(2i32).to_le_bytes(), MAX_MESSAGE_SIZE),
        Err(ErrorCode::Protocol(BsonParseFailed))
    );
    assert_eq!(
        PacketParser::try_parse_size_header(&(3i32).to_le_bytes(), MAX_MESSAGE_SIZE),
        Err(ErrorCode::Protocol(BsonParseFailed))
    );
    assert_eq!(
        PacketParser::try_parse_size_header(&(4i32).to_le_bytes(), MAX_MESSAGE_SIZE),
        Err(ErrorCode::Protocol(BsonParseFailed))
    );

    // valid size
    assert_eq!(
        PacketParser::try_parse_size_header(&128i32.to_le_bytes(), MAX_MESSAGE_SIZE),
        Ok(128usize)
    );

    // invalid size (bigger than specified max message size)
    assert_eq!(
        PacketParser::try_parse_size_header(
            &(MAX_MESSAGE_SIZE as i32 * 2i32).to_le_bytes(),
            MAX_MESSAGE_SIZE
        ),
        Err(ErrorCode::Protocol(MessageTooBig))
    );

    Ok(())
}

#[test]
fn test_try_parse_bson_document() -> anyhow::Result<()> {
    // ensure invalid bson document returns error; not enough bytes and/or invalid size
    assert_eq!(
        PacketParser::try_parse_bson_document(&[]),
        Err(ErrorCode::Protocol(BsonParseFailed))
    );
    assert_eq!(
        PacketParser::try_parse_bson_document(&[0x00u8]),
        Err(ErrorCode::Protocol(BsonParseFailed))
    );
    assert_eq!(
        PacketParser::try_parse_bson_document(&[0x00u8, 0x00u8]),
        Err(ErrorCode::Protocol(BsonParseFailed))
    );
    assert_eq!(
        PacketParser::try_parse_bson_document(&[0x00u8, 0x00u8, 0x00u8]),
        Err(ErrorCode::Protocol(BsonParseFailed))
    );
    assert_eq!(
        PacketParser::try_parse_bson_document(&[0x00u8, 0x00u8, 0x00u8, 0x00u8]),
        Err(ErrorCode::Protocol(BsonParseFailed))
    );
    assert_eq!(
        PacketParser::try_parse_bson_document(&[0x04u8, 0x00u8, 0x00u8, 0x00u8]),
        Err(ErrorCode::Protocol(BsonParseFailed))
    );
    // empty doc with correct null terminatnig byte, but the size is too big
    assert_eq!(
        PacketParser::try_parse_bson_document(&[0x06u8, 0x00u8, 0x00u8, 0x00u8, 0x008]),
        Err(ErrorCode::Protocol(BsonParseFailed))
    );

    // a valid empty bson document
    assert!(PacketParser::try_parse_bson_document(&bson::doc! {}.to_vec()?.as_slice()).is_ok());

    Ok(())
}

#[test]
fn try_parse_message_bson() -> anyhow::Result<()> {
    let mut out_packets: Vec<Packet> = Default::default();

    let mut messages_bsons = [
        // missing required honk_rpc and sections
        (bson::doc! {}, Err(ErrorCode::Protocol(MessageParseFailed))),
        // invalid honk_rpc version
        (
            bson::doc! {"honk_rpc" : semver_to_i32(255u8, 255u8, 255u8)},
            Err(ErrorCode::Protocol(MessageVersionIncompatible)),
        ),
        // invalid honk_rpc value
        (
            bson::doc! {"honk_rpc" : -1i32},
            Err(ErrorCode::Protocol(MessageParseFailed)),
        ),
        // invalid honk_rpc type
        (
            bson::doc! {"honk_rpc" : HONK_RPC_VERSION as i64},
            Err(ErrorCode::Protocol(MessageParseFailed)),
        ),
        // missing sections
        (
            bson::doc! {"honk_rpc" : HONK_RPC_VERSION},
            Err(ErrorCode::Protocol(MessageParseFailed)),
        ),
        // empty sections
        (
            bson::doc! {"honk_rpc" : HONK_RPC_VERSION, "sections" : []},
            Err(ErrorCode::Protocol(MessageParseFailed)),
        ),
        // single error section
        (
            bson::doc! {"honk_rpc" : HONK_RPC_VERSION, "sections" : [{"id" : 0i32, "code" : i32::from(ErrorCode::Runtime(1i32))}]},
            Ok(()),
        ),
        // invalid sections type
        (
            bson::doc! {"honk_rpc" : HONK_RPC_VERSION, "sections" : {}},
            Err(ErrorCode::Protocol(MessageParseFailed)),
        ),
    ];

    for (bson, result) in messages_bsons.iter_mut() {
        out_packets.clear();
        // println!(" bson: {bson:?}, expected result: {result:?}");
        assert_eq!(
            PacketParser::try_parse_message_bson(bson, &mut out_packets),
            *result
        );
    }

    Ok(())
}

#[test]
fn test_try_parse_section() -> anyhow::Result<()> {
    let mut messages_bsons = [
        // missing id
        (bson::doc! {}, Err(ErrorCode::Protocol(SectionParseFailed))),
        // invalid id
        (
            bson::doc! {"id" : -1i32},
            Err(ErrorCode::Protocol(SectionIdUnknown)),
        ),
        // id wrong type
        (
            bson::doc! {"id" : ERROR_SECTION_ID as i64},
            Err(ErrorCode::Protocol(SectionParseFailed)),
        ),
        // valid error sectiont
        (
            bson::doc! {"id" : ERROR_SECTION_ID, "code" : i32::from(ErrorCode::Runtime(1i32))},
            Ok(Packet::Error {
                cookie: None,
                code: ErrorCode::Runtime(1i32),
                message: None,
                data: None,
            }),
        ),
        // valid request section
        (
            bson::doc! {"id" : REQUEST_SECTION_ID, "function" : "test"},
            Ok(Packet::Request {
                cookie: None,
                namespace: "".to_string(),
                function: "test".to_string(),
                version: 0i32,
                arguments: bson::doc! {},
            }),
        ),
        // // valid response section
        (
            bson::doc! {"id" : RESPONSE_SECTION_ID, "cookie" : 0i64, "state" : PENDING_REQUEST_STATE},
            Ok(Packet::ResponsePending { cookie: 0i64 }),
        ),
    ];

    for (bson, result) in messages_bsons.iter_mut() {
        // println!(" bson: {bson:?}, expected result: {result:?}");
        assert_eq!(PacketParser::try_parse_section(bson), *result);
    }

    Ok(())
}

#[test]
fn test_try_parse_error_section() -> anyhow::Result<()> {
    let mut section_bsons = [
        // missing required 'code' section
        (bson::doc! {}, Err(ErrorCode::Protocol(SectionParseFailed))),
        // minimal valid
        (
            bson::doc! {"code" : i32::from(ErrorCode::Runtime(1i32))},
            Ok(Packet::Error {
                cookie: None,
                code: ErrorCode::Runtime(1i32),
                message: None,
                data: None,
            }),
        ),
        // invalid code type
        (
            bson::doc! {"code" : {}},
            Err(ErrorCode::Protocol(SectionParseFailed)),
        ),
        // valid cookie
        (
            bson::doc! {"code" : i32::from(ErrorCode::Runtime(1i32)), "cookie" : 1i64},
            Ok(Packet::Error {
                cookie: Some(1i64),
                code: ErrorCode::Runtime(1i32),
                message: None,
                data: None,
            }),
        ),
        // invalid cookie type
        (
            bson::doc! {"code" : i32::from(ErrorCode::Runtime(1i32)), "cookie" : {}},
            Err(ErrorCode::Protocol(SectionParseFailed)),
        ),
        // valid message
        (
            bson::doc! {"code" : i32::from(ErrorCode::Runtime(1i32)), "message" : "hello"},
            Ok(Packet::Error {
                cookie: None,
                code: ErrorCode::Runtime(1i32),
                message: Some("hello".to_string()),
                data: None,
            }),
        ),
        // invalid message type
        (
            bson::doc! {"code" : i32::from(ErrorCode::Runtime(1i32)), "message" : {}},
            Err(ErrorCode::Protocol(SectionParseFailed)),
        ),
        // valid data
        (
            bson::doc! {"code" : i32::from(ErrorCode::Runtime(1i32)), "data" : {}},
            Ok(Packet::Error {
                cookie: None,
                code: ErrorCode::Runtime(1i32),
                message: None,
                data: Some(bson::Bson::Document(bson::doc! {})),
            }),
        ),
    ];

    for (bson, result) in section_bsons.iter_mut() {
        // println!(" bson: {bson:?}, expected result: {result:?}");
        assert_eq!(PacketParser::try_parse_error_section(bson), *result);
    }

    Ok(())
}

#[test]
fn test_try_parse_request_section() -> anyhow::Result<()> {
    let mut section_bsons = [
        // missing required function
        (bson::doc! {}, Err(ErrorCode::Protocol(SectionParseFailed))),
        // minimal valid
        (
            bson::doc! {"function" : "test"},
            Ok(Packet::Request {
                cookie: None,
                namespace: "".to_string(),
                function: "test".to_string(),
                version: 0i32,
                arguments: bson::doc! {},
            }),
        ),
        // valid cookie section
        (
            bson::doc! {"cookie": 1i64, "function" : "test"},
            Ok(Packet::Request {
                cookie: Some(1i64),
                namespace: "".to_string(),
                function: "test".to_string(),
                version: 0i32,
                arguments: bson::doc! {},
            }),
        ),
        // cookie wrong type
        (
            bson::doc! {"cookie":[], "function" : "test"},
            Err(ErrorCode::Protocol(SectionParseFailed)),
        ),
        // valid namespae
        (
            bson::doc! {"namespace": "honk", "function" : "test"},
            Ok(Packet::Request {
                cookie: None,
                namespace: "honk".to_string(),
                function: "test".to_string(),
                version: 0i32,
                arguments: bson::doc! {},
            }),
        ),
        // namespace wrong type
        (
            bson::doc! {"namespace":[], "function" : "test"},
            Err(ErrorCode::Protocol(SectionParseFailed)),
        ),
        // valid version
        (
            bson::doc! {"function" : "test", "version" : 1i32},
            Ok(Packet::Request {
                cookie: None,
                namespace: "".to_string(),
                function: "test".to_string(),
                version: 1i32,
                arguments: bson::doc! {},
            }),
        ),
        // version wrong type
        (
            bson::doc! {"function" : "test", "version" : []},
            Err(ErrorCode::Protocol(SectionParseFailed)),
        ),
        // valid arguments
        (
            bson::doc! {"function" : "test", "arguments" : {"value" : 1i64}},
            Ok(Packet::Request {
                cookie: None,
                namespace: "".to_string(),
                function: "test".to_string(),
                version: 0i32,
                arguments: bson::doc! {"value" : 1i64},
            }),
        ),
        // arguments wrong type
        (
            bson::doc! {"function" : "test", "arguments" : []},
            Err(ErrorCode::Protocol(SectionParseFailed)),
        ),
    ];

    for (bson, result) in section_bsons.iter_mut() {
        // println!(" bson: {bson:?}, expected result: {result:?}");
        assert_eq!(PacketParser::try_parse_request_section(bson), *result);
    }

    Ok(())
}

#[test]
fn test_try_parse_response_section() -> anyhow::Result<()> {
    let mut section_bsons = [
        // missing required cookie and state
        (bson::doc! {}, Err(ErrorCode::Protocol(SectionParseFailed))),
        // minimal valid pending
        (
            bson::doc! {"cookie" : 1i64, "state" : PENDING_REQUEST_STATE},
            Ok(Packet::ResponsePending { cookie: 1i64 }),
        ),
        // cookie invalid type
        (
            bson::doc! {"cookie" : [], "state" : PENDING_REQUEST_STATE},
            Err(ErrorCode::Protocol(SectionParseFailed)),
        ),
        // result present but state is pending
        (
            bson::doc! {"cookie" : 1i64, "state" : PENDING_REQUEST_STATE, "result": []},
            Err(ErrorCode::Protocol(SectionParseFailed)),
        ),
        // minimal valid complete
        (
            bson::doc! {"cookie" : 1i64, "state" : COMPLETE_REQUEST_STATE},
            Ok(Packet::ResponseComplete {
                cookie: 1i64,
                result: None,
            }),
        ),
        // valid complete with result
        (
            bson::doc! {"cookie" : 1i64, "state" : COMPLETE_REQUEST_STATE, "result" : []},
            Ok(Packet::ResponseComplete {
                cookie: 1i64,
                result: Some(bson::Bson::Array(vec![])),
            }),
        ),
        // state invalid
        (
            bson::doc! {"cookie" : 1i64, "state" : -1i32},
            Err(ErrorCode::Protocol(ResponseStateInvalid)),
        ),
    ];

    for (bson, result) in section_bsons.iter_mut() {
        // println!(" bson: {bson:?}, expected result: {result:?}");
        assert_eq!(PacketParser::try_parse_response_section(bson), *result);
    }

    Ok(())
}
