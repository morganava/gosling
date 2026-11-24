// std
use std::collections::VecDeque;
use std::io::Write;

// extern

// crate
use crate::error::Error;
#[cfg(test)]
use crate::packet::Cookie;
use crate::packet::Packet;
use crate::*;

#[derive(Debug, PartialEq)]
struct Message {
    bson: bson::Document,
}

impl Message {
    fn new(sections: Vec<bson::Bson>) -> Self {
        assert!(!sections.is_empty());

        Self {
            bson: bson::doc! {
                "honk_rpc" : HONK_RPC_VERSION,
                "sections" : sections,
            },
        }
    }

    fn split(mut self) -> Result<[Self; 2usize], Error> {
        let sections = self.bson.get_array_mut("sections").unwrap();
        let sections_len = sections.len();
        if sections_len >= 2 {
            let second_sections = sections.split_off(sections_len / 2usize);

            let first = self;
            let second = Self::new(second_sections);
            Ok([first, second])
        } else {
            Err(Error::MessageSplitFailed(std::mem::take(sections)))
        }
    }

    // returns number of bytes written to buffer
    fn write_to_byte_vec(&mut self, out_buffer: &mut Vec<u8>) -> Result<usize, Error> {
        let initial_len = out_buffer.len();

        if let Err(_) = self.bson.to_writer(out_buffer.by_ref()) {
            // restore byte vec to origin on error
            out_buffer.truncate(initial_len);
            return Err(Error::BsonDocumentWriteFailed(std::mem::take(
                &mut self.bson,
            )));
        }

        let final_len = out_buffer.len();
        Ok(final_len - initial_len)
    }
}

pub struct PacketWriter {
    max_message_size: usize,
}

impl Default for PacketWriter {
    fn default() -> Self {
        Self::new(MAX_MESSAGE_SIZE)
    }
}

impl PacketWriter {
    pub fn new(max_message_size: usize) -> Self {
        Self { max_message_size }
    }

    // drains the given packets and serializes them to local output buffer and
    // swaps with provided Vec<u8> buffer
    pub fn try_write_packets(
        &mut self,
        packets: &mut VecDeque<Packet>,
        out_buffer: &mut Vec<u8>,
    ) -> Result<(), Error> {
        if packets.is_empty() {
            return Ok(());
        }

        // convert Packets to bson::Bson list
        let mut sections: Vec<bson::Bson> = Vec::with_capacity(packets.len());

        for packet in packets.drain(..) {
            sections.push(bson::Bson::Document(packet.into()));
        }

        // construct a Message with our sections
        let message = Message::new(sections);

        // try to serialize to provided buffer
        Self::try_serialize_message(message, self.max_message_size, out_buffer)
    }

    //
    fn try_serialize_message(
        mut message: Message,
        max_message_size: usize,
        out_buffer: &mut Vec<u8>,
    ) -> Result<(), Error> {
        // save off initial size of out_buffer
        let initial_len = out_buffer.len();

        // serialize the message
        let bytes_written = message.write_to_byte_vec(out_buffer.by_ref())?;

        // split the message and try again recursively
        if bytes_written > max_message_size {
            // rollback to buffer's initial size after messge write failed
            out_buffer.truncate(initial_len);
            // split message in two and try again
            for message in message.split()? {
                if let Err(e) = Self::try_serialize_message(message, max_message_size, out_buffer) {
                    // revert our writes before bubbling up error
                    out_buffer.truncate(initial_len);
                    return Err(e);
                }
            }
        }

        Ok(())
    }
}

#[test]
fn test_message_split() -> anyhow::Result<()> {
    let messages = [
        (
            Message::new(vec![bson::doc! {}.into()]),
            Err(Error::MessageSplitFailed(vec![bson::doc! {}.into()].into())),
        ),
        (
            Message::new(vec![bson::doc! {}.into(), bson::doc! {}.into()]),
            Ok([
                Message::new(vec![bson::doc! {}.into()]),
                Message::new(vec![bson::doc! {}.into()]),
            ]),
        ),
        (
            Message::new(vec![
                bson::doc! {}.into(),
                bson::doc! {}.into(),
                bson::doc! {}.into(),
            ]),
            Ok([
                Message::new(vec![bson::doc! {}.into()]),
                Message::new(vec![bson::doc! {}.into(), bson::doc! {}.into()]),
            ]),
        ),
    ];

    for (message, result) in messages {
        // println!("message: {message:?}, result: {result:?}");
        assert_eq!(message.split(), result);
    }

    Ok(())
}

#[test]
fn test_message_write_to_byte_vec() -> anyhow::Result<()> {
    let messages = [(
        Message::new(vec![bson::Document::from(Packet::ResponsePending {
            cookie: Cookie(1i64),
        })
        .into()]),
        vec![
            77, 0, 0, 0, 16, 104, 111, 110, 107, 95, 114, 112, 99, 0, 0, 2, 0, 0, 4, 115, 101, 99,
            116, 105, 111, 110, 115, 0, 48, 0, 0, 0, 3, 48, 0, 40, 0, 0, 0, 16, 105, 100, 0, 2, 0,
            0, 0, 18, 99, 111, 111, 107, 105, 101, 0, 1, 0, 0, 0, 0, 0, 0, 0, 16, 115, 116, 97,
            116, 101, 0, 0, 0, 0, 0, 0, 0, 0,
        ],
        Ok(77usize),
    )];

    let mut buffer: Vec<u8> = Default::default();
    for (mut message, bytes, written) in messages {
        buffer.clear();
        // println!("message: {message:?}, bytes: {bytes:?}, written: {written:?}");
        // can only fail on oom inside Vec<u8> vOv
        assert_eq!(message.write_to_byte_vec(&mut buffer), written);
        assert_eq!(bytes, buffer);
    }

    Ok(())
}

#[test]
fn test_try_serialize_message() -> anyhow::Result<()> {
    let messages = [
        (
            // single message
            Message::new(vec![bson::Document::from(Packet::ResponsePending {
                cookie: Cookie(1i64),
            })
            .into()]),
            77,
            vec![
                77, 0, 0, 0, 16, 104, 111, 110, 107, 95, 114, 112, 99, 0, 0, 2, 0, 0, 4, 115, 101,
                99, 116, 105, 111, 110, 115, 0, 48, 0, 0, 0, 3, 48, 0, 40, 0, 0, 0, 16, 105, 100,
                0, 2, 0, 0, 0, 18, 99, 111, 111, 107, 105, 101, 0, 1, 0, 0, 0, 0, 0, 0, 0, 16, 115,
                116, 97, 116, 101, 0, 0, 0, 0, 0, 0, 0, 0,
            ],
            Ok(()),
        ),
        (
            // splits message into two to accomodate max message size
            Message::new(vec![
                bson::Document::from(Packet::ResponsePending { cookie: Cookie(1i64) }).into(),
                bson::Document::from(Packet::ResponsePending { cookie: Cookie(1i64) }).into(),
            ]),
            77,
            vec![
77, 0, 0, 0, 16, 104, 111, 110, 107, 95, 114, 112, 99, 0, 0, 2, 0, 0, 4, 115, 101, 99, 116, 105, 111, 110, 115, 0, 48, 0, 0, 0, 3, 48, 0, 40, 0, 0, 0, 16, 105, 100, 0, 2, 0, 0, 0, 18, 99, 111, 111, 107, 105, 101, 0, 1, 0, 0, 0, 0, 0, 0, 0, 16, 115, 116, 97, 116, 101, 0, 0, 0, 0, 0, 0, 0, 0, 77, 0, 0, 0, 16, 104, 111, 110, 107, 95, 114, 112, 99, 0, 0, 2, 0, 0, 4, 115, 101, 99, 116, 105, 111, 110, 115, 0, 48, 0, 0, 0, 3, 48, 0, 40, 0, 0, 0, 16, 105, 100, 0, 2, 0, 0, 0, 18, 99, 111, 111, 107, 105, 101, 0, 1, 0, 0, 0, 0, 0, 0, 0, 16, 115, 116, 97, 116, 101, 0, 0, 0, 0, 0, 0, 0, 0
            ],
            Ok(()),
        ),
        (
            // larger max message size so we can send two sections in a single emessage
            Message::new(vec![
                bson::Document::from(Packet::ResponsePending { cookie: Cookie(1i64) }).into(),
                bson::Document::from(Packet::ResponsePending { cookie: Cookie(2i64) }).into(),
            ]),
            120,
            vec![120, 0, 0, 0, 16, 104, 111, 110, 107, 95, 114, 112, 99, 0, 0, 2, 0, 0, 4, 115, 101, 99, 116, 105, 111, 110, 115, 0, 91, 0, 0, 0, 3, 48, 0, 40, 0, 0, 0, 16, 105, 100, 0, 2, 0, 0, 0, 18, 99, 111, 111, 107, 105, 101, 0, 1, 0, 0, 0, 0, 0, 0, 0, 16, 115, 116, 97, 116, 101, 0, 0, 0, 0, 0, 0, 3, 49, 0, 40, 0, 0, 0, 16, 105, 100, 0, 2, 0, 0, 0, 18, 99, 111, 111, 107, 105, 101, 0, 2, 0, 0, 0, 0, 0, 0, 0, 16, 115, 116, 97, 116, 101, 0, 0, 0, 0, 0, 0, 0, 0],
            Ok(()),
        ),
        (
            // smaller max message size that is too small even if we split
            Message::new(vec![
                bson::Document::from(Packet::ResponsePending { cookie: Cookie(1i64) }).into(),
                bson::Document::from(Packet::ResponsePending { cookie: Cookie(2i64) }).into(),
            ]),
            76,
            vec![],
            Err(Error::MessageSplitFailed(vec![bson::doc!{"id" : RESPONSE_SECTION_ID, "cookie" : 1i64, "state" :PENDING_REQUEST_STATE }.into()])),
        ),
        (
            // smaller max message size that is too small to split the second message so the write fails
            Message::new(vec![
                bson::Document::from(Packet::ResponsePending { cookie: Cookie(1i64) }).into(),
                bson::Document::from(Packet::ResponseComplete { cookie: Cookie(2i64), result: Some(bson::doc!{}.into()) }).into(),
            ]),
            89,
            vec![],
            Err(Error::MessageSplitFailed(vec![bson::doc!{"id" : RESPONSE_SECTION_ID, "cookie" : 2i64, "state" :COMPLETE_REQUEST_STATE, "result" : {} }.into()])),
        ),
    ];

    let mut buffer: Vec<u8> = Default::default();
    for (message, max_message_size, bytes, result) in messages {
        buffer.clear();
        // println!("message: {message:?}, max_message_size: {max_message_size}, bytes: {bytes:?}, result: {result:?}");
        assert_eq!(
            PacketWriter::try_serialize_message(message, max_message_size, &mut buffer),
            result
        );
        assert_eq!(buffer, bytes);
    }

    Ok(())
}

#[test]
fn test_try_write_packets() -> anyhow::Result<()> {
    use crate::error_code::ErrorCode;
    let packets = [
        // single error packet
        (
            vec![Packet::Error{
                cookie: Some(Cookie(1i64)),
                code: ErrorCode::from(1i32),
                message: Some("failure".to_string()),
                data: Some(bson::doc!{}.into()),
            }],
            108,
            vec![108, 0, 0, 0, 16, 104, 111, 110, 107, 95, 114, 112, 99, 0, 0, 2, 0, 0, 4, 115, 101, 99, 116, 105, 111, 110, 115, 0, 79, 0, 0, 0, 3, 48, 0, 71, 0, 0, 0, 16, 105, 100, 0, 0, 0, 0, 0, 16, 99, 111, 100, 101, 0, 1, 0, 0, 0, 18, 99, 111, 111, 107, 105, 101, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 109, 101, 115, 115, 97, 103, 101, 0, 8, 0, 0, 0, 102, 97, 105, 108, 117, 114, 101, 0, 3, 100, 97, 116, 97, 0, 5, 0, 0, 0, 0, 0, 0, 0],
            Ok(())
        ),
        // single request packet
        (
            vec![Packet::Request{
                cookie: Some(Cookie(2i64)),
                namespace: "honk".to_string(),
                function: "test".to_string(),
                version: 1i32,
                arguments: bson::doc!{"value": 0.0f64},
            }],
            149,
            vec![149, 0, 0, 0, 16, 104, 111, 110, 107, 95, 114, 112, 99, 0, 0, 2, 0, 0, 4, 115, 101, 99, 116, 105, 111, 110, 115, 0, 120, 0, 0, 0, 3, 48, 0, 112, 0, 0, 0, 16, 105, 100, 0, 1, 0, 0, 0, 2, 102, 117, 110, 99, 116, 105, 111, 110, 0, 5, 0, 0, 0, 116, 101, 115, 116, 0, 18, 99, 111, 111, 107, 105, 101, 0, 2, 0, 0, 0, 0, 0, 0, 0, 2, 110, 97, 109, 101, 115, 112, 97, 99, 101, 0, 5, 0, 0, 0, 104, 111, 110, 107, 0, 16, 118, 101, 114, 115, 105, 111, 110, 0, 1, 0, 0, 0, 3, 97, 114, 103, 117, 109, 101, 110, 116, 115, 0, 20, 0, 0, 0, 1, 118, 97, 108, 117, 101, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            Ok(())
        ),
        // single respond pending packet
        (
            vec![Packet::ResponsePending{cookie: Cookie(1i64)}],
            77,
            vec![77, 0, 0, 0, 16, 104, 111, 110, 107, 95, 114, 112, 99, 0, 0, 2, 0, 0, 4, 115, 101, 99, 116, 105, 111, 110, 115, 0, 48, 0, 0, 0, 3, 48, 0, 40, 0, 0, 0, 16, 105, 100, 0, 2, 0, 0, 0, 18, 99, 111, 111, 107, 105, 101, 0, 1, 0, 0, 0, 0, 0, 0, 0, 16, 115, 116, 97, 116, 101, 0, 0, 0, 0, 0, 0, 0, 0],
            Ok(())
        ),
        // single response complete packet
        (
            vec![Packet::ResponseComplete{cookie: Cookie(1i64), result: Some(bson::doc!{}.into())}],
            90,
            vec![90, 0, 0, 0, 16, 104, 111, 110, 107, 95, 114, 112, 99, 0, 0, 2, 0, 0, 4, 115, 101, 99, 116, 105, 111, 110, 115, 0, 61, 0, 0, 0, 3, 48, 0, 53, 0, 0, 0, 16, 105, 100, 0, 2, 0, 0, 0, 18, 99, 111, 111, 107, 105, 101, 0, 1, 0, 0, 0, 0, 0, 0, 0, 16, 115, 116, 97, 116, 101, 0, 1, 0, 0, 0, 3, 114, 101, 115, 117, 108, 116, 0, 5, 0, 0, 0, 0, 0, 0, 0],
            Ok(())
        ),
        // packet with too small max message size
        (
            vec![Packet::ResponsePending{cookie: Cookie(1i64)}],
            76,
            vec![],
            Err(Error::MessageSplitFailed(vec![bson::doc!{"id": RESPONSE_SECTION_ID, "cookie": 1i64, "state": PENDING_REQUEST_STATE}.into()]))
        ),
        // multiple packets
        (
            vec![Packet::ResponsePending{cookie: Cookie(1i64)}, Packet::ResponsePending{cookie: Cookie(2i64)}],
            120,
            vec![120, 0, 0, 0, 16, 104, 111, 110, 107, 95, 114, 112, 99, 0, 0, 2, 0, 0, 4, 115, 101, 99, 116, 105, 111, 110, 115, 0, 91, 0, 0, 0, 3, 48, 0, 40, 0, 0, 0, 16, 105, 100, 0, 2, 0, 0, 0, 18, 99, 111, 111, 107, 105, 101, 0, 1, 0, 0, 0, 0, 0, 0, 0, 16, 115, 116, 97, 116, 101, 0, 0, 0, 0, 0, 0, 3, 49, 0, 40, 0, 0, 0, 16, 105, 100, 0, 2, 0, 0, 0, 18, 99, 111, 111, 107, 105, 101, 0, 2, 0, 0, 0, 0, 0, 0, 0, 16, 115, 116, 97, 116, 101, 0, 0, 0, 0, 0, 0, 0, 0],
            Ok(())
        ),
        // multiple packets that get split
        (
            vec![Packet::ResponsePending{cookie: Cookie(1i64)}, Packet::ResponsePending{cookie: Cookie(2i64)}],
            77,
            vec![77, 0, 0, 0, 16, 104, 111, 110, 107, 95, 114, 112, 99, 0, 0, 2, 0, 0, 4, 115, 101, 99, 116, 105, 111, 110, 115, 0, 48, 0, 0, 0, 3, 48, 0, 40, 0, 0, 0, 16, 105, 100, 0, 2, 0, 0, 0, 18, 99, 111, 111, 107, 105, 101, 0, 1, 0, 0, 0, 0, 0, 0, 0, 16, 115, 116, 97, 116, 101, 0, 0, 0, 0, 0, 0, 0, 0, 77, 0, 0, 0, 16, 104, 111, 110, 107, 95, 114, 112, 99, 0, 0, 2, 0, 0, 4, 115, 101, 99, 116, 105, 111, 110, 115, 0, 48, 0, 0, 0, 3, 48, 0, 40, 0, 0, 0, 16, 105, 100, 0, 2, 0, 0, 0, 18, 99, 111, 111, 107, 105, 101, 0, 2, 0, 0, 0, 0, 0, 0, 0, 16, 115, 116, 97, 116, 101, 0, 0, 0, 0, 0, 0, 0, 0],
            Ok(())
        ),
        // multiple packets that need to be spit but second packet is too big
        (
            vec![Packet::ResponseComplete{cookie: Cookie(1i64), result: Some(bson::doc!{}.into())}, Packet::ResponsePending{cookie: Cookie(2i64)}],
            77,
            vec![],
            Err(Error::MessageSplitFailed(vec![bson::doc!{"id": RESPONSE_SECTION_ID, "cookie" : 1i64, "state" : COMPLETE_REQUEST_STATE, "result" : {}}.into()]))
        ),
        // multiple packets that need to be spit but second packet is too big
        (
            vec![Packet::ResponsePending{cookie: Cookie(1i64)}, Packet::ResponseComplete{cookie: Cookie(2i64), result: Some(bson::doc!{}.into())}],
            77,
            vec![],
            Err(Error::MessageSplitFailed(vec![bson::doc!{"id": RESPONSE_SECTION_ID, "cookie" : 2i64, "state" : COMPLETE_REQUEST_STATE, "result" : {}}.into()]))
        ),
    ];

    for (packets, max_message_size, bytes, result) in packets {
        let mut packet_writer = PacketWriter::new(max_message_size);
        let mut buffer: Vec<u8> = Default::default();
        assert_eq!(
            packet_writer.try_write_packets(&mut VecDeque::from(packets), &mut buffer),
            result
        );
        assert_eq!(buffer, bytes);
    }

    Ok(())
}
