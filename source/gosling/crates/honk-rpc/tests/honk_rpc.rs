// standard
// use std::collections::VecDeque;
// use std::net::{SocketAddr, TcpListener, TcpStream};

// extern crates
use bson::doc;
use data_encoding::HEXLOWER;
use sha3::{Digest, Sha3_256};

// internal crates
use honk_rpc::*;

const RUNTIME_ERROR_INVALID_ARG: RuntimeErrorCode = RuntimeErrorCode::new::<1i32>();
const RUNTIME_ERROR_NOT_IMPLEMENTED: RuntimeErrorCode = RuntimeErrorCode::new::<2i32>();
const RUNTIME_ERROR_PANIC: RuntimeErrorCode = RuntimeErrorCode::new::<3i32>();

#[derive(Default)]
struct TestApis {
    async_function_results: Vec<(Cookie, Result<Option<bson::Bson>, RuntimeErrorCode>)>,
}

impl TestApis {
    // returns the same string arg sent
    fn echo_0(&self, mut args: bson::document::Document) -> Result<bson::Bson, RuntimeErrorCode> {
        if let Some(bson::Bson::String(val)) = args.get_mut("val") {
            println!("TestApiSet::echo_0(val): val = '{}'", val);
            Ok(bson::Bson::String(std::mem::take(val)).into())
        } else {
            Err(RUNTIME_ERROR_INVALID_ARG.into())
        }
    }

    // second version of echo that isn't implemented
    fn echo_1(&self, _args: bson::document::Document) -> Result<bson::Bson, RuntimeErrorCode> {
        Err(RUNTIME_ERROR_NOT_IMPLEMENTED)
    }

    // same as echo but takes awhile and appends ' - Delayed!' to source string before returning
    fn delay_echo_0(&mut self, cookie: Option<Cookie>, mut args: bson::document::Document) -> () {
        let result = if let Some(bson::Bson::String(val)) = args.get_mut("val") {
            println!("TestApiSet::delay_echo_0(val): val = '{}'", val);
            // only enqueue response if a request cookie is provided
            // async func so don't return result immediately
            Ok(bson::Bson::String(std::mem::take(val)).into())
        } else {
            Err(RUNTIME_ERROR_INVALID_ARG)
        };

        // enqueue result
        if let Some(cookie) = cookie {
            self.async_function_results.push((cookie, result))
        }
    }

    fn sha256_0(&self, mut args: bson::document::Document) -> Result<bson::Bson, RuntimeErrorCode> {
        if let Some(bson::Bson::Binary(val)) = args.get_mut("data") {
            let mut sha256 = Sha3_256::new();
            sha256.update(&val.bytes);

            let hash = sha256.finalize();

            Ok(bson::Bson::String(HEXLOWER.encode(&hash)))
        } else {
            Err(RUNTIME_ERROR_INVALID_ARG)
        }
    }

    fn panic_0(&self, _args: bson::document::Document) -> Result<bson::Bson, RuntimeErrorCode> {
        Err(RUNTIME_ERROR_PANIC)
    }

    pub fn exec_function(
        &mut self,
        cookie: Option<Cookie>,
        namespace: &str,
        name: &str,
        version: i32,
        args: bson::document::Document,
        mut packet_handler: PacketHandler,
        out_packets: &mut Vec<Packet>,
    ) -> Option<PacketHandler> {
        let result = match (namespace, name, version) {
            ("test", "echo", 0) => Some(self.echo_0(args)),
            ("test", "echo", 1) => Some(self.echo_1(args)),
            ("test", "delay_echo", 0) => {
                if let Some(cookie) = cookie.as_ref() {
                    packet_handler.notify_pending(cookie.clone(), out_packets);
                }
                // in real implementation this would go to some executor
                // on another thread/process/etc
                self.delay_echo_0(cookie.clone(), args);
                None
            }
            ("test", "sha256", 0) => Some(self.sha256_0(args)),
            ("test", "panic", 0) => Some(self.panic_0(args)),
            (namespace, name, version) => {
                unreachable!(
                    "received {{ namespace: '{namespace}' name: '{name}', version: {version} }}"
                );
            }
        };

        match (cookie, result) {
            // no cookie provided, don't send result
            (None, _) => Some(packet_handler),
            // no result from function, so presume async
            (_, None) => Some(packet_handler),
            // function succeeded, so we must resolve it
            (Some(cookie), Some(Ok(result))) => {
                packet_handler.resolve_success(cookie, Some(result), out_packets);
                Some(packet_handler)
            }
            // function failed, so we must send error
            (Some(cookie), Some(Err(runtime_error_code))) => packet_handler.resolve_runtime_error(
                cookie,
                runtime_error_code,
                None,
                None,
                out_packets,
            ),
        }
    }

    pub fn resolve_async_functions(
        &mut self,
        mut packet_handler: PacketHandler,
        out_packets: &mut Vec<Packet>,
    ) -> Option<PacketHandler> {
        for (cookie, result) in self.async_function_results.drain(..) {
            match result {
                Ok(result) => {
                    packet_handler.resolve_success(cookie, result, out_packets);
                }
                Err(error_code) => {
                    packet_handler = match packet_handler.resolve_runtime_error(
                        cookie,
                        error_code,
                        None,
                        None,
                        out_packets,
                    ) {
                        Some(packet_handler) => packet_handler,
                        None => return None,
                    };
                }
            }
        }
        Some(packet_handler)
    }
}

#[test]
fn test_honk_client_apiset() -> anyhow::Result<()> {
    println!();

    const API_SET: &[ApiSet] = &[ApiSet {
        namespace: "test",
        function_declarations: &[
            ("echo", 0i32),
            ("echo", 1i32),
            ("delay_echo", 0i32),
            ("sha256", 0i32),
            ("panic", 0i32),
        ],
    }];

    // byte streams (raw data streams)
    let mut alice_to_pat_bytes: Vec<u8> = Default::default();
    let mut pat_to_alice_bytes: Vec<u8> = Default::default();

    // packet parsers (convert bytes to packets)
    let mut alice_packet_parser: PacketParser = Default::default();
    let mut pat_packet_parser: PacketParser = Default::default();

    // packet streams
    let mut alice_read_packets: Vec<Packet> = Default::default();
    let mut alice_write_packets: Vec<Packet> = Default::default();
    let mut pat_read_packets: Vec<Packet> = Default::default();
    let mut pat_write_packets: Vec<Packet> = Default::default();

    // packet handlers (converts packets to events to be handled)
    let mut alice_packet_handler: PacketHandler =
        PacketHandler::new(API_SET, vec![RUNTIME_ERROR_PANIC]);
    let mut pat_packet_handler: PacketHandler =
        PacketHandler::new(API_SET, vec![RUNTIME_ERROR_PANIC]);

    // packet writers (convert packets to bytes)
    let mut alice_packet_writer: PacketWriter = Default::default();
    let mut pat_packet_writer: PacketWriter = Default::default();

    // out test api implementations for each client
    let mut alice_test_apis: TestApis = Default::default();
    let mut _pat_test_apis: TestApis = Default::default();

    //
    // Pat calls remote test::echo_0 call
    //

    {
        println!("--- pat calling test::echo(val: \"Hello Alice!\")");
        let sent_cookie = pat_packet_handler.call_remote(
            "test".into(),
            "echo".into(),
            0i32,
            doc! {"val" : "Hello Alice!"},
            &mut pat_write_packets,
        );
        pat_packet_writer.try_write_packets(&mut pat_write_packets, &mut pat_to_alice_bytes)?;

        println!("--- pat waits for response from alice");

        // alice reads packets

        let bytes_read = alice_packet_parser
            .try_parse_packets(pat_to_alice_bytes.as_slice(), &mut alice_read_packets)
            .expect("parse shouldn't fail");
        pat_to_alice_bytes.drain(0..bytes_read);

        // sanity checks
        assert!(pat_to_alice_bytes.is_empty());
        assert_eq!(alice_read_packets.len(), 1);

        for packet in alice_read_packets.drain(..) {
            alice_packet_handler = match alice_packet_handler
                .handle_packet(packet, &mut alice_write_packets)
                .expect("handle shouldn't fail")
            {
                (
                    packet_handler,
                    Event::FunctionCallRequestReceived {
                        cookie,
                        namespace,
                        function,
                        version,
                        arguments,
                    },
                ) => alice_test_apis
                    .exec_function(
                        cookie,
                        namespace.as_str(),
                        function.as_str(),
                        version,
                        arguments,
                        packet_handler,
                        &mut alice_write_packets,
                    )
                    .unwrap(),
                (_packet_handler, event) => panic!("unexpected event: {event:?}"),
            };
        }
        assert_eq!(alice_write_packets.len(), 1);
        alice_packet_writer.try_write_packets(&mut alice_write_packets, &mut alice_to_pat_bytes)?;

        // pat reads packets

        let bytes_read = pat_packet_parser
            .try_parse_packets(alice_to_pat_bytes.as_slice(), &mut pat_read_packets)
            .expect("parse shouldn't fail");
        alice_to_pat_bytes.drain(0..bytes_read);

        // sanity checks
        assert!(alice_to_pat_bytes.is_empty());
        assert_eq!(pat_read_packets.len(), 1);

        for packet in pat_read_packets.drain(..) {
            pat_packet_handler = match pat_packet_handler
                .handle_packet(packet, &mut pat_write_packets)
                .expect("handle shouldn't fail")
            {
                (packet_handler, Event::RemoteFunctionCallComplete { cookie, result }) => {
                    assert_eq!(sent_cookie, cookie);
                    assert_eq!(result, Some(bson::Bson::String("Hello Alice!".into())));
                    println!("--- pat handles remote function call complete");
                    packet_handler
                }
                (_packet_handler, event) => panic!("unexpected event: {event:?}"),
            };
        }
        assert!(pat_write_packets.is_empty());
    }

    //
    // Pat calls remote test::echo_0 call (with wrong arg)
    //

    {
        println!(
            "--- pat calling test::echo(string: \"Hello Alice!\"), should fail because bad arg"
        );
        let sent_cookie = pat_packet_handler.call_remote(
            "test".into(),
            "echo".into(),
            0i32,
            doc! {"string" : "Hello Alice!"},
            &mut pat_write_packets,
        );
        pat_packet_writer.try_write_packets(&mut pat_write_packets, &mut pat_to_alice_bytes)?;

        println!("--- pat waits for response from alice");

        // alice reads packets

        let bytes_read = alice_packet_parser
            .try_parse_packets(pat_to_alice_bytes.as_slice(), &mut alice_read_packets)
            .expect("parse shouldn't fail");
        pat_to_alice_bytes.drain(0..bytes_read);

        // sanity checks
        assert!(pat_to_alice_bytes.is_empty());
        assert_eq!(alice_read_packets.len(), 1);

        for packet in alice_read_packets.drain(..) {
            alice_packet_handler = match alice_packet_handler
                .handle_packet(packet, &mut alice_write_packets)
                .expect("handle shouldn't fail")
            {
                (
                    packet_handler,
                    Event::FunctionCallRequestReceived {
                        cookie,
                        namespace,
                        function,
                        version,
                        arguments,
                    },
                ) => alice_test_apis
                    .exec_function(
                        cookie,
                        namespace.as_str(),
                        function.as_str(),
                        version,
                        arguments,
                        packet_handler,
                        &mut alice_write_packets,
                    )
                    .unwrap(),
                (_packet_handler, event) => panic!("unexpected event: {event:?}"),
            };
        }
        assert_eq!(alice_write_packets.len(), 1);
        alice_packet_writer.try_write_packets(&mut alice_write_packets, &mut alice_to_pat_bytes)?;

        // pat reads packets

        let bytes_read = pat_packet_parser
            .try_parse_packets(alice_to_pat_bytes.as_slice(), &mut pat_read_packets)
            .expect("parse shouldn't fail");
        alice_to_pat_bytes.drain(0..bytes_read);

        // sanity checks
        assert!(alice_to_pat_bytes.is_empty());
        assert_eq!(pat_read_packets.len(), 1);

        for packet in pat_read_packets.drain(..) {
            pat_packet_handler = match pat_packet_handler
                .handle_packet(packet, &mut pat_write_packets)
                .expect("handle shouldn't fail")
            {
                (packet_handler, Event::RuntimeErrorCodeReceived { cookie, code, .. }) => {
                    assert_eq!(Some(&sent_cookie), cookie.as_ref());
                    assert_eq!(code, RUNTIME_ERROR_INVALID_ARG);
                    println!("--- pat handles runtime error code received");
                    packet_handler
                }
                (_packet_handler, event) => panic!("unexpected event: {event:?}"),
            };
        }
        assert!(pat_write_packets.is_empty());
    }

    //
    // Pat calls v2 remote test::echo_1 call (which is not implemented)
    //

    {
        println!(
            "--- pat calling test::echo_1(val: \"Hello Again!\"), should fail because not implemented"
        );
        let sent_cookie = pat_packet_handler.call_remote(
            "test".into(),
            "echo".into(),
            1i32,
            doc! {"val" : "Hello Again!"},
            &mut pat_write_packets,
        );
        pat_packet_writer.try_write_packets(&mut pat_write_packets, &mut pat_to_alice_bytes)?;

        println!("--- pat waits for response from alice");

        // alice reads packets

        let bytes_read = alice_packet_parser
            .try_parse_packets(pat_to_alice_bytes.as_slice(), &mut alice_read_packets)
            .expect("parse shouldn't fail");
        pat_to_alice_bytes.drain(0..bytes_read);

        // sanity checks
        assert!(pat_to_alice_bytes.is_empty());
        assert_eq!(alice_read_packets.len(), 1);

        for packet in alice_read_packets.drain(..) {
            alice_packet_handler = match alice_packet_handler
                .handle_packet(packet, &mut alice_write_packets)
                .expect("handle shouldn't fail")
            {
                (
                    packet_handler,
                    Event::FunctionCallRequestReceived {
                        cookie,
                        namespace,
                        function,
                        version,
                        arguments,
                    },
                ) => alice_test_apis
                    .exec_function(
                        cookie,
                        namespace.as_str(),
                        function.as_str(),
                        version,
                        arguments,
                        packet_handler,
                        &mut alice_write_packets,
                    )
                    .unwrap(),
                (_packet_handler, event) => panic!("unexpected event: {event:?}"),
            };
        }
        assert_eq!(alice_write_packets.len(), 1);
        alice_packet_writer.try_write_packets(&mut alice_write_packets, &mut alice_to_pat_bytes)?;

        // pat reads packets

        let bytes_read = pat_packet_parser
            .try_parse_packets(alice_to_pat_bytes.as_slice(), &mut pat_read_packets)
            .expect("parse shouldn't fail");
        alice_to_pat_bytes.drain(0..bytes_read);

        // sanity checks
        assert!(alice_to_pat_bytes.is_empty());
        assert_eq!(pat_read_packets.len(), 1);

        for packet in pat_read_packets.drain(..) {
            pat_packet_handler = match pat_packet_handler
                .handle_packet(packet, &mut pat_write_packets)
                .expect("handle shouldn't fail")
            {
                (packet_handler, Event::RuntimeErrorCodeReceived { cookie, code, .. }) => {
                    assert_eq!(Some(&sent_cookie), cookie.as_ref());
                    assert_eq!(code, RUNTIME_ERROR_NOT_IMPLEMENTED);
                    println!("--- pat handles runtime error code received");
                    packet_handler
                }
                (_packet_handler, event) => panic!("unexpected event: {event:?}"),
            };
        }
        assert!(pat_write_packets.is_empty());
    }

    //
    // Pat calls test::delay_echo_0 which goes through the async machinery
    //

    {
        println!("--- pat calling test::delay_echo(val: \"Hello Delayed?\"), should succeed");
        let sent_cookie = pat_packet_handler.call_remote(
            "test".into(),
            "delay_echo".into(),
            0i32,
            doc! {"val" : "Hello Delayed?"},
            &mut pat_write_packets,
        );
        pat_packet_writer.try_write_packets(&mut pat_write_packets, &mut pat_to_alice_bytes)?;

        println!("--- pat waits for response from alice");

        // alice reads packets

        let bytes_read = alice_packet_parser
            .try_parse_packets(pat_to_alice_bytes.as_slice(), &mut alice_read_packets)
            .expect("parse shouldn't fail");
        pat_to_alice_bytes.drain(0..bytes_read);

        // sanity checks
        assert!(pat_to_alice_bytes.is_empty());
        assert_eq!(alice_read_packets.len(), 1);

        for packet in alice_read_packets.drain(..) {
            alice_packet_handler = match alice_packet_handler
                .handle_packet(packet, &mut alice_write_packets)
                .expect("handle shouldn't fail")
            {
                (
                    packet_handler,
                    Event::FunctionCallRequestReceived {
                        cookie,
                        namespace,
                        function,
                        version,
                        arguments,
                    },
                ) => alice_test_apis
                    .exec_function(
                        cookie,
                        namespace.as_str(),
                        function.as_str(),
                        version,
                        arguments,
                        packet_handler,
                        &mut alice_write_packets,
                    )
                    .unwrap(),
                (_packet_handler, event) => panic!("unexpected event: {event:?}"),
            };
        }
        alice_packet_handler = alice_test_apis
            .resolve_async_functions(alice_packet_handler, &mut alice_write_packets)
            .unwrap();
        assert_eq!(alice_write_packets.len(), 2);
        alice_packet_writer.try_write_packets(&mut alice_write_packets, &mut alice_to_pat_bytes)?;

        // pat reads packets

        let bytes_read = pat_packet_parser
            .try_parse_packets(alice_to_pat_bytes.as_slice(), &mut pat_read_packets)
            .expect("parse shouldn't fail");
        alice_to_pat_bytes.drain(0..bytes_read);

        // sanity checks
        assert!(alice_to_pat_bytes.is_empty());
        assert_eq!(pat_read_packets.len(), 2);

        for packet in pat_read_packets.drain(..) {
            pat_packet_handler = match pat_packet_handler
                .handle_packet(packet, &mut pat_write_packets)
                .expect("handle shouldn't fail")
            {
                (packet_handler, Event::RemoteFunctionCallAcknowledged { cookie }) => {
                    assert_eq!(sent_cookie, cookie);
                    println!("--- pat handles remote function call acknowledged");
                    packet_handler
                }
                (packet_handler, Event::RemoteFunctionCallComplete { cookie, result }) => {
                    assert_eq!(sent_cookie, cookie);
                    assert_eq!(result, Some(bson::Bson::String("Hello Delayed?".into())));
                    println!("--- pat handles remote function call complete");
                    packet_handler
                }
                (_packet_handler, event) => panic!("unexpected event: {event:?}"),
            };
        }
        assert!(pat_write_packets.is_empty());
    }

    //
    // Pat calls sha256 function multipe times
    //

    {
        println!("--- pat calling test::sha256(data: [0x00..])");
        let args = doc! {
            "data" : bson::Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: vec![0x00u8; DEFAULT_MAX_MESSAGE_SIZE / 2],
            }),
        };
        let sent_cookie1 = pat_packet_handler.call_remote(
            "test".into(),
            "sha256".into(),
            0i32,
            args,
            &mut pat_write_packets,
        );

        println!("--- pat calling test::sha256(data: [0xff..])");
        let args = doc! {
            "data" : bson::Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: vec![0xffu8; DEFAULT_MAX_MESSAGE_SIZE / 2],
            }),
        };
        let sent_cookie2 = pat_packet_handler.call_remote(
            "test".into(),
            "sha256".into(),
            0i32,
            args,
            &mut pat_write_packets,
        );

        pat_packet_writer.try_write_packets(&mut pat_write_packets, &mut pat_to_alice_bytes)?;

        println!("--- pat waits for response from alice");

        // alice reads packets

        let bytes_read = alice_packet_parser
            .try_parse_packets(pat_to_alice_bytes.as_slice(), &mut alice_read_packets)
            .expect("parse shouldn't fail");
        pat_to_alice_bytes.drain(0..bytes_read);

        // sanity checks
        assert!(pat_to_alice_bytes.is_empty());
        assert_eq!(alice_read_packets.len(), 2);

        for packet in alice_read_packets.drain(..) {
            alice_packet_handler = match alice_packet_handler
                .handle_packet(packet, &mut alice_write_packets)
                .expect("handle shouldn't fail")
            {
                (
                    packet_handler,
                    Event::FunctionCallRequestReceived {
                        cookie,
                        namespace,
                        function,
                        version,
                        arguments,
                    },
                ) => alice_test_apis
                    .exec_function(
                        cookie,
                        namespace.as_str(),
                        function.as_str(),
                        version,
                        arguments,
                        packet_handler,
                        &mut alice_write_packets,
                    )
                    .unwrap(),
                (_packet_handler, event) => panic!("unexpected event: {event:?}"),
            };
        }
        assert_eq!(alice_write_packets.len(), 2);
        alice_packet_writer.try_write_packets(&mut alice_write_packets, &mut alice_to_pat_bytes)?;

        // pat reads packets

        let bytes_read = pat_packet_parser
            .try_parse_packets(alice_to_pat_bytes.as_slice(), &mut pat_read_packets)
            .expect("parse shouldn't fail");
        alice_to_pat_bytes.drain(0..bytes_read);

        // sanity checks
        assert!(alice_to_pat_bytes.is_empty());
        assert_eq!(pat_read_packets.len(), 2);

        for packet in pat_read_packets.drain(..) {
            pat_packet_handler = match pat_packet_handler
                .handle_packet(packet, &mut pat_write_packets)
                .expect("handle shouldn't fail")
            {
                (
                    packet_handler,
                    Event::RemoteFunctionCallComplete {
                        cookie,
                        result: Some(bson::Bson::String(result)),
                    },
                ) => {
                    if cookie == sent_cookie1 {
                        assert_eq!(
                            result,
                            "463c61ad03873aa9e82581205205acc3d3c8346c7037c43e4e241ee529f2dc27"
                        );
                    } else if cookie == sent_cookie2 {
                        assert_eq!(
                            result,
                            "9bd2dc706dd5251ae8fad858931585c71a1b4587aa7ecb30e15880e1b9dcda16"
                        );
                    } else {
                        panic!("unexpected cookie: {cookie:?}");
                    }
                    println!("--- pat handles remote function call complete");
                    packet_handler
                }
                (_packet_handler, event) => panic!("unexpected event: {event:?}"),
            };
        }
        assert!(pat_write_packets.is_empty());
    }

    //
    // Pat calls fatal panic function
    //

    {
        println!("--- pat calling test::panic()");
        let sent_cookie = pat_packet_handler.call_remote(
            "test".into(),
            "panic".into(),
            0i32,
            doc! {},
            &mut pat_write_packets,
        );
        pat_packet_writer.try_write_packets(&mut pat_write_packets, &mut pat_to_alice_bytes)?;

        println!("--- pat waits for response from alice");

        // alice reads packets

        let bytes_read = alice_packet_parser
            .try_parse_packets(pat_to_alice_bytes.as_slice(), &mut alice_read_packets)
            .expect("parse shouldn't fail");
        pat_to_alice_bytes.drain(0..bytes_read);

        // sanity checks
        assert!(pat_to_alice_bytes.is_empty());
        assert_eq!(alice_read_packets.len(), 1);

        for packet in alice_read_packets.drain(..) {
            match alice_packet_handler
                .handle_packet(packet, &mut alice_write_packets)
                .expect("handle shouldn't fail")
            {
                (
                    packet_handler,
                    Event::FunctionCallRequestReceived {
                        cookie,
                        namespace,
                        function,
                        version,
                        arguments,
                    },
                ) => {
                    let packet_handler = alice_test_apis.exec_function(
                        cookie,
                        namespace.as_str(),
                        function.as_str(),
                        version,
                        arguments,
                        packet_handler,
                        &mut alice_write_packets,
                    );
                    assert!(packet_handler.is_none());
                    break;
                }
                (_packet_handler, event) => panic!("unexpected event: {event:?}"),
            };
        }
        assert_eq!(alice_write_packets.len(), 1);
        alice_packet_writer.try_write_packets(&mut alice_write_packets, &mut alice_to_pat_bytes)?;

        // pat reads packets

        let bytes_read = pat_packet_parser
            .try_parse_packets(alice_to_pat_bytes.as_slice(), &mut pat_read_packets)
            .expect("parse shouldn't fail");
        alice_to_pat_bytes.drain(0..bytes_read);

        // sanity checks
        assert!(alice_to_pat_bytes.is_empty());
        assert_eq!(pat_read_packets.len(), 1);

        for packet in pat_read_packets.drain(..) {
            match pat_packet_handler.handle_packet(packet, &mut pat_write_packets) {
                Err(Error::FatalRuntimeErrorCodeReceived(error_code, cookie, message, data)) => {
                    assert_eq!(error_code, RUNTIME_ERROR_PANIC);
                    assert_eq!(cookie, Some(sent_cookie));
                    assert!(message.is_none());
                    assert!(data.is_none());
                    println!("--- pat handles fatal runtime error code received");
                    break;
                }
                Err(error) => panic!("unexpected error: {error:?}"),
                Ok((_packet_handler, event)) => panic!("unexpected event: {event:?}"),
            };
        }
        assert!(pat_write_packets.is_empty());
    }

    Ok(())
}
