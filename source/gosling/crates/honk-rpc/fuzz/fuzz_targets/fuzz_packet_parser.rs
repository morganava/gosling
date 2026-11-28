#![no_main]

// honk_rpc
use honk_rpc::{Packet, PacketParser};
// use honk_rpc::honk_rpc::{ApiSet, Error, ErrorCode, RequestCookie, Response, Session};

// fuzzing
use libfuzzer_sys::fuzz_target;
// use libfuzzer_sys::arbitrary;
// use libfuzzer_sys::arbitrary::Arbitrary;

fuzz_target!(|bytes: &[u8] | {
    let mut packets: Vec<Packet> = Default::default();
    let mut packet_parser: PacketParser = Default::default();
    let _ = packet_parser.try_parse_packets(bytes, &mut packets);
});
