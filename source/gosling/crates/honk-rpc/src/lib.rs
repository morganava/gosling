#![doc = include_str!("../README.md")]

// new stuff
pub mod error;
pub mod error_code;
pub mod packet;
pub mod packet_handler;
pub mod packet_parser;
pub mod packet_writer;

pub use error::Error;
pub use error_code::{ErrorCode, RuntimeErrorCode, ProtocolErrorCode};
pub use packet::{Cookie, Packet};
pub use packet_parser::PacketParser;
pub use packet_handler::{ApiSet, Event, PacketHandler};
pub use packet_writer::PacketWriter;

// Honk-RPC semver is packed into an i32
pub(crate) const fn semver_to_i32(major: u8, minor: u8, patch: u8) -> i32 {
    let major = major as i32;
    let minor = minor as i32;
    let patch = patch as i32;
    (major << 16) | (minor << 8) | patch
}

pub(crate) const fn i32_to_semver(ver: i32) -> Option<(u8, u8, u8)> {
    if ver >= 0 && ver <= 0xffffff {
        let major = (ver & 0xff0000) >> 16;
        let minor = (ver & 0xff00) >> 8;
        let patch = ver & 0xff;
        Some((major as u8, minor as u8, patch as u8))
    } else {
        None
    }
}

// Honk-RPC version 0.2.0
pub(crate) const HONK_RPC_VERSION: i32 = semver_to_i32(0, 2, 0);

// default max message size per spec
pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 4096;

// section id constants
pub(crate) const ERROR_SECTION_ID: i32 = 0i32;
pub(crate) const REQUEST_SECTION_ID: i32 = 1i32;
pub(crate) const RESPONSE_SECTION_ID: i32 = 2i32;

// request state constants
pub(crate) const PENDING_REQUEST_STATE: i32 = 0i32;
pub(crate) const COMPLETE_REQUEST_STATE: i32 = 1i32;
