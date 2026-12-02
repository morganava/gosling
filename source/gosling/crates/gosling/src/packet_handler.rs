// standard

// extern
use honk_rpc::{Packet, PacketHandler, RuntimeErrorCode};
use tor_interface::tor_crypto::{Ed25519Signature, V3OnionServiceId};

// internal
use crate::ascii_string::AsciiString;
use crate::error::Error;
use crate::gosling::{ClientCookie, GOSLING_PROTOCOL_VERSION, ServerCookie};

//
// ApiSets
//

// Error Codes
const RUNTIME_ERROR_BAD_VERSION: RuntimeErrorCode = RuntimeErrorCode::new::<1i32>();
const RUNTIME_ERROR_REQUEST_COOKIE_REQUIRED: RuntimeErrorCode = RuntimeErrorCode::new::<2i32>();
const RUNTIME_ERROR_INVALID_ARG: RuntimeErrorCode = RuntimeErrorCode::new::<3i32>();
const RUNTIME_ERROR_HANDSHAKE_FAILURE: RuntimeErrorCode = RuntimeErrorCode::new::<4i32>();

const FATAL_RUNTIME_ERRORS: [RuntimeErrorCode; 4] = [
    RUNTIME_ERROR_BAD_VERSION,
    RUNTIME_ERROR_REQUEST_COOKIE_REQUIRED,
    RUNTIME_ERROR_INVALID_ARG,
    RUNTIME_ERROR_HANDSHAKE_FAILURE,
];

mod endpoint_client {
    use crate::packet_handler::*;

    enum Event {
        BeginHandshakeAcknowledged,
        BeginHandshakeReply {
            server_cookie: ServerCookie,
        },
        SendResponseAcknowledged,
        SendResponseReply,
    }

    #[derive(Debug, PartialEq)]
    enum State {
        BeginHandshakeCallPending,
        BeginHandshakeResultPending {
            result_cookie: honk_rpc::Cookie,
        },
        SendResponseCallPending,
        SendResponseResultPending {
            result_cookie: honk_rpc::Cookie,
        },
        HandshakeComplete,
    }

    struct PacketHandler {
        state: State,
        packet_handler: honk_rpc::PacketHandler,

    }

    impl PacketHandler {
        pub fn new() -> Self {
            let packet_handler = honk_rpc::PacketHandler::new(&[], FATAL_RUNTIME_ERRORS.into());

            Self {
                state: State::BeginHandshakeCallPending,
                packet_handler,
            }
        }

        pub fn handle_packet(
            mut self,
            packet: Packet,
            out_packets: &mut Vec<Packet>,
        ) -> Result<(Self, Event), Error> {

            let (packet_handler, event) = self.packet_handler.handle_packet(packet, out_packets)?;
            self.packet_handler = packet_handler;
            match (&self.state, &event) {
                (State::BeginHandshakeCallPending, _) => Err(Error::UnexpectedHonkRPCEvent(event)),
                (State::BeginHandshakeResultPending{result_cookie}, honk_rpc::Event::RemoteFunctionCallAcknowledged{cookie}) => {
                    if result_cookie == cookie {
                        Ok((self, Event::BeginHandshakeAcknowledged))
                    } else {
                        Err(Error::UnexpectedHonkRPCEvent(event))
                    }
                }
                _ => Err(Error::NotImplemented),
            }
        }

        pub fn begin_handshake(
            &mut self,
            client_identity: &V3OnionServiceId,
            channel: &AsciiString,
            out_packets: &mut Vec<Packet>,
        ) {

            if matches!(self.state, State::BeginHandshakeCallPending) {
                let result_cookie = self.packet_handler.call_remote(
                    "gosling_endpoint".into(),
                    "begin_handshake".into(),
                    0i32,
                    bson::doc!{
                        "version" : GOSLING_PROTOCOL_VERSION,
                        "client_identity" : client_identity.to_string(),
                        "channel" : channel.to_string(),
                    },
                    out_packets);
                self.state = State::BeginHandshakeResultPending{result_cookie};
            } else {
                panic!("invalid state");
            }
        }

        pub fn send_response(
            client_cookie: &ClientCookie,
            client_identity_proof_signature: &Ed25519Signature,
            out_packets: &mut Vec<Packet>,
        ) -> Result<(), Error> {
            Err(Error::NotImplemented)
        }
    }
}