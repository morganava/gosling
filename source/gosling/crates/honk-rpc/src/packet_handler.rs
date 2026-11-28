// std
use std::collections::HashSet;

// crate
use crate::error::Error;
use crate::error_code::*;
use crate::packet::*;

#[derive(Debug, PartialEq)]
pub enum Event {
    // per spec, runtime errors MAY be fatal, but these events will only report
    // non-fatal error codes
    RuntimeErrorCodeReceived {
        cookie: Option<Cookie>,
        code: RuntimeErrorCode,
        message: Option<String>,
        data: Option<bson::Bson>,
    },
    // a function all request has been received
    FunctionCallRequestReceived {
        cookie: Option<Cookie>,
        namespace: String,
        function: String,
        version: i32,
        arguments: bson::document::Document,
    },
    // a remote function call with the associated cookie has been received,
    // acknowledged and result will come later
    RemoteFunctionCallAcknowledged {
        cookie: Cookie,
    },
    // a remote function call with the associated cookie has been received
    RemoteFunctionCallComplete {
        cookie: Cookie,
        result: Option<bson::Bson>,
    },
}

pub type Namespace = &'static str;
pub type FunctionName = &'static str;
pub type FunctionVersion = i32;

// the Vec<FunctionDeclaration> is sorted by name
#[derive(Debug)]
pub struct ApiSet<'a> {
    pub namespace: Namespace,
    pub function_declarations: &'a [(FunctionName, FunctionVersion)],
}

pub struct PacketHandler {
    // all of our registered namspace'd+versioned functions
    registered_functions: HashSet<(Namespace, FunctionName, FunctionVersion)>,

    // the set of runtime errors which the implementer has designated as fatal
    // we store these codes as a sorted list and perform a bianry search to identify
    // set membership
    fatal_runtime_errors: Vec<RuntimeErrorCode>,
    // next request cookie to use for remote requests
    next_remote_request_cookie: Cookie,
    // pending remote requests which we are waiting to be resolved (i.e. these are cookies for
    // requests executing on our remote counterpart which are are waiting on the remote
    // client to resolve)
    remote_pending_requests: HashSet<Cookie>,
    // pending local requests which need to be resolved (ie. these are cookies for
    // requests executing locally which we need to resolve for remote client)
    local_pending_requests: HashSet<Cookie>,
}

impl PacketHandler {
    // constructs fast look-up hash set from 'static ApiSet definitions; panics if duplicate members found
    // sorts and dedups fatal_runtime_errors
    pub fn new(api_sets: &[ApiSet], mut fatal_runtime_errors: Vec<RuntimeErrorCode>) -> Self {
        // construct our lookup set from the provided 'static definitions
        let mut registered_functions: HashSet<(Namespace, FunctionName, FunctionVersion)> =
            Default::default();
        for api_set in api_sets {
            let namespace = api_set.namespace;
            for (name, version) in api_set.function_declarations {
                if !registered_functions.insert((namespace, name, *version)) {
                    panic!("duplicate function definition found: {{ namespace: {namespace}, name: {name}, version: {version} }}");
                }
            }
        }
        // sorts + dedups fatal runtime error codes
        fatal_runtime_errors.sort();
        fatal_runtime_errors.dedup();

        Self {
            registered_functions,
            fatal_runtime_errors,
            next_remote_request_cookie: Cookie(0i64),
            remote_pending_requests: Default::default(),
            local_pending_requests: Default::default(),
        }
    }

    // handle a received packet, if the packet results in a fatal error
    // then an error is returned, otherwise return Ok((self, event)
    // reply packets MAY be added to out_packets even in the event of error
    // and MUST be sent to remote
    pub fn handle_packet(
        mut self,
        packet: Packet,
        out_packets: &mut Vec<Packet>,
    ) -> Result<(Self, Event), Error> {
        match packet {
            // fatal protocol error
            Packet::Error {
                cookie,
                code: ErrorCode::Protocol(code),
                message,
                data,
            } => Err(Error::FatalProtocolErrorCodeReceived(
                code, cookie, message, data,
            )),
            // runtime error (maybe fatal)
            Packet::Error {
                cookie,
                code: ErrorCode::Runtime(code),
                message,
                data,
            } => {
                if self.fatal_runtime_errors.binary_search(&code).is_ok() {
                    // fatal
                    Err(Error::FatalRuntimeErrorCodeReceived(
                        code, cookie, message, data,
                    ))
                } else {
                    // check to see if the cookie is valid otherwise report
                    // runtime event
                    if cookie
                        .as_ref()
                        .is_some_and(|cookie| !self.remote_pending_requests.remove(cookie))
                    {
                        out_packets.push(Packet::Error {
                            cookie: None,
                            code: ProtocolErrorCode::ErrorCookieInvalid.into(),
                            message: None,
                            data: None,
                        });
                        Err(Error::InvalidRuntimeErrorReceived(
                            cookie.unwrap(),
                            code,
                            message,
                            data,
                        ))
                    } else {
                        // ok
                        let event = Event::RuntimeErrorCodeReceived {
                            cookie,
                            code,
                            message,
                            data,
                        };
                        Ok((self, event))
                    }
                }
            }
            Packet::Request {
                cookie,
                namespace,
                function,
                version,
                arguments,
            } => {
                // check to see if the cookie is already associated with
                // a pending request
                if cookie.is_some()
                    && self
                        .local_pending_requests
                        .contains(cookie.as_ref().unwrap())
                {
                    out_packets.push(Packet::Error {
                        cookie: cookie.clone(),
                        code: ProtocolErrorCode::RequestCookieInvalid.into(),
                        message: None,
                        data: None,
                    });
                    Err(Error::InvalidRequestReceived(
                        cookie, namespace, function, version,
                    ))
                }
                // check to see if we've registered the requested function
                else if self.registered_functions.contains(&(
                    namespace.as_ref(),
                    function.as_ref(),
                    version,
                )) {
                    // function regisetered, up to the implemeneter to now execute it
                    if let Some(cookie) = cookie.as_ref() {
                        self.local_pending_requests.insert(cookie.clone());
                    }
                    let event = Event::FunctionCallRequestReceived {
                        cookie,
                        namespace,
                        function,
                        version,
                        arguments,
                    };
                    Ok((self, event))
                }
                // determine specifically why this request was not found
                else {
                    let mut namespace_found = false;
                    let mut function_found = false;

                    for entry in self.registered_functions.iter() {
                        if entry.0 == namespace {
                            namespace_found = true;
                            if entry.1 == function {
                                function_found = true;
                                break;
                            }
                        }
                    }

                    let code = if namespace_found && function_found {
                        // missing namespace+funcition+version
                        ProtocolErrorCode::RequestVersionInvalid
                    } else if namespace_found {
                        // missing namespace+function
                        ProtocolErrorCode::RequestFunctionInvalid
                    } else {
                        // missing namespace
                        ProtocolErrorCode::RequestNamespaceInvalid
                    }
                    .into();
                    out_packets.push(Packet::Error {
                        cookie: cookie.clone(),
                        code,
                        message: None,
                        data: None,
                    });

                    Err(Error::InvalidRequestReceived(
                        cookie, namespace, function, version,
                    ))
                }
            }
            Packet::ResponsePending { cookie } => {
                // ensure this response is valid
                if self.remote_pending_requests.contains(&cookie) {
                    let event = Event::RemoteFunctionCallAcknowledged { cookie };
                    Ok((self, event))
                } else {
                    out_packets.push(Packet::Error {
                        cookie: Some(cookie.clone()),
                        code: ProtocolErrorCode::ResponseCookieInvalid.into(),
                        message: None,
                        data: None,
                    });
                    Err(Error::InvalidPendingResponseReceived(cookie))
                }
            }
            Packet::ResponseComplete { cookie, result } => {
                // ensure this response is valid and remove if so
                if self.remote_pending_requests.remove(&cookie) {
                    let event = Event::RemoteFunctionCallComplete { cookie, result };
                    Ok((self, event))
                } else {
                    out_packets.push(Packet::Error {
                        cookie: Some(cookie.clone()),
                        code: ProtocolErrorCode::ResponseCookieInvalid.into(),
                        message: None,
                        data: None,
                    });
                    Err(Error::InvalidCompleteResponseReceived(cookie, result))
                }
            }
        }
    }

    // notify remote caller function call is acknowledged
    // and result will come later
    pub fn notify_pending(&self, cookie: Cookie, out_packets: &mut Vec<Packet>) {
        if self.local_pending_requests.contains(&cookie) {
            out_packets.push(Packet::ResponsePending { cookie });
        } else {
            panic!("notifying a pending result for invalid (or already resolved) request; cookie: {cookie:?}");
        }
    }

    // resolve a pending function call with the optional result
    // remove the cooke from our local pending requests
    pub fn resolve_success(
        &mut self,
        cookie: Cookie,
        result: Option<bson::Bson>,
        out_packets: &mut Vec<Packet>,
    ) {
        if self.local_pending_requests.remove(&cookie) {
            out_packets.push(Packet::ResponseComplete { cookie, result });
        } else {
            panic!("resolving a complete result for invalid (or already resolved) request; cookie: {cookie:?}, result: {result:?}");
        }
    }

    // resolve a pending function call with a runtime error
    // if the runtime error IS NOT fatal, we
    // return Some(self)
    // if it IS fatal, we return None
    pub fn resolve_runtime_error(
        mut self,
        cookie: Cookie,
        code: RuntimeErrorCode,
        message: Option<String>,
        data: Option<bson::Bson>,
        out_packets: &mut Vec<Packet>,
    ) -> Option<Self> {
        if self.local_pending_requests.remove(&cookie) {
            let is_fatal = self.fatal_runtime_errors.binary_search(&code).is_ok();
            out_packets.push(Packet::Error {
                cookie: Some(cookie),
                code: code.into(),
                message,
                data,
            });
            // fatal error ends the session
            if is_fatal {
                None
            } else {
                Some(self)
            }
        } else {
            panic!("resolving an error result for invalid (or already resolved) request; cookie: {cookie:?}, code: {code:?}, message: {message:?}, data: {data:?}")
        }
    }

    // signal a runtime error unrelated to any in-flight request (i.e. there is
    // no Cookie associated with this error
    // if the runtime error IS NOT fatal, we
    // return Some(self)
    // if it IS fatal, we return None
    pub fn signal_runtime_error(
        self,
        code: RuntimeErrorCode,
        message: Option<String>,
        data: Option<bson::Bson>,
        out_packets: &mut Vec<Packet>,
    ) -> Option<Self> {
        let is_fatal = self.fatal_runtime_errors.binary_search(&code).is_ok();
        out_packets.push(Packet::Error {
            cookie: None,
            code: code.into(),
            message,
            data,
        });

        // fatal error ends the session
        if is_fatal {
            None
        } else {
            Some(self)
        }
    }

    // generate packets to request a remote call
    // returns a cookie associated with this request
    pub fn call_remote(
        &mut self,
        namespace: String,
        function: String,
        version: i32,
        arguments: bson::document::Document,
        out_packets: &mut Vec<Packet>,
    ) -> Cookie {
        let cookie = self.next_remote_request_cookie.next();
        self.remote_pending_requests.insert(cookie.clone());
        out_packets.push(Packet::Request {
            cookie: Some(cookie.clone()),
            namespace,
            function,
            version,
            arguments,
        });
        cookie
    }
}

#[test]
fn test_packet_handler_new() {
    let api_sets: &mut [(&[ApiSet], Vec<RuntimeErrorCode>)] = &mut [
        // empty apiset and runtime errors is ok!
        (&[], vec![]),
        (
            &[ApiSet {
                namespace: "test",
                function_declarations: &[("hello_world", 0i32), ("hello_world", 1i32)],
            }],
            vec![],
        ),
        (
            &[
                ApiSet {
                    namespace: "test",
                    function_declarations: &[("hello_world", 0i32)],
                },
                ApiSet {
                    namespace: "debug",
                    function_declarations: &[("break", 0i32), ("break", 1i32)],
                },
            ],
            vec![],
        ),
        // single code is fine
        (&[], vec![RuntimeErrorCode::new::<1i32>()]),
        // multiple codes are fine
        (
            &[],
            vec![
                RuntimeErrorCode::new::<1i32>(),
                RuntimeErrorCode::new::<2i32>(),
                RuntimeErrorCode::new::<3i32>(),
            ],
        ),
        // duplicate codes are fine
        (
            &[],
            vec![
                RuntimeErrorCode::new::<1i32>(),
                RuntimeErrorCode::new::<1i32>(),
                RuntimeErrorCode::new::<2i32>(),
            ],
        ),
    ];

    for (api_sets, fatal_runtime_errors) in api_sets {
        // println!("api_set: {api_set:?}, fatal_runtime_errors: {fatal_runtime_errors:?}");
        PacketHandler::new(&api_sets, std::mem::take(fatal_runtime_errors));
    }
}

#[test]
#[should_panic]
fn test_packet_handler_new_panic_duplicate_funcs() {
    let api_sets = &[ApiSet {
        namespace: "test",
        function_declarations: &[("hello_world", 0i32), ("hello_world", 0i32)],
    }];
    PacketHandler::new(api_sets, vec![]);
}

#[test]
#[should_panic]
fn test_packet_handler_new_panic_duplicate_funcs_in_multiple_apisets() {
    let api_sets = &[
        ApiSet {
            namespace: "test",
            function_declarations: &[("hello_world", 0i32)],
        },
        ApiSet {
            namespace: "test",
            function_declarations: &[("hello_world", 0i32)],
        },
    ];
    PacketHandler::new(api_sets, vec![]);
}

#[test]
fn test_packet_handler_handle_packet() {
    // one function: test::hello_world and  one fatal errorcode: 1i32
    let api_set = &[ApiSet {
        namespace: "test",
        function_declarations: &[("hello_world", 0i32)],
    }];
    const FATAL_RUNTIME_ERROR: RuntimeErrorCode = RuntimeErrorCode::new::<1i32>();
    const NONFATAL_RUNTIME_ERROR: RuntimeErrorCode = RuntimeErrorCode::new::<2i32>();
    let fatal_runtime_errors = vec![FATAL_RUNTIME_ERROR];

    let test_vectors: &mut [(
        Vec<Packet>,
        Vec<Event>,
        Vec<Packet>,
        HashSet<Cookie>,
        HashSet<Cookie>,
        Option<Error>,
    )] = &mut [
        // remote reports the bson message we sent was too large
        (
            // received packets to handle
            vec![Packet::Error {
                cookie: None,
                code: ProtocolErrorCode::MessageTooBig.into(),
                message: None,
                data: None,
            }],
            // expected events to receive
            vec![],
            // expected packets to send back
            vec![],
            // expected remote pending cookies
            Default::default(),
            // expectd local pending cookies
            Default::default(),
            // expected error (if any)
            Some(Error::FatalProtocolErrorCodeReceived(
                ProtocolErrorCode::MessageTooBig,
                None,
                None,
                None,
            )),
        ),
        // recieved a fatal runtime error
        (
            // received packets to handle
            vec![Packet::Error {
                cookie: None,
                code: FATAL_RUNTIME_ERROR.into(),
                message: None,
                data: None,
            }],
            // expected events to receive
            vec![],
            // expected packets to send back
            vec![],
            // expected remote pending cookies
            Default::default(),
            // expectd local pending cookies
            Default::default(),
            // expected error (if any)
            Some(Error::FatalRuntimeErrorCodeReceived(
                FATAL_RUNTIME_ERROR.into(),
                None,
                None,
                None,
            )),
        ),
        // received a non-fatal runtime error with a valid cookie
        (
            // received packets to handle
            vec![Packet::Error {
                cookie: Some(Cookie(0i64)),
                code: NONFATAL_RUNTIME_ERROR.into(),
                message: None,
                data: None,
            }],
            // expected events to receive
            vec![Event::RuntimeErrorCodeReceived {
                cookie: Some(Cookie(0i64)),
                code: NONFATAL_RUNTIME_ERROR,
                message: None,
                data: None,
            }],
            // expected packets to send back
            vec![],
            // expected remote pending cookies
            Default::default(),
            // expectd local pending cookies
            HashSet::<Cookie>::from([Cookie(0i64)]),
            // expected error (if any)
            None,
        ),
        // received a non-fatal runtime error with no cookie
        (
            // received packets to handle
            vec![Packet::Error {
                cookie: None,
                code: NONFATAL_RUNTIME_ERROR.into(),
                message: None,
                data: None,
            }],
            // expected events to receive
            vec![Event::RuntimeErrorCodeReceived {
                cookie: None,
                code: NONFATAL_RUNTIME_ERROR,
                message: None,
                data: None,
            }],
            // expected packets to send back
            vec![],
            // expected remote pending cookies
            HashSet::<Cookie>::from([Cookie(0i64)]),
            // expectd local pending cookies
            HashSet::<Cookie>::from([Cookie(0i64)]),
            // expected error (if any)
            None,
        ),
        // received a non-fatal runtime error with an invalid cookie
        (
            // received packets to handle
            vec![Packet::Error {
                cookie: Some(Cookie(1i64)),
                code: NONFATAL_RUNTIME_ERROR.into(),
                message: None,
                data: None,
            }],
            // expected events to receive
            vec![],
            // expected packets to send back
            vec![Packet::Error {
                cookie: None,
                code: ProtocolErrorCode::ErrorCookieInvalid.into(),
                message: None,
                data: None,
            }],
            // expected remote pending cookies
            Default::default(),
            // expectd local pending cookies
            Default::default(),
            // expected error (if any)
            Some(Error::InvalidRuntimeErrorReceived(
                Cookie(1i64),
                NONFATAL_RUNTIME_ERROR.into(),
                None,
                None,
            )),
        ),
        // received a request with an in-use cookie
        (
            // received packets to handle
            vec![Packet::Request {
                cookie: Some(Cookie(0i64)),
                namespace: "test".to_string(),
                function: "hello_world".to_string(),
                version: 0i32,
                arguments: bson::doc! {},
            }],
            // expected events to receive
            vec![],
            // expected packets to send back
            vec![Packet::Error {
                cookie: Some(Cookie(0i64)),
                code: ProtocolErrorCode::RequestCookieInvalid.into(),
                message: None,
                data: None,
            }],
            // expected remote pending cookies
            Default::default(),
            // expectd local pending cookies
            Default::default(),
            // expected error (if any)
            Some(Error::InvalidRequestReceived(
                Some(Cookie(0i64)),
                "test".to_string(),
                "hello_world".to_string(),
                0i32,
            )),
        ),
        // received a valid request
        (
            // received packets to handle
            vec![Packet::Request {
                cookie: Some(Cookie(1i64)),
                namespace: "test".to_string(),
                function: "hello_world".to_string(),
                version: 0i32,
                arguments: bson::doc! {},
            }],
            // expected events to receive
            vec![Event::FunctionCallRequestReceived {
                cookie: Some(Cookie(1i64)),
                namespace: "test".to_string(),
                function: "hello_world".to_string(),
                version: 0i32,
                arguments: bson::doc! {},
            }],
            // expected packets to send back
            vec![],
            // expected remote pending cookies
            HashSet::<Cookie>::from([Cookie(0i64)]),
            // expectd local pending cookies
            HashSet::<Cookie>::from([Cookie(0i64), Cookie(1i64)]),
            // expected error (if any)
            None,
        ),
        // received an ivalid request (bad version)
        (
            // received packets to handle
            vec![Packet::Request {
                cookie: Some(Cookie(1i64)),
                namespace: "test".to_string(),
                function: "hello_world".to_string(),
                version: 1i32,
                arguments: bson::doc! {},
            }],
            // expected events to receive
            vec![],
            // expected packets to send back
            vec![Packet::Error {
                cookie: Some(Cookie(1i64)),
                code: ProtocolErrorCode::RequestVersionInvalid.into(),
                message: None,
                data: None,
            }],
            // expected remote pending cookies
            Default::default(),
            // expectd local pending cookies
            Default::default(),
            // expected error (if any)
            Some(Error::InvalidRequestReceived(
                Some(Cookie(1i64)),
                "test".to_string(),
                "hello_world".to_string(),
                1i32,
            )),
        ),
        // received an invalid request (bad function)
        (
            // received packets to handle
            vec![Packet::Request {
                cookie: Some(Cookie(1i64)),
                namespace: "test".to_string(),
                function: "goodbye_world".to_string(),
                version: 0i32,
                arguments: bson::doc! {},
            }],
            // expected events to receive
            vec![],
            // expected packets to send back
            vec![Packet::Error {
                cookie: Some(Cookie(1i64)),
                code: ProtocolErrorCode::RequestFunctionInvalid.into(),
                message: None,
                data: None,
            }],
            // expected remote pending cookies
            Default::default(),
            // expectd local pending cookies
            Default::default(),
            // expected error (if any)
            Some(Error::InvalidRequestReceived(
                Some(Cookie(1i64)),
                "test".to_string(),
                "goodbye_world".to_string(),
                0i32,
            )),
        ),
        // received an invalid request (bad namesapce)
        (
            // received packets to handle
            vec![Packet::Request {
                cookie: Some(Cookie(1i64)),
                namespace: "production".to_string(),
                function: "hello_world".to_string(),
                version: 0i32,
                arguments: bson::doc! {},
            }],
            // expected events to receive
            vec![],
            // expected packets to send back
            vec![Packet::Error {
                cookie: Some(Cookie(1i64)),
                code: ProtocolErrorCode::RequestNamespaceInvalid.into(),
                message: None,
                data: None,
            }],
            // expected remote pending cookies
            Default::default(),
            // expectd local pending cookies
            Default::default(),
            // expected error (if any)
            Some(Error::InvalidRequestReceived(
                Some(Cookie(1i64)),
                "production".to_string(),
                "hello_world".to_string(),
                0i32,
            )),
        ),
        // received a valid pending packet
        (
            // received packets to handle
            vec![Packet::ResponsePending {
                cookie: Cookie(0i64),
            }],
            // expected events to receive
            vec![Event::RemoteFunctionCallAcknowledged {
                cookie: Cookie(0i64),
            }],
            // expected packets to send back
            vec![],
            // expected remote pending cookies
            HashSet::<Cookie>::from([Cookie(0i64)]),
            // expectd local pending cookies
            HashSet::<Cookie>::from([Cookie(0i64)]),
            // expected error (if any)
            None,
        ),
        // received an invalid pending packet (bad cookie)
        (
            // received packets to handle
            vec![Packet::ResponsePending {
                cookie: Cookie(1i64),
            }],
            // expected events to receive
            vec![],
            // expected packets to send back
            vec![Packet::Error {
                cookie: Some(Cookie(1i64)),
                code: ProtocolErrorCode::ResponseCookieInvalid.into(),
                message: None,
                data: None,
            }],
            // expected remote pending cookies
            Default::default(),
            // expectd local pending cookies
            Default::default(),
            // expected error (if any)
            Some(Error::InvalidPendingResponseReceived(Cookie(1i64))),
        ),
        // received an valid complete packet
        (
            // received packets to handle
            vec![Packet::ResponseComplete {
                cookie: Cookie(0i64),
                result: Some(bson::doc! {"success" : true}.into()),
            }],
            // expected events to receive
            vec![Event::RemoteFunctionCallComplete {
                cookie: Cookie(0i64),
                result: Some(bson::doc! {"success" : true}.into()),
            }],
            // expected packets to send back
            vec![],
            // expected remote pending cookies
            Default::default(),
            // expectd local pending cookies
            HashSet::<Cookie>::from([Cookie(0i64)]),
            // expected error (if any)
            None,
        ),
        // received an invalid complete packet (bad cookie)
        (
            // received packets to handle
            vec![Packet::ResponseComplete {
                cookie: Cookie(1i64),
                result: Some(bson::doc! {"success" : true}.into()),
            }],
            // expected events to receive
            vec![],
            // expected packets to send back
            vec![Packet::Error {
                cookie: Some(Cookie(1i64)),
                code: ProtocolErrorCode::ResponseCookieInvalid.into(),
                message: None,
                data: None,
            }],
            // expected remote pending cookies
            Default::default(),
            // expectd local pending cookies
            Default::default(),
            // expected error (if any)
            Some(Error::InvalidCompleteResponseReceived(
                Cookie(1i64),
                Some(bson::doc! {"success" : true}.into()),
            )),
        ),
    ];

    for (
        read_packets,
        expected_events,
        expected_write_packets,
        expected_remote_pending_requests,
        expected_local_pending_requests,
        expected_error,
    ) in test_vectors.iter_mut()
    {
        // println!("read_packets: {read_packets:?}, expected_events: {expected_events:?}, expected_write_packets: {expected_write_packets:?}, expected_error: {expected_error:?}");

        let mut events: Vec<Event> = Default::default();
        let mut write_packets: Vec<Packet> = Default::default();
        let mut error: Option<Error> = None;
        let mut packet_handler = PacketHandler::new(api_set, fatal_runtime_errors.clone());

        // we update the handler with the scenario that both clients have sent each other one
        // requests which is pending
        packet_handler.next_remote_request_cookie = Cookie(1i64);
        packet_handler.remote_pending_requests.insert(Cookie(0i64));
        packet_handler.local_pending_requests.insert(Cookie(0i64));

        let mut remote_pending_requests: HashSet<Cookie> = Default::default();
        let mut local_pending_requests: HashSet<Cookie> = Default::default();

        for in_packet in read_packets.drain(..) {
            packet_handler = match packet_handler.handle_packet(in_packet, &mut write_packets) {
                Ok((packet_handler, event)) => {
                    events.push(event);
                    remote_pending_requests = packet_handler.remote_pending_requests.clone();
                    local_pending_requests = packet_handler.local_pending_requests.clone();
                    packet_handler
                }
                Err(err) => {
                    error = Some(err);
                    break;
                }
            };
        }
        assert_eq!(expected_events, &events);
        assert_eq!(expected_write_packets, &write_packets);
        assert_eq!(expected_remote_pending_requests, &remote_pending_requests);
        assert_eq!(expected_local_pending_requests, &local_pending_requests);
        assert_eq!(expected_error, &error);
    }
}

#[test]
fn test_packet_handler_notify_pending() {
    let api_set = &[ApiSet {
        namespace: "test",
        function_declarations: &[("hello_world", 0i32)],
    }];

    let mut packet_handler = PacketHandler::new(api_set, vec![]);
    packet_handler.local_pending_requests.insert(Cookie(0i64));

    let mut out_packets: Vec<Packet> = Default::default();
    packet_handler.notify_pending(Cookie(0i64), &mut out_packets);

    assert_eq!(
        out_packets,
        vec![Packet::ResponsePending {
            cookie: Cookie(0i64)
        }]
    );
}

#[test]
#[should_panic]
fn test_packet_handler_invalid_notify_pending() {
    let api_set = &[ApiSet {
        namespace: "test",
        function_declarations: &[("hello_world", 0i32)],
    }];

    let packet_handler = PacketHandler::new(api_set, vec![]);
    let mut out_packets: Vec<Packet> = Default::default();
    packet_handler.notify_pending(Cookie(0i64), &mut out_packets);
}

#[test]
fn test_packet_handler_resolve_success() {
    let api_set = &[ApiSet {
        namespace: "test",
        function_declarations: &[("hello_world", 0i32)],
    }];

    let mut packet_handler = PacketHandler::new(api_set, vec![]);
    packet_handler.local_pending_requests.insert(Cookie(0i64));

    let mut out_packets: Vec<Packet> = Default::default();
    packet_handler.resolve_success(Cookie(0i64), Some(bson::doc! {}.into()), &mut out_packets);

    assert_eq!(
        out_packets,
        vec![Packet::ResponseComplete {
            cookie: Cookie(0i64),
            result: Some(bson::doc! {}.into())
        }]
    );
}

#[test]
#[should_panic]
fn test_packet_handler_invalid_resolve_success() {
    let api_set = &[ApiSet {
        namespace: "test",
        function_declarations: &[("hello_world", 0i32)],
    }];

    let mut packet_handler = PacketHandler::new(api_set, vec![]);
    let mut out_packets: Vec<Packet> = Default::default();
    packet_handler.resolve_success(Cookie(0i64), Some(bson::doc! {}.into()), &mut out_packets);
}

#[test]
fn test_packet_handler_resolve_runtime_error() {
    let api_set = &[ApiSet {
        namespace: "test",
        function_declarations: &[("hello_world", 0i32)],
    }];

    const FATAL_RUNTIME_ERROR: RuntimeErrorCode = RuntimeErrorCode::new::<1i32>();
    const NONFATAL_RUNTIME_ERROR: RuntimeErrorCode = RuntimeErrorCode::new::<2i32>();
    let fatal_runtime_errors = vec![FATAL_RUNTIME_ERROR];

    let runtime_errors = [
        (
            FATAL_RUNTIME_ERROR,
            vec![Packet::Error {
                cookie: Some(Cookie(0i64)),
                code: FATAL_RUNTIME_ERROR.into(),
                message: None,
                data: None,
            }],
            false,
        ),
        (
            NONFATAL_RUNTIME_ERROR,
            vec![Packet::Error {
                cookie: Some(Cookie(0i64)),
                code: NONFATAL_RUNTIME_ERROR.into(),
                message: None,
                data: None,
            }],
            true,
        ),
    ];

    for (code, expected_packets, expected_is_some) in runtime_errors {
        // println!("code: {code:?}, expected_packets: {expected_packets:?}, expected_is_some: {expected_is_some}");
        let mut packet_handler = PacketHandler::new(api_set, fatal_runtime_errors.clone());
        packet_handler.local_pending_requests.insert(Cookie(0i64));

        let mut out_packets: Vec<Packet> = Default::default();
        let packet_handler =
            packet_handler.resolve_runtime_error(Cookie(0i64), code, None, None, &mut out_packets);

        assert_eq!(expected_packets, out_packets);
        assert_eq!(expected_is_some, packet_handler.is_some());
    }
}

#[test]
#[should_panic]
fn test_packet_handler_invalid_runtime_error() {
    let api_set = &[ApiSet {
        namespace: "test",
        function_declarations: &[("hello_world", 0i32)],
    }];

    const NONFATAL_RUNTIME_ERROR: RuntimeErrorCode = RuntimeErrorCode::new::<2i32>();

    let packet_handler = PacketHandler::new(api_set, vec![]);
    let mut out_packets: Vec<Packet> = Default::default();
    packet_handler.resolve_runtime_error(
        Cookie(0i64),
        NONFATAL_RUNTIME_ERROR,
        None,
        None,
        &mut out_packets,
    );
}

#[test]
fn test_packet_handle_signal_runtime_error() {
    const FATAL_RUNTIME_ERROR: RuntimeErrorCode = RuntimeErrorCode::new::<1i32>();
    const NONFATAL_RUNTIME_ERROR: RuntimeErrorCode = RuntimeErrorCode::new::<2i32>();
    let fatal_runtime_errors = vec![FATAL_RUNTIME_ERROR];

    let runtime_errors = [
        (
            FATAL_RUNTIME_ERROR,
            vec![Packet::Error {
                cookie: None,
                code: FATAL_RUNTIME_ERROR.into(),
                message: None,
                data: None,
            }],
            false,
        ),
        (
            NONFATAL_RUNTIME_ERROR,
            vec![Packet::Error {
                cookie: None,
                code: NONFATAL_RUNTIME_ERROR.into(),
                message: None,
                data: None,
            }],
            true,
        ),
    ];

    for (code, expected_out_packets, expected_is_some) in runtime_errors {
        let packet_handler = PacketHandler::new(&[], fatal_runtime_errors.clone());
        let mut out_packets: Vec<Packet> = Default::default();
        let packet_handler =
            packet_handler.signal_runtime_error(code, None, None, &mut out_packets);
        assert_eq!(expected_out_packets, out_packets);
        assert_eq!(packet_handler.is_some(), expected_is_some);
    }
}

#[test]
fn test_packet_handler_call_remote() {
    let mut out_packets: Vec<Packet> = Default::default();
    let mut packet_handler = PacketHandler::new(&[], vec![]);

    assert_eq!(
        packet_handler.call_remote(
            "test".into(),
            "hello_world".into(),
            0i32,
            bson::doc! {},
            &mut out_packets
        ),
        Cookie(0i64)
    );
    assert_eq!(
        packet_handler.remote_pending_requests,
        HashSet::from([Cookie(0i64)])
    );
    assert_eq!(
        packet_handler.call_remote(
            "test".into(),
            "hello_world".into(),
            0i32,
            bson::doc! {},
            &mut out_packets
        ),
        Cookie(1i64)
    );
    assert_eq!(
        packet_handler.remote_pending_requests,
        HashSet::from([Cookie(0i64), Cookie(1i64)])
    );
    assert_eq!(
        vec![
            Packet::Request {
                cookie: Some(Cookie(0i64)),
                namespace: "test".into(),
                function: "hello_world".into(),
                version: 0i32,
                arguments: bson::doc! {}
            },
            Packet::Request {
                cookie: Some(Cookie(1i64)),
                namespace: "test".into(),
                function: "hello_world".into(),
                version: 0i32,
                arguments: bson::doc! {}
            }
        ],
        out_packets
    );
}
