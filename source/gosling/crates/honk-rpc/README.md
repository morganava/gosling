# Honk-RPC

Implementation of the [Honk-RPC](https://gosling.technology/honk-rpc-spec.xhtml) remote procedure call protocol.

## Overview

The `honk-rpc` crate is a bare-bones implementation of the `Honk-RPC` protocol. This protocol is heavily inspired by [JSON-RPC](https://www.jsonrpc.org), but uses [BSON](https://bsonspec.org) as the underlying message format to enable more efficient transmission of large binary payloads.

Packets are read from a `&[u8]` via the `honk_rpc::PacketParser`, handled and events emitted via the `honk_rpc::PacketHandler`, and any reply packets are serialized and written to a user-provided `Vec<u8>` via the `honk_rpc::PacketWriter`.

No underlying assumptions about the transport type are made.

## ⚠ Unstable ⚠

The `honk-rpc` crate's API and the `Honk-RPC` protocol specification are considered unstable. The `honk-rpc` crate will likely be [changed](https://github.com/blueprint-freespeech/gosling/issues/110) in the future to operate purely on `bson` objects and lave the specifics of the transport layer up to consumers of the crate.
