

#[derive(thiserror::Error, Debug, PartialEq)]
pub enum Error {
    #[error("HonkRPC method failed: {0}")]
    HonkRPCFailure(#[from] honk_rpc::Error),

    #[error("Unexpected HonkRPC event received: {0:?}")]
    UnexpectedHonkRPCEvent(honk_rpc::Event),

    #[error("not implemented")]
    NotImplemented,
}
