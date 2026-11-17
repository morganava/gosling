#[derive(thiserror::Error, Debug, PartialEq)]
pub enum Error {
    #[error("failed to write bson document to Writer: {0:?}")]
    BsonDocumentWriteFailed(bson::Document),

    #[error("cannot further split Honk-RPC message; sections: {0:?}")]
    MessageSplitFailed(Vec<bson::Bson>),

    #[error("not implemented")]
    NotImplemented,
}
