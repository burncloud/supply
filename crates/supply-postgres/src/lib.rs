//! 模型目录的 Postgres 存储与查找：按模型精确匹配到渠道。

mod error;
mod store;

#[cfg(test)]
mod testdb;

pub use error::StoreError;
pub use store::{CatalogRecord, ListingStatus, LocalModels, PostgresCatalog};
