//! 渠道登记：按类型内置接口地址和适配器，只存账号与密钥引用。

pub mod capacity;
mod error;
mod store;

#[cfg(test)]
mod testdb;

pub use error::StoreError;
pub use store::{Account, AdapterId, ChannelKind, ChannelRegistration, ChannelRegistry, KeyRef};
