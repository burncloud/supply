/// 读写目录表失败。
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// 目录表里没有对应 `ModelId` 的记录。
    #[error("没有这个模型")]
    NotFound,
    /// 最大输出 token 数为 0 或超出数据库 `BIGINT` 可存范围。
    #[error("最大输出 token 数必须大于 0")]
    InvalidMaxOutputTokens,
    /// 更新时间超出数据库 `BIGINT` 可存范围。
    #[error("更新时间超出数据库能存的范围")]
    ClockOutOfRange,
    /// 表中读出的上架状态无法识别。
    #[error("状态无法识别")]
    UnknownStatus,
    /// 底层数据库执行或协议错误。
    #[error("数据库错误")]
    Database(#[source] Box<sqlx::Error>),
    /// 数据库迁移执行失败。
    #[error("迁移失败")]
    Migrate(#[source] Box<sqlx::migrate::MigrateError>),
}
