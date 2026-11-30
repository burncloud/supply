/// 读写目录表失败。
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("没有这个模型")]
    NotFound,
    #[error("最大输出 token 数必须大于 0")]
    InvalidMaxOutputTokens,
    #[error("更新时间超出数据库能存的范围")]
    ClockOutOfRange,
    #[error("状态无法识别")]
    UnknownStatus,
    #[error("数据库错误")]
    Database(#[source] Box<sqlx::Error>),
    #[error("迁移失败")]
    Migrate(#[source] Box<sqlx::migrate::MigrateError>),
}
