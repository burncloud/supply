/// 读写渠道登记失败。
///
/// `NotFound` 没有这一行。`EmptyAccount` 账号为空。`EmptyKeyRef` 密钥引用为空。`InvalidInput` 含有 `NUL`。`ClockOutOfRange` 时间放不进 `BIGINT`。`UnknownKind` 类型无法识别。`Database` 数据库错误。`Migrate` 迁移失败。
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("没有这个渠道")]
    NotFound,
    #[error("账号不能为空")]
    EmptyAccount,
    #[error("密钥引用不能为空")]
    EmptyKeyRef,
    #[error("输入含有空字符")]
    InvalidInput,
    #[error("更新时间超出数据库能存的范围")]
    ClockOutOfRange,
    #[error("渠道类型无法识别")]
    UnknownKind,
    #[error("数据库错误")]
    Database(#[source] Box<sqlx::Error>),
    #[error("迁移失败")]
    Migrate(#[source] Box<sqlx::migrate::MigrateError>),
}
