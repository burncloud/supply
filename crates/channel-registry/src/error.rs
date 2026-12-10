/// 读写渠道登记失败。
///
/// `NotFound` 没有这一行。`EmptyAccount` 账号为空。`EmptyKeyRef` 密钥引用为空。`InvalidInput` 含有 `NUL`。`ClockOutOfRange` 时间放不进 `BIGINT`。`UnknownKind` 类型无法识别。`Database` 数据库错误。`Migrate` 迁移失败。
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// 渠道表里没有对应 `ChannelId` 的登记记录。
    #[error("没有这个渠道")]
    NotFound,
    /// 写入时传入的账号为空字符串。
    #[error("账号不能为空")]
    EmptyAccount,
    /// 写入时传入的密钥引用为空字符串。
    #[error("密钥引用不能为空")]
    EmptyKeyRef,
    /// 渠道标识、账号或密钥引用含有空字符（`NUL`）。
    #[error("输入含有空字符")]
    InvalidInput,
    /// 更新时间超出数据库 `BIGINT` 可存范围。
    #[error("更新时间超出数据库能存的范围")]
    ClockOutOfRange,
    /// 表中读出的渠道类型无法识别。
    #[error("渠道类型无法识别")]
    UnknownKind,
    /// 底层数据库执行或协议错误。
    #[error("数据库错误")]
    Database(#[source] Box<sqlx::Error>),
    /// 数据库迁移执行失败。
    #[error("迁移失败")]
    Migrate(#[source] Box<sqlx::migrate::MigrateError>),
}
