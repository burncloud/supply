use kernel::model::{ChannelId, UnixMillis};
use sqlx::migrate::{Migration, MigrationType, Migrator};
use sqlx::{Row, SqlSafeStr};

use crate::StoreError;

/// 渠道类型。
///
/// `Qiniu` 是七牛云。接口地址和适配器由类型内置，调用方不能另选。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChannelKind {
    /// 七牛云渠道，内置公开接口地址与抓取适配器。
    Qiniu,
}

/// 按类型内置的抓取适配器标识。本 crate 不实现抓取。
///
/// `QiniuDiscount` 是七牛云折扣抓取。`QiniuModelList` 是七牛云模型清单抓取。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AdapterId {
    /// 七牛云折扣抓取适配器标识。
    QiniuDiscount,
    /// 七牛云模型清单抓取适配器标识。
    QiniuModelList,
}

/// 调用方传入的渠道账号。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Account(
    /// 账号原文。空字符串由写入接口拒绝。
    pub String,
);

/// 密钥引用，例如保险库里的名字。不是密钥材料。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRef(
    /// 引用原文。空字符串由写入接口拒绝。
    pub String,
);

/// 一条渠道登记。接口地址和适配器由 [`ChannelKind`] 内置，不在本结构里。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelRegistration {
    /// 调用方传入的渠道标识，也是主键。
    pub id: ChannelId,
    /// 渠道类型。地址和适配器只由它决定。
    pub kind: ChannelKind,
    /// 渠道账号。
    pub account: Account,
    /// 密钥引用，不是密钥材料。
    pub key_ref: KeyRef,
    /// 调用方传入的更新时间。
    pub updated_at: UnixMillis,
}

const MIGRATION_TABLE: &str = "_channel_registry_sqlx_migrations";

/// `channel_registry` 表。只存账号和密钥引用。
#[derive(Debug)]
pub struct ChannelRegistry {
    pool: sqlx::PgPool,
}

impl ChannelKind {
    /// 该类型内置的公开接口地址。
    #[must_use]
    pub const fn endpoint(self) -> &'static str {
        match self {
            Self::Qiniu => {
                // EXTERNAL: https://developer.qiniu.com/aitokenapi/13379/real-time-ai-interface-api
                "https://api.qnaigc.com/v1"
            }
        }
    }
    /// 该类型内置的折扣抓取适配器标识，供日后抓取使用。本 crate 不实现抓取。
    #[must_use]
    pub const fn discount_adapter(self) -> AdapterId {
        match self {
            Self::Qiniu => AdapterId::QiniuDiscount,
        }
    }
    /// 该类型内置的模型清单适配器标识，供日后抓取使用。本 crate 不实现抓取。
    #[must_use]
    pub const fn model_list_adapter(self) -> AdapterId {
        match self {
            Self::Qiniu => AdapterId::QiniuModelList,
        }
    }
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Qiniu => "qiniu",
        }
    }
}

impl ChannelRegistration {
    /// 该登记所属类型内置的公开接口地址。
    #[must_use]
    pub const fn endpoint(&self) -> &'static str {
        self.kind.endpoint()
    }
    /// 该登记所属类型内置的折扣抓取适配器标识。
    #[must_use]
    pub const fn discount_adapter(&self) -> AdapterId {
        self.kind.discount_adapter()
    }
    /// 该登记所属类型内置的模型清单适配器标识。
    #[must_use]
    pub const fn model_list_adapter(&self) -> AdapterId {
        self.kind.model_list_adapter()
    }
}

impl ChannelRegistry {
    /// 使用已经连上的池。调用方接着执行 [`Self::migrate`]。
    #[must_use]
    pub const fn new(pool: sqlx::PgPool) -> Self {
        Self { pool }
    }

    /// 执行本 crate 的迁移。已经执行过的版本会再成功一次。
    ///
    /// 迁移记录写在 `_channel_registry_sqlx_migrations`，可以与 `billing-postgres` / `identity-postgres` / `supply-postgres` 共用同一 schema。
    ///
    /// # Errors
    ///
    /// 迁移失败时返回 [`StoreError::Migrate`]。
    pub async fn migrate(&self) -> Result<(), StoreError> {
        let mut migrator = Migrator::with_migrations(vec![Migration::new(
            1,
            "channel_registry".into(),
            MigrationType::Simple,
            include_str!("../migrations/0001_channel_registry.sql").into_sql_str(),
            false,
        )]);
        migrator.dangerous_set_table_name(MIGRATION_TABLE);
        migrator
            .run(&self.pool)
            .await
            .map_err(|error| StoreError::Migrate(Box::new(error)))
    }

    /// 插入或按 `id` 覆盖。只接受 `id`、`kind`、`account`、`key_ref`、`updated_at`。
    ///
    /// # Errors
    ///
    /// 账号为空时返回 [`StoreError::EmptyAccount`]。密钥引用为空时返回 [`StoreError::EmptyKeyRef`]。`ChannelId`、账号或密钥引用含有 `NUL` 时返回 [`StoreError::InvalidInput`]。更新时间放不进 `BIGINT` 时返回 [`StoreError::ClockOutOfRange`]。没有写成目标行时返回 [`StoreError::NotFound`]。数据库失败时返回 [`StoreError::Database`]。
    pub async fn upsert(&self, record: &ChannelRegistration) -> Result<(), StoreError> {
        let updated_at = prepare(record)?;
        let mut tx = self.pool.begin().await.map_err(database)?;
        for _ in 0..2 {
            let rows = write_row(&mut *tx, record, updated_at).await?;
            let read = fetch(&mut *tx, &record.id).await?;
            if accept_write(rows, read.as_ref(), record).is_ok() {
                tx.commit().await.map_err(database)?;
                return Ok(());
            }
        }
        let missed = fetch(&mut *tx, &record.id).await?;
        match accept_write(0, missed.as_ref(), record) {
            Ok(()) => tx.commit().await.map_err(database),
            Err(miss) => finish_rejected(tx, miss).await,
        }
    }

    /// 按 `ChannelId` 精确读取一行。
    ///
    /// # Errors
    ///
    /// 没有这一行时返回 [`StoreError::NotFound`]。`ChannelId` 含有 `NUL` 时返回 [`StoreError::InvalidInput`]。类型无法识别时返回 [`StoreError::UnknownKind`]。时间放不进范围时返回 [`StoreError::ClockOutOfRange`]。数据库失败时返回 [`StoreError::Database`]。
    pub async fn get(&self, id: &ChannelId) -> Result<ChannelRegistration, StoreError> {
        reject_nul(&id.0)?;
        fetch(&self.pool, id).await?.ok_or(StoreError::NotFound)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteMiss {
    NotFound,
    Stale,
}

fn accept_write(
    rows: u64,
    read: Option<&ChannelRegistration>,
    target: &ChannelRegistration,
) -> Result<(), WriteMiss> {
    if read.is_some_and(|row| row == target) {
        Ok(())
    } else if rows == 0 && read.is_none() {
        Err(WriteMiss::NotFound)
    } else {
        Err(WriteMiss::Stale)
    }
}
pub(crate) fn prepare(record: &ChannelRegistration) -> Result<i64, StoreError> {
    reject_nul(&record.id.0)?;
    reject_nul(&record.account.0)?;
    reject_nul(&record.key_ref.0)?;
    if record.account.0.is_empty() {
        return Err(StoreError::EmptyAccount);
    }
    if record.key_ref.0.is_empty() {
        return Err(StoreError::EmptyKeyRef);
    }
    i64::try_from(record.updated_at.0).map_err(|_| StoreError::ClockOutOfRange)
}
fn reject_nul(value: &str) -> Result<(), StoreError> {
    if value.contains('\0') {
        Err(StoreError::InvalidInput)
    } else {
        Ok(())
    }
}
fn parse_kind(value: &str) -> Result<ChannelKind, StoreError> {
    match value {
        "qiniu" => Ok(ChannelKind::Qiniu),
        _ => Err(StoreError::UnknownKind),
    }
}
async fn write_row<'e, E>(
    executor: E,
    record: &ChannelRegistration,
    updated_at: i64,
) -> Result<u64, StoreError>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    Ok(sqlx::query("INSERT INTO channel_registry (id, kind, account, key_ref, updated_at) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (id) DO UPDATE SET kind = EXCLUDED.kind, account = EXCLUDED.account, key_ref = EXCLUDED.key_ref, updated_at = EXCLUDED.updated_at WHERE channel_registry.kind IS DISTINCT FROM EXCLUDED.kind OR channel_registry.account IS DISTINCT FROM EXCLUDED.account OR channel_registry.key_ref IS DISTINCT FROM EXCLUDED.key_ref OR channel_registry.updated_at IS DISTINCT FROM EXCLUDED.updated_at")
        .bind(record.id.0.as_str()).bind(record.kind.label()).bind(record.account.0.as_str()).bind(record.key_ref.0.as_str()).bind(updated_at)
        .execute(executor).await.map_err(database)?.rows_affected())
}
pub(crate) async fn fetch<'e, E>(
    executor: E,
    id: &ChannelId,
) -> Result<Option<ChannelRegistration>, StoreError>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    let Some(row) = sqlx::query(
        "SELECT id, kind, account, key_ref, updated_at FROM channel_registry WHERE id = $1",
    )
    .bind(id.0.as_str())
    .fetch_optional(executor)
    .await
    .map_err(database)?
    else {
        return Ok(None);
    };
    let kind: String = row.try_get("kind").map_err(database)?;
    let updated_at: i64 = row.try_get("updated_at").map_err(database)?;
    Ok(Some(ChannelRegistration {
        id: ChannelId::new(row.try_get("id").map_err(database)?),
        kind: parse_kind(&kind)?,
        account: Account(row.try_get("account").map_err(database)?),
        key_ref: KeyRef(row.try_get("key_ref").map_err(database)?),
        updated_at: UnixMillis::new(
            u64::try_from(updated_at).map_err(|_| StoreError::ClockOutOfRange)?,
        ),
    }))
}
async fn finish_rejected(
    tx: sqlx::Transaction<'_, sqlx::Postgres>,
    miss: WriteMiss,
) -> Result<(), StoreError> {
    tx.rollback().await.map_err(database)?;
    match miss {
        WriteMiss::NotFound => Err(StoreError::NotFound),
        WriteMiss::Stale => Err(database(sqlx::Error::Protocol(
            "upsert did not reach the target state".into(),
        ))),
    }
}
fn database(error: sqlx::Error) -> StoreError {
    StoreError::Database(Box::new(error))
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, TcpListener, TcpStream};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use super::{
        accept_write, finish_rejected, parse_kind, write_row, Account, AdapterId, ChannelKind,
        ChannelRegistration, ChannelRegistry, KeyRef, WriteMiss, MIGRATION_TABLE,
    };
    use crate::StoreError;
    use kernel::model::{ChannelId, UnixMillis};
    use sqlx::postgres::{PgConnectOptions, PgSslMode};
    use sqlx::Connection;
    fn registration(id: &str, account: &str, key_ref: &str, at: u64) -> ChannelRegistration {
        ChannelRegistration {
            id: ChannelId::new(id.to_owned()),
            kind: ChannelKind::Qiniu,
            account: Account(account.to_owned()),
            key_ref: KeyRef(key_ref.to_owned()),
            updated_at: UnixMillis::new(at),
        }
    }
    fn failure(error: &StoreError) -> &'static str {
        match error {
            StoreError::NotFound => "missing",
            StoreError::EmptyAccount => "account",
            StoreError::EmptyKeyRef => "key",
            StoreError::InvalidInput => "nul",
            StoreError::ClockOutOfRange => "clock",
            StoreError::UnknownKind => "kind",
            StoreError::Database(_) => "database",
            StoreError::Migrate(_) => "migrate",
        }
    }
    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .enable_io()
            .enable_time()
            .build()
            .expect("runtime")
    }
    async fn opened() -> ChannelRegistry {
        ChannelRegistry::new(crate::testdb::schema_pool(&crate::testdb::database_url()).await)
    }
    async fn text(pool: &sqlx::PgPool, sql: &str) -> String {
        sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql.to_owned()))
            .fetch_all(pool)
            .await
            .expect("query")
            .join(",")
    }
    async fn plant(pool: &sqlx::PgPool, table: &str) {
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE TABLE {table} (version BIGINT PRIMARY KEY, description TEXT NOT NULL, installed_on TIMESTAMPTZ NOT NULL DEFAULT now(), success BOOLEAN NOT NULL, checksum BYTEA NOT NULL, execution_time BIGINT NOT NULL)"))).execute(pool).await.expect("create");
        sqlx::query(sqlx::AssertSqlSafe(format!("INSERT INTO {table} (version, description, success, checksum, execution_time) VALUES (1, 'occupied', true, $1, 7)"))).bind(vec![0xdeu8, 0xad]).execute(pool).await.expect("insert");
    }
    fn foreign(table: &str) -> String {
        format!("SELECT version::text || ',' || description || ',' || success::text || ',' || encode(checksum, 'hex') || ',' || execution_time::text || ',' || installed_on::text FROM {table}")
    }
    async fn place(pool: &sqlx::PgPool, id: &str) -> String {
        sqlx::query_scalar("SELECT ctid::text FROM channel_registry WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .expect("ctid")
    }
    #[test]
    fn zero_row_readback_matches_target() {
        let target = registration("ch-qiniu-1", "acct-qiniu-test", "key-ref-qiniu-1", 10);
        let stale = registration("ch-qiniu-1", "acct-old", "key-ref-old", 9);
        assert_eq!(accept_write(0, Some(&target), &target), Ok(()));
        assert_eq!(
            accept_write(0, Some(&stale), &target),
            Err(WriteMiss::Stale)
        );
        assert_eq!(accept_write(0, None, &target), Err(WriteMiss::NotFound));
        assert_eq!(accept_write(1, Some(&target), &target), Ok(()));
        assert_eq!(
            accept_write(1, Some(&stale), &target),
            Err(WriteMiss::Stale)
        );
        assert_eq!(accept_write(1, None, &target), Err(WriteMiss::Stale));
    }

    fn write_pg_frame(stream: &mut TcpStream, tag: u8, payload: &[u8]) {
        let len = u32::try_from(payload.len() + 4).expect("frame length");
        let mut frame = Vec::with_capacity(5 + payload.len());
        frame.push(tag);
        frame.extend_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(payload);
        stream.write_all(&frame).expect("write frame");
    }

    fn spawn_rollback_peer(fail_rollback: bool) -> (u16, Arc<AtomicUsize>, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("local_addr").port();
        let rollbacks = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&rollbacks);
        let handle = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .expect("read timeout");
            let mut startup_len = [0_u8; 4];
            if stream.read_exact(&mut startup_len).is_err() {
                return;
            }
            let body_len = usize::try_from(u32::from_be_bytes(startup_len))
                .expect("startup length")
                .saturating_sub(4);
            let mut startup_body = vec![0_u8; body_len];
            if stream.read_exact(&mut startup_body).is_err() {
                return;
            }
            write_pg_frame(&mut stream, b'R', &0_u32.to_be_bytes());
            write_pg_frame(&mut stream, b'Z', b"I");
            let mut header = [0_u8; 5];
            while stream.read_exact(&mut header).is_ok() {
                let tag = header[0];
                let len_bytes = [header[1], header[2], header[3], header[4]];
                let msg_len = usize::try_from(u32::from_be_bytes(len_bytes))
                    .expect("message length")
                    .saturating_sub(4);
                let mut payload = vec![0_u8; msg_len];
                if stream.read_exact(&mut payload).is_err() {
                    break;
                }
                if tag == b'X' {
                    break;
                }
                if tag == b'Q' {
                    let sql = payload.strip_suffix(b"\0").unwrap_or(&payload);
                    if sql == b"BEGIN" {
                        write_pg_frame(&mut stream, b'C', b"BEGIN\0");
                        write_pg_frame(&mut stream, b'Z', b"T");
                    } else if sql == b"ROLLBACK" {
                        seen.fetch_add(1, Ordering::SeqCst);
                        if fail_rollback {
                            write_pg_frame(
                                &mut stream,
                                b'E',
                                b"SERROR\0VERROR\0C57P01\0Mrollback failed\0\0",
                            );
                        } else {
                            write_pg_frame(&mut stream, b'C', b"ROLLBACK\0");
                        }
                        write_pg_frame(&mut stream, b'Z', b"I");
                    }
                }
            }
        });
        (port, rollbacks, handle)
    }

    async fn connect_peer(port: u16) -> sqlx::PgConnection {
        let options = PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .hostaddr(Ipv4Addr::LOCALHOST)
            .port(port)
            .username("test")
            .database("test")
            .ssl_mode(PgSslMode::Disable);
        sqlx::PgConnection::connect_with(&options)
            .await
            .expect("connect")
    }

    #[test]
    fn finish_rejected_sends_rollback_before_returning() {
        runtime().block_on(async {
            let (port, rollbacks, handle) = spawn_rollback_peer(false);
            let mut conn = connect_peer(port).await;
            let cases = [
                (WriteMiss::NotFound, "missing"),
                (WriteMiss::Stale, "database"),
            ];
            for (index, (miss, expected)) in cases.into_iter().enumerate() {
                let tx = conn.begin().await.expect("begin");
                let error = finish_rejected(tx, miss).await.expect_err("rejected");
                assert_eq!(failure(&error), expected);
                assert_eq!(
                    format!("{error:?}").contains("upsert did not reach the target state"),
                    miss == WriteMiss::Stale
                );
                assert_eq!(rollbacks.load(Ordering::SeqCst), index + 1);
            }
            drop(conn);
            handle.join().expect("peer");

            let (port, rollbacks, handle) = spawn_rollback_peer(true);
            let mut conn = connect_peer(port).await;
            let tx = conn.begin().await.expect("begin");
            let error = finish_rejected(tx, WriteMiss::NotFound)
                .await
                .expect_err("rollback failure");
            assert_eq!(failure(&error), "database");
            assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
            drop(conn);
            handle.join().expect("peer");
        });
    }

    async fn terminate_backend(pool: &sqlx::PgPool, pid: i32, backend_start: &str) {
        let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
            .bind(pid)
            .fetch_one(pool)
            .await
            .expect("terminate");
        assert!(terminated);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let alive: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE pid = $1 AND to_char(backend_start AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') = $2)",
                )
                .bind(pid)
                .bind(backend_start)
                .fetch_one(pool)
                .await
                .expect("check backend");
                if !alive {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("backend exited");
    }

    #[test]
    fn rejected_write_rolls_back_and_reports_the_miss() {
        runtime().block_on(async {
            let registry = opened().await;
            registry.migrate().await.expect("migrate");
            let record = registration("ch-qiniu-rollback", "acct-qiniu-test", "key-ref-qiniu-1", 5);
            for (miss, expected) in [
                (WriteMiss::NotFound, "missing"),
                (WriteMiss::Stale, "database"),
            ] {
                let mut conn = registry.pool.acquire().await.expect("acquire");
                let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                    .fetch_one(&mut *conn)
                    .await
                    .expect("pid");
                let mut tx = conn.begin().await.expect("begin");
                sqlx::query("SELECT pg_advisory_xact_lock($1, 1)")
                    .bind(pid)
                    .execute(&mut *tx)
                    .await
                    .expect("lock");
                assert_eq!(write_row(&mut *tx, &record, 5).await.expect("write"), 1);
                let error = finish_rejected(tx, miss).await.expect_err("rejected");
                assert_eq!(failure(&error), expected);
                assert_eq!(
                    format!("{error:?}").contains("upsert did not reach the target state"),
                    miss == WriteMiss::Stale
                );
                let released: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1, 1)")
                    .bind(pid)
                    .fetch_one(&registry.pool)
                    .await
                    .expect("try lock");
                assert!(released);
                drop(conn);
                assert_eq!(
                    failure(&registry.get(&record.id).await.expect_err("rolled back")),
                    "missing"
                );
            }
            let mut conn = registry.pool.acquire().await.expect("acquire");
            let (pid, backend_start): (i32, String) = sqlx::query_as(
                "SELECT pid, to_char(backend_start AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') FROM pg_catalog.pg_stat_activity WHERE pid = pg_backend_pid()",
            )
            .fetch_one(&mut *conn)
            .await
            .expect("backend");
            let mut tx = conn.begin().await.expect("begin");
            assert_eq!(write_row(&mut *tx, &record, 5).await.expect("write"), 1);
            terminate_backend(&registry.pool, pid, &backend_start).await;
            let error = finish_rejected(tx, WriteMiss::NotFound)
                .await
                .expect_err("rollback failure");
            assert_eq!(failure(&error), "database");
            drop(conn);
            assert_eq!(
                failure(&registry.get(&record.id).await.expect_err("terminated")),
                "missing"
            );
        });
    }

    #[test]
    fn registers_qiniu_and_keeps_a_separate_migration_table() {
        runtime().block_on(async {
            let registry = opened().await;
            let pool = registry.pool.clone();
            for table in ["_sqlx_migrations", "_supply_sqlx_migrations"] { plant(&pool, table).await; }
            let before_default = text(&pool, &foreign("_sqlx_migrations")).await;
            let before_supply = text(&pool, &foreign("_supply_sqlx_migrations")).await;
            registry.migrate().await.expect("migrate");
            registry.migrate().await.expect("again");
            assert_eq!(MIGRATION_TABLE, "_channel_registry_sqlx_migrations");
            assert_eq!(text(&pool, "SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'channel_registry' ORDER BY column_name").await, "account,id,key_ref,kind,updated_at");
            assert_eq!(text(&pool, "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema() AND table_name IN ('_channel_registry_sqlx_migrations', '_sqlx_migrations', '_supply_sqlx_migrations') ORDER BY table_name").await, "_channel_registry_sqlx_migrations,_sqlx_migrations,_supply_sqlx_migrations");
            assert_eq!((text(&pool, &foreign("_sqlx_migrations")).await, text(&pool, &foreign("_supply_sqlx_migrations")).await), (before_default.clone(), before_supply.clone()));
            assert!(before_default.starts_with("1,occupied,true,dead,7,") && before_supply.starts_with("1,occupied,true,dead,7,"), "{before_default} {before_supply}");
            let own = text(&pool, "SELECT version::text || ',' || description || ',' || encode(checksum, 'hex') FROM _channel_registry_sqlx_migrations").await;
            let mut parts = own.split(',');
            assert_eq!((parts.next(), parts.next()), (Some("1"), Some("channel_registry")));
            assert_ne!(parts.next(), Some("dead"));
            let first = registration("ch-qiniu-1", "acct-qiniu-test", "key-ref-qiniu-1", 10);
            let second = registration("ch-qiniu-2", "acct-qiniu-test-b", "key-ref-qiniu-2", 11);
            registry.upsert(&first).await.expect("first");
            registry.upsert(&second).await.expect("second");
            let read = registry.get(&first.id).await.expect("get");
            assert_eq!(ChannelKind::Qiniu.endpoint(), "https://api.qnaigc.com/v1");
            assert_eq!((&read, read.endpoint(), read.discount_adapter(), read.model_list_adapter()), (&first, first.endpoint(), ChannelKind::Qiniu.discount_adapter(), ChannelKind::Qiniu.model_list_adapter()));
            assert_eq!(registry.get(&second.id).await.expect("other"), second);
            let spot = place(&pool, "ch-qiniu-1").await;
            registry.upsert(&first).await.expect("same");
            assert_eq!(place(&pool, "ch-qiniu-1").await, spot);
            assert_eq!(registry.get(&first.id).await.expect("still"), first);
            let edited = registration("ch-qiniu-1", "acct-qiniu-test-2", "key-ref-qiniu-2", 20);
            registry.upsert(&edited).await.expect("edit");
            assert_ne!(place(&pool, "ch-qiniu-1").await, spot);
            let read = registry.get(&edited.id).await.expect("edited");
            assert_eq!((&read, read.kind, read.endpoint(), read.discount_adapter(), read.model_list_adapter()), (&edited, ChannelKind::Qiniu, ChannelKind::Qiniu.endpoint(), AdapterId::QiniuDiscount, AdapterId::QiniuModelList));
            assert_eq!(registry.get(&second.id).await.expect("untouched"), second);
            assert_eq!(failure(&registry.get(&ChannelId::new("missing-channel".to_owned())).await.expect_err("miss")), "missing");
            assert_eq!((failure(&parse_kind("other").expect_err("kind")), parse_kind("qiniu").expect("qiniu")), ("kind", ChannelKind::Qiniu));
            let cases = [
                ("ch-qiniu-1", "", "key-ref-qiniu-1", 10_u64, "account", "kept"),
                ("ch-qiniu-1", "acct-qiniu-test", "", 10, "key", "kept"),
                ("ch-qiniu-1", "acct\0qiniu", "key-ref-qiniu-1", 10, "nul", "kept"),
                ("ch-qiniu-1", "acct-qiniu-test", "key-ref\0qiniu", 10, "nul", "kept"),
                ("ch-qiniu-\0", "acct-qiniu-test", "key-ref-qiniu-1", 10, "nul", "nul"),
                ("ch-qiniu-late", "acct-qiniu-test", "key-ref-qiniu-1", u64::MAX, "clock", "missing"),
                ("ch-qiniu-empty", "", "key-ref-qiniu-1", 12, "account", "missing"),
                ("ch-qiniu-empty-key", "acct-qiniu-test", "", 13, "key", "missing"),
            ];
            for (id, account, key_ref, at, upsert_err, get_err) in cases {
                let record = registration(id, account, key_ref, at);
                assert_eq!(failure(&registry.upsert(&record).await.expect_err("upsert")), upsert_err);
                assert_eq!(registry.get(&edited.id).await.expect("saved"), edited);
                if get_err == "kept" { assert_eq!(registry.get(&record.id).await.expect("same"), edited); }
                else { assert_eq!(failure(&registry.get(&record.id).await.expect_err("get")), get_err); }
            }
            sqlx::query("DROP TABLE channel_registry").execute(&registry.pool).await.expect("drop");
            assert_eq!(failure(&registry.get(&edited.id).await.expect_err("db")), "database");
        });
    }
}
