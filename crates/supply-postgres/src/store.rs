use std::future::Future;

use kernel::model::{ChannelId, ModelId, UnixMillis};
use sqlx::migrate::{Migration, MigrationType, Migrator};
use sqlx::{Row, SqlSafeStr};
use supply::errors::{CatalogError, CatalogRejection};
use supply::model::ModelRoute;
use supply::ports::{Catalog, Listings};

use crate::StoreError;

/// 目录里一个模型的上架状态。
///
/// `Listed` 表示已上架，[`PostgresCatalog`] 的查找接口会返回对应路由。`Delisted` 表示已下架，记录仍保留在表中但查找接口视为未命中。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListingStatus {
    /// 已上架，查找接口会返回对应路由。
    Listed,
    /// 已下架，记录保留在表中但查找接口视为未命中。
    Delisted,
}

/// 目录表的一行：模型原文、渠道原文、上架状态、最大输出 token 数、调用方传入的更新时间。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogRecord {
    /// 调用方传入的模型标识原文，也是主键。
    pub model: ModelId,
    /// 该模型路由到的渠道标识原文。
    pub channel: ChannelId,
    /// 当前上架状态。
    pub status: ListingStatus,
    /// 该模型允许的最大输出 token 数，必须大于 0。
    pub max_output_tokens: u64,
    /// 调用方传入的更新时间。
    pub updated_at: UnixMillis,
}

const MIGRATION_TABLE: &str = "_supply_sqlx_migrations";

/// `catalog` 表。一个模型对应一个渠道。
pub struct PostgresCatalog {
    pool: sqlx::PgPool,
}

impl PostgresCatalog {
    /// 使用已经连上的池。调用方接着执行 [`Self::migrate`]。
    #[must_use]
    pub const fn new(pool: sqlx::PgPool) -> Self {
        Self { pool }
    }

    /// 执行本 crate 的迁移。已经执行过的版本会再成功一次。
    ///
    /// 迁移记录写在 `_supply_sqlx_migrations`，可以与 `billing-postgres` / `identity-postgres` 共用同一 schema。
    ///
    /// # Errors
    ///
    /// 迁移失败时返回 [`StoreError::Migrate`]。
    pub async fn migrate(&self) -> Result<(), StoreError> {
        let mut migrator = Migrator::with_migrations(vec![Migration::new(
            1,
            "catalog".into(),
            MigrationType::Simple,
            include_str!("../migrations/0001_catalog.sql").into_sql_str(),
            false,
        )]);
        migrator.dangerous_set_table_name(MIGRATION_TABLE);
        migrator
            .run(&self.pool)
            .await
            .map_err(|error| StoreError::Migrate(Box::new(error)))
    }

    /// 插入或覆盖一行。上架和下架都走这里。`max_output_tokens` 必须大于 0。
    ///
    /// # Errors
    ///
    /// `max_output_tokens` 为 0 或放不进 `BIGINT` 时返回 [`StoreError::InvalidMaxOutputTokens`]。`updated_at` 放不进 `BIGINT` 时返回 [`StoreError::ClockOutOfRange`]。没有写成目标行时返回 [`StoreError::NotFound`]。数据库失败时返回 [`StoreError::Database`]。
    pub async fn upsert(&self, record: &CatalogRecord) -> Result<(), StoreError> {
        let (tokens, updated_at, status) = column_values(record)?;
        let mut tx = self.pool.begin().await.map_err(database)?;
        for _ in 0..2 {
            let rows = sqlx::query(
                "INSERT INTO catalog (model, channel, status, max_output_tokens, updated_at) \
                 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (model) DO UPDATE \
                 SET channel = EXCLUDED.channel, status = EXCLUDED.status, \
                 max_output_tokens = EXCLUDED.max_output_tokens, updated_at = EXCLUDED.updated_at",
            )
            .bind(record.model.0.as_str())
            .bind(record.channel.0.as_str())
            .bind(status)
            .bind(tokens)
            .bind(updated_at)
            .execute(&mut *tx)
            .await
            .map_err(database)?
            .rows_affected();
            let read = if rows == 0 {
                fetch(&mut *tx, &record.model).await?
            } else {
                None
            };
            if accept_write(rows, read.as_ref(), record).is_ok() {
                tx.commit().await.map_err(database)?;
                return Ok(());
            }
        }
        let missed = fetch(&mut *tx, &record.model).await?;
        finish_missed(tx, missed.as_ref(), record).await
    }

    /// 按 `ModelId` 精确读取一行，包括已下架。
    ///
    /// # Errors
    ///
    /// 没有这一行时返回 [`StoreError::NotFound`]。读到无法识别的状态时返回 [`StoreError::UnknownStatus`]。时间放不进范围时返回 [`StoreError::ClockOutOfRange`]。token 数不合法时返回 [`StoreError::InvalidMaxOutputTokens`]。数据库失败时返回 [`StoreError::Database`]。
    pub async fn get(&self, model: &ModelId) -> Result<CatalogRecord, StoreError> {
        fetch(&self.pool, model).await?.ok_or(StoreError::NotFound)
    }

    /// 按模型原文升序（`COLLATE "C"`）列出当前已上架（[`ListingStatus::Listed`]）的目录行。
    ///
    /// 已下架行不返回；目录为空或仅有已下架行时返回空列表。
    ///
    /// # Errors
    ///
    /// 读到无法识别的状态时返回 [`StoreError::UnknownStatus`]。时间放不进范围时返回 [`StoreError::ClockOutOfRange`]。token 数不合法时返回 [`StoreError::InvalidMaxOutputTokens`]。数据库失败时返回 [`StoreError::Database`]。
    pub async fn list_listed(&self) -> Result<Vec<CatalogRecord>, StoreError> {
        let rows = sqlx::query(
            "SELECT model, channel, status, max_output_tokens, updated_at \
             FROM catalog WHERE status IS DISTINCT FROM 'delisted' \
             ORDER BY model COLLATE \"C\" ASC",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        rows.iter().map(decode_row).collect()
    }
}

impl Catalog for PostgresCatalog {
    type Error = StoreError;

    fn lookup(
        &self,
        model: &ModelId,
    ) -> impl Future<Output = Result<ModelRoute, CatalogError<Self::Error>>> + Send {
        listed_route(self.pool.clone(), model.clone())
    }
}

impl Listings for PostgresCatalog {
    type Error = StoreError;

    fn channels(
        &self,
        model: &ModelId,
    ) -> impl Future<Output = Result<Vec<ModelRoute>, CatalogError<Self::Error>>> + Send {
        let route = listed_route(self.pool.clone(), model.clone());
        async move { route.await.map(|found| vec![found]) }
    }
}

async fn listed_route(
    pool: sqlx::PgPool,
    model: ModelId,
) -> Result<ModelRoute, CatalogError<StoreError>> {
    match fetch(&pool, &model).await {
        Ok(Some(record)) if record.status == ListingStatus::Listed => Ok(ModelRoute {
            upstream_model: record.model.clone(),
            model: record.model,
            channel: record.channel,
        }),
        Ok(_) => Err(CatalogError::Rejected(CatalogRejection::UnknownModel)),
        Err(error) => Err(CatalogError::Storage(error)),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteMiss {
    NotFound,
    Stale,
}

fn accept_write(
    rows: u64,
    read: Option<&CatalogRecord>,
    target: &CatalogRecord,
) -> Result<(), WriteMiss> {
    if rows > 0 || read.is_some_and(|row| row == target) {
        Ok(())
    } else if read.is_none() {
        Err(WriteMiss::NotFound)
    } else {
        Err(WriteMiss::Stale)
    }
}

fn column_values(record: &CatalogRecord) -> Result<(i64, i64, &'static str), StoreError> {
    if record.max_output_tokens == 0 {
        return Err(StoreError::InvalidMaxOutputTokens);
    }
    Ok((
        i64::try_from(record.max_output_tokens).map_err(|_| StoreError::InvalidMaxOutputTokens)?,
        i64::try_from(record.updated_at.0).map_err(|_| StoreError::ClockOutOfRange)?,
        match record.status {
            ListingStatus::Listed => "listed",
            ListingStatus::Delisted => "delisted",
        },
    ))
}

async fn finish_missed(
    tx: sqlx::Transaction<'_, sqlx::Postgres>,
    read: Option<&CatalogRecord>,
    target: &CatalogRecord,
) -> Result<(), StoreError> {
    match accept_write(0, read, target) {
        Ok(()) => tx.commit().await.map_err(database),
        Err(miss) => {
            tx.rollback().await.map_err(database)?;
            match miss {
                WriteMiss::NotFound => Err(StoreError::NotFound),
                WriteMiss::Stale => Err(database(sqlx::Error::Protocol(
                    "upsert did not reach the target state".into(),
                ))),
            }
        }
    }
}

fn decode_row(row: &sqlx::postgres::PgRow) -> Result<CatalogRecord, StoreError> {
    let status: String = row.try_get("status").map_err(database)?;
    let tokens: i64 = row.try_get("max_output_tokens").map_err(database)?;
    let updated_at: i64 = row.try_get("updated_at").map_err(database)?;
    Ok(CatalogRecord {
        model: ModelId(row.try_get("model").map_err(database)?),
        channel: ChannelId(row.try_get("channel").map_err(database)?),
        status: match status.as_str() {
            "listed" => ListingStatus::Listed,
            "delisted" => ListingStatus::Delisted,
            _ => return Err(StoreError::UnknownStatus),
        },
        max_output_tokens: u64::try_from(tokens)
            .ok()
            .filter(|&count| count != 0)
            .ok_or(StoreError::InvalidMaxOutputTokens)?,
        updated_at: UnixMillis(u64::try_from(updated_at).map_err(|_| StoreError::ClockOutOfRange)?),
    })
}

async fn fetch<'e, E>(executor: E, model: &ModelId) -> Result<Option<CatalogRecord>, StoreError>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    if model.0.contains('\0') {
        return Ok(None);
    }
    let row = sqlx::query(
        "SELECT model, channel, status, max_output_tokens, updated_at FROM catalog WHERE model = $1",
    )
    .bind(model.0.as_str())
    .fetch_optional(executor)
    .await
    .map_err(database)?;
    row.as_ref().map(decode_row).transpose()
}

fn database(error: sqlx::Error) -> StoreError {
    StoreError::Database(Box::new(error))
}

#[cfg(test)]
mod tests {
    use kernel::model::{ChannelId, ModelId, UnixMillis};
    use sqlx::Connection;
    use supply::errors::{CatalogError, CatalogRejection};
    use supply::model::ModelRoute;
    use supply::ports::{Catalog, Listings};

    use super::{
        accept_write, finish_missed, CatalogRecord, ListingStatus, PostgresCatalog, WriteMiss,
    };
    use crate::StoreError;

    fn row(
        status: ListingStatus,
        tokens: u64,
        at: u64,
        channel: &str,
        model: &str,
    ) -> CatalogRecord {
        CatalogRecord {
            model: ModelId(model.to_owned()),
            channel: ChannelId(channel.to_owned()),
            status,
            max_output_tokens: tokens,
            updated_at: UnixMillis(at),
        }
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .enable_io()
            .enable_time()
            .build()
            .expect("runtime")
    }

    async fn joined(pool: &sqlx::PgPool, sql: &'static str) -> String {
        sqlx::query_scalar::<_, String>(sql)
            .fetch_all(pool)
            .await
            .expect("query")
            .join(",")
    }

    fn rejection(error: &CatalogError<StoreError>) -> &'static str {
        match error {
            CatalogError::Rejected(CatalogRejection::UnknownModel) => "unknown",
            CatalogError::Storage(_) => "storage",
        }
    }

    fn failure(error: &StoreError) -> &'static str {
        match error {
            StoreError::NotFound => "missing",
            StoreError::InvalidMaxOutputTokens => "tokens",
            StoreError::ClockOutOfRange => "clock",
            StoreError::UnknownStatus | StoreError::Database(_) | StoreError::Migrate(_) => "other",
        }
    }

    #[test]
    fn zero_row_listed_readback_is_not_delisted() {
        let listed = row(ListingStatus::Listed, 1, 1, "ch-openai", "gpt-4o-mini");
        let delisted = CatalogRecord {
            status: ListingStatus::Delisted,
            ..listed.clone()
        };
        let relisted = CatalogRecord {
            channel: ChannelId("ch-relisted".to_owned()),
            ..listed.clone()
        };
        assert_eq!(
            accept_write(0, Some(&listed), &delisted),
            Err(WriteMiss::Stale)
        );
        assert_eq!(
            accept_write(0, Some(&listed), &relisted),
            Err(WriteMiss::Stale)
        );
        assert_eq!(accept_write(0, Some(&delisted), &delisted), Ok(()));
        assert_eq!(accept_write(0, Some(&relisted), &relisted), Ok(()));
        assert_eq!(accept_write(0, None, &delisted), Err(WriteMiss::NotFound));
    }

    #[test]
    fn stores_listed_models_and_keeps_a_separate_migration_table() {
        runtime().block_on(async {
            let pool = crate::testdb::schema_pool(&crate::testdb::database_url()).await;
            let catalog = PostgresCatalog::new(pool);
            sqlx::query("CREATE TABLE _sqlx_migrations (version BIGINT PRIMARY KEY, description TEXT NOT NULL, installed_on TIMESTAMPTZ NOT NULL DEFAULT now(), success BOOLEAN NOT NULL, checksum BYTEA NOT NULL, execution_time BIGINT NOT NULL)").execute(&catalog.pool).await.expect("fake");
            sqlx::query("INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) VALUES (1, 'occupied', true, $1, 7)").bind(vec![0xdeu8, 0xad]).execute(&catalog.pool).await.expect("insert");
            let foreign = "SELECT version::text || ',' || description || ',' || success::text || ',' || encode(checksum, 'hex') || ',' || execution_time::text || ',' || installed_on::text FROM _sqlx_migrations";
            let before = joined(&catalog.pool, foreign).await;
            catalog.migrate().await.expect("migrate");
            catalog.migrate().await.expect("again");
            assert_eq!(super::MIGRATION_TABLE, "_supply_sqlx_migrations");
            assert_eq!(joined(&catalog.pool, "SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'catalog' ORDER BY column_name").await, "channel,max_output_tokens,model,status,updated_at");
            assert_eq!(joined(&catalog.pool, "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema() AND table_name IN ('_sqlx_migrations', '_supply_sqlx_migrations') ORDER BY table_name").await, "_sqlx_migrations,_supply_sqlx_migrations");
            assert_eq!(joined(&catalog.pool, foreign).await, before);
            assert!(before.starts_with("1,occupied,true,dead,7,"), "{before}");
            let own = joined(&catalog.pool, "SELECT version::text || ',' || description || ',' || encode(checksum, 'hex') FROM _supply_sqlx_migrations").await;
            let mut parts = own.split(',');
            assert_eq!((parts.next(), parts.next()), (Some("1"), Some("catalog")));
            assert_ne!(parts.next(), Some("dead"));
            let listed = row(ListingStatus::Listed, 128, 10, "ch-openai", "gpt-4o-mini");
            catalog.upsert(&listed).await.expect("upsert");
            assert_eq!(catalog.get(&listed.model).await.expect("get"), listed);
            let route = ModelRoute { model: listed.model.clone(), channel: listed.channel.clone(), upstream_model: listed.model.clone() };
            assert_eq!(catalog.lookup(&listed.model).await.expect("lookup"), route);
            assert_eq!(catalog.channels(&listed.model).await.expect("channels"), std::slice::from_ref(&route));
            let mut misses = Vec::new();
            for name in ["gpt-4o", "gpt-4o-mini-2024", "GPT-4o-mini", ""] {
                misses.push(rejection(&catalog.lookup(&ModelId(name.to_owned())).await.expect_err("miss")));
                misses.push(rejection(&catalog.channels(&ModelId(name.to_owned())).await.expect_err("miss")));
            }
            assert_eq!(misses, ["unknown"; 8]);
            let delisted = row(ListingStatus::Delisted, 256, 20, "ch-other", "gpt-4o-mini");
            catalog.upsert(&delisted).await.expect("delist");
            assert_eq!(rejection(&catalog.lookup(&listed.model).await.expect_err("delisted")), "unknown");
            assert_eq!(rejection(&catalog.channels(&listed.model).await.expect_err("delisted")), "unknown");
            assert_eq!(catalog.get(&listed.model).await.expect("kept"), delisted);
            let relisted = row(ListingStatus::Listed, 512, 30, "ch-relisted", "gpt-4o-mini");
            catalog.upsert(&relisted).await.expect("relist");
            let back = ModelRoute { model: relisted.model.clone(), channel: relisted.channel.clone(), upstream_model: relisted.model.clone() };
            assert_ne!(back, route);
            assert_ne!(back.channel, delisted.channel);
            assert_eq!(catalog.lookup(&relisted.model).await.expect("back"), back);
            let channels = catalog.channels(&relisted.model).await.expect("back");
            assert_eq!(channels, std::slice::from_ref(&back));
            assert!(!channels.contains(&route));
            assert_eq!(catalog.get(&relisted.model).await.expect("listed"), relisted);
            assert_eq!(failure(&catalog.get(&ModelId("missing-model".to_owned())).await.expect_err("get")), "missing");
            let mut zero = relisted.clone();
            zero.max_output_tokens = 0;
            assert_eq!(failure(&catalog.upsert(&zero).await.expect_err("zero")), "tokens");
            assert_eq!(catalog.get(&relisted.model).await.expect("unchanged"), relisted);
            let late = row(ListingStatus::Listed, 1, u64::MAX, "ch-openai", "late-model");
            assert_eq!(failure(&catalog.upsert(&late).await.expect_err("clock")), "clock");
            assert_eq!(failure(&catalog.get(&late.model).await.expect_err("no late")), "missing");
            sqlx::query("DROP TABLE catalog").execute(&catalog.pool).await.expect("drop");
            match catalog.lookup(&listed.model).await {
                Err(CatalogError::Storage(StoreError::Database(_))) => {}
                other => panic!("expected storage, got {other:?}"),
            }
            match catalog.channels(&listed.model).await {
                Err(CatalogError::Storage(StoreError::Database(_))) => {}
                other => panic!("expected storage, got {other:?}"),
            }
        });
    }

    async fn migrated() -> PostgresCatalog {
        let pool = crate::testdb::schema_pool(&crate::testdb::database_url()).await;
        let catalog = PostgresCatalog::new(pool);
        catalog.migrate().await.expect("migrate");
        catalog
    }

    fn route_of(record: &CatalogRecord) -> ModelRoute {
        ModelRoute {
            model: record.model.clone(),
            channel: record.channel.clone(),
            upstream_model: record.model.clone(),
        }
    }

    async fn skip_hits(pool: &sqlx::PgPool) -> i64 {
        sqlx::query_scalar("SELECT last_value FROM skip_hits")
            .fetch_one(pool)
            .await
            .expect("hits")
    }

    async fn insert_raw(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, record: &CatalogRecord) {
        let (tokens, updated_at, status) = super::column_values(record).expect("columns");
        sqlx::query("INSERT INTO catalog (model, channel, status, max_output_tokens, updated_at) VALUES ($1, $2, $3, $4, $5)")
            .bind(record.model.0.as_str())
            .bind(record.channel.0.as_str())
            .bind(status)
            .bind(tokens)
            .bind(updated_at)
            .execute(&mut **tx)
            .await
            .expect("insert");
    }

    async fn assert_nul_miss(catalog: &PostgresCatalog, raw: &str) {
        let id = ModelId(raw.to_owned());
        let lookup = rejection(&catalog.lookup(&id).await.expect_err("lookup"));
        let channels = rejection(&catalog.channels(&id).await.expect_err("channels"));
        let get = failure(&catalog.get(&id).await.expect_err("get"));
        assert_eq!((lookup, channels, get), ("unknown", "unknown", "missing"));
    }

    #[test]
    fn zero_row_upsert_reads_back_and_keeps_listed_row() {
        runtime().block_on(async {
            let catalog = migrated().await;
            let listed = row(ListingStatus::Listed, 128, 10, "ch-openai", "gpt-4o-mini");
            catalog.upsert(&listed).await.expect("seed");
            for ddl in [
                "CREATE SEQUENCE skip_hits MINVALUE 0 START WITH 0",
                "SELECT setval('skip_hits', 0, true)",
                "CREATE FUNCTION skip_catalog_write() RETURNS trigger AS $$ BEGIN PERFORM nextval('skip_hits'); RETURN NULL; END; $$ LANGUAGE plpgsql",
                "CREATE TRIGGER catalog_skip_write BEFORE INSERT OR UPDATE ON catalog FOR EACH ROW EXECUTE FUNCTION skip_catalog_write()",
            ] {
                sqlx::query(ddl).execute(&catalog.pool).await.expect("ddl");
            }
            catalog.upsert(&listed).await.expect("already matching");
            assert_eq!(skip_hits(&catalog.pool).await, 1);
            assert_eq!(catalog.get(&listed.model).await.expect("kept"), listed);

            let delisted = row(ListingStatus::Delisted, 256, 20, "ch-other", "gpt-4o-mini");
            let error = catalog.upsert(&delisted).await.expect_err("stale");
            assert!(matches!(error, StoreError::Database(_)));
            assert!(format!("{error:?}").contains("upsert did not reach the target state"));
            assert_eq!(skip_hits(&catalog.pool).await, 3);
            assert_eq!(catalog.get(&listed.model).await.expect("still"), listed);
            let route = route_of(&listed);
            assert_eq!(catalog.lookup(&listed.model).await.expect("lookup"), route);
            assert_eq!(catalog.channels(&listed.model).await.expect("ch"), [route]);

            let missing = row(ListingStatus::Listed, 64, 15, "ch-openai", "ghost-model");
            let error = catalog.upsert(&missing).await.expect_err("missing");
            assert_eq!(failure(&error), "missing");
            assert_eq!(skip_hits(&catalog.pool).await, 5);
            let absent = catalog.get(&missing.model).await.expect_err("absent");
            assert_eq!(failure(&absent), "missing");
        });
    }

    #[test]
    fn final_fetch_commits_matching_target_and_rolls_back_misses() {
        runtime().block_on(async {
            let catalog = migrated().await;
            let target = row(ListingStatus::Delisted, 256, 20, "ch-other", "gpt-4o-mini");
            let mut tx = catalog.pool.begin().await.expect("begin");
            insert_raw(&mut tx, &target).await;
            finish_missed(tx, Some(&target), &target).await.expect("ok");
            assert_eq!(catalog.get(&target.model).await.expect("saved"), target);

            let stale = row(ListingStatus::Listed, 128, 10, "ch-openai", "gpt-4o-mini");
            let sentinel = row(ListingStatus::Listed, 64, 5, "ch-openai", "sentinel-model");
            for (read, expect_stale) in [(None, false), (Some(stale), true)] {
                let mut conn = catalog.pool.acquire().await.expect("acquire");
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
                insert_raw(&mut tx, &sentinel).await;
                let err = finish_missed(tx, read.as_ref(), &target)
                    .await
                    .expect_err("err");
                let stale_msg =
                    format!("{err:?}").contains("upsert did not reach the target state");
                assert_eq!(
                    (
                        matches!(err, StoreError::Database(_)),
                        matches!(err, StoreError::NotFound),
                        stale_msg
                    ),
                    (expect_stale, !expect_stale, expect_stale)
                );
                let released: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1, 1)")
                    .bind(pid)
                    .fetch_one(&catalog.pool)
                    .await
                    .expect("try lock");
                assert!(released);
                drop(conn);
                let rolled = catalog.get(&sentinel.model).await.expect_err("rolled back");
                assert_eq!(failure(&rolled), "missing");
            }
        });
    }

    #[test]
    fn nul_model_id_is_treated_as_miss_before_binding() {
        runtime().block_on(async {
            let catalog = migrated().await;
            let listed = row(ListingStatus::Listed, 128, 10, "ch-openai", "gpt-4o-mini");
            catalog.upsert(&listed).await.expect("seed");
            let route = route_of(&listed);
            assert_eq!(catalog.lookup(&listed.model).await.expect("lookup"), route);
            assert_eq!(catalog.channels(&listed.model).await.expect("ch"), [route]);
            for raw in ["\0", "gpt-4o-mini\0", "gpt-4o\0mini"] {
                assert_nul_miss(&catalog, raw).await;
            }
            sqlx::query("DROP TABLE catalog")
                .execute(&catalog.pool)
                .await
                .expect("drop");
            assert_nul_miss(&catalog, "gpt-4o\0mini").await;
            let err = catalog.lookup(&listed.model).await.expect_err("db");
            assert_eq!(rejection(&err), "storage");
        });
    }

    #[test]
    fn lists_only_listed_models_in_stable_ascending_order() {
        runtime().block_on(async {
            let catalog = migrated().await;
            assert_eq!(catalog.list_listed().await.expect("empty"), Vec::new());

            let delisted_a = row(ListingStatus::Delisted, 100, 1, "ch-a", "only-delisted-a");
            let delisted_b = row(ListingStatus::Delisted, 200, 2, "ch-b", "b-delisted");
            catalog.upsert(&delisted_a).await.expect("delisted a");
            catalog.upsert(&delisted_b).await.expect("delisted b");
            assert_eq!(
                catalog.list_listed().await.expect("only delisted"),
                Vec::new()
            );

            let r_o1 = row(ListingStatus::Listed, 4096, 10, "ch-o", "o1-mini");
            let r_gpt_mini = row(ListingStatus::Listed, 2048, 11, "ch-a", "gpt-4o-mini");
            let r_under = row(ListingStatus::Listed, 512, 12, "ch-u", "a_model");
            let r_upper = row(ListingStatus::Listed, 1024, 13, "ch-g", "GPT-4o-mini");
            let r_gpt = row(ListingStatus::Listed, 8192, 14, "ch-a", "gpt-4o");
            let r_dash = row(ListingStatus::Listed, 256, 15, "ch-d", "a-model");
            let r_claude = row(ListingStatus::Listed, 4096, 16, "ch-c", "claude-3-5-sonnet");
            let r_del_z = row(ListingStatus::Delisted, 64, 17, "ch-z", "Z-delisted");
            for item in [
                &r_o1,
                &r_gpt_mini,
                &r_del_z,
                &r_under,
                &r_upper,
                &r_gpt,
                &r_dash,
                &r_claude,
            ] {
                catalog.upsert(item).await.expect("seed");
            }

            let expected = vec![
                r_upper.clone(),
                r_dash.clone(),
                r_under.clone(),
                r_claude.clone(),
                r_gpt.clone(),
                r_gpt_mini.clone(),
                r_o1.clone(),
            ];
            let first = catalog.list_listed().await.expect("first");
            let second = catalog.list_listed().await.expect("second");
            assert_eq!(first, expected);
            assert_eq!(second, first);

            let delist_gpt = row(ListingStatus::Delisted, 8192, 20, "ch-a", "gpt-4o");
            let relist_b = row(ListingStatus::Listed, 300, 21, "ch-relisted", "b-delisted");
            catalog.upsert(&delist_gpt).await.expect("delist gpt");
            catalog.upsert(&relist_b).await.expect("relist b");
            assert_eq!(
                catalog.list_listed().await.expect("after transitions"),
                vec![r_upper, r_dash, r_under, relist_b, r_claude, r_gpt_mini, r_o1]
            );
            assert_eq!(
                catalog.get(&delist_gpt.model).await.expect("get"),
                delist_gpt
            );

            sqlx::query("DROP TABLE catalog")
                .execute(&catalog.pool)
                .await
                .expect("drop");
            assert!(matches!(
                catalog.list_listed().await,
                Err(StoreError::Database(_))
            ));
        });
    }

    #[test]
    fn list_listed_propagates_corrupted_row_errors() {
        runtime().block_on(async {
            let catalog = migrated().await;
            for ddl in [
                "ALTER TABLE catalog DROP CONSTRAINT catalog_status_check",
                "ALTER TABLE catalog DROP CONSTRAINT catalog_max_output_tokens_check",
                "ALTER TABLE catalog DROP CONSTRAINT catalog_updated_at_check",
            ] {
                sqlx::query(ddl).execute(&catalog.pool).await.expect("ddl");
            }
            let valid = row(ListingStatus::Listed, 128, 10, "ch-openai", "a-valid");
            catalog.upsert(&valid).await.expect("seed valid");

            let bad_insert = "INSERT INTO catalog (model, channel, status, max_output_tokens, updated_at) VALUES ($1, 'ch-bad', $2, $3, $4)";
            sqlx::query(bad_insert)
                .bind("z-bad-status")
                .bind("archived")
                .bind(128_i64)
                .bind(10_i64)
                .execute(&catalog.pool)
                .await
                .expect("bad status");
            assert!(matches!(
                catalog.list_listed().await,
                Err(StoreError::UnknownStatus)
            ));
            sqlx::query("DELETE FROM catalog WHERE model = 'z-bad-status'")
                .execute(&catalog.pool)
                .await
                .expect("clean status");

            for bad_tokens in [0_i64, -1_i64] {
                sqlx::query(bad_insert)
                    .bind("z-bad-tokens")
                    .bind("listed")
                    .bind(bad_tokens)
                    .bind(10_i64)
                    .execute(&catalog.pool)
                    .await
                    .expect("bad tokens");
                assert!(matches!(
                    catalog.list_listed().await,
                    Err(StoreError::InvalidMaxOutputTokens)
                ));
                assert!(matches!(
                    catalog.get(&ModelId("z-bad-tokens".to_owned())).await,
                    Err(StoreError::InvalidMaxOutputTokens)
                ));
                sqlx::query("DELETE FROM catalog WHERE model = 'z-bad-tokens'")
                    .execute(&catalog.pool)
                    .await
                    .expect("clean tokens");
            }

            sqlx::query(bad_insert)
                .bind("z-bad-clock")
                .bind("listed")
                .bind(128_i64)
                .bind(-1_i64)
                .execute(&catalog.pool)
                .await
                .expect("bad clock");
            assert!(matches!(
                catalog.list_listed().await,
                Err(StoreError::ClockOutOfRange)
            ));
            sqlx::query("DELETE FROM catalog WHERE model = 'z-bad-clock'")
                .execute(&catalog.pool)
                .await
                .expect("clean clock");

            assert_eq!(catalog.list_listed().await.expect("recovered"), vec![valid]);
        });
    }
}
