use std::future::Future;

use kernel::model::{ChannelId, ModelId, UnixMillis};
use sqlx::migrate::{Migration, MigrationType, Migrator};
use sqlx::{Row, SqlSafeStr};
use supply::errors::{CatalogError, CatalogRejection};
use supply::model::ModelRoute;
use supply::ports::{Catalog, Listings};

use crate::StoreError;

/// 目录里一个模型的上架状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListingStatus {
    Listed,
    Delisted,
}

/// 目录表的一行：模型原文、渠道原文、上架状态、最大输出 token 数、调用方传入的更新时间。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogRecord {
    pub model: ModelId,
    pub channel: ChannelId,
    pub status: ListingStatus,
    pub max_output_tokens: u64,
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
        tx.rollback().await.map_err(database)?;
        if missed.is_none() {
            Err(StoreError::NotFound)
        } else {
            Err(database(sqlx::Error::Protocol(
                "upsert did not reach the target state".into(),
            )))
        }
    }

    /// 按 `ModelId` 精确读取一行，包括已下架。
    ///
    /// # Errors
    ///
    /// 没有这一行时返回 [`StoreError::NotFound`]。读到无法识别的状态时返回 [`StoreError::UnknownStatus`]。时间放不进范围时返回 [`StoreError::ClockOutOfRange`]。token 数不合法时返回 [`StoreError::InvalidMaxOutputTokens`]。数据库失败时返回 [`StoreError::Database`]。
    pub async fn get(&self, model: &ModelId) -> Result<CatalogRecord, StoreError> {
        fetch(&self.pool, model).await?.ok_or(StoreError::NotFound)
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

async fn fetch<'e, E>(executor: E, model: &ModelId) -> Result<Option<CatalogRecord>, StoreError>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    let row = sqlx::query("SELECT model, channel, status, max_output_tokens, updated_at FROM catalog WHERE model = $1")
    .bind(model.0.as_str())
    .fetch_optional(executor)
    .await
    .map_err(database)?;
    let Some(row) = row else { return Ok(None) };
    let status: String = row.try_get("status").map_err(database)?;
    let tokens: i64 = row.try_get("max_output_tokens").map_err(database)?;
    let updated_at: i64 = row.try_get("updated_at").map_err(database)?;
    Ok(Some(CatalogRecord {
        model: ModelId(row.try_get("model").map_err(database)?),
        channel: ChannelId(row.try_get("channel").map_err(database)?),
        status: match status.as_str() {
            "listed" => ListingStatus::Listed,
            "delisted" => ListingStatus::Delisted,
            _ => return Err(StoreError::UnknownStatus),
        },
        max_output_tokens: u64::try_from(tokens).map_err(|_| StoreError::InvalidMaxOutputTokens)?,
        updated_at: UnixMillis(u64::try_from(updated_at).map_err(|_| StoreError::ClockOutOfRange)?),
    }))
}

fn database(error: sqlx::Error) -> StoreError {
    StoreError::Database(Box::new(error))
}

#[cfg(test)]
mod tests {
    use kernel::model::{ChannelId, ModelId, UnixMillis};
    use supply::errors::{CatalogError, CatalogRejection};
    use supply::model::ModelRoute;
    use supply::ports::{Catalog, Listings};

    use super::{accept_write, CatalogRecord, ListingStatus, PostgresCatalog, WriteMiss};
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
}
