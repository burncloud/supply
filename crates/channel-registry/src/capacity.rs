//! 显式启用的供应商目录和渠道准入。容量按并发请求计，配额单位由调用方定义。
//! 使用数据库时钟，只有尚未派发的预留可以自动过期。

mod admission;
mod binding;
pub use admission::{Request, State};

use kernel::model::ChannelId;
use sqlx::migrate::{Migration, MigrationType, Migrator};
use sqlx::{PgPool, Row, SqlSafeStr};

/// 供应主体及责任人。标识与版本由可信管理方提供。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Supplier {
    /// 主体标识。
    pub id: String,
    /// 展示名称。
    pub name: String,
    /// 责任人标识。
    pub owner_id: String,
    /// 是否允许新请求。
    pub enabled: bool,
    /// 可信管理端分配的正数递增版本。
    pub revision: i64,
}

/// 平台注册后不可跨供应商转移。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Platform {
    /// 主体标识。
    pub id: String,
    /// 所属供应商。
    pub supplier_id: String,
    /// 是否允许新请求。
    pub enabled: bool,
    /// 可信管理端分配的正数递增版本。
    pub revision: i64,
}

/// 配额是渠道累计上限。修改版本保留原有消耗和在途预留。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    /// 原渠道登记标识。
    pub channel: ChannelId,
    /// 所属平台。
    pub platform_id: String,
    /// 是否允许新请求。
    pub enabled: bool,
    /// 实际可用并发上限。
    pub physical: Option<i64>,
    /// 承诺并发上限。
    pub committed: Option<i64>,
    /// 累计可用额度上限。
    pub quota: Option<i64>,
    /// 健康证明失效的 Unix 毫秒时刻。
    pub healthy_until_ms: Option<i64>,
    /// 可信管理端分配的正数递增版本。
    pub revision: i64,
}

/// 受控准入的拒绝原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Blocked {
    /// 已有渠道登记，但未配置准入。
    RegisteredOnly,
    /// 渠道账号发生变更。
    RegistrationChanged,
    /// 供应商已停用。
    SupplierDisabled,
    /// 平台已停用。
    PlatformDisabled,
    /// 渠道已停用。
    ChannelDisabled,
    /// 健康证明缺失或失效。
    UnknownHealth,
    /// 容量或配额未知。
    UnknownLimits,
    /// 可分配并发位不足。
    Full,
    /// 剩余额度不足。
    Exhausted,
}

/// 未配置时只有注册状态，不推断任何可用额度。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    /// 渠道限制及配置版本。
    pub limits: Option<Limits>,
    /// 所属供应商。
    pub supplier_id: Option<String>,
    /// 单个单位的新申请不能通过的首要原因。
    pub blocked: Option<Blocked>,
    /// 本次快照使用的数据库时刻。
    pub observed_ms: i64,
    /// 预留和派发中的请求数。
    pub active: i64,
    /// 待确认的总额度。
    pub reserved: i64,
    /// 已结算的总额度。
    pub consumed: i64,
}

/// 存储错误不包含密钥、账户原文或数据库连接信息。
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    /// 参数或时间无效。
    #[error("参数或时间无效")]
    Invalid,
    /// 缺少登记或引用。
    #[error("缺少登记或引用")]
    Missing,
    /// 版本、归属或幂等参数冲突。
    #[error("版本、归属或幂等参数冲突")]
    Conflict,
    /// 渠道不可用。
    #[error("渠道不可用")]
    Blocked(Blocked),
    /// 请求状态不允许此操作。
    #[error("请求状态不允许此操作")]
    Transition,
    /// 数据库迁移失败。
    #[error("数据库迁移失败")]
    Migration,
    /// 数据库操作失败。
    #[error("数据库操作失败")]
    Database,
}

impl From<sqlx::Error> for Error {
    fn from(value: sqlx::Error) -> Self {
        match value
            .as_database_error()
            .and_then(sqlx::error::DatabaseError::constraint)
        {
            Some("supply_revision") => return Self::Conflict,
            Some("supply_active_parent") => return Self::Blocked(Blocked::SupplierDisabled),
            Some("supply_dispatch_deadline") => return Self::Transition,
            Some("supply_dispatch_health") => return Self::Blocked(Blocked::UnknownHealth),
            _ => {}
        }
        if value
            .as_database_error()
            .is_some_and(sqlx::error::DatabaseError::is_foreign_key_violation)
        {
            Self::Missing
        } else {
            Self::Database
        }
    }
}

fn validate(values: &[&str]) -> Result<(), Error> {
    if values
        .iter()
        .any(|s| s.trim().is_empty() || s.len() > 256 || s.chars().any(char::is_control))
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn changed(count: u64) -> Result<(), Error> {
    if count == 1 {
        Ok(())
    } else {
        Err(Error::Conflict)
    }
}

/// 在已有渠道登记池上启用独立的供应控制。
#[derive(Clone)]
pub struct Control {
    pool: PgPool,
    registrations:
        Option<std::sync::Arc<std::collections::BTreeMap<String, crate::ChannelRegistration>>>,
}

impl Control {
    /// 使用已有 PostgreSQL 连接池。
    #[must_use]
    pub const fn new(pool: PgPool) -> Self {
        Self {
            pool,
            registrations: None,
        }
    }

    /// 绑定已核准的渠道登记快照。变更后需重新核准，旧实例仍能结清已派发请求。
    ///
    /// # Errors
    /// 拒绝空清单和重复渠道。
    pub fn with_registrations(
        mut self,
        records: Vec<crate::ChannelRegistration>,
    ) -> Result<Self, Error> {
        let count = records.len();
        let map: std::collections::BTreeMap<_, _> =
            records.into_iter().map(|r| (r.id.0.clone(), r)).collect();
        if count == 0 || map.len() != count {
            return Err(Error::Invalid);
        }
        self.registrations = Some(std::sync::Arc::new(map));
        Ok(self)
    }

    /// 需先执行原渠道登记迁移。单独的记录表不改变原迁移链。
    ///
    /// # Errors
    /// 缺少登记表、校验失败或数据库不可用时拒绝。
    pub async fn migrate(&self) -> Result<(), Error> {
        let mut m = Migrator::with_migrations(vec![
            Migration::new(
                1,
                "supply_capacity".into(),
                MigrationType::Simple,
                include_str!("capacity/migrations/0001_supply_capacity.sql").into_sql_str(),
                false,
            ),
            Migration::new(
                2,
                "dispatch_binding".into(),
                MigrationType::Simple,
                include_str!("capacity/migrations/0002_dispatch_binding.sql").into_sql_str(),
                false,
            ),
            Migration::new(
                3,
                "dispatch_window".into(),
                MigrationType::Simple,
                include_str!("capacity/migrations/0003_dispatch_window.sql").into_sql_str(),
                false,
            ),
        ]);
        m.dangerous_set_table_name("_supply_capacity_sqlx_migrations");
        m.run(&self.pool).await.map_err(|_| Error::Migration)?;
        let mut m = Migrator::with_migrations(vec![Migration::new(
            1,
            "registry_history".into(),
            MigrationType::Simple,
            include_str!("capacity/migrations/registry_history.sql").into_sql_str(),
            false,
        )]);
        m.dangerous_set_table_name("_supply_registry_sqlx_migrations");
        m.run(&self.pool).await.map_err(|_| Error::Migration)
    }

    /// 登记或更新责任人、名称和状态。相同版本只接受完全相同的值。
    ///
    /// # Errors
    /// 拒绝无效输入、旧版本、跳号更新和存储失败。
    pub async fn supplier(&self, s: &Supplier) -> Result<(), Error> {
        validate(&[&s.id, &s.name, &s.owner_id])?;
        if s.revision <= 0 {
            return Err(Error::Invalid);
        }
        let r = sqlx::query("INSERT INTO supply_suppliers AS old (id,name,owner_id,enabled,revision)
            VALUES ($1,$2,$3,$4,$5) ON CONFLICT (id) DO UPDATE SET
            name=$2, owner_id=$3, enabled=$4, revision=$5
            WHERE old.revision < $5 OR (old.revision,old.name,old.owner_id,old.enabled)=($5,$2,$3,$4)")
            .bind(&s.id).bind(&s.name).bind(&s.owner_id).bind(s.enabled).bind(s.revision)
            .execute(&self.pool).await?;
        changed(r.rows_affected())
    }

    /// 查询供应商的责任人和当前状态。
    ///
    /// # Errors
    /// 标识无效、未登记或数据库不可用时拒绝。
    pub async fn get_supplier(&self, id: &str) -> Result<Supplier, Error> {
        validate(&[id])?;
        let row =
            sqlx::query("SELECT name,owner_id,enabled,revision FROM supply_suppliers WHERE id=$1")
                .bind(id)
                .fetch_optional(&self.pool)
                .await?
                .ok_or(Error::Missing)?;
        Ok(Supplier {
            id: id.to_owned(),
            name: row.try_get("name")?,
            owner_id: row.try_get("owner_id")?,
            enabled: row.try_get("enabled")?,
            revision: row.try_get("revision")?,
        })
    }

    /// 将平台绑定到现有供应商，或发布更新的启停版本。
    ///
    /// # Errors
    /// 拒绝转移归属，在停用供应商下登记或启用平台，无效输入、异常版本及存储失败。
    pub async fn platform(&self, p: &Platform) -> Result<(), Error> {
        validate(&[&p.id, &p.supplier_id])?;
        if p.revision <= 0 {
            return Err(Error::Invalid);
        }
        let r = sqlx::query("INSERT INTO supply_platforms AS old (id,supplier_id,enabled,revision)
            VALUES ($1,$2,$3,$4) ON CONFLICT (id) DO UPDATE SET enabled=$3,revision=$4
            WHERE old.supplier_id=$2 AND (old.revision < $4 OR (old.revision=$4 AND old.enabled=$3))")
            .bind(&p.id).bind(&p.supplier_id).bind(p.enabled).bind(p.revision)
            .execute(&self.pool).await?;
        changed(r.rows_affected())
    }

    /// 读取平台的供应商归属及启停状态。
    ///
    /// # Errors
    /// 拒绝无效或不存在的标识及存储失败。
    pub async fn get_platform(&self, id: &str) -> Result<Platform, Error> {
        validate(&[id])?;
        let row =
            sqlx::query("SELECT supplier_id,enabled,revision FROM supply_platforms WHERE id=$1")
                .bind(id)
                .fetch_optional(&self.pool)
                .await?
                .ok_or(Error::Missing)?;
        Ok(Platform {
            id: id.to_owned(),
            supplier_id: row.try_get("supplier_id")?,
            enabled: row.try_get("enabled")?,
            revision: row.try_get("revision")?,
        })
    }

    /// 创建一次渠道登记。完全相同的重试成功，已有记录的任意变更都拒绝。
    ///
    /// # Errors
    /// 拒绝无效字段、已有不同登记或数据库错误。
    pub async fn register_once(&self, record: &crate::ChannelRegistration) -> Result<(), Error> {
        validate(&[&record.id.0, &record.account.0, &record.key_ref.0])?;
        let at = crate::store::prepare(record).map_err(|_| Error::Invalid)?;
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO channel_registry (id,kind,account,key_ref,updated_at)
            VALUES ($1,$2,$3,$4,$5) ON CONFLICT (id) DO NOTHING",
        )
        .bind(&record.id.0)
        .bind(record.kind.label())
        .bind(&record.account.0)
        .bind(&record.key_ref.0)
        .bind(at)
        .execute(&mut *tx)
        .await?;
        let matches: Option<bool> = sqlx::query_scalar(
            "SELECT (kind,account,key_ref,updated_at)=($2,$3,$4,$5) FROM channel_registry WHERE id=$1 FOR SHARE"
        ).bind(&record.id.0).bind(record.kind.label()).bind(&record.account.0).bind(&record.key_ref.0).bind(at)
            .fetch_optional(&mut *tx).await?;
        if matches != Some(true) {
            return Err(Error::Conflict);
        }
        tx.commit().await?;
        Ok(())
    }

    /// 锁定渠道后先比对调用方指定的账户，再更新该账户的限制。
    ///
    /// # Errors
    /// 账户不匹配或参数、版本、存储有误时拒绝。
    pub async fn configure_for(&self, l: &Limits, account: &crate::Account) -> Result<(), Error> {
        validate(&[&account.0])?;
        self.configure_checked(l, Some(account)).await
    }

    /// 为已有渠道配置容量与累计配额。账户变更必须经更高版本确认。
    ///
    /// # Errors
    /// 拒绝负数、未知引用、归属变更、版本冲突或存储失败。
    pub async fn configure(&self, l: &Limits) -> Result<(), Error> {
        self.configure_checked(l, None).await
    }

    async fn configure_checked(
        &self,
        l: &Limits,
        account: Option<&crate::Account>,
    ) -> Result<(), Error> {
        validate(&[&l.channel.0, &l.platform_id])?;
        if l.revision <= 0
            || [l.physical, l.committed, l.quota, l.healthy_until_ms]
                .into_iter()
                .flatten()
                .any(|v| v < 0)
        {
            return Err(Error::Invalid);
        }
        let mut tx = self.pool.begin().await?;
        let digest = lock_channel(&mut tx, &l.channel).await?;
        if let Some(expected) = account {
            let matches: bool =
                sqlx::query_scalar("SELECT account = $2 FROM channel_registry WHERE id=$1")
                    .bind(&l.channel.0)
                    .bind(&expected.0)
                    .fetch_one(&mut *tx)
                    .await?;
            if !matches {
                return Err(Error::Conflict);
            }
        }
        let result = sqlx::query("INSERT INTO supply_channel_limits AS old
            (channel,platform_id,enabled,physical,committed,quota,healthy_until_ms,account_digest,revision)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (channel) DO UPDATE SET enabled=$3,physical=$4,committed=$5,quota=$6,
                healthy_until_ms=$7,account_digest=$8,revision=$9
            WHERE old.platform_id=$2 AND (old.revision < $9 OR
                (old.revision,old.enabled,old.physical,old.committed,old.quota,old.healthy_until_ms,old.account_digest)
                IS NOT DISTINCT FROM ($9,$3,$4,$5,$6,$7,$8))")
            .bind(&l.channel.0).bind(&l.platform_id).bind(l.enabled).bind(l.physical).bind(l.committed)
            .bind(l.quota).bind(l.healthy_until_ms).bind(digest).bind(l.revision).execute(&mut *tx).await?;
        changed(result.rows_affected())?;
        tx.commit().await?;
        Ok(())
    }
}

async fn lock_channel(
    conn: &mut sqlx::PgConnection,
    channel: &ChannelId,
) -> Result<Vec<u8>, Error> {
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *conn)
        .await?;
    sqlx::query_scalar(
        "SELECT sha256(convert_to(account,'UTF8')) FROM channel_registry WHERE id=$1 FOR UPDATE",
    )
    .bind(&channel.0)
    .fetch_optional(conn)
    .await?
    .ok_or(Error::Missing)
}

#[cfg(test)]
mod tests;
