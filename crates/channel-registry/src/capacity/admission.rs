use kernel::model::ChannelId;
use sqlx::{PgConnection, Row};

use super::binding::Binding;
use super::{changed, lock_channel, validate, Blocked, Control, Error, Limits, Status};

/// 幂等键在渠道和客户范围内唯一。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    /// 选定渠道。
    pub channel: ChannelId,
    /// 调用方认证的客户。
    pub customer: String,
    /// 客户请求标识。
    pub request: String,
}

/// 预留记录的持久状态。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    /// 已预留，不可直接派发。
    Pending,
    /// 已取得唯一派发许可，等待核实用量。
    Running,
    /// 派发前超时。
    Expired,
    /// 主动撤销，未派发。
    Released,
    /// 按已确认用量结算。
    Settled(i64),
}

struct Reservation {
    units: i64,
    expires_ms: i64,
    state: State,
    digest: Vec<u8>,
    bound: bool,
}

#[derive(Clone, Copy)]
enum Operation<'a> {
    Inspect,
    Reserve(i64, i64),
    Start(Option<Binding<'a>>),
    Release,
    Settle(i64),
}

impl Status {
    fn check(&self, slots: i64, units: i64) -> Result<(), Blocked> {
        if let Some(reason) = self.blocked {
            return Err(reason);
        }
        let Some(Limits {
            physical: Some(physical),
            committed: Some(committed),
            quota: Some(quota),
            ..
        }) = self.limits
        else {
            return Err(Blocked::UnknownLimits);
        };
        if physical.min(committed) - self.active < slots {
            return Err(Blocked::Full);
        }
        if quota - self.consumed < self.reserved || quota - self.consumed - self.reserved < units {
            return Err(Blocked::Exhausted);
        }
        Ok(())
    }
}

async fn clock(conn: &mut PgConnection) -> Result<i64, Error> {
    Ok(
        sqlx::query_scalar("SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint")
            .fetch_one(conn)
            .await?,
    )
}

async fn verify_window(
    conn: &mut PgConnection,
    status: &Status,
    deadline: i64,
) -> Result<(), Error> {
    let now = clock(conn).await?;
    if deadline <= now {
        return Err(Error::Transition);
    }
    if status
        .limits
        .as_ref()
        .and_then(|l| l.healthy_until_ms)
        .is_none_or(|end| end <= now)
    {
        return Err(Error::Blocked(Blocked::UnknownHealth));
    }
    Ok(())
}

async fn snapshot(
    conn: &mut PgConnection,
    channel: &ChannelId,
    digest: &[u8],
) -> Result<Status, Error> {
    let policy = sqlx::query(
        "SELECT l.*,p.supplier_id,p.enabled AS platform_enabled,s.enabled AS supplier_enabled
        FROM supply_channel_limits l JOIN supply_platforms p ON l.platform_id=p.id
        JOIN supply_suppliers s ON p.supplier_id=s.id WHERE channel=$1 FOR SHARE OF l,p,s",
    )
    .bind(&channel.0)
    .fetch_optional(&mut *conn)
    .await?;
    let now = clock(conn).await?;
    let Some(row) = policy else {
        return Ok(Status {
            limits: None,
            supplier_id: None,
            blocked: Some(Blocked::RegisteredOnly),
            observed_ms: now,
            active: 0,
            reserved: 0,
            consumed: 0,
        });
    };
    let limits = Limits {
        channel: channel.clone(),
        platform_id: row.try_get("platform_id")?,
        enabled: row.try_get("enabled")?,
        physical: row.try_get("physical")?,
        committed: row.try_get("committed")?,
        quota: row.try_get("quota")?,
        healthy_until_ms: row.try_get("healthy_until_ms")?,
        revision: row.try_get("revision")?,
    };
    let blocked = if row.try_get::<Vec<u8>, _>("account_digest")? != digest {
        Some(Blocked::RegistrationChanged)
    } else if !row.try_get::<bool, _>("supplier_enabled")? {
        Some(Blocked::SupplierDisabled)
    } else if !row.try_get::<bool, _>("platform_enabled")? {
        Some(Blocked::PlatformDisabled)
    } else if !limits.enabled {
        Some(Blocked::ChannelDisabled)
    } else if limits.healthy_until_ms.is_none_or(|t| t <= now) {
        Some(Blocked::UnknownHealth)
    } else {
        None
    };
    sqlx::query(
        "UPDATE supply_reservations SET state='expired'
        WHERE channel=$1 AND state='pending' AND expires_ms <= $2",
    )
    .bind(&channel.0)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    let sums = sqlx::query(
        "SELECT count(*) FILTER (WHERE state IN ('pending','running')) AS active,
        COALESCE(sum(units) FILTER (WHERE state IN ('pending','running')),0)::bigint AS reserved,
        COALESCE(sum(consumed),0)::bigint AS consumed FROM supply_reservations WHERE channel=$1",
    )
    .bind(&channel.0)
    .fetch_one(conn)
    .await?;
    Ok(Status {
        limits: Some(limits),
        supplier_id: Some(row.try_get("supplier_id")?),
        blocked,
        observed_ms: now,
        active: sums.try_get("active")?,
        reserved: sums.try_get("reserved")?,
        consumed: sums.try_get("consumed")?,
    })
}

async fn load(conn: &mut PgConnection, id: &Request) -> Result<Option<Reservation>, Error> {
    let Some(row) = sqlx::query(
        "SELECT state,units,expires_ms,consumed,account_digest,dispatch_trace IS NOT NULL AS bound FROM supply_reservations
        WHERE channel=$1 AND customer=$2 AND request=$3 FOR UPDATE",
    )
    .bind(&id.channel.0)
    .bind(&id.customer)
    .bind(&id.request)
    .fetch_optional(conn)
    .await?
    else {
        return Ok(None);
    };
    let state = match row.try_get::<&str, _>("state")? {
        "pending" => State::Pending,
        "running" => State::Running,
        "expired" => State::Expired,
        "released" => State::Released,
        "settled" => State::Settled(row.try_get("consumed")?),
        _ => return Err(Error::Database),
    };
    Ok(Some(Reservation {
        state,
        units: row.try_get("units")?,
        expires_ms: row.try_get("expires_ms")?,
        digest: row.try_get("account_digest")?,
        bound: row.try_get("bound")?,
    }))
}

impl Control {
    async fn verify_registration(
        &self,
        tx: &mut PgConnection,
        channel: &ChannelId,
    ) -> Result<(), Error> {
        let Some(records) = &self.registrations else {
            return Ok(());
        };
        let expected = records.get(&channel.0).ok_or(Error::Missing)?;
        let current = crate::store::fetch(tx, channel)
            .await
            .map_err(|_| Error::Database)?;
        if current.as_ref() != Some(expected) {
            return Err(Error::Blocked(Blocked::RegistrationChanged));
        }
        Ok(())
    }

    /// 回收过期预留并读取渠道。可用表示还能容纳一项、一个单位。
    ///
    /// # Errors
    /// 拒绝无效或不存在的渠道及存储失败。
    pub async fn status(&self, channel: &ChannelId) -> Result<Status, Error> {
        validate(&[&channel.0])?;
        let mut tx = self.pool.begin().await?;
        let digest = lock_channel(&mut tx, channel).await?;
        let mut status = snapshot(&mut tx, channel, &digest).await?;
        status.blocked = match self.verify_registration(&mut tx, channel).await {
            Ok(()) => status.check(1, 1).err(),
            Err(Error::Blocked(reason)) => Some(reason),
            Err(e) => return Err(e),
        };
        tx.commit().await?;
        Ok(status)
    }

    /// 占一个并发位和指定额度。截止时刻为 Unix 毫秒。重复提交返回持久状态。
    ///
    /// # Errors
    /// 拒绝参数冲突、新请求已过期、渠道不可用、用量越界或存储失败。
    pub async fn reserve(&self, id: &Request, units: i64, expires_ms: i64) -> Result<State, Error> {
        if units <= 0 || expires_ms <= 0 {
            return Err(Error::Invalid);
        }
        self.apply(id, Operation::Reserve(units, expires_ms)).await
    }

    /// 读取请求，必要时将未派发记录转为过期。
    ///
    /// # Errors
    /// 拒绝无效或未知请求及存储失败。
    pub async fn state(&self, id: &Request) -> Result<State, Error> {
        self.apply(id, Operation::Inspect).await
    }

    /// 复检后只允许首个调用者派发。任何错误均不可向上游发送请求。
    ///
    /// # Errors
    /// 拒绝已派发、已过期、已终止、渠道不可用、未知或存储失败。
    pub async fn start(&self, id: &Request) -> Result<(), Error> {
        self.apply(id, Operation::Start(None)).await.map(drop)
    }

    /// 仅允许单次请求预留。通过准入复检后，在同一事务内记录派发 UUID 和冻结令牌摘要。
    /// 成功返回才允许向上游发出请求。此后只能以匹配的派发和冻结标识核销。
    ///
    /// # Errors
    /// 拒绝非规范小写 UUID、空冻结标识、重复派发、过期、容量不足及存储失败。
    pub async fn start_bound(&self, id: &Request, trace: &str, hold: &str) -> Result<(), Error> {
        let binding = Binding::new(trace, hold)?;
        self.apply(id, Operation::Start(Some(binding)))
            .await
            .map(drop)
    }

    /// 在调用方事务内复检准入并绑定派发，便于和回查记录一起提交。
    /// 需传入同一数据库中新开且尚未执行语句的事务，以设置隔离级别。
    /// 保持 `supply_dispatch_window` 约束延迟执行，以便在后续写入结束后复核两个期限。
    /// 任何错误都必须回滚整个事务。仅在事务提交成功后才可派发。
    ///
    /// # Errors
    /// 拒绝无效绑定、非单次预留、重复派发、过期、渠道不可用及存储失败。
    pub async fn start_bound_in(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        id: &Request,
        trace: &str,
        hold: &str,
    ) -> Result<(), Error> {
        let binding = Binding::new(trace, hold)?;
        validate(&[&id.channel.0, &id.customer, &id.request])?;
        self.apply_in(tx, id, Operation::Start(Some(binding)))
            .await
            .map(drop)
    }

    /// 取消尚未派发的预留。重复撤销不重复释放。
    ///
    /// # Errors
    /// 拒绝已派发、已结算、未知或存储失败。
    pub async fn release(&self, id: &Request) -> Result<State, Error> {
        self.apply(id, Operation::Release).await
    }

    /// 核实后确认用量并返还差额。结果不明时保持在途状态。
    ///
    /// # Errors
    /// 拒绝未派发、超过预留、用量冲突、未知或存储失败。
    pub async fn settle(&self, id: &Request, consumed: i64) -> Result<State, Error> {
        if consumed < 0 {
            return Err(Error::Invalid);
        }
        self.apply(id, Operation::Settle(consumed)).await
    }

    async fn apply(&self, id: &Request, op: Operation<'_>) -> Result<State, Error> {
        validate(&[&id.channel.0, &id.customer, &id.request])?;
        let mut tx = self.pool.begin().await?;
        let outcome = self.apply_in(&mut tx, id, op).await?;
        tx.commit().await?;
        Ok(outcome)
    }

    async fn apply_in(
        &self,
        tx: &mut PgConnection,
        id: &Request,
        op: Operation<'_>,
    ) -> Result<State, Error> {
        let digest = lock_channel(tx, &id.channel).await?;
        if matches!(op, Operation::Reserve(..) | Operation::Start(_)) {
            self.verify_registration(tx, &id.channel).await?;
        }
        let status = snapshot(tx, &id.channel, &digest).await?;
        let existing = load(tx, id).await?;
        perform(tx, id, &status, &digest, existing.as_ref(), op).await
    }
}

async fn perform(
    conn: &mut PgConnection,
    id: &Request,
    status: &Status,
    digest: &[u8],
    existing: Option<&Reservation>,
    op: Operation<'_>,
) -> Result<State, Error> {
    if let Operation::Reserve(units, deadline) = op {
        if let Some(r) = existing {
            if (r.units, r.expires_ms) != (units, deadline) {
                return Err(Error::Conflict);
            }
            return Ok(r.state);
        }
        if deadline <= status.observed_ms {
            return Err(Error::Invalid);
        }
        status.check(1, units).map_err(Error::Blocked)?;
        let result=sqlx::query("INSERT INTO supply_reservations
            (channel,customer,request,units,expires_ms,account_digest,state) VALUES ($1,$2,$3,$4,$5,$6,'pending')")
            .bind(&id.channel.0).bind(&id.customer).bind(&id.request).bind(units).bind(deadline).bind(digest)
            .execute(&mut *conn).await?;
        changed(result.rows_affected())?;
        verify_window(conn, status, deadline).await?;
        return Ok(State::Pending);
    }
    let r = existing.ok_or(Error::Missing)?;
    let (label, used, next) = match (op, r.state) {
        (Operation::Inspect, _) | (Operation::Release, State::Released | State::Expired) => {
            return Ok(r.state)
        }
        (Operation::Start(_), State::Pending) => {
            if r.digest != digest {
                return Err(Error::Blocked(Blocked::RegistrationChanged));
            }
            status.check(0, 0).map_err(Error::Blocked)?;
            ("running", None, State::Running)
        }
        (Operation::Release, State::Pending) => ("released", None, State::Released),
        (Operation::Settle(_), _) if r.bound => return Err(Error::Conflict),
        (Operation::Settle(n), State::Running) if n <= r.units => {
            ("settled", Some(n), State::Settled(n))
        }
        (Operation::Settle(n), State::Settled(old)) => {
            if n == old {
                return Ok(r.state);
            }
            return Err(Error::Conflict);
        }
        _ => return Err(Error::Transition),
    };
    if let Operation::Start(Some(binding)) = op {
        binding.grant(conn, id).await?;
    } else {
        let result=sqlx::query("UPDATE supply_reservations SET state=$4,consumed=$5 WHERE channel=$1 AND customer=$2 AND request=$3")
        .bind(&id.channel.0).bind(&id.customer).bind(&id.request).bind(label).bind(used).execute(&mut *conn).await?;
        changed(result.rows_affected())?;
    }
    if next == State::Running {
        verify_window(conn, status, r.expires_ms).await?;
    }
    Ok(next)
}
