use sqlx::PgConnection;

use super::{changed, validate, Control, Error, Request, State};

#[derive(Clone, Copy)]
pub(super) struct Binding<'a> {
    trace: &'a str,
    hold: &'a str,
}

impl<'a> Binding<'a> {
    pub(super) fn new(trace: &'a str, hold: &'a str) -> Result<Self, Error> {
        validate(&[hold])?;
        if trace.len() != 36
            || !trace.bytes().enumerate().all(|(index, byte)| {
                if matches!(index, 8 | 13 | 18 | 23) {
                    byte == b'-'
                } else {
                    byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
                }
            })
        {
            return Err(Error::Invalid);
        }
        Ok(Self { trace, hold })
    }

    pub(super) async fn grant(self, conn: &mut PgConnection, id: &Request) -> Result<(), Error> {
        let result = sqlx::query(
            "UPDATE supply_reservations
             SET state='running', dispatch_trace=$4::text::uuid, hold_digest=sha256(convert_to($5,'UTF8'))
             WHERE channel=$1 AND customer=$2 AND request=$3 AND state='pending'
                 AND units=1 AND dispatch_trace IS NULL AND hold_digest IS NULL",
        )
        .bind(&id.channel.0)
        .bind(&id.customer)
        .bind(&id.request)
        .bind(self.trace)
        .bind(self.hold)
        .execute(conn)
        .await
        .map_err(|error| {
            if error.as_database_error().is_some_and(sqlx::error::DatabaseError::is_unique_violation) {
                Error::Conflict
            } else {
                error.into()
            }
        })?;
        changed(result.rows_affected())
    }
}

impl Control {
    /// 按已验证的派发记录结清一次请求。实际派发计 1，确定未派发计 0。
    /// 相同收据重放不重复扣减，未绑定的旧预留不能走此入口。
    ///
    /// # Errors
    /// 返回无效参数、绑定或用量冲突及数据库错误。
    pub async fn settle_bound(
        &self,
        id: &Request,
        trace: &str,
        hold: &str,
        used: i64,
    ) -> Result<State, Error> {
        let mut conn = self.pool.acquire().await?;
        Self::settle_bound_in(&mut conn, id, trace, hold, used).await
    }

    /// 在调用方提供的连接上执行单条核销语句。调用方必须先确认回执可信。
    /// 与钱包一起提交时传入已核对租约和派发记录的事务连接，提交或回滚由调用方负责。
    ///
    /// # Errors
    /// 拒绝超过一个单位的核销、绑定不符、记录缺失、错误状态、不同结果重放和存储异常。
    pub async fn settle_bound_in(
        conn: &mut PgConnection,
        id: &Request,
        trace: &str,
        hold: &str,
        used: i64,
    ) -> Result<State, Error> {
        validate(&[&id.channel.0, &id.customer, &id.request])?;
        let binding = Binding::new(trace, hold)?;
        if !(0..=1).contains(&used) {
            return Err(Error::Invalid);
        }
        let success: bool = sqlx::query_scalar(
            "WITH target AS MATERIALIZED (
                SELECT state, consumed FROM supply_reservations
                WHERE channel=$1 AND customer=$2 AND request=$3 AND units=1
                    AND dispatch_trace=$4::text::uuid AND hold_digest=sha256(convert_to($5,'UTF8'))
                FOR UPDATE
            ), applied AS (
                UPDATE supply_reservations SET state='settled', consumed=$6
                WHERE channel=$1 AND customer=$2 AND request=$3 AND state='running'
                    AND EXISTS (SELECT 1 FROM target WHERE state='running')
                RETURNING 1
            )
            SELECT EXISTS(SELECT 1 FROM applied)
                OR EXISTS(SELECT 1 FROM target WHERE state='settled' AND consumed=$6)",
        )
        .bind(&id.channel.0)
        .bind(&id.customer)
        .bind(&id.request)
        .bind(binding.trace)
        .bind(binding.hold)
        .bind(used)
        .fetch_one(conn)
        .await?;
        if success {
            Ok(State::Settled(used))
        } else {
            Err(Error::Conflict)
        }
    }
}
