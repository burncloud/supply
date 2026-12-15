use kernel::model::{ChannelId, UnixMillis};

use super::{Control, Limits, Platform, Supplier};
use crate::{testdb, Account, ChannelKind, ChannelRegistration, ChannelRegistry, KeyRef};

const END: i64 = i64::MAX;

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn supplier() -> Supplier {
    Supplier {
        id: "vendor".into(),
        name: "Vendor".into(),
        owner_id: "operator".into(),
        enabled: true,
        revision: 1,
    }
}

fn platform() -> Platform {
    Platform {
        id: "site".into(),
        supplier_id: "vendor".into(),
        enabled: true,
        revision: 1,
    }
}

fn limits() -> Limits {
    Limits {
        channel: ChannelId("lab".into()),
        platform_id: "site".into(),
        enabled: true,
        physical: Some(3),
        committed: Some(2),
        quota: Some(10),
        healthy_until_ms: Some(END),
        revision: 1,
    }
}

fn registration() -> ChannelRegistration {
    ChannelRegistration {
        id: ChannelId("lab".into()),
        kind: ChannelKind::Qiniu,
        account: Account("billing-account".into()),
        key_ref: KeyRef("test-reference".into()),
        updated_at: UnixMillis(1),
    }
}

#[test]
fn old_unresolved_reservations_are_not_rebound_during_migration() {
    use sqlx::migrate::{Migration, MigrationType, Migrator};
    use sqlx::SqlSafeStr;

    runtime().block_on(async {
        let pool = testdb::schema_pool(&testdb::database_url()).await;
        let registry = ChannelRegistry::new(pool.clone());
        registry.migrate().await.unwrap();
        registry.upsert(&registration()).await.unwrap();
        let mut old = Migrator::with_migrations(vec![Migration::new(
            1,
            "supply_capacity".into(),
            MigrationType::Simple,
            include_str!("migrations/0001_supply_capacity.sql").into_sql_str(),
            false,
        )]);
        old.dangerous_set_table_name("_supply_capacity_sqlx_migrations");
        old.run(&pool).await.unwrap();
        let c = Control::new(pool.clone());
        c.supplier(&supplier()).await.unwrap();
        c.platform(&platform()).await.unwrap();
        c.configure(&limits()).await.unwrap();
        sqlx::query(
            "INSERT INTO supply_reservations
             (channel, customer, request, units, expires_ms, account_digest, state)
             SELECT channel, 'customer', 'legacy', 1, 1, account_digest, 'running'
             FROM supply_channel_limits WHERE channel='lab'",
        )
        .execute(&pool)
        .await
        .unwrap();
        c.migrate().await.unwrap();
        c.migrate().await.unwrap();
        let versions: Vec<i64> = sqlx::query_scalar(
            "SELECT version FROM _supply_capacity_sqlx_migrations WHERE success ORDER BY version",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(versions, [1, 2]);
        let baseline: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM supply_registry_history
             WHERE event='baseline' AND previous_record IS NULL AND revision=1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(baseline, 2);
        let unbound: bool = sqlx::query_scalar(
            "SELECT dispatch_trace IS NULL AND hold_digest IS NULL
             FROM supply_reservations WHERE request='legacy'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(unbound);
    });
}
