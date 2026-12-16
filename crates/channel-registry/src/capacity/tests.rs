mod bound;
use kernel::model::{ChannelId, UnixMillis};

use super::{Blocked, Control, Error, Limits, Platform, Request, State, Supplier};
use crate::{testdb, Account, ChannelKind, ChannelRegistration, ChannelRegistry, KeyRef};

const END: i64 = i64::MAX;

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn request(name: &str) -> Request {
    Request {
        channel: ChannelId("lab".into()),
        customer: "customer".into(),
        request: name.into(),
    }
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
        channel: request("a").channel,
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
        id: request("a").channel,
        kind: ChannelKind::Qiniu,
        account: Account("billing-account".into()),
        key_ref: KeyRef("test-reference".into()),
        updated_at: UnixMillis(1),
    }
}

async fn open() -> Control {
    let pool = testdb::schema_pool(&testdb::database_url()).await;
    let registry = ChannelRegistry::new(pool.clone());
    registry.migrate().await.unwrap();
    registry.upsert(&registration()).await.unwrap();
    let c = Control::new(pool);
    c.migrate().await.unwrap();
    c
}

async fn ready(policy: &Limits) -> Control {
    let control = open().await;
    control.supplier(&supplier()).await.unwrap();
    control.platform(&platform()).await.unwrap();
    control.configure(policy).await.unwrap();
    control
}

#[test]
fn old_registry_and_new_migrations_coexist_and_preserve_ownership() {
    runtime().block_on(async {
        let control = open().await;
        control.migrate().await.unwrap();
        let legacy = ChannelRegistry::new(control.pool.clone());
        legacy.migrate().await.unwrap();
        let existing = registration();
        assert_eq!(legacy.get(&existing.id).await.unwrap(), existing);
        assert_eq!(
            control.status(&existing.id).await.unwrap().blocked,
            Some(Blocked::RegisteredOnly)
        );
        assert_eq!(control.platform(&platform()).await, Err(Error::Missing));
        assert_eq!(control.configure(&limits()).await, Err(Error::Missing));
        let mut vendor = supplier();
        control.supplier(&vendor).await.unwrap();
        control.supplier(&vendor).await.unwrap();
        vendor.owner_id = "different".into();
        assert_eq!(control.supplier(&vendor).await, Err(Error::Conflict));
        vendor.revision = 2;
        control.supplier(&vendor).await.unwrap();
        assert_eq!(control.supplier(&supplier()).await, Err(Error::Conflict));
        assert_eq!(control.get_supplier("vendor").await.unwrap(), vendor);
        let mut site = platform();
        control.platform(&site).await.unwrap();
        control.platform(&site).await.unwrap();
        site.revision = 2;
        site.supplier_id = "other".into();
        control
            .supplier(&Supplier {
                id: "other".into(),
                ..supplier()
            })
            .await
            .unwrap();
        assert_eq!(control.platform(&site).await, Err(Error::Conflict));
        assert_eq!(control.get_platform("site").await.unwrap(), platform());
        let mut policy = limits();
        control.configure(&policy).await.unwrap();
        control.configure(&policy).await.unwrap();
        policy.quota = Some(0);
        assert_eq!(control.configure(&policy).await, Err(Error::Conflict));
        policy.platform_id = "unbound".into();
        policy.revision = 2;
        assert_eq!(control.configure(&policy).await, Err(Error::Conflict));
        assert_eq!(
            control.status(&existing.id).await.unwrap().limits,
            Some(limits())
        );
    });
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
        assert_eq!(versions, [1, 2, 3]);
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
        assert_eq!(c.state(&request("legacy")).await, Ok(State::Running));
        assert_eq!(c.settle(&request("legacy"), 1).await, Ok(State::Settled(1)));
    });
}
