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
        channel: ChannelId::new("lab".into()),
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
        updated_at: UnixMillis::new(1),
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
fn every_disabled_parent_stops_dispatch_but_not_verified_settlement() {
    runtime().block_on(async {
        let control = ready(&limits()).await;
        let first = request("first");
        let next = request("next");
        control.reserve(&first, 5, END).await.unwrap();
        control.start(&first).await.unwrap();
        control.reserve(&next, 5, END).await.unwrap();
        let mut vendor = Supplier {
            enabled: false,
            revision: 2,
            ..supplier()
        };
        control.supplier(&vendor).await.unwrap();
        assert_eq!(
            control.start(&next).await,
            Err(Error::Blocked(Blocked::SupplierDisabled))
        );
        assert_eq!(control.settle(&first, 3).await, Ok(State::Settled(3)));
        vendor.enabled = true;
        vendor.revision += 1;
        control.supplier(&vendor).await.unwrap();
        let mut site = Platform {
            enabled: false,
            revision: 2,
            ..platform()
        };
        control.platform(&site).await.unwrap();
        assert_eq!(
            control.start(&next).await,
            Err(Error::Blocked(Blocked::PlatformDisabled))
        );
        site.enabled = true;
        site.revision += 1;
        control.platform(&site).await.unwrap();
        control
            .configure(&Limits {
                enabled: false,
                revision: 2,
                ..limits()
            })
            .await
            .unwrap();
        assert_eq!(
            control.start(&next).await,
            Err(Error::Blocked(Blocked::ChannelDisabled))
        );
        assert_eq!(
            control.reserve(&request("other"), 1, END).await,
            Err(Error::Blocked(Blocked::ChannelDisabled))
        );
        assert_eq!(control.release(&next).await, Ok(State::Released));
        assert_eq!(control.release(&next).await, Ok(State::Released));
        assert_eq!(control.reserve(&next, 5, END).await, Ok(State::Released));
        let status = control.status(&first.channel).await.unwrap();
        assert_eq!((status.active, status.reserved, status.consumed), (0, 0, 3));
    });
}

#[test]
fn health_limits_and_account_replacement_fail_closed() {
    runtime().block_on(async {
        let mut policy = limits();
        let control = ready(&policy).await;
        let id = request("existing");
        for (mut config, why) in [
            (
                Limits {
                    healthy_until_ms: None,
                    ..limits()
                },
                Blocked::UnknownHealth,
            ),
            (
                Limits {
                    healthy_until_ms: Some(1),
                    ..limits()
                },
                Blocked::UnknownHealth,
            ),
            (
                Limits {
                    physical: None,
                    ..limits()
                },
                Blocked::UnknownLimits,
            ),
            (
                Limits {
                    committed: None,
                    ..limits()
                },
                Blocked::UnknownLimits,
            ),
            (
                Limits {
                    quota: None,
                    ..limits()
                },
                Blocked::UnknownLimits,
            ),
            (
                Limits {
                    physical: Some(0),
                    ..limits()
                },
                Blocked::Full,
            ),
            (
                Limits {
                    committed: Some(0),
                    ..limits()
                },
                Blocked::Full,
            ),
            (
                Limits {
                    quota: Some(0),
                    ..limits()
                },
                Blocked::Exhausted,
            ),
        ] {
            policy.revision += 1;
            config.revision = policy.revision;
            control.configure(&config).await.unwrap();
            assert_eq!(control.reserve(&id, 1, END).await, Err(Error::Blocked(why)));
            assert_eq!(
                control.status(&id.channel).await.unwrap().blocked,
                Some(why)
            );
        }
        policy.revision += 1;
        control.configure(&policy).await.unwrap();
        control.reserve(&id, 1, END).await.unwrap();
        let legacy = ChannelRegistry::new(control.pool.clone());
        legacy
            .upsert(&ChannelRegistration {
                account: Account("different".into()),
                updated_at: UnixMillis::new(2),
                ..registration()
            })
            .await
            .unwrap();
        assert_eq!(
            control.status(&id.channel).await.unwrap().blocked,
            Some(Blocked::RegistrationChanged)
        );
        assert_eq!(control.configure(&policy).await, Err(Error::Conflict));
        policy.revision += 1;
        control.configure(&policy).await.unwrap();
        assert_eq!(
            control.start(&id).await,
            Err(Error::Blocked(Blocked::RegistrationChanged))
        );
        control.release(&id).await.unwrap();
        control.reserve(&request("new"), 1, END).await.unwrap();
    });
}

#[test]
fn concurrent_claims_cannot_oversell_slots_or_quota() {
    runtime().block_on(async {
        for (physical, committed, quota, expected, why) in [
            (3, 2, 100, 2, Blocked::Full),
            (1, 4, 100, 1, Blocked::Full),
            (8, 8, 10, 3, Blocked::Exhausted),
        ] {
            let control = ready(&Limits {
                physical: Some(physical),
                committed: Some(committed),
                quota: Some(quota),
                ..limits()
            })
            .await;
            let mut jobs = tokio::task::JoinSet::new();
            for n in 0..20 {
                let worker = control.clone();
                jobs.spawn(async move {
                    worker
                        .reserve(&request(&format!("existing{n}")), 3, END)
                        .await
                });
            }
            let mut winners = 0;
            while let Some(result) = jobs.join_next().await {
                match result.unwrap() {
                    Ok(State::Pending) => winners += 1,
                    denied => assert_eq!(denied, Err(Error::Blocked(why))),
                }
            }
            assert_eq!(winners, expected);
            let status = control.status(&limits().channel).await.unwrap();
            assert_eq!(
                (status.active, status.reserved, status.consumed),
                (expected, 3 * expected, 0)
            );
        }
    });
}

#[test]
fn concurrent_replay_reserves_once_and_dispatches_once() {
    runtime().block_on(async {
        let control = ready(&limits()).await;
        for start in [false, true] {
            let mut jobs = tokio::task::JoinSet::new();
            for _ in 0..16 {
                let worker = control.clone();
                jobs.spawn(async move {
                    let id = request("same");
                    if start {
                        worker.start(&id).await
                    } else {
                        worker.reserve(&id, 6, END).await.map(drop)
                    }
                });
            }
            let mut successes = 0;
            while let Some(result) = jobs.join_next().await {
                match result.unwrap() {
                    Ok(()) => successes += 1,
                    error => assert_eq!(error, Err(Error::Transition)),
                }
            }
            assert_eq!(successes, if start { 1 } else { 16 });
        }
        let id = request("same");
        let reopened = Control::new(control.pool.clone());
        assert_eq!(reopened.reserve(&id, 6, END).await, Ok(State::Running));
        assert_eq!(control.reserve(&id, 7, END).await, Err(Error::Conflict));
        assert_eq!(control.reserve(&id, 6, END - 1).await, Err(Error::Conflict));
        let other = Request {
            customer: "second".into(),
            ..id.clone()
        };
        control.reserve(&other, 4, END).await.unwrap();
        assert_eq!(reopened.release(&id).await, Err(Error::Transition));
        assert_eq!(control.settle(&id, 7).await, Err(Error::Transition));
        assert_eq!(reopened.settle(&id, 6).await, Ok(State::Settled(6)));
        assert_eq!(control.settle(&id, 6).await, Ok(State::Settled(6)));
        assert_eq!(control.settle(&id, 4).await, Err(Error::Conflict));
        control.start(&other).await.unwrap();
        control.settle(&other, 4).await.unwrap();
        let status = control.status(&id.channel).await.unwrap();
        assert_eq!(
            (status.active, status.reserved, status.consumed),
            (0, 0, 10)
        );
        assert_eq!(status.blocked, Some(Blocked::Exhausted));
        assert_eq!(
            control.reserve(&request("x"), 1, END).await,
            Err(Error::Blocked(Blocked::Exhausted))
        );
    });
}

#[test]
fn deadline_expires_only_pending_requests_and_failed_write_rolls_back() {
    runtime().block_on(async {
        let control = ready(&limits()).await;
        let id = request("a");
        let running = request("b");
        let start = control.status(&id.channel).await.unwrap().observed_ms;
        assert_eq!(control.reserve(&id, 1, start).await, Err(Error::Invalid));
        let end = start + 1500;
        control.reserve(&id, 6, end).await.unwrap();
        control.reserve(&running, 4, end).await.unwrap();
        control.start(&running).await.unwrap();
        sqlx::query(
            "ALTER TABLE supply_reservations ADD CONSTRAINT reject_three CHECK (units <> 3)",
        )
        .execute(&control.pool)
        .await
        .unwrap();
        sqlx::query("SELECT pg_sleep_until(to_timestamp($1::bigint::double precision / 1000))")
            .bind(end)
            .execute(&control.pool)
            .await
            .unwrap();
        let retry = request("retry");
        assert_eq!(control.reserve(&retry, 3, END).await, Err(Error::Database));
        let raw: String =
            sqlx::query_scalar("SELECT state FROM supply_reservations WHERE request='a'")
                .fetch_one(&control.pool)
                .await
                .unwrap();
        assert_eq!(raw, "pending");
        assert_eq!(control.state(&retry).await, Err(Error::Missing));
        assert_eq!(control.reserve(&id, 6, end).await, Ok(State::Expired));
        assert_eq!(control.start(&id).await, Err(Error::Transition));
        assert_eq!(control.state(&running).await, Ok(State::Running));
        assert_eq!(
            control.reserve(&retry, 7, END).await,
            Err(Error::Blocked(Blocked::Exhausted))
        );
        control.reserve(&retry, 6, END).await.unwrap();
        assert_eq!(control.settle(&running, 0).await, Ok(State::Settled(0)));
        let status = control.status(&id.channel).await.unwrap();
        assert_eq!((status.active, status.reserved, status.consumed), (1, 6, 0));
    });
}

#[test]
fn quota_shrinks_and_integer_boundaries_do_not_reopen_consumed_units() {
    runtime().block_on(async {
        let mut policy = Limits {
            quota: Some(i64::MAX),
            ..limits()
        };
        let control = ready(&policy).await;
        let full = request("full");
        let next = request("next");
        assert_eq!(control.reserve(&full, -1, END).await, Err(Error::Invalid));
        assert_eq!(control.reserve(&full, 0, END).await, Err(Error::Invalid));
        control.reserve(&full, i64::MAX, END).await.unwrap();
        assert_eq!(
            control.reserve(&next, 1, END).await,
            Err(Error::Blocked(Blocked::Exhausted))
        );
        policy.revision += 1;
        policy.quota = Some(1);
        control.configure(&policy).await.unwrap();
        assert_eq!(
            control.start(&full).await,
            Err(Error::Blocked(Blocked::Exhausted))
        );
        policy.revision += 1;
        policy.quota = Some(i64::MAX);
        control.configure(&policy).await.unwrap();
        control.start(&full).await.unwrap();
        policy.revision += 1;
        policy.quota = Some(0);
        control.configure(&policy).await.unwrap();
        assert_eq!(control.settle(&full, -1).await, Err(Error::Invalid));
        control.settle(&full, i64::MAX).await.unwrap();
        let status = control.status(&full.channel).await.unwrap();
        assert_eq!(status.consumed, i64::MAX);
        assert_eq!(status.blocked, Some(Blocked::Exhausted));
        policy.revision += 1;
        policy.quota = Some(i64::MAX);
        control.configure(&policy).await.unwrap();
        assert_eq!(
            control.reserve(&next, 1, END).await,
            Err(Error::Blocked(Blocked::Exhausted))
        );
    });
}

#[test]
fn concurrent_cancel_and_dispatch_have_exactly_one_winner() {
    runtime().block_on(async {
        let control = ready(&limits()).await;
        let id = request("race");
        control.reserve(&id, 7, END).await.unwrap();
        let client = control.clone();
        let copy = id.clone();
        let launch = tokio::spawn(async move { client.start(&copy).await });
        let release = control.release(&id).await;
        let dispatched = launch.await.unwrap();
        match control.state(&id).await.unwrap() {
            State::Running => {
                assert_eq!((dispatched, release), (Ok(()), Err(Error::Transition)));
                control.settle(&id, 6).await.unwrap();
            }
            State::Released => {
                assert_eq!(
                    (dispatched, release),
                    (Err(Error::Transition), Ok(State::Released))
                );
            }
            unexpected => panic!("unexpected {unexpected:?}"),
        }
        let result = control.status(&id.channel).await.unwrap();
        assert_eq!((result.active, result.reserved), (0, 0));
    });
}

async fn block_until_deadline(health: bool) {
    let control = ready(&limits()).await;
    let id = request("locked");
    let deadline = control.status(&id.channel).await.unwrap().observed_ms + 1800;
    if health {
        control
            .configure(&Limits {
                healthy_until_ms: Some(deadline),
                revision: 2,
                ..limits()
            })
            .await
            .unwrap();
    }
    control
        .reserve(&id, 1, if health { END } else { deadline })
        .await
        .unwrap();
    let mut blocker = control.pool.begin().await.unwrap();
    sqlx::query("SELECT request FROM supply_reservations FOR UPDATE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let worker = control.clone();
    let task = tokio::spawn(async move { worker.start(&request("locked")).await });
    let waiting=tokio::time::timeout(std::time::Duration::from_secs(1),async{
        loop {
            if sqlx::query_scalar::<_,bool>("SELECT EXISTS(
                SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))")
                .fetch_one(&mut *blocker).await.unwrap() {return;}
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }).await;
    assert!(
        waiting.is_ok(),
        "dispatch did not wait on the reservation row"
    );
    sqlx::query("SELECT pg_sleep_until(to_timestamp($1::bigint::double precision/1000))")
        .bind(deadline)
        .execute(&mut *blocker)
        .await
        .unwrap();
    blocker.commit().await.unwrap();
    assert!(
        task.await.unwrap().is_err(),
        "dispatch succeeded beyond its deadline"
    );
    assert_eq!(
        control.state(&id).await,
        Ok(if health {
            State::Pending
        } else {
            State::Expired
        })
    );
}

#[test]
fn dispatch_rechecks_expiry_after_waiting_on_a_reservation_lock() {
    runtime().block_on(block_until_deadline(false));
}

#[test]
fn dispatch_rechecks_health_after_waiting_on_a_reservation_lock() {
    runtime().block_on(block_until_deadline(true));
}

#[test]
fn capacity_operator_cannot_replace_registration_or_target_the_wrong_account() {
    runtime().block_on(async {
        let pool = testdb::schema_pool(&testdb::database_url()).await;
        let registry = ChannelRegistry::new(pool.clone());
        registry.migrate().await.unwrap();
        let control = Control::new(pool.clone());
        control.migrate().await.unwrap();
        let first = registration();
        control.register_once(&first).await.unwrap();
        let position = || {
            sqlx::query_scalar::<_, String>(
                "SELECT ctid::text FROM channel_registry WHERE id='lab'",
            )
            .fetch_one(&pool)
        };
        let initial = position().await.unwrap();
        control.register_once(&first).await.unwrap();
        assert_eq!(initial, position().await.unwrap());
        let mut second = first.clone();
        second.updated_at = UnixMillis::new(500);
        second.account = Account("other".into());
        assert_eq!(control.register_once(&second).await, Err(Error::Conflict));
        assert_eq!(registry.get(&first.id).await.unwrap(), first);
        control.supplier(&supplier()).await.unwrap();
        control.platform(&platform()).await.unwrap();
        assert_eq!(
            control.configure_for(&limits(), &second.account).await,
            Err(Error::Conflict)
        );
        assert_eq!(
            control.status(&first.id).await.unwrap().blocked,
            Some(Blocked::RegisteredOnly)
        );
        control
            .configure_for(&limits(), &first.account)
            .await
            .unwrap();
        assert_eq!(control.status(&first.id).await.unwrap().blocked, None);
        registry.upsert(&second).await.unwrap();
        let mut change = limits();
        change.revision += 1;
        assert_eq!(
            control.configure_for(&change, &first.account).await,
            Err(Error::Conflict)
        );
        assert_eq!(
            control.status(&first.id).await.unwrap().blocked,
            Some(Blocked::RegistrationChanged)
        );
        pool.close().await;
    });
}

#[test]
fn a_live_client_cannot_start_after_key_reference_rotation() {
    runtime().block_on(async {
        let mut c = ready(&limits()).await;
        let registry = ChannelRegistry::new(c.pool.clone());
        let first = registration();
        c = c.with_registrations(vec![first.clone()]).unwrap();
        let rid = request("start-after-rotation");
        c.reserve(&rid, 1, END).await.unwrap();
        let mut other = first;
        other.key_ref = KeyRef("rotated.key".into());
        other.updated_at = UnixMillis::new(2);
        registry.upsert(&other).await.unwrap();
        assert_eq!(
            c.start(&rid).await,
            Err(Error::Blocked(Blocked::RegistrationChanged))
        );
        assert_eq!(
            c.status(&rid.channel).await.unwrap().blocked,
            Some(Blocked::RegistrationChanged)
        );
        assert_eq!(c.release(&rid).await.unwrap(), State::Released);
        let refreshed = Control::new(c.pool.clone())
            .with_registrations(vec![other])
            .unwrap();
        assert_eq!(refreshed.status(&rid.channel).await.unwrap().blocked, None);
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

#[test]
fn registry_audits_revisions_and_retains_referenced_subjects() {
    runtime().block_on(audit_and_retain());
}

async fn audit_and_retain() {
    let c = ready(&limits()).await;
    c.supplier(&supplier()).await.unwrap();
    c.platform(&platform()).await.unwrap();
    let req = request("bill");
    c.reserve(&req, 1, END).await.unwrap();
    c.start(&req).await.unwrap();
    let mut s = supplier();
    s.revision = 3;
    assert_eq!(c.supplier(&s).await, Err(Error::Conflict));
    s.revision = 2;
    s.enabled = false;
    s.name = "new display".to_owned();
    s.owner_id = "new owner".to_owned();
    c.supplier(&s).await.unwrap();
    assert_eq!(c.get_supplier("vendor").await.unwrap(), s);
    let mut p = platform();
    p.id = "not-allowed".into();
    for enabled in [false, true] {
        p.enabled = enabled;
        assert_eq!(
            c.platform(&p).await,
            Err(Error::Blocked(Blocked::SupplierDisabled))
        );
    }
    assert_eq!(c.get_platform(&p.id).await, Err(Error::Missing));
    p.id = "site".into();
    p.revision = 2;
    p.enabled = false;
    c.platform(&p).await.unwrap();
    p.revision = 3;
    p.enabled = true;
    assert_eq!(
        c.platform(&p).await,
        Err(Error::Blocked(Blocked::SupplierDisabled))
    );
    s.enabled = true;
    s.revision = 3;
    c.supplier(&s).await.unwrap();
    assert_eq!(
        c.reserve(&request("rejected"), 1, END).await,
        Err(Error::Blocked(Blocked::PlatformDisabled))
    );
    c.platform(&p).await.unwrap();
    assert_eq!(c.settle(&req, 1).await, Ok(State::Settled(1)));
    c.migrate().await.unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM supply_registry_history WHERE recorded_by=session_user",
    )
    .fetch_one(&c.pool)
    .await
    .unwrap();
    assert_eq!(count, 6);
    let audited:bool=sqlx::query_scalar("SELECT previous_record->>'owner_id'='operator' AND current_record->>'owner_id'='new owner'
            AND (current_record->>'enabled')::bool=false AND event='change' FROM supply_registry_history
            WHERE subject='supplier' AND id='vendor' AND revision=2").fetch_one(&c.pool).await.unwrap();
    assert!(audited);
    c.supplier(&Supplier {
        id: "other".into(),
        ..supplier()
    })
    .await
    .unwrap();
    for statement in [
        "DELETE FROM supply_suppliers WHERE id='vendor'",
        "DELETE FROM supply_suppliers WHERE id='other'",
        "DELETE FROM supply_platforms WHERE id='site'",
        "UPDATE supply_platforms SET supplier_id='other',revision=4 WHERE id='site'",
        "UPDATE supply_registry_history SET recorded_at=now()",
        "DELETE FROM supply_registry_history",
        "TRUNCATE supply_registry_history",
        "TRUNCATE supply_suppliers CASCADE",
    ] {
        assert!(
            sqlx::query(statement).execute(&c.pool).await.is_err(),
            "{statement}"
        );
    }
    assert_eq!(c.get_platform("site").await.unwrap(), p);
    assert_eq!(c.state(&req).await, Ok(State::Settled(1)));
}

#[test]
fn competing_registry_changes_have_one_audited_winner_and_roll_back_on_log_failure() {
    runtime().block_on(change_race());
}

async fn change_race() {
    let c = ready(&limits()).await;
    let mut jobs = Vec::new();
    for index in 0..8 {
        let clone = c.clone();
        jobs.push(tokio::spawn(async move {
            let item = Supplier {
                revision: 2,
                owner_id: format!("new-owner-{index}"),
                ..supplier()
            };
            clone.supplier(&item).await
        }));
    }
    let mut successes = 0;
    for job in jobs {
        match job.await.unwrap() {
            Ok(()) => successes += 1,
            Err(Error::Conflict) => {}
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(successes, 1);
    let winner = c.get_supplier("vendor").await.unwrap();
    let owner:String=sqlx::query_scalar("SELECT current_record->>'owner_id' FROM supply_registry_history WHERE subject='supplier' AND revision=2")
            .fetch_one(&c.pool).await.unwrap();
    assert_eq!(owner, winner.owner_id);
    sqlx::query("ALTER TABLE supply_registry_history ADD CHECK (revision<3)")
        .execute(&c.pool)
        .await
        .unwrap();
    assert_eq!(
        c.supplier(&Supplier {
            revision: 3,
            ..supplier()
        })
        .await,
        Err(Error::Database)
    );
    assert_eq!(c.get_supplier("vendor").await.unwrap(), winner);
}
