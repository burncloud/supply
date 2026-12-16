use super::{limits, ready, request, runtime, Control, Error, Request, State, END};

const TRACE: &str = "5db98a14-fd4e-4dc5-bfa1-757e4f43ec34";
const OTHER: &str = "0aaf294f-0557-4834-b28d-11bbcf46f126";
const HOLD: &str = "6e6d04dc-a22e-42db-b5f3-d0e7b8964843";

async fn running() -> (Control, Request) {
    let c = ready(&limits()).await;
    let id = request("bound");
    c.reserve(&id, 1, END).await.unwrap();
    c.start_bound(&id, TRACE, HOLD).await.unwrap();
    (c, id)
}

#[test]
fn binding_is_single_use_and_never_accepts_an_unbound_decision() {
    runtime().block_on(async {
        let (c, id) = running().await;
        let valid_digest: bool = sqlx::query_scalar(
            "SELECT dispatch_trace::text=$1 AND hold_digest=sha256(convert_to($2,'UTF8'))
             FROM supply_reservations WHERE request='bound'",
        )
        .bind(TRACE)
        .bind(HOLD)
        .fetch_one(&c.pool)
        .await
        .unwrap();
        assert!(valid_digest);
        assert!(c.start_bound(&id, TRACE, HOLD).await.is_err());
        assert!(c.start_bound(&id, OTHER, HOLD).await.is_err());
        assert!(c.settle(&id, 1).await.is_err());
        let second = request("new");
        c.reserve(&second, 1, END).await.unwrap();
        assert_eq!(
            c.start_bound(&second, TRACE, HOLD).await,
            Err(Error::Conflict)
        );
        assert_eq!(c.state(&second).await, Ok(State::Pending));
        c.start(&second).await.unwrap();
        assert!(c.settle_bound(&second, TRACE, HOLD, 1).await.is_err());
        assert_eq!(c.state(&second).await, Ok(State::Running));
        assert_eq!(c.settle(&second, 0).await, Ok(State::Settled(0)));
        let mut wrong = [id.clone(), id.clone(), id.clone()];
        wrong[0].channel.0.push('x');
        wrong[1].customer.push('x');
        wrong[2].request.push('x');
        for mismatch in wrong {
            assert_eq!(
                c.settle_bound(&mismatch, TRACE, HOLD, 1).await,
                Err(Error::Conflict)
            );
        }
        for (trace, hold, used) in [
            (OTHER, HOLD, 1),
            (TRACE, OTHER, 1),
            (TRACE, HOLD, -1),
            (TRACE, HOLD, 2),
        ] {
            assert!(c.settle_bound(&id, trace, hold, used).await.is_err());
        }
        assert_eq!(c.state(&id).await, Ok(State::Running));
        assert_eq!(
            c.settle_bound(&id, TRACE, HOLD, 1).await,
            Ok(State::Settled(1))
        );
        assert!(c.settle(&id, 1).await.is_err());
        assert_eq!(
            c.settle_bound(&id, TRACE, OTHER, 1).await,
            Err(Error::Conflict)
        );
    });
}

#[test]
fn invalid_bindings_and_non_unit_reservations_never_start() {
    runtime().block_on(async {
        let c = ready(&limits()).await;
        let id = request("one");
        c.reserve(&id, 1, END).await.unwrap();
        for trace in [
            "",
            "bad",
            &TRACE.to_uppercase(),
            &TRACE.replace('-', ""),
            &format!("{TRACE} "),
        ] {
            assert_eq!(c.start_bound(&id, trace, HOLD).await, Err(Error::Invalid));
        }
        for hold in ["", " ", "x\n", &"x".repeat(257)] {
            assert_eq!(c.start_bound(&id, TRACE, hold).await, Err(Error::Invalid));
        }
        assert_eq!(c.state(&id).await, Ok(State::Pending));
        let id = request("multi");
        c.reserve(&id, 2, END).await.unwrap();
        assert!(c.start_bound(&id, TRACE, HOLD).await.is_err());
        assert_eq!(c.state(&id).await, Ok(State::Pending));
    });
}

#[test]
fn caller_transaction_can_rollback_and_replay_without_a_second_write() {
    runtime().block_on(async {
        let (c, id) = running().await;
        let mut tx = c.pool.begin().await.unwrap();
        sqlx::query("SELECT 1").execute(&mut *tx).await.unwrap();
        assert_eq!(
            Control::settle_bound_in(&mut tx, &id, TRACE, HOLD, 0).await,
            Ok(State::Settled(0))
        );
        tx.rollback().await.unwrap();
        assert_eq!(c.state(&id).await, Ok(State::Running));
        assert_eq!(
            c.settle_bound(&id, TRACE, HOLD, 1).await,
            Ok(State::Settled(1))
        );
        let position = || {
            sqlx::query_scalar::<_, String>("SELECT ctid::text FROM supply_reservations")
                .fetch_one(&c.pool)
        };
        let saved = position().await.unwrap();
        assert_eq!(
            c.settle_bound(&id, TRACE, HOLD, 1).await,
            Ok(State::Settled(1))
        );
        assert_eq!(
            c.settle_bound(&id, TRACE, HOLD, 0).await,
            Err(Error::Conflict)
        );
        assert_eq!(saved, position().await.unwrap());
        let status = c.status(&id.channel).await.unwrap();
        assert_eq!((status.active, status.reserved, status.consumed), (0, 0, 1));
    });
}

#[test]
fn racing_receipts_agree_on_one_irreversible_outcome() {
    runtime().block_on(async {
        let (c, id) = running().await;
        let mut workers = Vec::new();
        for n in 0..24 {
            let (worker, k) = (c.clone(), id.clone());
            workers.push(tokio::spawn(async move {
                let units = n % 2;
                (units, worker.settle_bound(&k, TRACE, HOLD, units).await)
            }));
        }
        let mut winner = None;
        for worker in workers {
            let (n, outcome) = worker.await.unwrap();
            if outcome == Ok(State::Settled(n)) {
                assert_eq!(*winner.get_or_insert(n), n);
            } else {
                assert_eq!(outcome, Err(Error::Conflict));
                assert_eq!(*winner.get_or_insert(1 - n), 1 - n);
            }
        }
        let status = c.status(&id.channel).await.unwrap();
        assert_eq!(
            (status.active, status.reserved, status.consumed),
            (0, 0, winner.unwrap())
        );
    });
}

async fn reject_on_commit(c: &Control) {
    sqlx::raw_sql(
        "CREATE TABLE receipt_guard(trace uuid PRIMARY KEY);
             CREATE FUNCTION reject_stale_writer() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'injected stale writer'; END $$;
             CREATE CONSTRAINT TRIGGER reject_on_commit AFTER INSERT ON receipt_guard
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_stale_writer()",
    )
    .execute(&c.pool)
    .await
    .unwrap();
}

#[test]
fn reservation_expiry_during_lookup_write_rolls_back_dispatch() {
    runtime().block_on(check_lookup_wait(false));
}

#[test]
fn health_expiry_during_lookup_write_rolls_back_dispatch() {
    runtime().block_on(check_lookup_wait(true));
}

async fn check_lookup_wait(health: bool) {
    let c = ready(&limits()).await;
    let id = request("waiting");
    sqlx::raw_sql(
        "CREATE TABLE test_holds (id int PRIMARY KEY);
         INSERT INTO test_holds VALUES (1);
         CREATE TABLE test_lookups (hold_id int REFERENCES test_holds(id))",
    )
    .execute(&c.pool)
    .await
    .unwrap();
    let mut blocker = c.pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM test_holds WHERE id=1 FOR UPDATE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let deadline = c.status(&id.channel).await.unwrap().observed_ms + 2000;
    if health {
        let mut policy = limits();
        policy.healthy_until_ms = Some(deadline);
        policy.revision += 1;
        c.configure(&policy).await.unwrap();
    }
    c.reserve(&id, 1, if health { END } else { deadline })
        .await
        .unwrap();
    let mut tx = c.pool.begin().await.unwrap();
    c.start_bound_in(&mut tx, &id, TRACE, HOLD).await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    let task = tokio::spawn(async move {
        sqlx::query("INSERT INTO test_lookups VALUES (1)")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await
    });
    let waiting = "SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))";
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            if sqlx::query_scalar::<_, bool>(waiting)
                .bind(pid)
                .fetch_one(&mut *blocker)
                .await
                .unwrap()
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("lookup must wait on the hold after dispatch was granted");
    sqlx::query("SELECT pg_sleep_until(to_timestamp($1::bigint::double precision / 1000))")
        .bind(deadline)
        .execute(&mut *blocker)
        .await
        .unwrap();
    blocker.commit().await.unwrap();
    let error = task.await.unwrap().expect_err("stale dispatch committed");
    let expected = if health {
        Error::Blocked(super::Blocked::UnknownHealth)
    } else {
        Error::Transition
    };
    assert_eq!(Error::from(error), expected);
    let rolled_back: bool = sqlx::query_scalar(
        "SELECT state='pending' AND dispatch_trace IS NULL AND hold_digest IS NULL
             AND NOT EXISTS (SELECT FROM test_lookups) FROM supply_reservations
         WHERE request='waiting'",
    )
    .fetch_one(&c.pool)
    .await
    .unwrap();
    assert!(rolled_back);
}

#[test]
fn failed_dispatch_commit_preserves_the_unbound_reservation() {
    runtime().block_on(async {
        let c = ready(&limits()).await;
        let id = request("guarded");
        c.reserve(&id, 1, END).await.unwrap();
        reject_on_commit(&c).await;
        let mut tx = c.pool.begin().await.unwrap();
        c.start_bound_in(&mut tx, &id, TRACE, HOLD).await.unwrap();
        let written = sqlx::query(
            "INSERT INTO receipt_guard(trace)
             SELECT dispatch_trace FROM supply_reservations WHERE state='running' AND hold_digest IS NOT NULL",
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        assert_eq!(written.rows_affected(), 1);
        assert!(tx.commit().await.is_err());
        assert_eq!(c.state(&id).await, Ok(State::Pending));
        let mut tx = c.pool.begin().await.unwrap();
        c.start_bound_in(&mut tx, &id, OTHER, HOLD).await.unwrap();
        tx.commit().await.unwrap();
        assert_eq!(c.state(&id).await, Ok(State::Running));
        assert_eq!(c.settle_bound(&id, TRACE, HOLD, 1).await, Err(Error::Conflict));
        assert_eq!(c.settle_bound(&id, OTHER, HOLD, 1).await, Ok(State::Settled(1)));
    });
}

#[test]
fn transactional_dispatch_rechecks_channel_availability() {
    runtime().block_on(async {
        let mut policy = limits();
        let c = ready(&policy).await;
        let id = request("disabled");
        c.reserve(&id, 1, END).await.unwrap();
        policy.enabled = false;
        policy.revision += 1;
        c.configure(&policy).await.unwrap();
        let mut tx = c.pool.begin().await.unwrap();
        assert_eq!(
            c.start_bound_in(&mut tx, &id, TRACE, HOLD).await,
            Err(Error::Blocked(super::Blocked::ChannelDisabled))
        );
        tx.rollback().await.unwrap();
        assert_eq!(c.state(&id).await, Ok(State::Pending));
    });
}

#[test]
fn deferred_lease_failure_rolls_back_bound_capacity_and_receipt_together() {
    runtime().block_on(async {
        let (c, id) = running().await;
        reject_on_commit(&c).await;
        let mut tx = c.pool.begin().await.unwrap();
        sqlx::query("INSERT INTO receipt_guard(trace) VALUES($1::text::uuid)")
            .bind(TRACE)
            .execute(&mut *tx)
            .await
            .unwrap();
        assert_eq!(
            Control::settle_bound_in(&mut tx, &id, TRACE, HOLD, 1).await,
            Ok(State::Settled(1))
        );
        assert!(tx.commit().await.is_err());
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM receipt_guard")
            .fetch_one(&c.pool)
            .await
            .unwrap();
        assert_eq!(rows, 0);
        assert_eq!(c.state(&id).await, Ok(State::Running));
        let status = c.status(&id.channel).await.unwrap();
        assert_eq!((status.active, status.reserved, status.consumed), (1, 1, 0));
    });
}
