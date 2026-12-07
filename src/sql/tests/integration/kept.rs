//! What a session keeps between its calls: the statements it prepared, with
//! what their texts mention and their column names, and the commit's
//! checkpoint statement.
use crate::sql::{Columns, Database, Engine};
use crate::state::{simulation::MemoryKv, Result, State};
use std::sync::Arc;

/// A session that compiles what it runs: another session of the process
/// may have shared the programs of the same texts.
async fn open() -> Result<Database> {
    let db = Database::new(State::open(Arc::new(MemoryKv::default())).await?).await?;
    db.use_cache(None).await?;
    Ok(db)
}

/// `f` on the session's engine.
async fn engine<T>(db: &Database, f: impl FnOnce(&mut Engine) -> T) -> T {
    let mut session = db.shared.lock().await;
    f(session.engine().expect("an open session"))
}

async fn columns(db: &Database, sql: &str) -> Result<Columns> {
    Ok(db.query_columns_owned(sql.into(), None).await?.0)
}

/// A statement kept for its next call applies what its text mentions without
/// the text scanned again: a `CREATE` of a kept text, run in a transaction,
/// is a schema change that a rollback must drop the kept statements for.
#[test]
fn a_kept_statement_carries_what_its_text_mentions() -> Result<()> {
    futures::executor::block_on(async {
        let db = open().await?;
        db.execute("CREATE TABLE IF NOT EXISTS a(x)").await?; // prepared, kept
        db.execute("SELECT 1").await?;
        assert_eq!(engine(&db, |e| e.statements.len()).await, 2);
        db.begin().await?;
        db.execute("CREATE TABLE IF NOT EXISTS a(x)").await?; // from the kept one
        assert!(engine(&db, |e| e.schema_changed_in_transaction).await);
        db.rollback().await?;
        assert!(engine(&db, |e| e.statements.is_empty()).await);
        assert!(engine(&db, |e| !e.schema_changed_in_transaction).await);
        Ok(())
    })
}

/// A session prepares the commit's checkpoint once, whatever it commits
/// after, and drops it with its statements when a transaction that changed
/// the schema ends.
#[test]
fn the_checkpoint_statement_is_prepared_once_per_session() -> Result<()> {
    futures::executor::block_on(async {
        let db = open().await?;
        db.execute("CREATE TABLE t(x)").await?; // its commit prepares the checkpoint
        assert!(engine(&db, |e| e.checkpoint_statement.is_some()).await);
        let compiled = engine(&db, |e| e.tally.compiled).await;
        db.execute("INSERT INTO t VALUES (1)").await?; // prepared, with its commit
        assert_eq!(engine(&db, |e| e.tally.compiled).await, compiled + 1);
        db.execute("INSERT INTO t VALUES (1)").await?; // both kept
        db.execute("INSERT INTO t VALUES (1)").await?;
        assert_eq!(engine(&db, |e| e.tally.compiled).await, compiled + 1);
        assert_eq!(
            db.query("SELECT count(*) FROM t").await?[0][0].as_int(),
            Some(3)
        );

        db.begin().await?;
        db.execute("ALTER TABLE t ADD COLUMN y").await?;
        db.rollback().await?;
        assert!(engine(&db, |e| e.checkpoint_statement.is_none()).await);
        db.execute("INSERT INTO t VALUES (2)").await?; // commits, preparing it again
        assert!(engine(&db, |e| e.checkpoint_statement.is_some()).await);
        assert_eq!(
            db.query("PRAGMA integrity_check").await?[0][0].to_string(),
            "ok"
        );
        Ok(())
    })
}

/// Results of one statement share its column names, until a schema change
/// renames them.
#[test]
fn a_statements_runs_share_its_column_names() -> Result<()> {
    futures::executor::block_on(async {
        let db = open().await?;
        db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x)")
            .await?;
        let select = "SELECT * FROM t";
        let first = columns(&db, select).await?;
        assert_eq!(first.to_vec(), ["id", "x"]);
        assert!(Arc::ptr_eq(&first, &columns(&db, select).await?));
        // The same statement, kept, prepared again by the engine.
        db.execute("ALTER TABLE t RENAME COLUMN x TO y").await?;
        let renamed = columns(&db, select).await?;
        assert_eq!(renamed.to_vec(), ["id", "y"]);
        assert!(!Arc::ptr_eq(&first, &renamed));
        assert!(Arc::ptr_eq(&renamed, &columns(&db, select).await?));
        assert_eq!(
            first.to_vec(),
            ["id", "x"],
            "an earlier result keeps its own"
        );
        Ok(())
    })
}

/// A call that leaves nothing to make durable flushes nothing: the state is
/// the one it was, though a call that changes a row, or sets a record, flushes.
#[test]
fn a_call_that_changes_nothing_flushes_nothing() -> Result<()> {
    futures::executor::block_on(async {
        let db = open().await?;
        db.execute("CREATE TABLE t(x)").await?;
        db.execute("INSERT INTO t VALUES (1)").await?;
        let before = db.state().snapshot();
        db.query("SELECT * FROM t").await?;
        db.begin().await?;
        db.query("SELECT * FROM t").await?;
        db.rollback().await?;
        db.begin().await?;
        db.commit([]).await?;
        assert!(Arc::ptr_eq(&before, &db.state().snapshot()));

        db.execute("INSERT INTO t VALUES (2)").await?;
        let before = db.state().snapshot();
        db.begin().await?;
        db.commit([("outbox".into(), "x".into())]).await?;
        assert!(
            !Arc::ptr_eq(&before, &db.state().snapshot()),
            "a record is a change"
        );
        assert_eq!(db.record("outbox").await?, "x");
        Ok(())
    })
}

/// `ROLLBACK TO savepoint` inside a transaction that changed the schema must
/// keep `schema_changed_in_transaction = true` so the outer `ROLLBACK` still
/// expires statements prepared after the savepoint rollback (SQL-1).
#[test]
fn rollback_to_savepoint_preserves_schema_changed_in_transaction() -> Result<()> {
    futures::executor::block_on(async {
        let db = open().await?;
        db.execute("BEGIN").await?;
        db.execute("CREATE TABLE a(x INT)").await?;
        db.execute("SAVEPOINT s1").await?;
        db.execute("ROLLBACK TO s1").await?;
        assert!(engine(&db, |e| e.schema_changed_in_transaction).await);
        db.execute("INSERT INTO a VALUES (1)").await?;
        db.execute("ROLLBACK").await?;
        assert!(engine(&db, |e| e.statements.is_empty()).await);
        assert!(engine(&db, |e| !e.schema_changed_in_transaction).await);

        db.execute("CREATE TABLE c(y TEXT)").await?;
        assert!(
            db.execute("INSERT INTO a VALUES (1)").await.is_err(),
            "stale statement for rolled-back table `a` must not execute against `c`"
        );
        assert_eq!(
            db.query("SELECT count(*) FROM c").await?[0][0].as_int(),
            Some(0)
        );
        Ok(())
    })
}

/// A fatal I/O failure inside `measure_changed_schema` must fail the call
/// rather than swallowing the error and returning `Ok` on a poisoned session
/// (SQL-2).
#[test]
fn measure_changed_schema_propagates_fatal_io_errors() -> Result<()> {
    futures::executor::block_on(async {
        let store = Arc::new(MemoryKv::default());
        let cache = crate::state::simulation::open_cache(crate::state::simulation::cache_config(
            1 << 20,
            4 << 20,
        ));
        let opts = crate::state::StateOptions {
            frame_pages: 1,
            prefetch_pages: 0,
            ..Default::default()
        };
        let setup = Database::open(store.clone()).options(opts.clone()).await?;
        setup
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
            .await?;
        setup.checkpoint().await?;
        setup.save().await?;

        let db = Database::open(store)
            .options(opts)
            .cached(&cache, "sql2-test")
            .await?;
        // Clear turso's page cache and arm a KvIo fault so reading `sqlite_schema`
        // inside `measure_changed_schema` hits a fatal I/O error.
        let _rx = engine(&db, |e| {
            e.connection
                .as_ref()
                .unwrap()
                .get_pager()
                .clear_page_cache(false);
            e.io.arm_fault(1, false, false)
        })
        .await;
        let res = db.query("SELECT 'create'").await;
        assert!(
            res.is_err(),
            "fatal error in measure_changed_schema must not return Ok"
        );
        assert!(!db.is_usable());
        Ok(())
    })
}

/// A fatal storage error during a prepared statement inside a `transaction()`
/// body must surface the fatal error instead of `Refused(BODY_ENDED)` (Prior H7).
#[test]
fn run_prepared_surfaces_fatal_error_before_body_ended() -> Result<()> {
    futures::executor::block_on(async {
        let store = Arc::new(MemoryKv::default());
        let opts = crate::state::StateOptions {
            frame_pages: 1,
            prefetch_pages: 0,
            ..Default::default()
        };
        let setup = Database::open(store.clone()).options(opts.clone()).await?;
        setup
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, body TEXT)")
            .await?;
        setup
            .execute(
                "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<200) \
                 INSERT INTO t SELECT x, printf('%0500d', x) FROM c",
            )
            .await?;
        setup.checkpoint().await?;
        setup.save().await?;

        let db = Database::open(store).options(opts).await?;
        db.use_cache(None).await?;
        let sql = "SELECT length(body) FROM t WHERE id = ?1";
        // Prepare and cache `sql` in `db.statements`.
        db.query_with(sql, [crate::sql::Value::from_i64(1)]).await?;
        db.begin().await?;
        // Shut down the adapter so reading cold page for id=200 fails fatally.
        engine(&db, |e| e.io.shutdown()).await;
        let err = db
            .query_with(sql, [crate::sql::Value::from_i64(200)])
            .await
            .unwrap_err();
        assert!(
            !err.is::<crate::sql::Refused>(),
            "fatal I/O error must not be masked as Refused(BODY_ENDED): {err}"
        );
        assert!(!db.is_usable());
        Ok(())
    })
}
