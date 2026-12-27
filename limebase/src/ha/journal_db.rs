//! Synchronous operations for the Raft worker, using Turso's file-backed pager.
use anyhow::{Context, Result, ensure};
use std::{cell::RefCell, collections::HashMap, ops::Deref, path::Path};
use std::{sync::Arc, time::Duration};
use turso::core::{
    self, ConnectOpts, Database, OpenFlags, OpenOptions, PlatformIO, SessionRole, Value,
};
use turso_sqlite::SqliteDialect;

pub(super) struct Connection {
    inner: Arc<core::Connection>,
    // Bounded by the static journal SQL. Take each statement out while in
    // use so nested queries never borrow the cache across a row callback.
    cache: RefCell<HashMap<&'static str, core::Statement>>,
}

impl Connection {
    pub fn open(path: &Path) -> Result<Self> {
        Self::connect(path, OpenFlags::Create)
    }
    pub fn read(path: &Path) -> Result<Self> {
        Self::connect(path, OpenFlags::None)
    }
    fn connect(path: &Path, flags: OpenFlags) -> Result<Self> {
        let db = Database::open(
            Arc::new(PlatformIO::new()?),
            path.to_str().context("invalid journal path")?,
            OpenOptions::new(Arc::new(SqliteDialect)).flags(flags),
        )?;
        let inner = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
        inner.set_busy_timeout(Duration::from_secs(5));
        // Turso shares a pager across connections to an open file. Restrict
        // the session itself, including when a writer already owns the file.
        if flags == OpenFlags::None {
            inner.execute("PRAGMA query_only=1")?;
        } else {
            inner.execute("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON; PRAGMA foreign_keys=1")?;
            ensure!(
                inner
                    .pragma_query("synchronous")?
                    .first()
                    .and_then(|row| row.first())
                    .and_then(Value::as_int)
                    == Some(2),
                "journal requires full sync"
            );
        }
        Ok(Self {
            inner,
            cache: Default::default(),
        })
    }
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        Ok(self.inner.execute(sql)?)
    }
    pub fn execute<const N: usize>(&self, sql: &'static str, args: [&dyn Bind; N]) -> Result<()> {
        self.prepare(sql)?.execute(args)
    }
    pub fn query_row<T, const N: usize>(
        &self,
        sql: &'static str,
        args: [&dyn Bind; N],
        map: impl FnOnce(Row<'_>) -> Result<T>,
    ) -> Result<T> {
        self.prepare(sql)?.query_row(args, map)
    }
    pub fn query_opt<T, const N: usize>(
        &self,
        sql: &'static str,
        args: [&dyn Bind; N],
        map: impl FnOnce(Row<'_>) -> Result<T>,
    ) -> Result<Option<T>> {
        self.prepare(sql)?.query_opt(args, map)
    }
    pub fn prepare(&self, sql: &'static str) -> Result<Query<'_>> {
        let stmt = match self.cache.borrow_mut().remove(sql) {
            Some(s) => s,
            None => self.inner.prepare(sql)?,
        };
        Ok(Query {
            db: self,
            sql,
            stmt: Some(stmt),
        })
    }
    pub fn transaction(&mut self) -> Result<Tx<'_>> {
        self.execute_batch("BEGIN")?;
        Ok(Tx(self))
    }
    pub fn writer(&mut self) -> Result<Tx<'_>> {
        self.execute_batch("BEGIN IMMEDIATE")?;
        Ok(Tx(self))
    }
    pub fn fold_wal(&self) -> Result<()> {
        let res = self
            .inner
            .prepare("PRAGMA wal_checkpoint(TRUNCATE)")?
            .run_collect_rows()?;
        ensure!(
            res.len() == 1 && res[0].first().and_then(Value::as_int) == Some(0),
            "failed to checkpoint staging journal"
        );
        Ok(())
    }
}

pub(super) struct Tx<'a>(&'a Connection);
impl Deref for Tx<'_> {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.0
    }
}

impl Tx<'_> {
    pub fn commit(self) -> Result<()> {
        self.execute_batch("COMMIT")
    }
}

impl Drop for Tx<'_> {
    fn drop(&mut self) {
        if !self.inner.get_auto_commit() {
            let _ = self.execute_batch("ROLLBACK");
        }
    }
}

pub(super) trait Bind {
    fn val(&self) -> Result<Value>;
}
impl<T: Bind + ?Sized> Bind for &T {
    fn val(&self) -> Result<Value> {
        (*self).val()
    }
}

impl Bind for u64 {
    fn val(&self) -> Result<Value> {
        Ok(Value::from_i64((*self).try_into()?))
    }
}

impl Bind for u32 {
    fn val(&self) -> Result<Value> {
        Ok(Value::from_i64((*self).into()))
    }
}

impl Bind for bool {
    fn val(&self) -> Result<Value> {
        Ok(Value::from_i64((*self).into()))
    }
}

impl Bind for [u8] {
    fn val(&self) -> Result<Value> {
        Ok(Value::from_slice(self)?)
    }
}

impl Bind for [u8; 16] {
    fn val(&self) -> Result<Value> {
        self.as_slice().val()
    }
}

impl Bind for Vec<u8> {
    fn val(&self) -> Result<Value> {
        self.as_slice().val()
    }
}

impl Bind for str {
    fn val(&self) -> Result<Value> {
        Ok(Value::from_text(self.to_owned()))
    }
}

impl Bind for String {
    fn val(&self) -> Result<Value> {
        self.as_str().val()
    }
}

impl Bind for Option<u64> {
    fn val(&self) -> Result<Value> {
        self.map_or(Ok(Value::Null), |v| v.val())
    }
}
macro_rules! params {
    ($($param:expr),* $(,)?) => {
        [$(&$param as &dyn $crate::ha::journal_db::Bind),*]
    };
}
pub(super) use params;
pub(super) struct Query<'a> {
    db: &'a Connection,
    sql: &'static str,
    stmt: Option<core::Statement>,
}

impl Drop for Query<'_> {
    fn drop(&mut self) {
        let mut stmt = self.stmt.take().unwrap();
        if stmt.reset().is_ok() {
            stmt.clear_bindings();
            self.db.cache.borrow_mut().insert(self.sql, stmt);
        }
    }
}

impl Query<'_> {
    pub fn query<const N: usize>(&mut self, args: [&dyn Bind; N]) -> Result<Rows<'_>> {
        let st = self.stmt.as_mut().unwrap();
        ensure!(
            st.parameters_count() == N,
            "journal parameter count mismatch"
        );
        st.reset()?;
        for (i, v) in args.iter().enumerate() {
            st.bind_at((i + 1).try_into()?, v.val()?)?;
        }
        Ok(Rows(st))
    }
    pub fn execute<const N: usize>(&mut self, args: [&dyn Bind; N]) -> Result<()> {
        Ok(self.query(args)?.0.run_ignore_rows()?)
    }
    pub fn query_row<T, const N: usize>(
        &mut self,
        args: [&dyn Bind; N],
        map: impl FnOnce(Row<'_>) -> Result<T>,
    ) -> Result<T> {
        self.query_opt(args, map)?.context("missing journal row")
    }
    pub fn query_opt<T, const N: usize>(
        &mut self,
        args: [&dyn Bind; N],
        map: impl FnOnce(Row<'_>) -> Result<T>,
    ) -> Result<Option<T>> {
        self.query(args)?.next()?.map(map).transpose()
    }
}

pub(super) struct Rows<'a>(&'a mut core::Statement);
impl Rows<'_> {
    pub fn next(&mut self) -> Result<Option<Row<'_>>> {
        Ok(self.0.run_one_step_blocking(|| Ok(()), || Ok(()))?.map(Row))
    }
}

pub(super) struct Row<'a>(&'a core::Row);
pub(super) trait ReadVal: Sized {
    fn parse(v: &Value) -> Result<Self>;
}

impl ReadVal for u64 {
    fn parse(v: &Value) -> Result<Self> {
        Ok(v.as_int().context("not integer")?.try_into()?)
    }
}

impl ReadVal for u32 {
    fn parse(v: &Value) -> Result<Self> {
        Ok(u64::parse(v)?.try_into()?)
    }
}

impl ReadVal for bool {
    fn parse(v: &Value) -> Result<Self> {
        Ok(u64::parse(v)? != 0)
    }
}

impl ReadVal for Vec<u8> {
    fn parse(v: &Value) -> Result<Self> {
        Ok(v.to_blob().context("not blob")?.to_vec())
    }
}
impl<'a> Row<'a> {
    pub fn get<T: ReadVal>(&self, col: usize) -> Result<T> {
        T::parse(self.0.get_value(col))
    }
    pub fn blob(&self, col: usize) -> Result<&'a [u8]> {
        self.0.get_value(col).to_blob().context("not blob")
    }
    pub fn text(&self, col: usize) -> Result<&'a str> {
        self.0.get_value(col).to_text().context("not text")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_stays_read_only_while_writer_commits_and_rolls_back() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("journal");
        let mut writer = Connection::open(&path)?;
        writer.execute_batch("CREATE TABLE t(i INTEGER PRIMARY KEY); INSERT INTO t VALUES(1)")?;
        let read = Connection::read(&path)?;
        let count =
            |db: &Connection| db.query_row("SELECT count(*) FROM t", [], |r| r.get::<u64>(0));
        assert!(read.execute_batch("INSERT INTO t VALUES(5)").is_err());
        read.execute_batch("BEGIN")?;
        assert_eq!(count(&read)?, 1);
        let insert = "INSERT INTO t VALUES(?)";
        {
            let tx = writer.writer()?;
            tx.execute(insert, params![2u64])?;
            assert!(tx.execute(insert, params![u64::MAX]).is_err());
        }
        assert_eq!(count(&writer)?, 1);
        let tx = writer.writer()?;
        tx.execute(insert, params![3u64])?;
        tx.commit()?;
        assert_eq!(count(&writer)?, 2);
        assert_eq!(count(&read)?, 1);
        read.execute_batch("COMMIT")?;
        assert_eq!(count(&read)?, 2);
        drop(read);
        drop(writer);
        assert_eq!(count(&Connection::open(&path)?)?, 2);
        Ok(())
    }
}
