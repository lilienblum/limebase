use std::time::Duration;

use limebase::{
    Database,
    sql::{Engine, QueryError, QueryLimits, ResultRows, Session, proto},
};
use uuid::Uuid;

#[derive(Default)]
struct Count(usize);

impl ResultRows for Count {
    fn streams_rows(&self) -> bool {
        true
    }

    fn begin(&mut self, cols: &[proto::Col]) -> anyhow::Result<()> {
        assert_eq!(cols.len(), 1);
        Ok(())
    }

    async fn row(&mut self, _: proto::Row, encoded_bytes: usize) -> anyhow::Result<()> {
        assert!(encoded_bytes <= 1024);
        self.0 += 1;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let key = [Uuid::new_v4().into_bytes(), Uuid::new_v4().into_bytes()];
    let db = Database::open_native_local(directory.path(), key.as_flattened().try_into()?).await?;
    let engine = Engine::new(db.with_query_limits(QueryLimits {
        max_value_bytes: 512,
        max_result_bytes: 1024,
        statement_timeout: Duration::from_secs(2),
        ..Default::default()
    }));
    let mut session = Session::default();
    let stmt = proto::Stmt::new(
        "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<100)
         SELECT zeroblob(256) FROM n",
        true,
    );
    let error = session.execute(&engine, stmt.clone()).await.unwrap_err();
    assert_eq!(error.downcast_ref(), Some(&QueryError::ResultTooBig));

    let mut sink = Count::default();
    session.execute_to(&engine, stmt, &mut sink).await?;
    assert_eq!(sink.0, 100);
    println!("Streamed {} rows", sink.0);
    Ok(())
}
