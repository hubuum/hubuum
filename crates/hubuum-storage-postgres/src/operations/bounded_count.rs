//! Count authorized matches up to the first excess candidate in the caller's snapshot.
use diesel::pg::Pg;
use diesel::query_builder::{AstPass, Query, QueryFragment, QueryId};
use diesel::result::QueryResult;
use diesel::sql_types::BigInt;
use diesel_async::RunQueryDsl;
use hubuum_storage_core::ApiRequestExactTotal;

use crate::{PostgresConnection, PostgresStorageError};

#[derive(QueryId)]
struct BoundedCount<Q>(Q);

impl<Q> Query for BoundedCount<Q> {
    type SqlType = BigInt;
}

impl<Q: QueryFragment<Pg>> QueryFragment<Pg> for BoundedCount<Q> {
    fn walk_ast<'bind>(&'bind self, mut out: AstPass<'_, 'bind, Pg>) -> QueryResult<()> {
        const LOOKAHEAD: i64 = ApiRequestExactTotal::MAX_MATCHES + 1;
        out.push_sql("SELECT count(*) FROM (");
        self.0.walk_ast(out.reborrow())?;
        out.push_sql(" LIMIT ");
        out.push_bind_param::<BigInt, _>(&LOOKAHEAD)?;
        out.push_sql(") AS visible_matches");
        Ok(())
    }
}

pub(super) async fn count_matches<Q>(
    connection: &mut PostgresConnection,
    matches: Q,
) -> Result<i64, PostgresStorageError>
where
    Q: QueryFragment<Pg> + QueryId + Send,
{
    let count = BoundedCount(matches).get_result::<i64>(connection).await?;
    Ok(ApiRequestExactTotal::new(count)?.get())
}
