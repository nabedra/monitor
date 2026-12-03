# OLAP wire contract

`olap-vectors.json` is a byte-for-byte copy of the database ORM fixture at the
commit in `source.json`. Its server code inherits the 0.4.0 behavior at
`ba6efb81c1f31c2cea4be67810076ec1110e3902`. The snapshot is pinned by commit
because the database repository has no 0.4.0 Git tag.

`cargo test --locked --test contract` runs the real Monitor sink and HTTP
client through shard creation, a two-row insert and retention. The replay
compares the shared operations' UTF-8 request bodies with the request ID
substituted, checks the method, path and headers, and serves the shared response
bodies. Monitor lists shards from its registry. The database ORMs replay the
legacy `table.list` fallback through their public listing methods.

The drift workflow always checks the pinned snapshot. It also compares the
newest GitHub database release when one exists. A release commit that is an
ancestor of the vector snapshot is skipped.
