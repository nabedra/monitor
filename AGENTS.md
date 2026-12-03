# Nabedra Monitor workflow

This is an independent Rust crate. Work from a dedicated branch and worktree. Share the expected user behavior and acceptance check at the start. Give each co-agent exclusive ownership of the files they edit and agree on the module interfaces first.

Use the smallest real integration check that crosses the changed boundary. Linux collectors can use a mounted procfs/sysfs fixture. For storage changes, exercise a released Nabedra Database or a fake server that accurately implements the public wire contract. Verify server version, TLS, authorization, retries and recovery independently where applicable. Keep `cargo fmt --all -- --check` and `cargo test --locked` green.

Monitor uses the database's public HTTP API. Changes to that contract belong in the database repository and require that repository's review. Maintain evidence in the change thread or pull request, including links to external workflows. Explicit approval is required to deploy or publish a release.
