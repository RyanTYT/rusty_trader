//! Database layer: schema types, typed CRUD, and the session/executor seams.
//!
//! The layer is deliberately bottom-up:
//!
//! 1. [`exec`](crate::database::exec) — *where* a statement runs ([`exec::Exec`](crate::database::exec::Exec): a pool or a borrowed
//!    connection).
//! 2. [`db`](crate::database::db) — *how* statements are grouped ([`db::DbTxn`](crate::database::db::DbTxn) for atomic work,
//!    [`db::DbDirect`](crate::database::db::DbDirect) for independent work) plus [`db::DbError`](crate::database::db::DbError).
//! 3. [`crud`](crate::database::crud) — the generic statement implementations ([`crud::CRUD`](crate::database::crud::CRUD),
//!    [`crud::CRUDTrait`](crate::database::crud::CRUDTrait)) and the macros that forward them to model wrappers.
//! 4. [`models`](crate::database::models) — row/key/enum types mirrored from the SQL schema.
//! 5. [`models_crud`](crate::database::models_crud) — one wrapper per table plus the asset-class interface
//!    enums (stock/option/forex dispatch).
//! 6. [`tables`](crate::database::tables) — [`tables::DbTables`](crate::database::tables::DbTables): one accessor per table on any session.
//!
//! # How it is built
//!
//! There is one statement engine, not one per table. [`CRUD`](crate::database::crud::CRUD)
//! is generic over an [`Exec`](crate::database::exec::Exec) and over the table's
//! key struct, and every SQL string it runs is assembled at runtime from the
//! `Insertable` fields (`pri_*` always, `opt_*` only when `Some`). That single
//! engine is what makes partial updates and generated identity columns work
//! without a statement per operation.
//!
//! On top of it:
//!
//! - [`DbTxn`](crate::database::db::DbTxn) / [`DbDirect`](crate::database::db::DbDirect)
//!   are the two *sessions* — a transaction, or a pool/direct connection.
//!   [`DbTables`](crate::database::tables::DbTables) is blanket-implemented for
//!   both, so call sites name the table and call the operation.
//! - [`models_crud`](crate::database::models_crud) is one wrapper per table
//!   (e.g. [`models_crud::current_positions`](crate::database::models_crud::current_positions))
//!   plus the stock/option/forex dispatch enums. The
//!   [`implement_all_crud_methods!`](macro@crate::implement_all_crud_methods)
//!   macro generates the eight operations on a wrapper;
//!   [`implement_crud_trait_for_interface!`](macro@crate::implement_crud_trait_for_interface)
//!   does the same for the dispatch enums.
//! - [`models`](crate::database::models) holds the row, key and enum types
//!   mirrored from the SQL schema; the `ExtractPrimaryKeys` / `ExtractFullKeys`
//!   derives (from the `crud_models` crate) generate the key structs and the
//!   `Insertable` impl.
//!
//! # Where it sits
//!
//! Above the database layer nothing knows about SQL: strategies and the order
//! engine call the `*Ops` traits, and the `*Ops` traits are implemented by these
//! wrappers. That is what lets the replay lane reuse this layer unchanged — in
//! `Storage::Postgres` it writes the SQL, in `Storage::Memory` the
//! [`in_mem!`](macro@crate::in_mem) guard at the top of each `*Ops` impl serves
//! the request from the session's [`Accounts`](crate::backtester::client::accounts)
//! instead. The interception lives here, not in the strategies.
//!
//! Typical use:
//!
//! ```no_run
//! use trading_app::database::crud::CRUDTrait;
//! use trading_app::database::db::DbTxn;
//! use trading_app::database::models::{AssetType, Status, StrategyFullKeys};
//! use trading_app::database::tables::DbTables;
//!
//! # async fn example(pool: &sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
//! let asset = AssetType::Stock;
//! let mut txn = DbTxn::begin(pool).await?;
//! txn.strategy()
//!     .create(&StrategyFullKeys { strategy: "demo".into(), status: Status::Active })
//!     .await?;
//! let open = txn.open_orders(&asset).read_all().await?;
//! txn.commit().await?;
//! # let _ = open;
//! # Ok(())
//! # }
//! ```
//!
//! A session owns the connection/transaction; the model handles returned by
//! [`tables::DbTables`](crate::database::tables::DbTables) only borrow it for one operation, so keep operations
//! sequential rather than holding two models from one session.

/// Generic statement layer: [`CRUD`](crate::database::crud), [`CRUDTrait`](crate::database::crud), and model-forwarding macros.
pub mod crud;
/// Sessions ([`DbTxn`](crate::database::db), [`DbDirect`](crate::database::db)), the [`DbConn`](crate::database::db) seam, and [`DbError`](crate::database::db).
pub mod db;
/// Query execution seam ([`Exec`](crate::database::exec)).
pub mod exec;
/// Row, key, and classification types mirrored from the SQL schema.
pub mod models;
/// Per-table CRUD wrappers and asset-class interface enums.
pub mod models_crud;
/// Session accessors: one method per table ([`DbTables`](crate::database::tables)).
pub mod tables;
