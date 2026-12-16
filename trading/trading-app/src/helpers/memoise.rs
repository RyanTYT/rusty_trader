//! TTL memoisation of fallible computations.
//!
//! [`Memoized`](crate::helpers::memoise::Memoized) wraps a function `I -> Result<V, E>` in a `moka` TTL cache.
//! The cache key is *derived* by `key_fn` instead of requiring `I: Hash + Eq`,
//! so raw inputs such as an [`ibapi::contracts::Contract`] can be cached by a
//! narrower identity than their own equality.
//!
//! # Semantics
//!
//! - `f` always receives the original input, never the derived key.
//! - Concurrent calls for the same key run `f` once: `try_get_with` shares the
//!   in-flight computation instead of stampeding.
//! - Errors are returned but **not cached**, so the next call retries.
//! - Failures are cloned out of the shared `Arc<E>`, hence `E: Clone`.
//! - Entries expire `ttl` after insertion; there is no size bound.

use moka::sync::Cache;
use std::any::Any;
use std::fmt::Display;
use std::hash::Hash;
use std::sync::Arc;
use std::time::Duration;

// ---------------------------------------------------------------------
// Memoized: I = raw input (may not be Hash/Eq), K = derived cache key
// ---------------------------------------------------------------------
//
// `key_fn` turns the raw input into something hashable/comparable
// (e.g. Contract -> HashContract, f64 -> its bit pattern or a rounded
// string). `f` still receives the *original* input, so the compute
// logic doesn't need to know or care that a derived key exists.

/// A fallible function memoised in a TTL cache.
///
/// - `I` is the raw input type; it needs no `Hash`/`Eq`.
/// - `K` is the derived cache key returned by `key_fn`.
/// - `V` is the cached value; callers receive clones.
/// - `E` is the error type; it must be `Clone + Display` because it is cloned
///   out of the shared result and used for [`AnyMemoized`]'s string errors.
pub struct Memoized<I, K, V, E>
where
    K: Hash + Eq + Send + Sync + Clone + 'static,
    V: Clone + Send + Sync + 'static,
    E: Clone + Send + Sync + Display + 'static,
{
    /// TTL cache keyed by the value produced by `key_fn`.
    cache: Cache<K, V>,
    /// Derives a hashable identity from a raw input without consuming it.
    key_fn: Box<dyn Fn(&I) -> K + Send + Sync>,
    /// The wrapped computation; always receives the original input.
    f: Box<dyn Fn(&I) -> Result<V, E> + Send + Sync>,
}

impl<I, K, V, E> Memoized<I, K, V, E>
where
    K: Hash + Eq + Send + Sync + Clone + 'static,
    V: Clone + Send + Sync + 'static,
    E: Clone + Send + Sync + Display + 'static,
{
    /// Builds a cache whose entries live for `ttl`.
    ///
    /// `key_fn` must be deterministic for a given input: two inputs that should
    /// share a cache entry must derive equal keys. `f` is the computation; it
    /// sees the original `I`, not `K`.
    pub fn new(
        ttl: Duration,
        key_fn: impl Fn(&I) -> K + Send + Sync + 'static,
        f: impl Fn(&I) -> Result<V, E> + Send + Sync + 'static,
    ) -> Self {
        Self {
            cache: Cache::builder().time_to_live(ttl).build(),
            key_fn: Box::new(key_fn),
            f: Box::new(f),
        }
    }

    /// Returns the cached value for `input`, computing it on a miss.
    ///
    /// Concurrent misses for the same key wait on one computation. An `Err` is
    /// propagated as a clone and is *not* stored, so a later call retries.
    ///
    /// # Panics
    ///
    /// Only if the wrapped `f` panics; cache bookkeeping itself is infallible.
    pub fn call(&self, input: I) -> Result<V, E> {
        let key = (self.key_fn)(&input);
        self.cache
            .try_get_with(key, || (self.f)(&input))
            .map_err(|e: Arc<E>| (*e).clone())
    }
}

// ---------------------------------------------------------------------
// Type-erased wrapper, updated for the extra I param
// ---------------------------------------------------------------------
// Only I changes at the erasure boundary — downcast the raw input to I,
// everything else (key derivation, caching) happens inside `call`.

/// Type-erased view of a [`Memoized`], for storing heterogeneous caches in one
/// collection.
///
/// The raw input travels as `Box<dyn Any + Send>` and is downcast back to the
/// concrete `I` inside [`AnyMemoized::call_any`]; the result is boxed again.
pub trait AnyMemoized: Send + Sync {
    /// Calls the underlying [`Memoized::call`] with a type-erased input.
    ///
    /// # Panics
    ///
    /// Panics if the boxed input is not the concrete `I` the entry was built
    /// for; the message names the expected type.
    ///
    /// Errors are stringified with [`Display`].
    fn call_any(&self, input: Box<dyn Any + Send>) -> Result<Box<dyn Any + Send>, String>;
}

impl<I, K, V, E> AnyMemoized for Memoized<I, K, V, E>
where
    I: Send + 'static,
    K: Hash + Eq + Send + Sync + Clone + 'static,
    V: Clone + Send + Sync + 'static,
    E: Clone + Send + Sync + Display + 'static,
{
    fn call_any(&self, input: Box<dyn Any + Send>) -> Result<Box<dyn Any + Send>, String> {
        let input = *input.downcast::<I>().unwrap_or_else(|_| {
            panic!(
                "AnyMemoized: input type mismatch for {}",
                std::any::type_name::<I>()
            )
        });
        self.call(input)
            .map(|v| Box::new(v) as Box<dyn Any + Send>)
            .map_err(|e| e.to_string())
    }
}

// ---------------------------------------------------------------------
// MemoizedAsync: async twin of Memoized
// ---------------------------------------------------------------------
//
// Same key derivation and TTL semantics, but the wrapped computation returns
// a future. `moka::future::Cache::try_get_with` awaits the init future inside
// the *caller's* task — it has no executor of its own and spawns nothing — so
// `call` must be awaited by whoever owns the runtime.

/// An async fallible function memoised in a TTL cache.
///
/// - `I` is the raw input type; it needs no `Hash`/`Eq` and is moved into `f`.
/// - `K` is the derived cache key returned by `key_fn`.
/// - `V` is the cached value; callers receive clones.
/// - `E` is the error type; it must be `Clone + Display` because it is cloned
///   out of the shared result and used for [`AnyMemoizedAsync`]'s string errors.
pub struct MemoizedAsync<I, K, V, E>
where
    K: Hash + Eq + Send + Sync + Clone + 'static,
    V: Clone + Send + Sync + 'static,
    E: Clone + Send + Sync + Display + 'static,
{
    /// TTL cache keyed by the value produced by `key_fn`.
    cache: moka::future::Cache<K, V>,
    /// Derives a hashable identity from a raw input without consuming it.
    key_fn: Box<dyn Fn(&I) -> K + Send + Sync>,
    /// The wrapped computation; receives the original input by value.
    f: Box<
        dyn Fn(I) -> std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<V, E>> + Send + 'static>,
            > + Send
            + Sync,
    >,
}

impl<I, K, V, E> MemoizedAsync<I, K, V, E>
where
    K: Hash + Eq + Send + Sync + Clone + 'static,
    V: Clone + Send + Sync + 'static,
    E: Clone + Send + Sync + Display + 'static,
{
    /// Builds a cache whose entries live for `ttl`.
    ///
    /// `key_fn` must be deterministic for a given input: two inputs that should
    /// share a cache entry must derive equal keys. `f` is the computation; it
    /// sees the original `I`, not `K`.
    pub fn new(
        ttl: Duration,
        key_fn: impl Fn(&I) -> K + Send + Sync + 'static,
        f: impl Fn(I) -> std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<V, E>> + Send + 'static>,
            > + Send
            + Sync
            + 'static,
    ) -> Self {
        Self {
            cache: moka::future::Cache::builder()
                .time_to_live(ttl)
                .build(),
            key_fn: Box::new(key_fn),
            f: Box::new(f),
        }
    }

    /// Returns the cached value for `input`, computing it on a miss.
    ///
    /// Concurrent misses for the same key wait on one computation. An `Err` is
    /// propagated as a clone and is *not* stored, so a later call retries.
    pub async fn call(&self, input: I) -> Result<V, E> {
        let key = (self.key_fn)(&input);
        let compute = (self.f)(input);
        self.cache
            .try_get_with(key, compute)
            .await
            .map_err(|e: Arc<E>| (*e).clone())
    }

    /// Drops every cached entry; the next call recomputes.
    pub fn clear(&self) {
        self.cache.invalidate_all();
    }
}

/// Type-erased view of a [`MemoizedAsync`], for storing heterogeneous caches in
/// one collection.
///
/// The raw input travels as `Box<dyn Any + Send>` and is downcast back to the
/// concrete `I` inside [`AnyMemoizedAsync::call_any_async`]; the result is boxed
/// again. Errors are stringified with [`Display`].
pub trait AnyMemoizedAsync: Send + Sync {
    /// Calls the underlying [`MemoizedAsync::call`] with a type-erased input.
    ///
    /// # Panics
    ///
    /// Panics if the boxed input is not the concrete `I` the entry was built
    /// for; the message names the expected type.
    fn call_any_async(
        &self,
        input: Box<dyn Any + Send>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Box<dyn Any + Send>, String>> + Send + '_>,
    >;

    /// Drops every cached entry.
    fn clear_any(&self);
}

impl<I, K, V, E> AnyMemoizedAsync for MemoizedAsync<I, K, V, E>
where
    I: Send + 'static,
    K: Hash + Eq + Send + Sync + Clone + 'static,
    V: Clone + Send + Sync + 'static,
    E: Clone + Send + Sync + Display + 'static,
{
    fn call_any_async(
        &self,
        input: Box<dyn Any + Send>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Box<dyn Any + Send>, String>> + Send + '_>,
    > {
        Box::pin(async move {
            let input = *input.downcast::<I>().unwrap_or_else(|_| {
                panic!(
                    "AnyMemoizedAsync: input type mismatch for {}",
                    std::any::type_name::<I>()
                )
            });
            self.call(input)
                .await
                .map(|v| Box::new(v) as Box<dyn Any + Send>)
                .map_err(|e| e.to_string())
        })
    }

    fn clear_any(&self) {
        self.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn clear_invalidates_cached_value() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let cache = MemoizedAsync::<String, String, usize, String>::new(
            Duration::from_secs(60),
            |key: &String| key.clone(),
            move |_key: String| {
                let counter = counter.clone();
                Box::pin(async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(1)
                })
            },
        );

        assert_eq!(
            futures::executor::block_on(cache.call("a".to_string())),
            Ok(1)
        );
        assert_eq!(
            futures::executor::block_on(cache.call("a".to_string())),
            Ok(1)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        cache.clear();

        assert_eq!(
            futures::executor::block_on(cache.call("a".to_string())),
            Ok(1)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
