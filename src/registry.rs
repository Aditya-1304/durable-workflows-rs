//! The registry of workflow functions.
//!
//! Workflows are saved in the database by name. The [`Registry`] tells a worker which function to run
//! for each name.

use std::{collections::HashMap, future::Future, pin::Pin, sync::Arc};

use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

use crate::ctx::WorkflowCtx;

/// A boxed future that can move between threads.
///
/// Workflow functions and [`tx_step`](crate::ctx::WorkflowCtx::tx_step) closures return this type.
/// Create one with `Box::pin(async move { ... })`.
pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

type ErasedFn = Box<
    dyn for<'a> Fn(&'a mut WorkflowCtx, Value) -> BoxFut<'a, anyhow::Result<Value>> + Send + Sync,
>;

/// A set of workflow functions, by name.
///
/// ```
/// use durablegres::{ctx::WorkflowCtx, registry::Registry};
///
/// async fn greet(ctx: &mut WorkflowCtx, name: String) -> anyhow::Result<String> {
///     ctx.step("greet", || async { Ok(format!("Hello, {name}")) }).await
/// }
///
/// let mut registry = Registry::new();
/// registry.register("greet", |ctx, name: String| Box::pin(greet(ctx, name)));
/// ```
#[derive(Default)]
pub struct Registry {
    map: HashMap<String, ErasedFn>,
}

impl Registry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a workflow function under `name`, replacing any earlier one.
    ///
    /// The input and output are stored as JSON. Unfinished workflows are found by this name, so do not
    /// rename a workflow while some are still running.
    ///
    /// To give a workflow access to clients or configuration, capture them in the closure and clone them
    /// for each run:
    ///
    /// ```
    /// # use durablegres::{ctx::WorkflowCtx, registry::Registry};
    /// #[derive(Clone)]
    /// struct Mailer;
    ///
    /// async fn welcome(ctx: &mut WorkflowCtx, user: u32, mailer: Mailer) -> anyhow::Result<()> {
    ///     // ...
    ///     Ok(())
    /// }
    ///
    /// let mailer = Mailer;
    /// let mut registry = Registry::new();
    /// registry.register("welcome", move |ctx, user: u32| {
    ///     Box::pin(welcome(ctx, user, mailer.clone()))
    /// });
    /// ```
    pub fn register<I, O, F>(&mut self, name: &str, f: F)
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: for<'a> Fn(&'a mut WorkflowCtx, I) -> BoxFut<'a, anyhow::Result<O>>
            + Send
            + Sync
            + 'static,
    {
        let f = Arc::new(f);
        let erased: ErasedFn = Box::new(move |ctx, input| {
            let f = f.clone();
            Box::pin(async move {
                let typed: I = serde_json::from_value(input)?;
                let out = f(ctx, typed).await?;
                Ok(serde_json::to_value(out)?)
            })
        });
        self.map.insert(name.to_string(), erased);
    }

    /// Returns the function registered under `name`.
    pub fn get(&self, name: &str) -> Option<&ErasedFn> {
        self.map.get(name)
    }
}
