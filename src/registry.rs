use std::{collections::HashMap, future::Future, pin::Pin, sync::Arc};

use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

use crate::ctx::WorkflowCtx;

// heap allocated, type-erased future with `Send` so tokio can move it between threads
pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

type ErasedFn = Box<
    dyn for<'a> Fn(&'a mut WorkflowCtx, Value) -> BoxFut<'a, anyhow::Result<Value>> + Send + Sync,
>;

#[derive(Default)]
pub struct Registry {
    map: HashMap<String, ErasedFn>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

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

    pub fn get(&self, name: &str) -> Option<&ErasedFn> {
        self.map.get(name)
    }
}
