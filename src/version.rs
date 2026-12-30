//! Changing the code of running workflows.
//!
//! A workflow can still be running when you deploy new code. If the new code calls different steps, it
//! no longer matches the journal. There are two ways to deal with this, and you can combine them.
//!
//! # Patches
//!
//! Guard the change with [`patched`](WorkflowCtx::patched). Workflows that already passed this point
//! keep the old behavior, and all others get the new one:
//!
//! ```no_run
//! use durablegres::ctx::WorkflowCtx;
//!
//! # async fn check_fraud(id: u32) -> anyhow::Result<()> { Ok(()) }
//! # async fn charge(id: u32) -> anyhow::Result<()> { Ok(()) }
//! async fn checkout(ctx: &mut WorkflowCtx, id: u32) -> anyhow::Result<()> {
//!     if ctx.patched("fraud-check").await? {
//!         ctx.step("check_fraud", || check_fraud(id)).await?;
//!     }
//!     ctx.step("charge", || charge(id)).await
//! }
//! ```
//!
//! Once no workflow from before the patch is running, remove the old path and replace `patched` with
//! [`deprecate_patch`](WorkflowCtx::deprecate_patch). Once no workflow that recorded the patch is
//! running either, remove that call as well.
//!
//! # Application versions
//!
//! Every workflow is saved with an `app_version`, and only workers with the same version run it. Give
//! new code a new version and keep workers with the old version running until their workflows finish.
//!
//! If you do not set a version, everything uses [`DEFAULT`]. It never changes, so new code also runs
//! the workflows that were started by old code, and you guard changes with patches. To separate old
//! and new code instead, set your own version on the worker and on the workflows you enqueue:
//!
//! ```
//! use durablegres::{queue::EnqueueOptions, worker::WorkerConfig};
//!
//! const APP_VERSION: &str = "checkout-1";
//!
//! let mut config = WorkerConfig::new("checkout");
//! config.app_version = APP_VERSION.to_string();
//!
//! let options = EnqueueOptions {
//!     app_version: Some(APP_VERSION.to_string()),
//!     ..Default::default()
//! };
//! ```
//!
//! To check a change before you deploy it, replay recorded workflows with
//! [`fixture`](crate::fixture).

use crate::{ctx::WorkflowCtx, error::Error};

/// The `app_version` used when you do not set one.
///
/// It is the same in every release of durablegres, so upgrading the crate does not affect unfinished
/// workflows. See the [module documentation](self) for when to set your own.
pub const DEFAULT: &str = "default";

const KIND: &str = "patch";

fn step_name(id: &str) -> String {
    format!("durable::patch:{id}")
}

impl WorkflowCtx {
    /// Returns whether this workflow should take the new code path.
    ///
    /// Returns `true` and records the patch if the workflow reaches this point for the first time.
    /// Returns `false` if the journal shows that the workflow already passed this point with the old code.
    /// The answer stays the same on recovery.
    ///
    /// Use a different `id` for each change.
    pub async fn patched(&mut self, id: &str) -> anyhow::Result<bool> {
        let name = step_name(id);
        let step_id = self.next_step;

        match self.entry_at(step_id).await? {
            Some((saved_name, saved_kind)) => {
                let matches = saved_name == name && saved_kind == KIND;
                if matches {
                    self.next_step += 1;
                }
                Ok(matches)
            }
            None if self.replay_only => Err(Error::ReplayEnd { step_id }.into()),
            None => {
                self.save_step(step_id, &name, KIND, None, None, 1).await?;
                self.next_step += 1;
                Ok(true)
            }
        }
    }

    /// Accepts the record of a patch whose old code path has been removed.
    ///
    /// Put this where [`patched`](Self::patched) was. It lets workflows that recorded the patch continue,
    /// and does nothing for new ones.
    pub async fn deprecate_patch(&mut self, id: &str) -> anyhow::Result<()> {
        let name = step_name(id);
        if let Some((saved_name, saved_kind)) = self.entry_at(self.next_step).await?
            && saved_name == name
            && saved_kind == KIND
        {
            self.next_step += 1;
        }
        Ok(())
    }

    async fn entry_at(&mut self, step_id: i32) -> anyhow::Result<Option<(String, String)>> {
        let entry = self.journal().await?.get(&step_id);
        Ok(entry.map(|e| (e.name.clone(), e.kind.clone())))
    }
}
