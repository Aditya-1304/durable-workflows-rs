use crate::{ctx::WorkflowCtx, error::Error};

pub const DEFAULT: &str = env!("DURABLE_APP_VERSION");

const KIND: &str = "patch";

fn step_name(id: &str) -> String {
    format!("durable::patch:{id}")
}

impl WorkflowCtx {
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
