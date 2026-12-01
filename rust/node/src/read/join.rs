//! Bind event and current-object inputs under one publication boundary.
use super::*;

impl Node {
    /// Bind and pin both inputs under the same publication lock.
    pub fn join(
        &self,
        branches: &[u16],
        from: u64,
        to: u64,
        plan: &data_seeds::relational::join::Plan,
        limit: Option<usize>,
        context: &data_seeds::cast::Context,
    ) -> Result<data_seeds::relational::join::Join> {
        if from >= to || branches.is_empty() {
            return Err("Join requires a branch scope and time window".into());
        }
        let runtime = self.runtime.lock().map_err(|_| "Native writer poisoned")?;
        let trie = self.trie();
        let mut path = trie.path(trie.branch(branches[0])?.id)?;
        for &id in &branches[1..] {
            let other = trie.path(trie.branch(id)?.id)?;
            let common = path.iter().zip(&other).take_while(|(a, b)| a == b).count();
            path.truncate(common);
        }
        let scope = *path.last().ok_or("Missing join scope")?;
        let resolve = |input: &data_seeds::relational::join::Input| -> Result<_> {
            let ids = if input.path == ["events"] {
                let mut events = Vec::new();
                for &id in branches {
                    if trie.route(id)?.pods()?.is_none() {
                        events.push(id)
                    }
                }
                events
            } else {
                trie.resolve(scope, &input.path)?
            };
            let mut defs = Vec::new();
            let mut seen = std::collections::HashSet::new();
            for &id in &ids {
                for version in trie.branch_versions(id)? {
                    let route = trie.route(version)?;

                    if seen.insert(route.definition) {
                        defs.push(trie.registered().definition(route.definition)?);
                    }
                }
            }
            Ok((ids, defs))
        };
        let (left, ld) = resolve(&plan.inputs[0])?;
        let (right, rd) = resolve(&plan.inputs[1])?;
        let bound = plan.bind([&ld, &rd])?;
        let mut runtime = runtime;
        use data_seeds::relational::join::{ObjectInput, Rows};
        let mut input = |ids: &[u16], q: &Query| -> Result<Rows> {
            let q = q.clone().context(context.clone());
            let route = trie.route(*ids.first().ok_or("Empty join input")?)?;
            if route.pods()?.is_some() {
                let source = route.source()?;
                for &id in ids {
                    if trie.route(id)?.source()? != source {
                        return Err("Expected one current collection".into());
                    }
                }
                let def = crate::sql::projection_definitions(&trie, ids)?;
                let [definition] = def.as_slice() else {
                    return Err("Select a single object major version".into());
                };
                let mut rows = ObjectInput::new(
                    trie.registered().definition(*definition)?,
                    &q,
                    self.memory.clone(),
                )?;
                self.current_objects(&source, |o| Ok(rows.push(o)?), || Ok(()))?;
                Ok(rows.finish())
            } else {
                let (inputs, _) = self.inputs(&mut runtime, ids, from, to, &q)?;
                Ok(Rows::seeds(self.planned_cursor(inputs, q)?))
            }
        };
        let left = input(&left, &bound.queries()[0])?;
        let right = input(&right, &bound.queries()[1])?;
        Ok(bound.open_rows(self.memory.clone(), limit, left, right)?)
    }
}
