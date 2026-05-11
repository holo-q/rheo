//! Job lifecycle table. Lives inside the admission engine's mutex; consumers
//! only see snapshots. We don't deduplicate or coalesce — the daemon is happy
//! to track parallel jobs across all lanes; lanes do the contention work.

use std::collections::HashMap;

use rheo_protocol::{Job, JobSpec, JobState};

use crate::ts::ts_ms;

#[derive(Default)]
pub struct JobTable {
    jobs: HashMap<String, Job>,
}

impl JobTable {
    pub fn insert_submitted(&mut self, jid: String, spec: &JobSpec) -> Job {
        let job = Job {
            jid: jid.clone(),
            route: spec.route,
            lane: None,
            band: spec.band,
            state: JobState::Submitted,
            submitted_ms: ts_ms(),
            granted_ms: None,
            finished_ms: None,
            estimate: None,
            progress_pct: None,
            argv: spec.argv.clone(),
            cwd: Some(spec.cwd.clone()),
            exit_code: None,
            run_id: spec.run_id.clone(),
            node_id: spec.node_id.clone(),
        };
        self.jobs.insert(jid.clone(), job.clone());
        job
    }

    pub fn get(&self, jid: &str) -> Option<&Job> {
        self.jobs.get(jid)
    }

    pub fn get_mut(&mut self, jid: &str) -> Option<&mut Job> {
        self.jobs.get_mut(jid)
    }

    pub fn insert_recovered(&mut self, job: Job) {
        self.jobs.insert(job.jid.clone(), job);
    }

    pub fn snapshot(&self) -> Vec<Job> {
        self.jobs.values().cloned().collect()
    }

    pub fn remove(&mut self, jid: &str) -> Option<Job> {
        self.jobs.remove(jid)
    }
}
