//! Input sources for the bench command: faker payloads and JSONL files.
//!
//! Faker mode uses `#[derive(Dummy)]` on DAG structs to generate payloads
//! that match each DAG's actual input type. See `dags::fake_payload`.

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use color_eyre::eyre::{Result, WrapErr};
use rand::prelude::IndexedRandom;
use serde::{Deserialize, Serialize};

use crate::dags;

/// A single bench submission: which DAG to run and what payload to send.
#[derive(Debug, Clone)]
pub struct Submission {
    pub dag: String,
    pub payload: serde_json::Value,
}

/// An entry from a JSONL inputs file.
#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct InputEntry {
    dag: String,
    data: serde_json::Value,
}

/// Input source for generating submissions.
pub enum InputSource {
    /// Generate faker payloads for the given DAGs (random selection).
    Faker { dags: Vec<String> },
    /// Cycle through entries from a JSONL file.
    File {
        entries: Vec<InputEntry>,
        index: usize,
    },
}

impl InputSource {
    /// Create a faker-based input source.
    pub fn faker(dags: Vec<String>) -> Self {
        InputSource::Faker { dags }
    }

    /// Load a JSONL file as an input source.
    pub fn from_file(path: &Path) -> Result<Self> {
        let file =
            File::open(path).wrap_err_with(|| format!("failed to open {}", path.display()))?;
        let reader = BufReader::new(file);
        let mut entries = Vec::new();

        for (i, line) in reader.lines().enumerate() {
            let line = line.wrap_err_with(|| format!("failed to read line {}", i + 1))?;
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let entry: InputEntry = serde_json::from_str(trimmed)
                .wrap_err_with(|| format!("invalid JSON at line {}: {trimmed}", i + 1))?;
            entries.push(entry);
        }

        if entries.is_empty() {
            return Err(color_eyre::eyre::eyre!(
                "inputs file is empty: {}",
                path.display()
            ));
        }

        Ok(InputSource::File { entries, index: 0 })
    }

    /// Generate the next submission.
    pub fn next(&mut self) -> Submission {
        match self {
            InputSource::Faker { dags: dag_names } => {
                let mut rng = rand::rng();
                let dag = dag_names
                    .choose(&mut rng)
                    .expect("dags must not be empty")
                    .clone();
                let payload = dags::fake_payload(&dag);
                Submission { dag, payload }
            }
            InputSource::File { entries, index } => {
                let entry = &entries[*index % entries.len()];
                *index += 1;
                Submission {
                    dag: entry.dag.clone(),
                    payload: entry.data.clone(),
                }
            }
        }
    }

    /// List the unique DAG names in this input source.
    pub fn dag_names(&self) -> Vec<String> {
        match self {
            InputSource::Faker { dags } => dags.clone(),
            InputSource::File { entries, .. } => {
                let mut names: Vec<String> = entries.iter().map(|e| e.dag.clone()).collect();
                names.sort();
                names.dedup();
                names
            }
        }
    }
}
