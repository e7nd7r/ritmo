//! View models for the `list` command.
//!
//! Contains renderable structs that implement the `Render` trait.

use crate::render::Render;
use serde::Serialize;
use tabled::{settings::Style, Table, Tabled};

/// Information about a registered DAG for display.
#[derive(Debug, Serialize, Tabled)]
pub struct DagInfo {
    /// DAG name
    #[tabled(rename = "Name")]
    pub name: String,
    /// DAG version (e.g., "1.0")
    #[tabled(rename = "Version")]
    pub version: String,
    /// Number of tasks in the DAG
    #[tabled(rename = "Tasks")]
    pub task_count: usize,
    /// Topology description (e.g., "linear", "diamond")
    #[tabled(rename = "Topology")]
    pub topology: String,
}

/// Output for the list command.
#[derive(Debug, Serialize)]
pub struct ListOutput {
    /// List of available DAGs
    pub dags: Vec<DagInfo>,
    /// Total number of DAGs
    pub total: usize,
}

impl Render for ListOutput {
    fn to_markdown(&self) -> String {
        if self.dags.is_empty() {
            return r#"**No DAGs registered.**

*Hint: DAGs are registered via the `#[dag]` macro with `auto_register = true`.*
"#
            .to_string();
        }

        let mut md = String::from("# Available DAGs\n\n");

        for dag in &self.dags {
            let tasks_word = if dag.task_count == 1 { "task" } else { "tasks" };
            md.push_str(&format!(
                "## {} `v{}`\n\n\
                 |:-|:-|\n\
                 |**Tasks**|{} {}|\n\
                 |**Topology**|{}|\n\n",
                dag.name, dag.version, dag.task_count, tasks_word, dag.topology
            ));
        }

        md.push_str(&format!("---\n*Total: {} DAG(s)*\n", self.total));
        md
    }

    fn to_table(&self) -> String {
        if self.dags.is_empty() {
            return "No DAGs registered.\n\nHint: DAGs are registered via the #[dag] macro with auto_register = true.".to_string();
        }

        let mut output = Table::new(&self.dags).with(Style::rounded()).to_string();

        output.push_str(&format!("\n\nTotal: {} DAG(s)", self.total));
        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::render::{plain_skin, OutputFormat};

    #[test]
    fn test_dag_info_serialization() {
        let info = DagInfo {
            name: "test_dag".to_string(),
            version: "1.0".to_string(),
            task_count: 3,
            topology: "linear".to_string(),
        };

        let json = serde_json::to_string(&info).unwrap();
        assert!(json.contains("test_dag"));
        assert!(json.contains("1.0"));
    }

    #[test]
    fn test_list_output_serialization() {
        let output = ListOutput {
            dags: vec![DagInfo {
                name: "test".to_string(),
                version: "1.0".to_string(),
                task_count: 2,
                topology: "linear".to_string(),
            }],
            total: 1,
        };

        let json = serde_json::to_string_pretty(&output).unwrap();
        assert!(json.contains("dags"));
        assert!(json.contains("total"));
    }

    #[test]
    fn test_render_json() {
        let output = ListOutput {
            dags: vec![DagInfo {
                name: "test".to_string(),
                version: "1.0".to_string(),
                task_count: 2,
                topology: "linear".to_string(),
            }],
            total: 1,
        };

        let skin = plain_skin();
        let json = output.render(OutputFormat::Json, &skin);
        assert!(json.contains("\"name\": \"test\""));
        assert!(json.contains("\"total\": 1"));
    }

    #[test]
    fn test_render_table() {
        let output = ListOutput {
            dags: vec![DagInfo {
                name: "test".to_string(),
                version: "1.0".to_string(),
                task_count: 2,
                topology: "linear".to_string(),
            }],
            total: 1,
        };

        let table = output.to_table();
        assert!(table.contains("test"));
        assert!(table.contains("1.0"));
        assert!(table.contains("Total: 1 DAG(s)"));
    }

    #[test]
    fn test_render_human() {
        let output = ListOutput {
            dags: vec![DagInfo {
                name: "test".to_string(),
                version: "1.0".to_string(),
                task_count: 2,
                topology: "linear".to_string(),
            }],
            total: 1,
        };

        let md = output.to_markdown();
        assert!(md.contains("# Available DAGs"));
        assert!(md.contains("## test"));
        assert!(md.contains("`v1.0`"));
    }

    #[test]
    fn test_render_empty() {
        let output = ListOutput {
            dags: vec![],
            total: 0,
        };

        let md = output.to_markdown();
        assert!(md.contains("No DAGs registered"));

        let table = output.to_table();
        assert!(table.contains("No DAGs registered"));
    }
}
