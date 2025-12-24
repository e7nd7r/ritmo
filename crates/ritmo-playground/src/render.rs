//! Output rendering utilities for CLI commands.
//!
//! This module provides standardized output formatting for all CLI commands,
//! supporting human-readable (markdown), table, and JSON formats.
//!
//! See `docs/platform/cli-ux-guidelines.md` for the full specification.

use clap::ValueEnum;
use serde::Serialize;
use std::io::IsTerminal;
use termimad::{crossterm::style::Color, MadSkin};

/// Status symbols for consistent display across the CLI.
pub mod symbols {
    /// Success/completed status
    pub const SUCCESS: &str = "✓";
    /// Failed/error status
    pub const FAILED: &str = "✗";
    /// Running/in progress status
    pub const RUNNING: &str = "●";
    /// Pending/waiting status
    pub const PENDING: &str = "○";
    /// Warning status
    pub const WARNING: &str = "⚠";
    /// Skipped status
    pub const SKIPPED: &str = "⊘";
    /// Cancelled status
    pub const CANCELLED: &str = "⊗";
    /// Info status
    pub const INFO: &str = "ℹ";
}

/// Output format for CLI commands.
#[derive(ValueEnum, Clone, Copy, Default, Debug, PartialEq, Eq)]
pub enum OutputFormat {
    /// Rich text with colors and formatting (default)
    #[default]
    Human,
    /// ASCII table format
    Table,
    /// JSON for automation
    Json,
}

/// Trait for rendering command output in multiple formats.
///
/// All command output structs should implement this trait to support
/// the standard output formats (human, table, json).
pub trait Render: Serialize {
    /// Render as markdown for human output.
    ///
    /// The markdown will be rendered using termimad with the default skin.
    fn to_markdown(&self) -> String;

    /// Render as an ASCII table.
    ///
    /// Override this for types that have tabular data.
    /// Default implementation falls back to human format.
    fn to_table(&self) -> String {
        self.to_markdown()
    }

    /// Render the output in the specified format.
    fn render(&self, format: OutputFormat, skin: &MadSkin) -> String {
        match format {
            OutputFormat::Json => serde_json::to_string_pretty(self).expect("serialization failed"),
            OutputFormat::Table => self.to_table(),
            OutputFormat::Human => skin.term_text(&self.to_markdown()).to_string(),
        }
    }

    /// Print the output to stdout in the specified format.
    fn print(&self, format: OutputFormat, skin: &MadSkin) {
        let output = self.render(format, skin);
        println!("{}", output.trim_end());
    }
}

/// Check if colors should be enabled based on environment and TTY.
pub fn colors_enabled(no_color_flag: bool) -> bool {
    // CLI flag takes precedence
    if no_color_flag {
        return false;
    }

    // NO_COLOR environment variable
    if std::env::var("NO_COLOR").is_ok() {
        return false;
    }

    // CLICOLOR_FORCE enables colors even without TTY
    if std::env::var("CLICOLOR_FORCE").is_ok() {
        return true;
    }

    // Default: colors only if stdout is a TTY
    std::io::stdout().is_terminal()
}

/// Create the default skin for human-readable output.
pub fn default_skin() -> MadSkin {
    let mut skin = MadSkin::default();

    // Headers - light blue
    skin.headers[0].set_fg(Color::Rgb {
        r: 130,
        g: 180,
        b: 255,
    });
    skin.headers[1].set_fg(Color::Rgb {
        r: 130,
        g: 180,
        b: 255,
    });

    // Bold - white
    skin.bold.set_fg(Color::White);

    // Italic - gray
    skin.italic.set_fg(Color::Rgb {
        r: 180,
        g: 180,
        b: 180,
    });

    // Inline code - orange
    skin.inline_code.set_fg(Color::Rgb {
        r: 255,
        g: 200,
        b: 100,
    });

    // Code blocks - light green
    skin.code_block.set_fg(Color::Rgb {
        r: 180,
        g: 255,
        b: 180,
    });

    skin
}

/// Create a minimal skin without colors (for --no-color mode).
pub fn plain_skin() -> MadSkin {
    MadSkin::no_style()
}

/// Get the appropriate skin based on color settings.
pub fn get_skin(no_color: bool) -> MadSkin {
    if colors_enabled(no_color) {
        default_skin()
    } else {
        plain_skin()
    }
}

/// Render context containing format and skin.
///
/// This is passed to commands for rendering output.
#[derive(Clone)]
pub struct RenderContext {
    /// Output format
    pub format: OutputFormat,
    /// Skin for human output
    pub skin: MadSkin,
}

impl RenderContext {
    /// Create a new render context.
    pub fn new(format: OutputFormat, no_color: bool) -> Self {
        Self {
            format,
            skin: get_skin(no_color),
        }
    }

    /// Render and print output.
    pub fn print<T: Render>(&self, output: &T) {
        output.print(self.format, &self.skin);
    }
}

impl Default for RenderContext {
    fn default() -> Self {
        Self::new(OutputFormat::Human, false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Serialize)]
    struct TestOutput {
        name: String,
        count: usize,
    }

    impl Render for TestOutput {
        fn to_markdown(&self) -> String {
            format!("# {}\n\nCount: **{}**\n", self.name, self.count)
        }
    }

    #[test]
    fn test_output_format_default() {
        assert_eq!(OutputFormat::default(), OutputFormat::Human);
    }

    #[test]
    fn test_render_json() {
        let output = TestOutput {
            name: "test".to_string(),
            count: 42,
        };
        let skin = plain_skin();
        let json = output.render(OutputFormat::Json, &skin);
        assert!(json.contains("\"name\": \"test\""));
        assert!(json.contains("\"count\": 42"));
    }

    #[test]
    fn test_render_human() {
        let output = TestOutput {
            name: "test".to_string(),
            count: 42,
        };
        let skin = plain_skin();
        let human = output.render(OutputFormat::Human, &skin);
        assert!(human.contains("test"));
        assert!(human.contains("42"));
    }

    #[test]
    fn test_symbols() {
        assert_eq!(symbols::SUCCESS, "✓");
        assert_eq!(symbols::FAILED, "✗");
        assert_eq!(symbols::RUNNING, "●");
        assert_eq!(symbols::PENDING, "○");
    }

    #[test]
    fn test_render_context_default() {
        let ctx = RenderContext::default();
        assert_eq!(ctx.format, OutputFormat::Human);
    }
}
