//! Version struct and ordering for DAG versioning.
//!
//! DAGs use semantic versioning: `major.minor` (e.g., `1.0`, `1.5`, `2.0`)
//!
//! | Version Change | Meaning | Compatibility |
//! |----------------|---------|---------------|
//! | **Major** (1.x → 2.x) | Breaking change - task graph structure changed | Not compatible with previous major |
//! | **Minor** (1.0 → 1.5) | Bug fix / improvement - same task graph | Compatible within same major |

use std::cmp::Ordering;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Error parsing a version string.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum VersionParseError {
    /// Missing the minor version component.
    #[error("missing minor version")]
    MissingMinor,

    /// Invalid major version number.
    #[error("invalid major version: {0}")]
    InvalidMajor(String),

    /// Invalid minor version number.
    #[error("invalid minor version: {0}")]
    InvalidMinor(String),

    /// Empty version string.
    #[error("empty version string")]
    Empty,
}

/// DAG version with major.minor components.
///
/// Versions are ordered by major first, then minor. This ordering is used
/// to find the latest version within a major version line.
///
/// # Examples
///
/// ```
/// use pergamini_orchestrator::registry::Version;
///
/// let v1 = Version::new(1, 0);
/// let v1_5 = Version::new(1, 5);
/// let v2 = Version::new(2, 0);
///
/// assert!(v1 < v1_5);
/// assert!(v1_5 < v2);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Version {
    /// Major version (breaking changes).
    pub major: u32,
    /// Minor version (bug fixes, improvements).
    pub minor: u32,
}

impl Version {
    /// Create a new version.
    pub fn new(major: u32, minor: u32) -> Self {
        Self { major, minor }
    }

    /// Parse a version string in "major.minor" format.
    ///
    /// # Examples
    ///
    /// ```
    /// use pergamini_orchestrator::registry::Version;
    ///
    /// let v = Version::parse("1.5").unwrap();
    /// assert_eq!(v.major, 1);
    /// assert_eq!(v.minor, 5);
    /// ```
    pub fn parse(s: &str) -> Result<Self, VersionParseError> {
        s.parse()
    }
}

impl FromStr for Version {
    type Err = VersionParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.is_empty() {
            return Err(VersionParseError::Empty);
        }

        let mut parts = s.split('.');

        let major_str = parts.next().ok_or(VersionParseError::Empty)?;
        let major = major_str
            .parse()
            .map_err(|_| VersionParseError::InvalidMajor(major_str.to_string()))?;

        let minor_str = parts.next().ok_or(VersionParseError::MissingMinor)?;
        let minor = minor_str
            .parse()
            .map_err(|_| VersionParseError::InvalidMinor(minor_str.to_string()))?;

        Ok(Self { major, minor })
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Version {
    fn cmp(&self, other: &Self) -> Ordering {
        match self.major.cmp(&other.major) {
            Ordering::Equal => self.minor.cmp(&other.minor),
            other => other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_version_new() {
        let v = Version::new(1, 5);
        assert_eq!(v.major, 1);
        assert_eq!(v.minor, 5);
    }

    #[test]
    fn test_version_parse_valid() {
        let v = Version::parse("1.0").unwrap();
        assert_eq!(v, Version::new(1, 0));

        let v = Version::parse("2.10").unwrap();
        assert_eq!(v, Version::new(2, 10));

        let v = Version::parse("0.1").unwrap();
        assert_eq!(v, Version::new(0, 1));
    }

    #[test]
    fn test_version_parse_invalid() {
        assert!(matches!(Version::parse(""), Err(VersionParseError::Empty)));

        assert!(matches!(
            Version::parse("1"),
            Err(VersionParseError::MissingMinor)
        ));

        assert!(matches!(
            Version::parse("abc.1"),
            Err(VersionParseError::InvalidMajor(_))
        ));

        assert!(matches!(
            Version::parse("1.abc"),
            Err(VersionParseError::InvalidMinor(_))
        ));

        assert!(matches!(
            Version::parse("-1.0"),
            Err(VersionParseError::InvalidMajor(_))
        ));
    }

    #[test]
    fn test_version_display() {
        let v = Version::new(1, 5);
        assert_eq!(format!("{}", v), "1.5");

        let v = Version::new(10, 20);
        assert_eq!(format!("{}", v), "10.20");
    }

    #[test]
    fn test_version_ordering() {
        let v1_0 = Version::new(1, 0);
        let v1_5 = Version::new(1, 5);
        let v1_10 = Version::new(1, 10);
        let v2_0 = Version::new(2, 0);
        let v2_1 = Version::new(2, 1);

        // Same major, compare minor
        assert!(v1_0 < v1_5);
        assert!(v1_5 < v1_10);

        // Different major
        assert!(v1_10 < v2_0);
        assert!(v2_0 < v2_1);

        // Full ordering
        let mut versions = vec![v2_1, v1_5, v2_0, v1_0, v1_10];
        versions.sort();
        assert_eq!(versions, vec![v1_0, v1_5, v1_10, v2_0, v2_1]);
    }

    #[test]
    fn test_version_equality() {
        let v1 = Version::new(1, 5);
        let v2 = Version::new(1, 5);
        let v3 = Version::new(1, 6);

        assert_eq!(v1, v2);
        assert_ne!(v1, v3);
    }

    #[test]
    fn test_version_from_str() {
        let v: Version = "1.5".parse().unwrap();
        assert_eq!(v, Version::new(1, 5));
    }

    #[test]
    fn test_version_serialization() {
        let v = Version::new(1, 5);

        let json = serde_json::to_string(&v).unwrap();
        assert_eq!(json, r#"{"major":1,"minor":5}"#);

        let parsed: Version = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, v);
    }

    #[test]
    fn test_version_hash() {
        use std::collections::HashSet;

        let mut set = HashSet::new();
        set.insert(Version::new(1, 0));
        set.insert(Version::new(1, 5));
        set.insert(Version::new(1, 0)); // duplicate

        assert_eq!(set.len(), 2);
        assert!(set.contains(&Version::new(1, 0)));
        assert!(set.contains(&Version::new(1, 5)));
    }
}
