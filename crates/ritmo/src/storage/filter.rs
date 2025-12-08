//! Query filter types for storage backends.
//!
//! Filters provide a backend-agnostic way to query documents.
//! Each backend translates these filters to its native query language.

use serde_json::Value;

/// Backend-agnostic query filter.
///
/// Filters are used to query documents from collections. The storage backend
/// is responsible for translating these filters to its native query language
/// (e.g., SQL WHERE clauses, Redis commands, in-memory predicates).
///
/// # Example
///
/// ```
/// use pergamini_orchestrator::storage::Filter;
///
/// // Find all tasks with status "pending"
/// let filter = Filter::eq("status", "pending");
///
/// // Find tasks with status "pending" OR "running"
/// let filter = Filter::or(vec![
///     Filter::eq("status", "pending"),
///     Filter::eq("status", "running"),
/// ]);
///
/// // Find tasks with status "pending" AND priority > 5
/// let filter = Filter::and(vec![
///     Filter::eq("status", "pending"),
///     Filter::gt("priority", 5),
/// ]);
/// ```
#[derive(Debug, Clone, PartialEq, Default)]
pub enum Filter {
    /// Match all documents in the collection.
    #[default]
    All,

    /// Field equals value.
    Eq(String, Value),

    /// Field not equals value.
    Ne(String, Value),

    /// Field is in list of values.
    In(String, Vec<Value>),

    /// Field is not in list of values.
    NotIn(String, Vec<Value>),

    /// Field greater than value.
    Gt(String, Value),

    /// Field greater than or equal to value.
    Gte(String, Value),

    /// Field less than value.
    Lt(String, Value),

    /// Field less than or equal to value.
    Lte(String, Value),

    /// Logical AND of multiple filters.
    And(Vec<Filter>),

    /// Logical OR of multiple filters.
    Or(Vec<Filter>),

    /// Logical NOT of a filter.
    Not(Box<Filter>),
}

impl Filter {
    /// Create a filter that matches all documents.
    pub fn all() -> Self {
        Self::All
    }

    /// Create an equality filter.
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::storage::Filter;
    ///
    /// let filter = Filter::eq("status", "pending");
    /// ```
    pub fn eq(field: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::Eq(field.into(), value.into())
    }

    /// Create a not-equals filter.
    pub fn ne(field: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::Ne(field.into(), value.into())
    }

    /// Create an "in" filter for matching any of the given values.
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::storage::Filter;
    /// use serde_json::json;
    ///
    /// let filter = Filter::in_values("status", vec![json!("pending"), json!("running")]);
    /// ```
    pub fn in_values(field: impl Into<String>, values: Vec<Value>) -> Self {
        Self::In(field.into(), values)
    }

    /// Create a "not in" filter for excluding the given values.
    pub fn not_in(field: impl Into<String>, values: Vec<Value>) -> Self {
        Self::NotIn(field.into(), values)
    }

    /// Create a greater-than filter.
    pub fn gt(field: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::Gt(field.into(), value.into())
    }

    /// Create a greater-than-or-equal filter.
    pub fn gte(field: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::Gte(field.into(), value.into())
    }

    /// Create a less-than filter.
    pub fn lt(field: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::Lt(field.into(), value.into())
    }

    /// Create a less-than-or-equal filter.
    pub fn lte(field: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::Lte(field.into(), value.into())
    }

    /// Create a logical AND of multiple filters.
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::storage::Filter;
    ///
    /// let filter = Filter::and(vec![
    ///     Filter::eq("status", "pending"),
    ///     Filter::gt("priority", 5),
    /// ]);
    /// ```
    pub fn and(filters: Vec<Filter>) -> Self {
        Self::And(filters)
    }

    /// Create a logical OR of multiple filters.
    pub fn or(filters: Vec<Filter>) -> Self {
        Self::Or(filters)
    }

    /// Create a logical NOT (negation) of a filter.
    pub fn negate(filter: Filter) -> Self {
        Self::Not(Box::new(filter))
    }

    /// Check if this filter matches all documents.
    pub fn is_all(&self) -> bool {
        matches!(self, Self::All)
    }

    /// Check if this is a compound filter (AND/OR).
    pub fn is_compound(&self) -> bool {
        matches!(self, Self::And(_) | Self::Or(_))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_all_filter() {
        let filter = Filter::all();
        assert!(filter.is_all());
        assert!(!filter.is_compound());
    }

    #[test]
    fn test_eq_filter() {
        let filter = Filter::eq("status", "pending");
        assert_eq!(filter, Filter::Eq("status".to_string(), json!("pending")));
    }

    #[test]
    fn test_numeric_filter() {
        let filter = Filter::gt("priority", 5);
        assert_eq!(filter, Filter::Gt("priority".to_string(), json!(5)));
    }

    #[test]
    fn test_in_filter() {
        let filter = Filter::in_values("status", vec![json!("pending"), json!("running")]);
        assert_eq!(
            filter,
            Filter::In(
                "status".to_string(),
                vec![json!("pending"), json!("running")]
            )
        );
    }

    #[test]
    fn test_and_filter() {
        let filter = Filter::and(vec![
            Filter::eq("status", "pending"),
            Filter::gt("priority", 5),
        ]);
        assert!(filter.is_compound());
    }

    #[test]
    fn test_or_filter() {
        let filter = Filter::or(vec![
            Filter::eq("status", "pending"),
            Filter::eq("status", "running"),
        ]);
        assert!(filter.is_compound());
    }

    #[test]
    fn test_not_filter() {
        let filter = Filter::negate(Filter::eq("status", "completed"));
        assert!(matches!(filter, Filter::Not(_)));
    }

    #[test]
    fn test_default_is_all() {
        let filter = Filter::default();
        assert!(filter.is_all());
    }

    #[test]
    fn test_complex_filter() {
        // (status = "pending" AND priority > 5) OR (status = "urgent")
        let filter = Filter::or(vec![
            Filter::and(vec![
                Filter::eq("status", "pending"),
                Filter::gt("priority", 5),
            ]),
            Filter::eq("status", "urgent"),
        ]);
        assert!(filter.is_compound());
    }
}
