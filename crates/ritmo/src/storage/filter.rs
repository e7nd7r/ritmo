//! Query filter types for storage backends.
//!
//! Filters provide a backend-agnostic way to query documents.
//! Each backend translates these filters to its native query language.
//!
//! # Builder Pattern
//!
//! For complex queries, use the `FilterBuilder` for ergonomic construction:
//!
//! ```ignore
//! use pergamini_orchestrator::storage::FilterBuilder;
//!
//! let filter = FilterBuilder::new()
//!     .eq("status", "pending")
//!     .gt("priority", 5)
//!     .build();
//! ```
//!
//! # Combining Filters
//!
//! Filters can be combined using `and_with` and `or_with` methods:
//!
//! ```ignore
//! use pergamini_orchestrator::storage::Filter;
//!
//! let filter = Filter::eq("status", "pending")
//!     .and_with(Filter::gt("priority", 5));
//! ```

use serde_json::Value;

/// Backend-agnostic query filter.
///
/// Filters are used to query documents from collections. The storage backend
/// is responsible for translating these filters to its native query language
/// (e.g., SQL WHERE clauses, Redis commands, in-memory predicates).
///
/// # Example
///
/// ```ignore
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
    /// ```ignore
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
    /// ```ignore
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
    /// ```ignore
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

    /// Combine this filter with another using AND.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use pergamini_orchestrator::storage::Filter;
    ///
    /// let filter = Filter::eq("status", "pending")
    ///     .and_with(Filter::gt("priority", 5));
    /// ```
    pub fn and_with(self, other: Filter) -> Self {
        match self {
            Self::And(mut filters) => {
                filters.push(other);
                Self::And(filters)
            }
            _ => Self::And(vec![self, other]),
        }
    }

    /// Combine this filter with another using OR.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use pergamini_orchestrator::storage::Filter;
    ///
    /// let filter = Filter::eq("status", "pending")
    ///     .or_with(Filter::eq("status", "running"));
    /// ```
    pub fn or_with(self, other: Filter) -> Self {
        match self {
            Self::Or(mut filters) => {
                filters.push(other);
                Self::Or(filters)
            }
            _ => Self::Or(vec![self, other]),
        }
    }

    /// Create a range filter (field >= min AND field <= max).
    ///
    /// # Example
    ///
    /// ```ignore
    /// use pergamini_orchestrator::storage::Filter;
    ///
    /// let filter = Filter::between("priority", 1, 10);
    /// ```
    pub fn between(field: impl Into<String>, min: impl Into<Value>, max: impl Into<Value>) -> Self {
        let field = field.into();
        Self::And(vec![
            Self::Gte(field.clone(), min.into()),
            Self::Lte(field, max.into()),
        ])
    }

    /// Create a filter that checks if a field is not null.
    pub fn exists(field: impl Into<String>) -> Self {
        Self::Ne(field.into(), Value::Null)
    }

    /// Create a filter that checks if a field is null.
    pub fn is_null(field: impl Into<String>) -> Self {
        Self::Eq(field.into(), Value::Null)
    }
}

/// Builder for constructing filters with a fluent API.
///
/// All methods return `Self` for chaining. Conditions are combined with AND.
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::storage::FilterBuilder;
///
/// let filter = FilterBuilder::new()
///     .eq("status", "pending")
///     .gt("priority", 5)
///     .between("attempts", 1, 3)
///     .build();
/// ```
#[derive(Debug, Default)]
pub struct FilterBuilder {
    filters: Vec<Filter>,
}

impl FilterBuilder {
    /// Create a new filter builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add an equality condition.
    pub fn eq(mut self, field: impl Into<String>, value: impl Into<Value>) -> Self {
        self.filters.push(Filter::Eq(field.into(), value.into()));
        self
    }

    /// Add a not-equals condition.
    pub fn ne(mut self, field: impl Into<String>, value: impl Into<Value>) -> Self {
        self.filters.push(Filter::Ne(field.into(), value.into()));
        self
    }

    /// Add a greater-than condition.
    pub fn gt(mut self, field: impl Into<String>, value: impl Into<Value>) -> Self {
        self.filters.push(Filter::Gt(field.into(), value.into()));
        self
    }

    /// Add a greater-than-or-equal condition.
    pub fn gte(mut self, field: impl Into<String>, value: impl Into<Value>) -> Self {
        self.filters.push(Filter::Gte(field.into(), value.into()));
        self
    }

    /// Add a less-than condition.
    pub fn lt(mut self, field: impl Into<String>, value: impl Into<Value>) -> Self {
        self.filters.push(Filter::Lt(field.into(), value.into()));
        self
    }

    /// Add a less-than-or-equal condition.
    pub fn lte(mut self, field: impl Into<String>, value: impl Into<Value>) -> Self {
        self.filters.push(Filter::Lte(field.into(), value.into()));
        self
    }

    /// Add an "in" condition.
    pub fn in_values(mut self, field: impl Into<String>, values: Vec<Value>) -> Self {
        self.filters.push(Filter::In(field.into(), values));
        self
    }

    /// Add a "not in" condition.
    pub fn not_in(mut self, field: impl Into<String>, values: Vec<Value>) -> Self {
        self.filters.push(Filter::NotIn(field.into(), values));
        self
    }

    /// Add a between condition (inclusive).
    pub fn between(
        mut self,
        field: impl Into<String>,
        min: impl Into<Value>,
        max: impl Into<Value>,
    ) -> Self {
        self.filters.push(Filter::between(field, min, max));
        self
    }

    /// Add a null check condition.
    pub fn null(mut self, field: impl Into<String>) -> Self {
        self.filters.push(Filter::is_null(field));
        self
    }

    /// Add a not-null (exists) condition.
    pub fn exists(mut self, field: impl Into<String>) -> Self {
        self.filters.push(Filter::exists(field));
        self
    }

    /// Add an existing filter.
    pub fn filter(mut self, filter: Filter) -> Self {
        self.filters.push(filter);
        self
    }

    /// Build the final filter.
    ///
    /// Returns `Filter::All` if empty, the single filter if one,
    /// or combines multiple with AND.
    pub fn build(self) -> Filter {
        match self.filters.len() {
            0 => Filter::All,
            1 => self.filters.into_iter().next().unwrap(),
            _ => Filter::And(self.filters),
        }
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

    #[test]
    fn test_and_with() {
        let filter = Filter::eq("status", "pending").and_with(Filter::gt("priority", 5));

        match filter {
            Filter::And(filters) => {
                assert_eq!(filters.len(), 2);
            }
            _ => panic!("Expected And filter"),
        }
    }

    #[test]
    fn test_and_with_chaining() {
        let filter = Filter::eq("a", 1)
            .and_with(Filter::eq("b", 2))
            .and_with(Filter::eq("c", 3));

        match filter {
            Filter::And(filters) => {
                assert_eq!(filters.len(), 3);
            }
            _ => panic!("Expected And filter"),
        }
    }

    #[test]
    fn test_or_with() {
        let filter = Filter::eq("status", "pending").or_with(Filter::eq("status", "running"));

        match filter {
            Filter::Or(filters) => {
                assert_eq!(filters.len(), 2);
            }
            _ => panic!("Expected Or filter"),
        }
    }

    #[test]
    fn test_between() {
        let filter = Filter::between("priority", 1, 10);

        match filter {
            Filter::And(filters) => {
                assert_eq!(filters.len(), 2);
                assert!(matches!(&filters[0], Filter::Gte(f, _) if f == "priority"));
                assert!(matches!(&filters[1], Filter::Lte(f, _) if f == "priority"));
            }
            _ => panic!("Expected And filter"),
        }
    }

    #[test]
    fn test_exists() {
        let filter = Filter::exists("field");
        assert_eq!(filter, Filter::Ne("field".to_string(), Value::Null));
    }

    #[test]
    fn test_is_null() {
        let filter = Filter::is_null("field");
        assert_eq!(filter, Filter::Eq("field".to_string(), Value::Null));
    }

    #[test]
    fn test_builder_empty() {
        let filter = FilterBuilder::new().build();
        assert!(filter.is_all());
    }

    #[test]
    fn test_builder_single() {
        let filter = FilterBuilder::new().eq("status", "pending").build();

        assert_eq!(filter, Filter::Eq("status".to_string(), json!("pending")));
    }

    #[test]
    fn test_builder_multiple() {
        let filter = FilterBuilder::new()
            .eq("status", "pending")
            .gt("priority", 5)
            .build();

        match filter {
            Filter::And(filters) => {
                assert_eq!(filters.len(), 2);
            }
            _ => panic!("Expected And filter"),
        }
    }

    #[test]
    fn test_builder_all_methods() {
        let filter = FilterBuilder::new()
            .eq("a", 1)
            .ne("b", 2)
            .gt("c", 3)
            .gte("d", 4)
            .lt("e", 5)
            .lte("f", 6)
            .in_values("g", vec![json!(7), json!(8)])
            .not_in("h", vec![json!(9)])
            .between("i", 10, 20)
            .null("j")
            .exists("k")
            .build();

        match filter {
            Filter::And(filters) => {
                assert_eq!(filters.len(), 11);
            }
            _ => panic!("Expected And filter"),
        }
    }

    #[test]
    fn test_builder_with_existing_filter() {
        let complex = Filter::or(vec![Filter::eq("type", "a"), Filter::eq("type", "b")]);

        let filter = FilterBuilder::new()
            .eq("status", "active")
            .filter(complex)
            .build();

        match filter {
            Filter::And(filters) => {
                assert_eq!(filters.len(), 2);
                assert!(matches!(&filters[1], Filter::Or(_)));
            }
            _ => panic!("Expected And filter"),
        }
    }
}
