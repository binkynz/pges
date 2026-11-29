//! Category names.

use std::{
    collections::BTreeSet,
    fmt,
    str::FromStr,
    sync::{Mutex, PoisonError},
};

use serde::{Deserialize, Serialize};

/// The name of a category: a group of streams of one aggregate type inside a store, such as `jobs`.
///
/// Names match `^[a-z][a-z0-9_]{0,39}$` and do not contain `__`, because they become part of partition names,
/// where `__` separates the category from the rest of the name. Write a literal name
/// with [`category!`](crate::category!), which checks it at compile time. Parse a name read at run time with
/// [`CategoryName::parse`] (or `str::parse`, `TryFrom<String>`).
///
/// A name is a `&'static str`, so the type is `Copy`: a name parsed at run time is kept for the life of the
/// process, once per distinct name however often it is parsed.
///
/// ```
/// use pges_core::category;
///
/// const JOBS: category::CategoryName = category!("jobs");
/// let configured: category::CategoryName = "orders".parse()?;
///
/// assert_eq!(JOBS.as_str(), "jobs");
/// assert_eq!(configured.as_str(), "orders");
/// assert_eq!(
///     category::CategoryName::parse("Orders"),
///     Err(category::CategoryNameError::InvalidStart)
/// );
/// # Ok::<(), category::CategoryNameError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CategoryName(&'static str);

impl CategoryName {
    /// Longest allowed name, in bytes.
    pub const MAX_LEN: usize = 40;

    /// Validates a static name. It is a `const fn`; for a literal, [`category!`](crate::category!) turns an
    /// invalid name into a compile error instead.
    pub const fn new(name: &'static str) -> Result<Self, CategoryNameError> {
        match validate(name) {
            Ok(()) => Ok(Self(name)),
            Err(error) => Err(error),
        }
    }

    /// Validates a name read at run time, such as from configuration or the catalog.
    ///
    /// The first call for a name keeps it for the life of the process; later calls for the same name return
    /// the kept one, so parsing a name repeatedly does not grow memory.
    pub fn parse(name: impl Into<String>) -> Result<Self, CategoryNameError> {
        static INTERNED: Mutex<BTreeSet<&'static str>> = Mutex::new(BTreeSet::new());

        let name = name.into();
        validate(&name)?;

        let mut interned = INTERNED.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(&existing) = interned.get(name.as_str()) {
            return Ok(Self(existing));
        }
        let kept: &'static str = Box::leak(name.into_boxed_str());
        interned.insert(kept);

        Ok(Self(kept))
    }

    /// The name.
    pub const fn as_str(&self) -> &'static str {
        self.0
    }
}

impl fmt::Display for CategoryName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl AsRef<str> for CategoryName {
    fn as_ref(&self) -> &str {
        self.0
    }
}

impl FromStr for CategoryName {
    type Err = CategoryNameError;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Self::parse(name)
    }
}

impl TryFrom<String> for CategoryName {
    type Error = CategoryNameError;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        Self::parse(name)
    }
}

/// A category's id within its store (`categories.category_id`).
///
/// Ids are assigned by the store when the category is registered and never reused.
///
/// Serializes as its number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CategoryId(i32);

impl CategoryId {
    /// Wraps an id read from the store.
    pub const fn new(id: i32) -> Self {
        Self(id)
    }

    /// The number.
    pub const fn get(self) -> i32 {
        self.0
    }
}

impl fmt::Display for CategoryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Why a category name is invalid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CategoryNameError {
    /// The name is empty.
    #[error("category name is empty")]
    Empty,
    /// The name is longer than [`CategoryName::MAX_LEN`] bytes.
    #[error("category name is longer than 40 bytes")]
    TooLong,
    /// The name does not start with `a`–`z`.
    #[error("category name must start with a lowercase ASCII letter")]
    InvalidStart,
    /// The name contains a byte other than `a`–`z`, `0`–`9` or `_`.
    #[error("category name may only contain a-z, 0-9 and _")]
    InvalidCharacter,
    /// The name contains `__`, which separates a category's name from the rest of its partitions' names.
    #[error("category name may not contain __")]
    DoubleUnderscore,
}

/// A [`CategoryName`] from a literal, checked at compile time.
///
/// The macro expands to a block with a `const` item that checks the name, so an invalid name is a compile
/// error (`cargo check` reports it too, also inside a generic function) and never a run-time panic.
/// `use pges_core::category;` imports both this macro and the module.
///
/// ```
/// use pges_core::category;
///
/// const JOBS: category::CategoryName = category!("jobs");
/// let orders = category!("orders");
///
/// assert_eq!(JOBS.as_str(), "jobs");
/// assert_eq!(orders.as_str(), "orders");
/// ```
///
/// ```compile_fail
/// let invalid = pges_core::category!("Jobs");
/// ```
#[macro_export]
macro_rules! category {
    ($name:expr $(,)?) => {{
        const NAME: $crate::category::CategoryName =
            match $crate::category::CategoryName::new($name) {
                ::core::result::Result::Ok(name) => name,
                #[allow(clippy::panic)]
                ::core::result::Result::Err(_) => {
                    ::core::panic!(
                        "invalid category name: it must match ^[a-z][a-z0-9_]{{0,39}}$ and not contain __"
                    )
                }
            };

        NAME
    }};
}

/// `^[a-z][a-z0-9_]{0,39}$`: the rule category and store names share.
pub(crate) const fn validate_identifier(name: &str) -> Result<(), CategoryNameError> {
    let bytes = name.as_bytes();
    if bytes.is_empty() {
        return Err(CategoryNameError::Empty);
    }
    if bytes.len() > CategoryName::MAX_LEN {
        return Err(CategoryNameError::TooLong);
    }
    if !bytes[0].is_ascii_lowercase() {
        return Err(CategoryNameError::InvalidStart);
    }

    let mut i = 1;
    while i < bytes.len() {
        let byte = bytes[i];
        if !(byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_') {
            return Err(CategoryNameError::InvalidCharacter);
        }
        i += 1;
    }

    Ok(())
}

pub(crate) const fn validate(name: &str) -> Result<(), CategoryNameError> {
    if let Err(error) = validate_identifier(name) {
        return Err(error);
    }

    let bytes = name.as_bytes();
    let mut i = 1;
    while i < bytes.len() {
        if bytes[i] == b'_' && bytes[i - 1] == b'_' {
            return Err(CategoryNameError::DoubleUnderscore);
        }
        i += 1;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn category_ids_keep_their_number() {
        assert_eq!(CategoryId::new(-3).get(), -3);
        assert_eq!(CategoryId::new(42).get(), 42);
        assert_eq!(crate::category!("jobs").to_string(), "jobs");
    }

    #[test]
    fn validates_names() {
        assert!(CategoryName::new("jobs").is_ok());
        assert!(CategoryName::new("job_items_2").is_ok());
        assert_eq!(CategoryName::new(""), Err(CategoryNameError::Empty));
        assert_eq!(
            CategoryName::new("Jobs"),
            Err(CategoryNameError::InvalidStart)
        );
        assert_eq!(
            CategoryName::new("2jobs"),
            Err(CategoryNameError::InvalidStart)
        );
        assert_eq!(
            CategoryName::new("jobs-x"),
            Err(CategoryNameError::InvalidCharacter)
        );
        assert_eq!(
            CategoryName::new("a".repeat(41).leak()),
            Err(CategoryNameError::TooLong)
        );
        assert!(CategoryName::new("a".repeat(40).leak()).is_ok());
        assert!(CategoryName::new("a_202611").is_ok());
        assert!(CategoryName::new("jobs_").is_ok());
        assert_eq!(
            CategoryName::new("jobs__202611"),
            Err(CategoryNameError::DoubleUnderscore)
        );
        assert_eq!(
            CategoryName::new("jobs__"),
            Err(CategoryNameError::DoubleUnderscore)
        );
    }

    #[test]
    fn macro_checks_literals_in_const() {
        const JOBS: CategoryName = crate::category!("jobs");

        assert_eq!(JOBS, CategoryName::new("jobs").unwrap());
        assert_eq!(crate::category!("job_items_2").as_str(), "job_items_2");
    }

    #[test]
    fn parses_runtime_names_once_each() {
        let name = CategoryName::parse("parsed_orders").unwrap();
        let again: CategoryName = "parsed_orders".parse().unwrap();
        let owned = CategoryName::try_from(String::from("parsed_orders")).unwrap();

        assert_eq!(name.as_str(), "parsed_orders");
        assert!(std::ptr::eq(name.as_str(), again.as_str()));
        assert!(std::ptr::eq(name.as_str(), owned.as_str()));
        assert_eq!(
            CategoryName::parse("Orders"),
            Err(CategoryNameError::InvalidStart)
        );
        assert_eq!(
            "a__b".parse::<CategoryName>(),
            Err(CategoryNameError::DoubleUnderscore)
        );
    }
}
