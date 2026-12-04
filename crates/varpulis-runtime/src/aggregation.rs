//! Aggregation functions for stream processing.
//!
//! This module provides aggregation functions used in windowed stream processing.
//! Aggregations compute summary statistics over collections of events.
//!
//! # Available Aggregations
//!
//! | Function | Description | SIMD Optimized |
//! |----------|-------------|----------------|
//! | [`Count`] | Count events | No |
//! | [`Sum`] | Sum of field values | Yes (AVX2) |
//! | [`Avg`] | Average of field values | Yes (AVX2) |
//! | [`Min`] | Minimum value | Yes (AVX2) |
//! | [`Max`] | Maximum value | Yes (AVX2) |
//! | [`StdDev`] | Standard deviation (Welford's) | No |
//! | [`First`] | First value in window | No |
//! | [`Last`] | Last value in window | No |
//! | [`CountDistinct`] | Count unique values | No |
//! | [`Ema`] | Exponential moving average | No |
//! | [`Percentile`] | Configurable percentile (0.0–1.0) | No |
//! | [`Median`] | Median (p50) | No |
//! | [`P50`] | 50th percentile | No |
//! | [`P95`] | 95th percentile | No |
//! | [`P99`] | 99th percentile | No |
//!
//! # Performance
//!
//! Aggregations use SIMD (AVX2) vectorization when available on x86_64:
//! - `Sum`, `Avg`, `Min`, `Max` achieve ~4x speedup with AVX2
//! - Fallback to 4-way loop unrolling on other architectures
//!
//! # Example
//!
//! ```rust,no_run
//! use varpulis_runtime::aggregation::{AggregateFunc, Sum, Avg, Count};
//! use varpulis_runtime::Event;
//!
//! let events = vec![
//!     Event::new("Reading").with_field("value", 10.0),
//!     Event::new("Reading").with_field("value", 20.0),
//!     Event::new("Reading").with_field("value", 30.0),
//! ];
//!
//! let sum = Sum.apply(&events, Some("value"));  // 60.0
//! let avg = Avg.apply(&events, Some("value"));  // 20.0
//! let count = Count.apply(&events, None);       // 3
//! ```
//!
//! # Custom Aggregations
//!
//! Implement the [`AggregateFunc`] trait for custom aggregations:
//!
//! ```rust,no_run
//! use varpulis_runtime::aggregation::AggregateFunc;
//! use varpulis_runtime::Event;
//! use varpulis_core::Value;
//!
//! struct Median;
//!
//! impl AggregateFunc for Median {
//!     fn name(&self) -> &str { "median" }
//!
//!     fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
//!         let field = field.unwrap_or("value");
//!         let mut values: Vec<f64> = events
//!             .iter()
//!             .filter_map(|e| e.get_float(field))
//!             .collect();
//!         values.sort_by(|a, b| a.partial_cmp(b).unwrap());
//!
//!         if values.is_empty() {
//!             Value::Null
//!         } else {
//!             Value::Float(values[values.len() / 2])
//!         }
//!     }
//! }
//! ```

use std::hash::{Hash, Hasher};

use indexmap::IndexMap;
use varpulis_core::Value;

use crate::columnar::ColumnarBuffer;
use crate::event::{Event, SharedEvent};

/// Result type for aggregation outputs.
///
/// Maps aggregation names to their computed values.
pub type AggResult = IndexMap<String, Value>;

/// Trait for implementing aggregation functions.
///
/// Aggregation functions compute summary values over collections of events.
/// They are used in windowed stream processing to produce aggregate results.
///
/// # Required Methods
///
/// - [`name`](Self::name): Returns the aggregation function name
/// - [`apply`](Self::apply): Computes the aggregation over owned events
///
/// # Optional Methods
///
/// - [`apply_shared`](Self::apply_shared): Optimized for `Arc<Event>` (avoids cloning)
/// - [`apply_refs`](Self::apply_refs): For reference slices (internal use)
///
/// # Thread Safety
///
/// Implementations must be `Send + Sync` to work with parallel processing.
pub trait AggregateFunc: Send + Sync {
    /// Returns the name of this aggregation function (e.g., "sum", "avg").
    fn name(&self) -> &str;

    /// Apply the aggregation to a slice of events.
    ///
    /// # Arguments
    ///
    /// - `events`: Slice of events to aggregate
    /// - `field`: Optional field name to aggregate (defaults to "value")
    ///
    /// # Returns
    ///
    /// The aggregated value, or `Value::Null` if no valid values found.
    fn apply(&self, events: &[Event], field: Option<&str>) -> Value;

    /// Apply aggregation to shared events (avoids cloning in hot paths).
    ///
    /// Override this for better performance when events are wrapped in `Arc`.
    fn apply_shared(&self, events: &[SharedEvent], field: Option<&str>) -> Value {
        // Default implementation: create temporary references
        // Aggregations only read, so we can iterate and dereference
        // Individual implementations can override for better performance
        let refs: Vec<&Event> = events.iter().map(|e| e.as_ref()).collect();
        self.apply_refs(&refs, field)
    }

    /// Apply aggregation to event references (internal helper)
    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        // Default: clone to Vec<Event> - suboptimal but correct
        // Most aggregations just iterate and read fields
        let owned: Vec<Event> = events.iter().map(|e| (*e).clone()).collect();
        self.apply(&owned, field)
    }

    /// Apply aggregation to columnar buffer (SIMD-optimized for numeric aggregations).
    ///
    /// Default implementation falls back to shared events. Override this for
    /// aggregations that can benefit from columnar data layout (sum, avg, min, max).
    fn apply_columnar(&self, buffer: &mut ColumnarBuffer, field: Option<&str>) -> Value {
        // Default: fall back to shared event access
        self.apply_shared(buffer.events(), field)
    }

    /// Apply aggregation to an Arrow RecordBatch (vectorized via Arrow compute).
    ///
    /// Default falls back to `apply_shared` via batch-to-events conversion.
    /// Override for Sum, Avg, Min, Max, Count to use Arrow compute kernels.
    #[cfg(feature = "arrow")]
    fn apply_arrow(&self, batch: &arrow_array::RecordBatch, field: Option<&str>) -> Value {
        let event_type: std::sync::Arc<str> = "arrow_agg".into();
        let events = crate::arrow_bridge::record_batch_to_events(batch, &event_type);
        self.apply_shared(&events, field)
    }
}

/// Count aggregation
#[derive(Debug)]
pub struct Count;

impl AggregateFunc for Count {
    fn name(&self) -> &'static str {
        "count"
    }

    fn apply(&self, events: &[Event], _field: Option<&str>) -> Value {
        Value::Int(events.len() as i64)
    }

    fn apply_refs(&self, events: &[&Event], _field: Option<&str>) -> Value {
        Value::Int(events.len() as i64)
    }

    fn apply_columnar(&self, buffer: &mut ColumnarBuffer, _field: Option<&str>) -> Value {
        Value::Int(buffer.len() as i64)
    }

    #[cfg(feature = "arrow")]
    fn apply_arrow(&self, batch: &arrow_array::RecordBatch, _field: Option<&str>) -> Value {
        Value::Int(batch.num_rows() as i64)
    }
}

/// `count(x)`: the events in which `x` has a value, as SQL's `COUNT(x)`.
///
/// An event without the field, or with it null, is not counted; `count()`
/// counts the events. `count(x)` used to count every event.
#[derive(Debug)]
pub struct CountValues;

impl CountValues {
    fn has_value(event: &Event, field: &str) -> bool {
        event.get(field).is_some_and(|v| !matches!(v, Value::Null))
    }
}

impl AggregateFunc for CountValues {
    fn name(&self) -> &'static str {
        "count_values"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        Value::Int(events.iter().filter(|e| Self::has_value(e, field)).count() as i64)
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        Value::Int(events.iter().filter(|e| Self::has_value(e, field)).count() as i64)
    }
}

/// Sum aggregation (SIMD-optimized)
#[derive(Debug)]
pub struct Sum;

impl AggregateFunc for Sum {
    fn name(&self) -> &'static str {
        "sum"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        Value::Float(crate::simd::simd_sum(events, field))
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        // Extract values to contiguous array for SIMD
        let values: Vec<f64> = events
            .iter()
            .filter_map(|e| e.get_float(field))
            .filter(|v| !v.is_nan())
            .collect();
        Value::Float(crate::simd::sum_f64(&values))
    }

    fn apply_columnar(&self, buffer: &mut ColumnarBuffer, field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        let col = buffer.ensure_float_column(field);
        // Filter NaN values for sum
        let valid: Vec<f64> = col.iter().copied().filter(|v| !v.is_nan()).collect();
        Value::Float(crate::simd::sum_f64(&valid))
    }

    #[cfg(feature = "arrow")]
    fn apply_arrow(&self, batch: &arrow_array::RecordBatch, field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        if let Some(col) = crate::arrow_bridge::get_float64_column(batch, field) {
            match arrow_arith::aggregate::sum(col) {
                Some(s) => Value::Float(s),
                None => Value::Float(0.0),
            }
        } else {
            Value::Float(0.0)
        }
    }
}

/// Average aggregation (SIMD-optimized)
#[derive(Debug)]
pub struct Avg;

impl AggregateFunc for Avg {
    fn name(&self) -> &'static str {
        "avg"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        match crate::simd::simd_avg(events, field) {
            Some(avg) => Value::Float(avg),
            None => Value::Null,
        }
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        // Extract values to contiguous array for SIMD
        let values: Vec<f64> = events
            .iter()
            .filter_map(|e| e.get_float(field))
            .filter(|v| !v.is_nan())
            .collect();

        if values.is_empty() {
            Value::Null
        } else {
            Value::Float(crate::simd::sum_f64(&values) / values.len() as f64)
        }
    }

    fn apply_columnar(&self, buffer: &mut ColumnarBuffer, field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        let col = buffer.ensure_float_column(field);
        let valid: Vec<f64> = col.iter().copied().filter(|v| !v.is_nan()).collect();
        if valid.is_empty() {
            Value::Null
        } else {
            Value::Float(crate::simd::sum_f64(&valid) / valid.len() as f64)
        }
    }

    #[cfg(feature = "arrow")]
    fn apply_arrow(&self, batch: &arrow_array::RecordBatch, field: Option<&str>) -> Value {
        use arrow_array::Array;
        let field = field.unwrap_or("value");
        if let Some(col) = crate::arrow_bridge::get_float64_column(batch, field) {
            let non_null = col.len() - col.null_count();
            if non_null == 0 {
                return Value::Null;
            }
            match arrow_arith::aggregate::sum(col) {
                Some(s) => Value::Float(s / non_null as f64),
                None => Value::Null,
            }
        } else {
            Value::Null
        }
    }
}

/// Min aggregation (SIMD-optimized)
#[derive(Debug)]
pub struct Min;

impl AggregateFunc for Min {
    fn name(&self) -> &'static str {
        "min"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        match crate::simd::simd_min(events, field) {
            Some(min) => Value::Float(min),
            None => Value::Null,
        }
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        let values: Vec<f64> = events
            .iter()
            .filter_map(|e| e.get_float(field))
            .filter(|v| !v.is_nan())
            .collect();
        match crate::simd::min_f64(&values) {
            Some(min) => Value::Float(min),
            None => Value::Null,
        }
    }

    fn apply_columnar(&self, buffer: &mut ColumnarBuffer, field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        let col = buffer.ensure_float_column(field);
        let valid: Vec<f64> = col.iter().copied().filter(|v| !v.is_nan()).collect();
        match crate::simd::min_f64(&valid) {
            Some(min) => Value::Float(min),
            None => Value::Null,
        }
    }

    #[cfg(feature = "arrow")]
    fn apply_arrow(&self, batch: &arrow_array::RecordBatch, field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        if let Some(col) = crate::arrow_bridge::get_float64_column(batch, field) {
            match arrow_arith::aggregate::min(col) {
                Some(v) => Value::Float(v),
                None => Value::Null,
            }
        } else {
            Value::Null
        }
    }
}

/// Max aggregation (SIMD-optimized)
#[derive(Debug)]
pub struct Max;

impl AggregateFunc for Max {
    fn name(&self) -> &'static str {
        "max"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        match crate::simd::simd_max(events, field) {
            Some(max) => Value::Float(max),
            None => Value::Null,
        }
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        let values: Vec<f64> = events
            .iter()
            .filter_map(|e| e.get_float(field))
            .filter(|v| !v.is_nan())
            .collect();
        match crate::simd::max_f64(&values) {
            Some(max) => Value::Float(max),
            None => Value::Null,
        }
    }

    fn apply_columnar(&self, buffer: &mut ColumnarBuffer, field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        let col = buffer.ensure_float_column(field);
        let valid: Vec<f64> = col.iter().copied().filter(|v| !v.is_nan()).collect();
        match crate::simd::max_f64(&valid) {
            Some(max) => Value::Float(max),
            None => Value::Null,
        }
    }

    #[cfg(feature = "arrow")]
    fn apply_arrow(&self, batch: &arrow_array::RecordBatch, field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        if let Some(col) = crate::arrow_bridge::get_float64_column(batch, field) {
            match arrow_arith::aggregate::max(col) {
                Some(v) => Value::Float(v),
                None => Value::Null,
            }
        } else {
            Value::Null
        }
    }
}

/// Standard deviation aggregation (Welford's online algorithm for single-pass)
#[derive(Debug)]
pub struct StdDev;

impl AggregateFunc for StdDev {
    fn name(&self) -> &'static str {
        "stddev"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");

        // Welford's online algorithm for numerically stable variance
        // Single pass: no intermediate Vec allocation
        let mut count = 0usize;
        let mut mean = 0.0;
        let mut m2 = 0.0; // Sum of squared differences from mean

        for event in events {
            if let Some(x) = event.get_float(field) {
                count += 1;
                let delta = x - mean;
                mean += delta / count as f64;
                let delta2 = x - mean;
                m2 += delta * delta2;
            }
        }

        if count < 2 {
            return Value::Null;
        }

        // Sample standard deviation (n-1 denominator)
        let variance = m2 / (count - 1) as f64;
        Value::Float(variance.sqrt())
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");

        let mut count = 0usize;
        let mut mean = 0.0;
        let mut m2 = 0.0;

        for event in events {
            if let Some(x) = event.get_float(field) {
                count += 1;
                let delta = x - mean;
                mean += delta / count as f64;
                let delta2 = x - mean;
                m2 += delta * delta2;
            }
        }

        if count < 2 {
            return Value::Null;
        }

        let variance = m2 / (count - 1) as f64;
        Value::Float(variance.sqrt())
    }
}

/// `event`'s value of `field`, when it has one: an event without the
/// field, or with it null, has none, as for [`CountValues`].
fn value_of<'e>(event: &'e Event, field: &str) -> Option<&'e Value> {
    event.get(field).filter(|v| !matches!(v, Value::Null))
}

/// `first(x)`: the value of `x` in the first event that has one.
///
/// An event without `x`, or with it null, is skipped, as `count(x)` skips it;
/// it used to make the result null whenever the window's first event lacked
/// `x`.
#[derive(Debug)]
pub struct First;

impl AggregateFunc for First {
    fn name(&self) -> &'static str {
        "first"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        events
            .iter()
            .find_map(|e| value_of(e, field))
            .cloned()
            .unwrap_or(Value::Null)
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        events
            .iter()
            .find_map(|e| value_of(e, field))
            .cloned()
            .unwrap_or(Value::Null)
    }
}

/// `last(x)`: the value of `x` in the last event that has one, as
/// [`First`] reads the first.
#[derive(Debug)]
pub struct Last;

impl AggregateFunc for Last {
    fn name(&self) -> &'static str {
        "last"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        events
            .iter()
            .rev()
            .find_map(|e| value_of(e, field))
            .cloned()
            .unwrap_or(Value::Null)
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        events
            .iter()
            .rev()
            .find_map(|e| value_of(e, field))
            .cloned()
            .unwrap_or(Value::Null)
    }
}

/// Count distinct values aggregation
/// Optimized to store only hashes instead of cloning full Values
#[derive(Debug)]
pub struct CountDistinct;

impl AggregateFunc for CountDistinct {
    fn name(&self) -> &'static str {
        "count_distinct"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        let mut seen_hashes = std::collections::HashSet::new();

        for event in events {
            if let Some(value) = event.get(field) {
                // Compute hash directly without cloning the value
                // This avoids expensive deep clones for Array/Map values
                let mut hasher = std::collections::hash_map::DefaultHasher::new();
                value.hash(&mut hasher);
                seen_hashes.insert(hasher.finish());
            }
        }

        Value::Int(seen_hashes.len() as i64)
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        let mut seen_hashes = std::collections::HashSet::new();

        for event in events {
            if let Some(value) = event.get(field) {
                let mut hasher = std::collections::hash_map::DefaultHasher::new();
                value.hash(&mut hasher);
                seen_hashes.insert(hasher.finish());
            }
        }

        Value::Int(seen_hashes.len() as i64)
    }
}

/// Exponential Moving Average aggregation
/// EMA = price * k + EMA(previous) * (1 - k)
/// where k = 2 / (n + 1)
#[derive(Debug)]
pub struct Ema {
    pub period: usize,
}

/// Binary operation for expression aggregates
#[derive(Debug, Clone, Copy)]
pub enum AggBinOp {
    Add,
    Sub,
    Mul,
    Div,
}

/// Field name under which [`ProjectedAggregate`] stores the value of the
/// projected expression. Deliberately un-typeable in VPL so it can never
/// collide with a real field.
const PROJECTION_FIELD: &str = "__vpl_projection";

/// An aggregate over a computed per-event expression: `sum(price * quantity)`,
/// `avg(bytes_in + bytes_out)`, `max(x * 1.1)`, `count_distinct(lower(user))`.
///
/// Before this existed, `compile_agg_expr` yielded `None` for the field name
/// whenever the argument was anything but a bare identifier, and every
/// aggregate then fell back to a field literally named `"value"` — so
/// `sum(price * quantity)` summed a field that does not exist and returned
/// `0.0`. A rule shaped `sum(bytes_in + bytes_out) > threshold` never fired.
///
/// The expression is evaluated once per event into a synthetic single-field
/// event, which the wrapped aggregate then consumes exactly as it would a real
/// field. That keeps every aggregate — including `median`, `p95`, `stddev` and
/// `count_distinct`, which read `Value`s rather than `f64`s — correct for free.
/// Events whose expression does not evaluate (a missing field, a type error,
/// a division by zero, an integer past 64 bits) contribute no value, as an
/// event without a real field does, and each counts in the
/// `values_left_out` loss counter: `max(x ** 2)` over 3, 5000000000 and 4
/// is 16, and says that one value was left out.
pub struct ProjectedAggregate {
    inner: Box<dyn AggregateFunc>,
    expr: varpulis_core::ast::Expr,
}

impl std::fmt::Debug for ProjectedAggregate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProjectedAggregate")
            .field("inner", &self.inner.name())
            .field("expr", &self.expr)
            .finish()
    }
}

impl ProjectedAggregate {
    /// Wrap `inner` so it aggregates the value of `expr` instead of a field.
    pub fn new(inner: Box<dyn AggregateFunc>, expr: varpulis_core::ast::Expr) -> Self {
        Self { inner, expr }
    }

    fn project(&self, events: &[&Event]) -> Vec<Event> {
        events
            .iter()
            .map(|e| {
                let mut projected =
                    Event::with_capacity_at(std::sync::Arc::clone(&e.event_type), 1, e.timestamp);
                if let Some(v) = crate::engine::evaluator::eval_expr_with_functions(
                    &self.expr,
                    e,
                    crate::sequence::SequenceContext::empty(),
                    &EMPTY_FUNCTIONS,
                    &EMPTY_BINDINGS,
                ) {
                    projected.data.insert(PROJECTION_FIELD.into(), v);
                } else {
                    crate::engine::evaluator::count_left_out(1);
                }
                projected
            })
            .collect()
    }
}

static EMPTY_FUNCTIONS: std::sync::LazyLock<
    rustc_hash::FxHashMap<String, crate::engine::UserFunction>,
> = std::sync::LazyLock::new(rustc_hash::FxHashMap::default);
static EMPTY_BINDINGS: std::sync::LazyLock<rustc_hash::FxHashMap<String, Value>> =
    std::sync::LazyLock::new(rustc_hash::FxHashMap::default);

impl AggregateFunc for ProjectedAggregate {
    /// Deliberately *not* the inner function's name: `Aggregator::supported_for_columnar`
    /// dispatches on that name, and the columnar/Arrow paths key off a real
    /// column. Reporting a distinct name keeps a projected aggregate on the
    /// row-oriented path, which is the only one that can evaluate an expression.
    fn name(&self) -> &str {
        "projected"
    }

    fn apply(&self, events: &[Event], _field: Option<&str>) -> Value {
        let refs: Vec<&Event> = events.iter().collect();
        self.apply_refs(&refs, None)
    }

    fn apply_refs(&self, events: &[&Event], _field: Option<&str>) -> Value {
        let projected = self.project(events);
        self.inner.apply(&projected, Some(PROJECTION_FIELD))
    }

    fn apply_shared(&self, events: &[SharedEvent], _field: Option<&str>) -> Value {
        let refs: Vec<&Event> = events.iter().map(|e| e.as_ref()).collect();
        self.apply_refs(&refs, None)
    }

    fn apply_columnar(&self, buffer: &mut ColumnarBuffer, _field: Option<&str>) -> Value {
        self.apply_shared(buffer.events(), None)
    }
}

/// A number written in an aggregate expression, as the `8` of
/// `(max(x) - min(x)) * 8`: the same value whatever the events.
#[derive(Debug)]
pub(crate) struct ConstantAggregate(pub(crate) Value);

impl AggregateFunc for ConstantAggregate {
    fn name(&self) -> &'static str {
        "constant"
    }

    fn apply(&self, _events: &[Event], _field: Option<&str>) -> Value {
        self.0.clone()
    }

    fn apply_shared(&self, _events: &[SharedEvent], _field: Option<&str>) -> Value {
        self.0.clone()
    }

    fn apply_refs(&self, _events: &[&Event], _field: Option<&str>) -> Value {
        self.0.clone()
    }

    fn apply_columnar(&self, _buffer: &mut ColumnarBuffer, _field: Option<&str>) -> Value {
        self.0.clone()
    }

    #[cfg(feature = "arrow")]
    fn apply_arrow(&self, _batch: &arrow_array::RecordBatch, _field: Option<&str>) -> Value {
        self.0.clone()
    }
}

/// Expression-based aggregate that combines two aggregates with an operator
pub struct ExprAggregate {
    pub left: Box<dyn AggregateFunc>,
    pub left_field: Option<String>,
    pub op: AggBinOp,
    pub right: Box<dyn AggregateFunc>,
    pub right_field: Option<String>,
}

impl std::fmt::Debug for ExprAggregate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExprAggregate")
            .field("left", &self.left.name())
            .field("left_field", &self.left_field)
            .field("op", &self.op)
            .field("right", &self.right.name())
            .field("right_field", &self.right_field)
            .finish()
    }
}

impl ExprAggregate {
    pub fn new(
        left: Box<dyn AggregateFunc>,
        left_field: Option<String>,
        op: AggBinOp,
        right: Box<dyn AggregateFunc>,
        right_field: Option<String>,
    ) -> Self {
        Self {
            left,
            left_field,
            op,
            right,
            right_field,
        }
    }
}

impl AggregateFunc for ExprAggregate {
    fn name(&self) -> &'static str {
        "expr"
    }

    fn apply(&self, events: &[Event], _field: Option<&str>) -> Value {
        let left_val = self.left.apply(events, self.left_field.as_deref());
        let right_val = self.right.apply(events, self.right_field.as_deref());

        match (left_val, right_val) {
            (Value::Float(l), Value::Float(r)) => {
                let result = match self.op {
                    AggBinOp::Add => l + r,
                    AggBinOp::Sub => l - r,
                    AggBinOp::Mul => l * r,
                    AggBinOp::Div => {
                        if r != 0.0 {
                            l / r
                        } else {
                            f64::NAN
                        }
                    }
                };
                Value::Float(result)
            }
            (Value::Int(l), Value::Int(r)) => {
                let result = match self.op {
                    AggBinOp::Add => l + r,
                    AggBinOp::Sub => l - r,
                    AggBinOp::Mul => l * r,
                    AggBinOp::Div => {
                        if r != 0 {
                            l / r
                        } else {
                            0
                        }
                    }
                };
                Value::Int(result)
            }
            (Value::Int(l), Value::Float(r)) => {
                let l = l as f64;
                let result = match self.op {
                    AggBinOp::Add => l + r,
                    AggBinOp::Sub => l - r,
                    AggBinOp::Mul => l * r,
                    AggBinOp::Div => {
                        if r != 0.0 {
                            l / r
                        } else {
                            f64::NAN
                        }
                    }
                };
                Value::Float(result)
            }
            (Value::Float(l), Value::Int(r)) => {
                let r = r as f64;
                let result = match self.op {
                    AggBinOp::Add => l + r,
                    AggBinOp::Sub => l - r,
                    AggBinOp::Mul => l * r,
                    AggBinOp::Div => {
                        if r != 0.0 {
                            l / r
                        } else {
                            f64::NAN
                        }
                    }
                };
                Value::Float(result)
            }
            _ => Value::Null,
        }
    }

    fn apply_refs(&self, events: &[&Event], _field: Option<&str>) -> Value {
        let left_val = self.left.apply_refs(events, self.left_field.as_deref());
        let right_val = self.right.apply_refs(events, self.right_field.as_deref());

        match (left_val, right_val) {
            (Value::Float(l), Value::Float(r)) => {
                let result = match self.op {
                    AggBinOp::Add => l + r,
                    AggBinOp::Sub => l - r,
                    AggBinOp::Mul => l * r,
                    AggBinOp::Div => {
                        if r != 0.0 {
                            l / r
                        } else {
                            f64::NAN
                        }
                    }
                };
                Value::Float(result)
            }
            (Value::Int(l), Value::Int(r)) => {
                let result = match self.op {
                    AggBinOp::Add => l + r,
                    AggBinOp::Sub => l - r,
                    AggBinOp::Mul => l * r,
                    AggBinOp::Div => {
                        if r != 0 {
                            l / r
                        } else {
                            0
                        }
                    }
                };
                Value::Int(result)
            }
            (Value::Int(l), Value::Float(r)) => {
                let l = l as f64;
                let result = match self.op {
                    AggBinOp::Add => l + r,
                    AggBinOp::Sub => l - r,
                    AggBinOp::Mul => l * r,
                    AggBinOp::Div => {
                        if r != 0.0 {
                            l / r
                        } else {
                            f64::NAN
                        }
                    }
                };
                Value::Float(result)
            }
            (Value::Float(l), Value::Int(r)) => {
                let r = r as f64;
                let result = match self.op {
                    AggBinOp::Add => l + r,
                    AggBinOp::Sub => l - r,
                    AggBinOp::Mul => l * r,
                    AggBinOp::Div => {
                        if r != 0.0 {
                            l / r
                        } else {
                            f64::NAN
                        }
                    }
                };
                Value::Float(result)
            }
            _ => Value::Null,
        }
    }
}

impl Ema {
    pub fn new(period: usize) -> Self {
        Self {
            period: period.max(1),
        }
    }
}

impl AggregateFunc for Ema {
    fn name(&self) -> &'static str {
        "ema"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        let k = 2.0 / (self.period as f64 + 1.0);

        // Single-pass EMA calculation
        let mut ema: Option<f64> = None;
        for event in events {
            if let Some(value) = event.get_float(field) {
                ema = Some(match ema {
                    Some(prev) => value.mul_add(k, prev * (1.0 - k)),
                    None => value,
                });
            }
        }

        ema.map_or(Value::Null, Value::Float)
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        let k = 2.0 / (self.period as f64 + 1.0);

        let mut ema: Option<f64> = None;
        for event in events {
            if let Some(value) = event.get_float(field) {
                ema = Some(match ema {
                    Some(prev) => value.mul_add(k, prev * (1.0 - k)),
                    None => value,
                });
            }
        }

        ema.map_or(Value::Null, Value::Float)
    }
}

/// Percentile aggregation (sort-based, exact)
///
/// Computes an exact percentile using sort + linear interpolation.
/// Window sizes in CEP are bounded, so sort-based is correct and efficient.
///
/// # Examples
/// - `Percentile::new(0.5)` = median
/// - `Percentile::new(0.95)` = p95
/// - `Percentile::new(0.99)` = p99
#[derive(Debug)]
pub struct Percentile {
    pub quantile: f64,
    label: String,
}

impl Percentile {
    pub fn new(quantile: f64) -> Self {
        let quantile = quantile.clamp(0.0, 1.0);
        let label = format!("percentile({quantile})");
        Self { quantile, label }
    }

    /// Compute the percentile from a sorted slice using linear interpolation.
    fn interpolate(sorted: &[f64], quantile: f64) -> f64 {
        debug_assert!(!sorted.is_empty());
        if sorted.len() == 1 {
            return sorted[0];
        }
        let pos = quantile * (sorted.len() - 1) as f64;
        let lower = pos.floor() as usize;
        let upper = pos.ceil() as usize;
        if lower == upper {
            sorted[lower]
        } else {
            let frac = pos - lower as f64;
            sorted[lower].mul_add(1.0 - frac, sorted[upper] * frac)
        }
    }
}

impl AggregateFunc for Percentile {
    fn name(&self) -> &str {
        &self.label
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        let mut values: Vec<f64> = events
            .iter()
            .filter_map(|e| e.get_float(field))
            .filter(|v| !v.is_nan())
            .collect();
        if values.is_empty() {
            return Value::Null;
        }
        values.sort_by(|a, b| a.partial_cmp(b).unwrap());
        Value::Float(Self::interpolate(&values, self.quantile))
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        let field = field.unwrap_or("value");
        let mut values: Vec<f64> = events
            .iter()
            .filter_map(|e| e.get_float(field))
            .filter(|v| !v.is_nan())
            .collect();
        if values.is_empty() {
            return Value::Null;
        }
        values.sort_by(|a, b| a.partial_cmp(b).unwrap());
        Value::Float(Self::interpolate(&values, self.quantile))
    }
}

/// Median aggregation (alias for Percentile(0.5))
#[derive(Debug)]
pub struct Median;

impl AggregateFunc for Median {
    fn name(&self) -> &'static str {
        "median"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        Percentile::new(0.5).apply(events, field)
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        Percentile::new(0.5).apply_refs(events, field)
    }
}

/// P50 aggregation (alias for Percentile(0.5))
#[derive(Debug)]
pub struct P50;

impl AggregateFunc for P50 {
    fn name(&self) -> &'static str {
        "p50"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        Percentile::new(0.5).apply(events, field)
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        Percentile::new(0.5).apply_refs(events, field)
    }
}

/// P95 aggregation (alias for Percentile(0.95))
#[derive(Debug)]
pub struct P95;

impl AggregateFunc for P95 {
    fn name(&self) -> &'static str {
        "p95"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        Percentile::new(0.95).apply(events, field)
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        Percentile::new(0.95).apply_refs(events, field)
    }
}

/// P99 aggregation (alias for Percentile(0.99))
#[derive(Debug)]
pub struct P99;

impl AggregateFunc for P99 {
    fn name(&self) -> &'static str {
        "p99"
    }

    fn apply(&self, events: &[Event], field: Option<&str>) -> Value {
        Percentile::new(0.99).apply(events, field)
    }

    fn apply_refs(&self, events: &[&Event], field: Option<&str>) -> Value {
        Percentile::new(0.99).apply_refs(events, field)
    }
}

/// Aggregator that can apply multiple aggregations
pub struct Aggregator {
    aggregations: Vec<(String, Box<dyn AggregateFunc>, Option<String>)>,
}

impl std::fmt::Debug for Aggregator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Aggregator")
            .field(
                "aggregations",
                &self
                    .aggregations
                    .iter()
                    .map(|(alias, func, field)| (alias, func.name(), field))
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl Aggregator {
    pub fn new() -> Self {
        Self {
            aggregations: Vec::new(),
        }
    }

    pub fn add(
        mut self,
        alias: impl Into<String>,
        func: Box<dyn AggregateFunc>,
        field: Option<String>,
    ) -> Self {
        self.aggregations.push((alias.into(), func, field));
        self
    }

    pub fn apply(&self, events: &[Event]) -> AggResult {
        let mut result = IndexMap::new();
        for (alias, func, field) in &self.aggregations {
            let value = func.apply(events, field.as_deref());
            result.insert(alias.clone(), value);
        }
        result
    }

    /// Apply aggregations to SharedEvent slice (avoids cloning in hot paths)
    pub fn apply_shared(&self, events: &[SharedEvent]) -> AggResult {
        let mut result = IndexMap::new();
        for (alias, func, field) in &self.aggregations {
            let value = func.apply_shared(events, field.as_deref());
            result.insert(alias.clone(), value);
        }
        result
    }

    /// Apply aggregations to a columnar buffer (SIMD-optimized).
    ///
    /// This method uses lazy column extraction for SIMD operations on contiguous memory.
    /// Each field is extracted once and cached for subsequent aggregations on the same field.
    ///
    /// # Example
    ///
    /// ```text
    /// let aggregator = Aggregator::new()
    ///     .add("total", Box::new(Sum), Some("price".to_string()))
    ///     .add("avg_price", Box::new(Avg), Some("price".to_string()))
    ///     .add("count", Box::new(Count), None);
    ///
    /// let mut window = TumblingWindow::new(Duration::seconds(60));
    /// // ... add events ...
    /// let mut buffer = window.flush_columnar();
    /// let results = aggregator.apply_columnar(&mut buffer);
    /// ```
    pub fn apply_columnar(&self, buffer: &mut ColumnarBuffer) -> AggResult {
        let mut result = IndexMap::new();
        for (alias, func, field) in &self.aggregations {
            let value = func.apply_columnar(buffer, field.as_deref());
            result.insert(alias.clone(), value);
        }
        result
    }

    /// Apply aggregations to an Arrow RecordBatch (vectorized via Arrow compute).
    #[cfg(feature = "arrow")]
    pub fn apply_arrow(&self, batch: &arrow_array::RecordBatch) -> AggResult {
        let mut result = IndexMap::new();
        for (alias, func, field) in &self.aggregations {
            let value = func.apply_arrow(batch, field.as_deref());
            result.insert(alias.clone(), value);
        }
        result
    }

    /// True iff every registered aggregation function has a
    /// `ColumnarAccumulator` implementation in phase 1 (sum, avg, min,
    /// max, count). Used by `PartitionedAggregatorState::apply` to gate
    /// the streaming columnar fast path.
    #[cfg(feature = "arrow")]
    pub fn supported_for_columnar(&self) -> bool {
        self.aggregations
            .iter()
            .all(|(_, f, _)| matches!(f.name(), "sum" | "avg" | "min" | "max" | "count"))
    }

    /// Expose `(alias, func_name, field)` for every registered aggregation
    /// in declaration order, so the columnar driver can build matching
    /// accumulators via `arrow_aggregate::make_accumulator_for`. Callers
    /// must gate with `supported_for_columnar()` first.
    #[cfg(feature = "arrow")]
    pub fn iter_specs(&self) -> impl Iterator<Item = (&String, &str, &Option<String>)> {
        self.aggregations
            .iter()
            .map(|(alias, f, field)| (alias, f.name(), field))
    }
}

impl Default for Aggregator {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_events() -> Vec<Event> {
        vec![
            Event::new("Test").with_field("value", 10.0),
            Event::new("Test").with_field("value", 20.0),
            Event::new("Test").with_field("value", 30.0),
        ]
    }

    #[test]
    fn test_count() {
        let events = make_events();
        let result = Count.apply(&events, None);
        assert_eq!(result, Value::Int(3));
    }

    #[test]
    fn test_sum() {
        let events = make_events();
        let result = Sum.apply(&events, Some("value"));
        assert_eq!(result, Value::Float(60.0));
    }

    #[test]
    fn test_avg() {
        let events = make_events();
        let result = Avg.apply(&events, Some("value"));
        assert_eq!(result, Value::Float(20.0));
    }

    #[test]
    fn test_min_max() {
        let events = make_events();
        assert_eq!(Min.apply(&events, Some("value")), Value::Float(10.0));
        assert_eq!(Max.apply(&events, Some("value")), Value::Float(30.0));
    }

    #[test]
    fn test_aggregator() {
        let events = make_events();
        let aggregator = Aggregator::new()
            .add("count", Box::new(Count), None)
            .add("sum", Box::new(Sum), Some("value".to_string()))
            .add("avg", Box::new(Avg), Some("value".to_string()));

        let result = aggregator.apply(&events);
        assert_eq!(result.get("count"), Some(&Value::Int(3)));
        assert_eq!(result.get("sum"), Some(&Value::Float(60.0)));
        assert_eq!(result.get("avg"), Some(&Value::Float(20.0)));
    }

    #[test]
    fn test_first_last() {
        let events = make_events();
        assert_eq!(First.apply(&events, Some("value")), Value::Float(10.0));
        assert_eq!(Last.apply(&events, Some("value")), Value::Float(30.0));
    }

    #[test]
    fn test_stddev() {
        let events = make_events();
        let result = StdDev.apply(&events, Some("value"));
        if let Value::Float(v) = result {
            assert!((v - 10.0).abs() < 0.01); // stddev of [10, 20, 30] = 10
        } else {
            panic!("Expected float");
        }
    }

    #[test]
    fn test_ema() {
        let events = vec![
            Event::new("Test").with_field("value", 100.0),
            Event::new("Test").with_field("value", 110.0),
            Event::new("Test").with_field("value", 120.0),
            Event::new("Test").with_field("value", 130.0),
            Event::new("Test").with_field("value", 140.0),
        ];
        let ema = Ema::new(3);
        let result = ema.apply(&events, Some("value"));
        if let Value::Float(v) = result {
            // EMA(3) with k = 0.5: should be weighted towards recent values
            assert!(v > 120.0 && v < 140.0);
        } else {
            panic!("Expected float");
        }
    }

    // ==========================================================================
    // Edge Case Tests
    // ==========================================================================

    #[test]
    fn test_count_empty() {
        let events: Vec<Event> = vec![];
        assert_eq!(Count.apply(&events, None), Value::Int(0));
    }

    #[test]
    fn test_sum_empty() {
        let events: Vec<Event> = vec![];
        assert_eq!(Sum.apply(&events, Some("value")), Value::Float(0.0));
    }

    #[test]
    fn test_avg_empty() {
        let events: Vec<Event> = vec![];
        assert_eq!(Avg.apply(&events, Some("value")), Value::Null);
    }

    #[test]
    fn test_min_empty() {
        let events: Vec<Event> = vec![];
        assert_eq!(Min.apply(&events, Some("value")), Value::Null);
    }

    #[test]
    fn test_max_empty() {
        let events: Vec<Event> = vec![];
        assert_eq!(Max.apply(&events, Some("value")), Value::Null);
    }

    #[test]
    fn test_first_empty() {
        let events: Vec<Event> = vec![];
        assert_eq!(First.apply(&events, Some("value")), Value::Null);
    }

    #[test]
    fn test_last_empty() {
        let events: Vec<Event> = vec![];
        assert_eq!(Last.apply(&events, Some("value")), Value::Null);
    }

    #[test]
    fn test_stddev_single_value() {
        let events = vec![Event::new("Test").with_field("value", 42.0)];
        assert_eq!(StdDev.apply(&events, Some("value")), Value::Null);
    }

    #[test]
    fn test_ema_empty() {
        let events: Vec<Event> = vec![];
        assert_eq!(Ema::new(3).apply(&events, Some("value")), Value::Null);
    }

    #[test]
    fn test_ema_single_value() {
        let events = vec![Event::new("Test").with_field("value", 100.0)];
        assert_eq!(
            Ema::new(3).apply(&events, Some("value")),
            Value::Float(100.0)
        );
    }

    #[test]
    fn test_ema_period_zero_becomes_one() {
        let ema = Ema::new(0);
        assert_eq!(ema.period, 1);
    }

    #[test]
    fn test_missing_field() {
        let events = vec![Event::new("Test").with_field("other", 10.0)];
        assert_eq!(Sum.apply(&events, Some("value")), Value::Float(0.0));
        assert_eq!(Avg.apply(&events, Some("value")), Value::Null);
    }

    #[test]
    fn test_default_field() {
        let events = vec![Event::new("Test").with_field("value", 25.0)];
        // When field is None, default is "value"
        assert_eq!(Sum.apply(&events, None), Value::Float(25.0));
        assert_eq!(Avg.apply(&events, None), Value::Float(25.0));
    }

    // ==========================================================================
    // ExprAggregate Tests
    // ==========================================================================

    #[test]
    fn test_expr_aggregate_add() {
        let events = make_events(); // sum = 60
        let expr = ExprAggregate::new(
            Box::new(Sum),
            Some("value".to_string()),
            AggBinOp::Add,
            Box::new(Count),
            None,
        );
        // 60.0 + 3 = 63.0
        assert_eq!(expr.apply(&events, None), Value::Float(63.0));
    }

    #[test]
    fn test_expr_aggregate_sub() {
        let events = make_events();
        let expr = ExprAggregate::new(
            Box::new(Max),
            Some("value".to_string()),
            AggBinOp::Sub,
            Box::new(Min),
            Some("value".to_string()),
        );
        // 30.0 - 10.0 = 20.0
        assert_eq!(expr.apply(&events, None), Value::Float(20.0));
    }

    #[test]
    fn test_expr_aggregate_mul() {
        let events = vec![
            Event::new("Test").with_field("value", 5.0),
            Event::new("Test").with_field("value", 5.0),
        ];
        let expr = ExprAggregate::new(
            Box::new(Avg),
            Some("value".to_string()),
            AggBinOp::Mul,
            Box::new(Count),
            None,
        );
        // 5.0 * 2 = 10.0
        assert_eq!(expr.apply(&events, None), Value::Float(10.0));
    }

    #[test]
    fn test_expr_aggregate_div() {
        let events = make_events();
        let expr = ExprAggregate::new(
            Box::new(Sum),
            Some("value".to_string()),
            AggBinOp::Div,
            Box::new(Count),
            None,
        );
        // 60.0 / 3 = 20.0
        assert_eq!(expr.apply(&events, None), Value::Float(20.0));
    }

    #[test]
    fn test_expr_aggregate_div_by_zero_float() {
        let events: Vec<Event> = vec![];
        let expr = ExprAggregate::new(
            Box::new(Sum),
            Some("value".to_string()),
            AggBinOp::Div,
            Box::new(Sum),
            Some("value".to_string()),
        );
        // 0.0 / 0.0 = NaN
        if let Value::Float(v) = expr.apply(&events, None) {
            assert!(v.is_nan());
        } else {
            panic!("Expected float NaN");
        }
    }

    #[test]
    fn test_expr_aggregate_int_operations() {
        let events = vec![
            Event::new("Test").with_field("count", 10i64),
            Event::new("Test").with_field("count", 20i64),
        ];
        // This tests that Count returns Int
        let expr = ExprAggregate::new(Box::new(Count), None, AggBinOp::Mul, Box::new(Count), None);
        // 2 * 2 = 4
        assert_eq!(expr.apply(&events, None), Value::Int(4));
    }

    // ==========================================================================
    // Aggregator Builder Tests
    // ==========================================================================

    #[test]
    fn test_aggregator_empty() {
        let events = make_events();
        let aggregator = Aggregator::new();
        let result = aggregator.apply(&events);
        assert!(result.is_empty());
    }

    #[test]
    fn test_aggregator_default() {
        let aggregator = Aggregator::default();
        assert!(aggregator.aggregations.is_empty());
    }

    #[test]
    fn test_aggregator_chain() {
        let events = make_events();
        let aggregator = Aggregator::new()
            .add("min_val", Box::new(Min), Some("value".to_string()))
            .add("max_val", Box::new(Max), Some("value".to_string()))
            .add(
                "range",
                Box::new(ExprAggregate::new(
                    Box::new(Max),
                    Some("value".to_string()),
                    AggBinOp::Sub,
                    Box::new(Min),
                    Some("value".to_string()),
                )),
                None,
            );

        let result = aggregator.apply(&events);
        assert_eq!(result.get("min_val"), Some(&Value::Float(10.0)));
        assert_eq!(result.get("max_val"), Some(&Value::Float(30.0)));
        assert_eq!(result.get("range"), Some(&Value::Float(20.0)));
    }

    // ==========================================================================
    // Name Tests
    // ==========================================================================

    #[test]
    fn test_aggregate_names() {
        assert_eq!(Count.name(), "count");
        assert_eq!(Sum.name(), "sum");
        assert_eq!(Avg.name(), "avg");
        assert_eq!(Min.name(), "min");
        assert_eq!(Max.name(), "max");
        assert_eq!(StdDev.name(), "stddev");
        assert_eq!(First.name(), "first");
        assert_eq!(Last.name(), "last");
        assert_eq!(Ema::new(5).name(), "ema");
    }

    #[test]
    fn test_expr_aggregate_name() {
        let expr = ExprAggregate::new(Box::new(Sum), None, AggBinOp::Add, Box::new(Count), None);
        assert_eq!(expr.name(), "expr");
    }

    // ==========================================================================
    // NaN Handling Tests
    // ==========================================================================

    #[test]
    fn test_min_with_nan_values_no_panic() {
        let events = vec![
            Event::new("Test").with_field("value", f64::NAN),
            Event::new("Test").with_field("value", 20.0),
            Event::new("Test").with_field("value", f64::NAN),
            Event::new("Test").with_field("value", 10.0),
        ];
        let result = Min.apply(&events, Some("value"));
        // Should return 10.0 (minimum of non-NaN values)
        assert_eq!(result, Value::Float(10.0));
    }

    #[test]
    fn test_max_with_nan_values_no_panic() {
        let events = vec![
            Event::new("Test").with_field("value", f64::NAN),
            Event::new("Test").with_field("value", 20.0),
            Event::new("Test").with_field("value", f64::NAN),
            Event::new("Test").with_field("value", 30.0),
        ];
        let result = Max.apply(&events, Some("value"));
        // Should return 30.0 (maximum of non-NaN values)
        assert_eq!(result, Value::Float(30.0));
    }

    #[test]
    fn test_min_all_nan_returns_null() {
        let events = vec![
            Event::new("Test").with_field("value", f64::NAN),
            Event::new("Test").with_field("value", f64::NAN),
        ];
        let result = Min.apply(&events, Some("value"));
        // All NaN should return Null
        assert_eq!(result, Value::Null);
    }

    #[test]
    fn test_max_all_nan_returns_null() {
        let events = vec![
            Event::new("Test").with_field("value", f64::NAN),
            Event::new("Test").with_field("value", f64::NAN),
        ];
        let result = Max.apply(&events, Some("value"));
        // All NaN should return Null
        assert_eq!(result, Value::Null);
    }

    #[test]
    fn test_count_distinct_basic() {
        let events = vec![
            Event::new("Test").with_field("category", "A"),
            Event::new("Test").with_field("category", "B"),
            Event::new("Test").with_field("category", "A"),
            Event::new("Test").with_field("category", "C"),
            Event::new("Test").with_field("category", "B"),
        ];
        let result = CountDistinct.apply(&events, Some("category"));
        // Should count 3 distinct values: A, B, C
        assert_eq!(result, Value::Int(3));
    }

    // ==========================================================================
    // Columnar Aggregation Tests
    // ==========================================================================

    use std::sync::Arc;

    use crate::columnar::ColumnarBuffer;

    fn make_columnar_buffer() -> ColumnarBuffer {
        let events = vec![
            Arc::new(Event::new("Test").with_field("value", 10.0)),
            Arc::new(Event::new("Test").with_field("value", 20.0)),
            Arc::new(Event::new("Test").with_field("value", 30.0)),
        ];
        ColumnarBuffer::from_events(events)
    }

    #[test]
    fn test_columnar_count() {
        let mut buffer = make_columnar_buffer();
        let result = Count.apply_columnar(&mut buffer, None);
        assert_eq!(result, Value::Int(3));
    }

    #[test]
    fn test_columnar_sum() {
        let mut buffer = make_columnar_buffer();
        let result = Sum.apply_columnar(&mut buffer, Some("value"));
        assert_eq!(result, Value::Float(60.0));
    }

    #[test]
    fn test_columnar_avg() {
        let mut buffer = make_columnar_buffer();
        let result = Avg.apply_columnar(&mut buffer, Some("value"));
        assert_eq!(result, Value::Float(20.0));
    }

    #[test]
    fn test_columnar_min() {
        let mut buffer = make_columnar_buffer();
        let result = Min.apply_columnar(&mut buffer, Some("value"));
        assert_eq!(result, Value::Float(10.0));
    }

    #[test]
    fn test_columnar_max() {
        let mut buffer = make_columnar_buffer();
        let result = Max.apply_columnar(&mut buffer, Some("value"));
        assert_eq!(result, Value::Float(30.0));
    }

    #[test]
    fn test_columnar_with_nan() {
        let events = vec![
            Arc::new(Event::new("Test").with_field("value", 10.0)),
            Arc::new(Event::new("Test")), // Missing value -> NaN
            Arc::new(Event::new("Test").with_field("value", 30.0)),
        ];
        let mut buffer = ColumnarBuffer::from_events(events);

        // Sum should ignore NaN
        let sum_result = Sum.apply_columnar(&mut buffer, Some("value"));
        assert_eq!(sum_result, Value::Float(40.0));

        // Avg should only count non-NaN values
        let avg_result = Avg.apply_columnar(&mut buffer, Some("value"));
        assert_eq!(avg_result, Value::Float(20.0)); // 40/2

        // Min/Max should ignore NaN
        let min_result = Min.apply_columnar(&mut buffer, Some("value"));
        assert_eq!(min_result, Value::Float(10.0));
        let max_result = Max.apply_columnar(&mut buffer, Some("value"));
        assert_eq!(max_result, Value::Float(30.0));
    }

    #[test]
    fn test_columnar_aggregator() {
        let mut buffer = make_columnar_buffer();
        let aggregator = Aggregator::new()
            .add("count", Box::new(Count), None)
            .add("sum", Box::new(Sum), Some("value".to_string()))
            .add("avg", Box::new(Avg), Some("value".to_string()))
            .add("min", Box::new(Min), Some("value".to_string()))
            .add("max", Box::new(Max), Some("value".to_string()));

        let result = aggregator.apply_columnar(&mut buffer);
        assert_eq!(result.get("count"), Some(&Value::Int(3)));
        assert_eq!(result.get("sum"), Some(&Value::Float(60.0)));
        assert_eq!(result.get("avg"), Some(&Value::Float(20.0)));
        assert_eq!(result.get("min"), Some(&Value::Float(10.0)));
        assert_eq!(result.get("max"), Some(&Value::Float(30.0)));
    }

    #[test]
    fn test_columnar_column_caching() {
        let mut buffer = make_columnar_buffer();

        // First access extracts column
        assert!(!buffer.has_column("value"));
        let _sum1 = Sum.apply_columnar(&mut buffer, Some("value"));
        assert!(buffer.has_column("value"));

        // Second access reuses cached column
        let _sum2 = Avg.apply_columnar(&mut buffer, Some("value"));
        assert!(buffer.has_column("value"));
    }

    #[test]
    fn test_columnar_empty_buffer() {
        let mut buffer = ColumnarBuffer::new();

        assert_eq!(Count.apply_columnar(&mut buffer, None), Value::Int(0));
        assert_eq!(
            Sum.apply_columnar(&mut buffer, Some("value")),
            Value::Float(0.0)
        );
        assert_eq!(Avg.apply_columnar(&mut buffer, Some("value")), Value::Null);
        assert_eq!(Min.apply_columnar(&mut buffer, Some("value")), Value::Null);
        assert_eq!(Max.apply_columnar(&mut buffer, Some("value")), Value::Null);
    }

    // ==========================================================================
    // Percentile Aggregation Tests
    // ==========================================================================

    #[test]
    fn test_percentile_median_odd() {
        let events = vec![
            Event::new("Test").with_field("value", 10.0),
            Event::new("Test").with_field("value", 20.0),
            Event::new("Test").with_field("value", 30.0),
        ];
        let result = Median.apply(&events, Some("value"));
        assert_eq!(result, Value::Float(20.0));
    }

    #[test]
    fn test_percentile_median_even() {
        let events = vec![
            Event::new("Test").with_field("value", 10.0),
            Event::new("Test").with_field("value", 20.0),
            Event::new("Test").with_field("value", 30.0),
            Event::new("Test").with_field("value", 40.0),
        ];
        let result = Median.apply(&events, Some("value"));
        assert_eq!(result, Value::Float(25.0)); // interpolation between 20 and 30
    }

    #[test]
    fn test_percentile_p50_equals_median() {
        let events = make_events();
        let median_val = Median.apply(&events, Some("value"));
        let p50_val = P50.apply(&events, Some("value"));
        assert_eq!(median_val, p50_val);
    }

    #[test]
    fn test_percentile_p95() {
        // 20 events: 1.0, 2.0, ..., 20.0
        let events: Vec<Event> = (1..=20)
            .map(|i| Event::new("Test").with_field("value", i as f64))
            .collect();
        let result = P95.apply(&events, Some("value"));
        if let Value::Float(v) = result {
            // p95 of 1..20: position = 0.95 * 19 = 18.05, interpolate 19 and 20
            assert!(v > 18.0 && v < 20.0, "p95 = {v}, expected ~19.05");
        } else {
            panic!("Expected float");
        }
    }

    #[test]
    fn test_percentile_p99() {
        // 100 events: 1.0, 2.0, ..., 100.0
        let events: Vec<Event> = (1..=100)
            .map(|i| Event::new("Test").with_field("value", i as f64))
            .collect();
        let result = P99.apply(&events, Some("value"));
        if let Value::Float(v) = result {
            // p99 of 1..100: position = 0.99 * 99 = 98.01
            assert!(v > 98.0 && v < 100.0, "p99 = {v}, expected ~99.01");
        } else {
            panic!("Expected float");
        }
    }

    #[test]
    fn test_percentile_custom_quantile() {
        let events: Vec<Event> = (1..=100)
            .map(|i| Event::new("Test").with_field("value", i as f64))
            .collect();
        let result = Percentile::new(0.75).apply(&events, Some("value"));
        if let Value::Float(v) = result {
            assert!(v > 74.0 && v < 76.0, "p75 = {v}, expected ~75.25");
        } else {
            panic!("Expected float");
        }
    }

    #[test]
    fn test_percentile_empty() {
        let events: Vec<Event> = vec![];
        assert_eq!(Median.apply(&events, Some("value")), Value::Null);
        assert_eq!(P50.apply(&events, Some("value")), Value::Null);
        assert_eq!(P95.apply(&events, Some("value")), Value::Null);
        assert_eq!(P99.apply(&events, Some("value")), Value::Null);
        assert_eq!(
            Percentile::new(0.5).apply(&events, Some("value")),
            Value::Null
        );
    }

    #[test]
    fn test_percentile_single_value() {
        let events = vec![Event::new("Test").with_field("value", 42.0)];
        assert_eq!(Median.apply(&events, Some("value")), Value::Float(42.0));
        assert_eq!(P99.apply(&events, Some("value")), Value::Float(42.0));
    }

    #[test]
    fn test_percentile_nan_values_filtered() {
        let events = vec![
            Event::new("Test").with_field("value", f64::NAN),
            Event::new("Test").with_field("value", 10.0),
            Event::new("Test").with_field("value", 20.0),
            Event::new("Test").with_field("value", f64::NAN),
            Event::new("Test").with_field("value", 30.0),
        ];
        let result = Median.apply(&events, Some("value"));
        assert_eq!(result, Value::Float(20.0));
    }

    #[test]
    fn test_percentile_p0_and_p100() {
        let events = make_events(); // 10, 20, 30
        assert_eq!(
            Percentile::new(0.0).apply(&events, Some("value")),
            Value::Float(10.0)
        );
        assert_eq!(
            Percentile::new(1.0).apply(&events, Some("value")),
            Value::Float(30.0)
        );
    }

    #[test]
    fn test_percentile_clamps_quantile() {
        let p = Percentile::new(1.5);
        assert!((p.quantile - 1.0).abs() < f64::EPSILON);
        let p = Percentile::new(-0.5);
        assert!((p.quantile - 0.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_percentile_apply_refs() {
        let events = make_events();
        let refs: Vec<&Event> = events.iter().collect();
        let result = P95.apply_refs(&refs, Some("value"));
        if let Value::Float(v) = result {
            assert!(v > 20.0 && v <= 30.0);
        } else {
            panic!("Expected float");
        }
    }

    #[test]
    fn test_percentile_unsorted_input() {
        let events = vec![
            Event::new("Test").with_field("value", 30.0),
            Event::new("Test").with_field("value", 10.0),
            Event::new("Test").with_field("value", 50.0),
            Event::new("Test").with_field("value", 20.0),
            Event::new("Test").with_field("value", 40.0),
        ];
        let result = Median.apply(&events, Some("value"));
        assert_eq!(result, Value::Float(30.0));
    }
}
