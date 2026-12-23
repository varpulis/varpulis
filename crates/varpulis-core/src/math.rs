//! The functions of a program whose exact result no float holds: `exp`,
//! `log`, `log10`, `sin`, `cos`, `tan` and the powers.
//!
//! A machine's own library rounds their last digit its own way, and a
//! program must print the same number on every machine and in the browser.
//! They come from the crate `libm`, compiled with the engine: the same
//! operations in the same order in every build, and so the same bits. This
//! module alone names that crate, and nothing computes a value of a program
//! with [`f64::exp`] and the like, which `clippy.toml` refuses.
//! `tests/playground/digits.tsv` holds what each gives, for the tests of the
//! native build and for those of the browser's.
//!
//! `+ - * / %`, `sqrt`, `floor`, `ceil`, `round`, `trunc` and `mul_add` are
//! exact by IEEE 754, to the last bit: they are the same everywhere as they
//! are.

/// The exponential of `x`.
#[inline]
pub fn exp(x: f64) -> f64 {
    libm::exp(x)
}

/// The natural logarithm of `x`.
#[inline]
pub fn log(x: f64) -> f64 {
    libm::log(x)
}

/// The base 10 logarithm of `x`.
#[inline]
pub fn log10(x: f64) -> f64 {
    libm::log10(x)
}

/// The sine of `x`, in radians.
#[inline]
pub fn sin(x: f64) -> f64 {
    libm::sin(x)
}

/// The cosine of `x`, in radians.
#[inline]
pub fn cos(x: f64) -> f64 {
    libm::cos(x)
}

/// The tangent of `x`, in radians.
#[inline]
pub fn tan(x: f64) -> f64 {
    libm::tan(x)
}

/// `x` to the power `y`, whole or not.
///
/// For a `y` of 2 it is `x * x`, bit for bit: the crate multiplies there, and
/// the table's rows `x ** 2 - x * x` hold it. A product repeated for another
/// whole `y`, as [`f64::powi`] makes it, rounds at each step, in an order that
/// each compiler picks.
#[inline]
pub fn pow(x: f64, y: f64) -> f64 {
    libm::pow(x, y)
}
