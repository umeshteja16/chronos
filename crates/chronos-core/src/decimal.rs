use std::{error::Error, fmt};

/// Number of decimal places used by an instrument field.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecimalScale(u8);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecimalError {
    InvalidScale,
    InvalidSyntax,
    ExcessPrecision,
    Overflow,
}

impl DecimalScale {
    pub const MAX: u8 = 18;

    pub const fn new(places: u8) -> Result<Self, DecimalError> {
        if places <= Self::MAX {
            Ok(Self(places))
        } else {
            Err(DecimalError::InvalidScale)
        }
    }

    pub const fn places(self) -> u8 {
        self.0
    }

    fn factor(self) -> u64 {
        10_u64.pow(u32::from(self.0))
    }

    fn parse(self, input: &str) -> Result<i64, DecimalError> {
        let (negative, digits) = match input.as_bytes().first() {
            Some(b'-') => (true, &input[1..]),
            Some(b'+') => (false, &input[1..]),
            _ => (false, input),
        };
        let (whole, fraction) = match digits.split_once('.') {
            Some((_, "")) => return Err(DecimalError::InvalidSyntax),
            Some(parts) => parts,
            None => (digits, ""),
        };
        if whole.is_empty()
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
        {
            return Err(DecimalError::InvalidSyntax);
        }
        let places = usize::from(self.0);
        if fraction.len() > places {
            return Err(DecimalError::ExcessPrecision);
        }
        let padding = std::iter::repeat_n(b'0', places - fraction.len());
        let magnitude = whole
            .bytes()
            .chain(fraction.bytes())
            .chain(padding)
            .try_fold(0_u64, |value, digit| {
                value
                    .checked_mul(10)
                    .and_then(|value| value.checked_add(u64::from(digit - b'0')))
                    .ok_or(DecimalError::Overflow)
            })?;
        let signed = if negative {
            -i128::from(magnitude)
        } else {
            i128::from(magnitude)
        };
        i64::try_from(signed).map_err(|_| DecimalError::Overflow)
    }
}

impl fmt::Display for DecimalError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidScale => "decimal scale must be between 0 and 18",
            Self::InvalidSyntax => "expected a decimal with ASCII digits and an optional sign",
            Self::ExcessPrecision => "value has more decimal places than the field scale",
            Self::Overflow => "scaled value exceeds the signed 64-bit range",
        })
    }
}

impl Error for DecimalError {}

/// A price in the units of its instrument's price scale.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Price(i64);

impl Price {
    pub const fn from_atoms(atoms: i64) -> Self {
        Self(atoms)
    }

    pub const fn atoms(self) -> i64 {
        self.0
    }

    /// Parse exactly at the instrument scale without rounding.
    pub fn parse(input: &str, scale: DecimalScale) -> Result<Self, DecimalError> {
        scale.parse(input).map(Self)
    }

    pub const fn display(self, scale: DecimalScale) -> DecimalDisplay {
        DecimalDisplay(self.0, scale)
    }
}

/// A quantity in the units of its instrument's quantity scale.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Quantity(i64);

impl Quantity {
    pub const fn from_atoms(atoms: i64) -> Self {
        Self(atoms)
    }

    pub const fn atoms(self) -> i64 {
        self.0
    }

    /// Parse exactly at the instrument scale without rounding.
    pub fn parse(input: &str, scale: DecimalScale) -> Result<Self, DecimalError> {
        scale.parse(input).map(Self)
    }

    pub const fn display(self, scale: DecimalScale) -> DecimalDisplay {
        DecimalDisplay(self.0, scale)
    }
}

/// Formats integer atoms with exactly the supplied number of decimal places.
#[derive(Clone, Copy, Debug)]
pub struct DecimalDisplay(i64, DecimalScale);

impl fmt::Display for DecimalDisplay {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let magnitude = self.0.unsigned_abs();
        let width = usize::from(self.1.places());
        let sign = if self.0 < 0 { "-" } else { "" };
        if width == 0 {
            return write!(formatter, "{sign}{magnitude}");
        }
        let factor = self.1.factor();
        let whole = magnitude / factor;
        let fraction = magnitude % factor;
        write!(formatter, "{sign}{whole}.{fraction:0width$}")
    }
}
