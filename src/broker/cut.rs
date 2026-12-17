use std::fmt;

const HEADER: [&str; 5] = ["k", "t_first_ms", "t_second_ms", "t_total_ms", "d_bytes"];

/// one profiler cut row; times are milliseconds and `d_bytes` is the boundary tensor size.
#[derive(Debug, Clone, PartialEq)]
pub struct CutPoint {
    pub k: u32,
    pub t_total_ms: f64,
    pub d_bytes: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CutTable {
    points: Vec<CutPoint>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CutError {
    Empty,
    Header,
    Row { line: usize, reason: &'static str },
    DuplicateCut(u32),
    MissingCutZero,
    InvalidBandwidth,
    InvalidBrokerCost,
    InvalidFailureProbability,
}

impl fmt::Display for CutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("cut table is empty"),
            Self::Header => f.write_str("cut table header is invalid"),
            Self::Row { line, reason } => write!(f, "cut table line {line}: {reason}"),
            Self::DuplicateCut(k) => write!(f, "duplicate cut point {k}"),
            Self::MissingCutZero => f.write_str("cut table must include cut k = 0"),
            Self::InvalidBandwidth => f.write_str("bandwidth must be finite and positive"),
            Self::InvalidBrokerCost => f.write_str("broker cost must be finite and non-negative"),
            Self::InvalidFailureProbability => {
                f.write_str("failure probability must be finite and in 0..=1")
            }
        }
    }
}

impl std::error::Error for CutError {}

fn parse_time(field: &str, line: usize) -> Result<f64, CutError> {
    let value: f64 = field.parse().map_err(|_| CutError::Row {
        line,
        reason: "invalid time",
    })?;
    if !value.is_finite() || value < 0.0 {
        return Err(CutError::Row {
            line,
            reason: "time must be finite and non-negative",
        });
    }
    Ok(value)
}

impl CutTable {
    /// parses `k,t_first_ms,t_second_ms,t_total_ms,d_bytes` with a header row.
    ///
    /// # Errors
    /// returns a parse error for a missing or malformed header, empty table, malformed row,
    /// non-finite or negative time, non-positive `d_bytes`, duplicate cut point, or missing
    /// cut `k = 0`.
    pub fn parse_csv(input: &str) -> Result<Self, CutError> {
        let mut lines = input.lines().enumerate();
        let Some((_, header)) = lines.next() else {
            return Err(CutError::Empty);
        };
        let header: Vec<&str> = header.split(',').map(str::trim).collect();
        if header.as_slice() != HEADER {
            return Err(CutError::Header);
        }

        let mut points: Vec<CutPoint> = Vec::new();
        for (line_index, row) in lines {
            if row.trim().is_empty() {
                continue;
            }
            let line = line_index + 1;
            let fields: Vec<&str> = row.split(',').map(str::trim).collect();
            if fields.len() != HEADER.len() {
                return Err(CutError::Row {
                    line,
                    reason: "expected 5 columns",
                });
            }
            let k: u32 = fields[0].parse().map_err(|_| CutError::Row {
                line,
                reason: "invalid cut id",
            })?;
            parse_time(fields[1], line)?;
            parse_time(fields[2], line)?;
            let t_total_ms = parse_time(fields[3], line)?;
            let d_bytes: u64 = fields[4].parse().map_err(|_| CutError::Row {
                line,
                reason: "invalid d_bytes",
            })?;
            if d_bytes == 0 {
                return Err(CutError::Row {
                    line,
                    reason: "d_bytes must be positive",
                });
            }
            if points.iter().any(|point| point.k == k) {
                return Err(CutError::DuplicateCut(k));
            }
            points.push(CutPoint {
                k,
                t_total_ms,
                d_bytes,
            });
        }
        if points.is_empty() {
            return Err(CutError::Empty);
        }
        if !points.iter().any(|point| point.k == 0) {
            return Err(CutError::MissingCutZero);
        }
        points.sort_by_key(|point| point.k);
        Ok(Self { points })
    }

    #[must_use]
    pub fn points(&self) -> &[CutPoint] {
        &self.points
    }

    /// selects the cut with the lowest expected latency score.
    ///
    /// # Errors
    /// returns an error for non-finite or out-of-range estimates.
    pub fn select(
        &self,
        bandwidth_bytes_per_ms: f64,
        broker_ms: f64,
        p_fail: f64,
    ) -> Result<u32, CutError> {
        if !bandwidth_bytes_per_ms.is_finite() || bandwidth_bytes_per_ms <= 0.0 {
            return Err(CutError::InvalidBandwidth);
        }
        if !broker_ms.is_finite() || broker_ms < 0.0 {
            return Err(CutError::InvalidBrokerCost);
        }
        if !p_fail.is_finite() || !(0.0..=1.0).contains(&p_fail) {
            return Err(CutError::InvalidFailureProbability);
        }
        let best = self
            .points
            .iter()
            .min_by(|left, right| {
                let left_score = score(left, bandwidth_bytes_per_ms, broker_ms, p_fail);
                let right_score = score(right, bandwidth_bytes_per_ms, broker_ms, p_fail);
                left_score
                    .total_cmp(&right_score)
                    .then(left.k.cmp(&right.k))
            })
            .ok_or(CutError::Empty)?;
        Ok(best.k)
    }
}

#[allow(clippy::cast_precision_loss)]
fn score(point: &CutPoint, bandwidth_bytes_per_ms: f64, broker_ms: f64, p_fail: f64) -> f64 {
    let (transfer_ms, split_broker_ms) = if point.k == 0 {
        (0.0, 0.0)
    } else {
        (point.d_bytes as f64 / bandwidth_bytes_per_ms, broker_ms)
    };
    point.t_total_ms + transfer_ms + split_broker_ms + p_fail * (split_broker_ms + transfer_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TABLE: &str = "k,t_first_ms,t_second_ms,t_total_ms,d_bytes
0,0.0006,1.668,1.6686,602112
1,0.0331,1.6218,1.6549,802816
2,0.1036,1.5825,1.6861,802816
3,0.2625,1.489,1.7515,301056
4,0.341,1.4116,1.7526,301056
5,0.4082,1.2813,1.6895,125440
6,0.4728,1.1426,1.6154,125440
7,0.5979,1.0311,1.629,125440
8,0.6887,0.9543,1.643,62720
9,0.7488,0.8728,1.6217,62720
10,0.8263,0.798,1.6242,62720
11,0.9022,0.7177,1.6199,62720
12,1.0383,0.5985,1.6368,87808
13,1.1895,0.4667,1.6563,87808
14,1.3236,0.3284,1.652,31360
15,1.4261,0.1986,1.6247,31360
16,1.568,0.0675,1.6355,31360
17,1.5947,0.0387,1.6335,188160
";

    #[test]
    fn selects_expected_anchor_cuts() {
        let table = CutTable::parse_csv(TABLE).expect("cut table");
        assert_eq!(table.select(100_000_000.0, 0.0, 0.0), Ok(6));
        assert_eq!(table.select(10_000_000.0, 0.0, 0.0), Ok(11));
        assert_eq!(table.select(100_000.0, 0.0, 0.0), Ok(0));
    }

    #[test]
    fn rejects_table_without_zero_cut() {
        assert_eq!(
            CutTable::parse_csv("k,t_first_ms,t_second_ms,t_total_ms,d_bytes\n1,0,0,1,2\n"),
            Err(CutError::MissingCutZero)
        );
    }

    #[test]
    fn rejects_malformed_tables() {
        assert_eq!(CutTable::parse_csv(""), Err(CutError::Empty));
        assert_eq!(
            CutTable::parse_csv("k,t_total_ms,d_bytes\n0,1,2\n"),
            Err(CutError::Header)
        );
        assert_eq!(
            CutTable::parse_csv("k,t_first_ms,t_second_ms,t_total_ms,d_bytes\n0,0,NaN,1,2\n"),
            Err(CutError::Row {
                line: 2,
                reason: "time must be finite and non-negative"
            })
        );
        assert_eq!(
            CutTable::parse_csv(
                "k,t_first_ms,t_second_ms,t_total_ms,d_bytes\n1,0,0,1,2\n1,0,0,1,2\n"
            ),
            Err(CutError::DuplicateCut(1))
        );
        assert_eq!(
            CutTable::parse_csv("k,t_first_ms,t_second_ms,t_total_ms,d_bytes\n0,0,0,1,0\n"),
            Err(CutError::Row {
                line: 2,
                reason: "d_bytes must be positive"
            })
        );
    }
}
