//! Rate model: scale + noise composition.
//!
//! ```text
//! rate(t) = max(1, base_rate × scale(t) × (1 + noise(t)))
//! ```
//!
//! The cumulative submission model uses closed-form integrals for scale
//! functions and per-tick noise application.

use std::f64::consts::PI;
use std::str::FromStr;

use rand::Rng;

/// A scale function that controls the overall rate trend over time.
#[derive(Debug, Clone)]
pub enum ScaleFunction {
    /// Flat rate: `s(t) = 1`
    Constant,
    /// Linear ramp from 1× to P×: `s(t) = 1 + (P-1) × t/d`
    Linear { peak: f64 },
    /// Exponential growth from 1× to P×: `s(t) = P^(t/d)`
    Exp { peak: f64 },
}

impl FromStr for ScaleFunction {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s == "constant" {
            return Ok(ScaleFunction::Constant);
        }
        if let Some(peak_str) = s.strip_prefix("linear:") {
            let peak: f64 = peak_str
                .parse()
                .map_err(|_| format!("invalid peak for linear: {peak_str}"))?;
            if peak < 1.0 {
                return Err("linear peak must be >= 1".into());
            }
            return Ok(ScaleFunction::Linear { peak });
        }
        if let Some(peak_str) = s.strip_prefix("exp:") {
            let peak: f64 = peak_str
                .parse()
                .map_err(|_| format!("invalid peak for exp: {peak_str}"))?;
            if peak <= 1.0 {
                return Err("exp peak must be > 1".into());
            }
            return Ok(ScaleFunction::Exp { peak });
        }
        Err(format!(
            "unknown scale function: {s} (expected: constant, linear:<peak>, exp:<peak>)"
        ))
    }
}

impl ScaleFunction {
    /// Evaluate scale(t) at time `t` seconds with total `duration` seconds.
    pub fn eval(&self, t: f64, duration: f64) -> f64 {
        match self {
            ScaleFunction::Constant => 1.0,
            ScaleFunction::Linear { peak } => 1.0 + (peak - 1.0) * t / duration,
            ScaleFunction::Exp { peak } => peak.powf(t / duration),
        }
    }
}

/// A noise function that adds variability on top of the scale curve.
#[derive(Debug, Clone)]
pub enum NoiseFunction {
    /// No variability.
    None,
    /// Smooth sine oscillation: `n(t) = A × sin(2π × t / P)`
    Sine { amplitude: f64, period_secs: f64 },
    /// Ramp-up-then-drop: `n(t) = A × (2 × (t%P)/P − 1)`
    Sawtooth { amplitude: f64, period_secs: f64 },
    /// Sharp burst: `n(t) = M` for 2s every P seconds, else 0
    Spike { multiplier: f64, period_secs: f64 },
    /// Uniform random jitter: `n(t) = A × rand(-1, 1)`
    Random { amplitude: f64 },
}

impl FromStr for NoiseFunction {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s == "none" {
            return Ok(NoiseFunction::None);
        }

        let parts: Vec<&str> = s.splitn(2, ':').collect();
        let name = parts[0];
        let args = parts.get(1).unwrap_or(&"");

        match name {
            "sine" => {
                let (amp, period) = parse_amp_period(args)?;
                Ok(NoiseFunction::Sine {
                    amplitude: amp,
                    period_secs: period,
                })
            }
            "sawtooth" => {
                let (amp, period) = parse_amp_period(args)?;
                Ok(NoiseFunction::Sawtooth {
                    amplitude: amp,
                    period_secs: period,
                })
            }
            "spike" => {
                let (mult, period) = parse_amp_period(args)?;
                Ok(NoiseFunction::Spike {
                    multiplier: mult,
                    period_secs: period,
                })
            }
            "random" => {
                let amp: f64 = args
                    .parse()
                    .map_err(|_| format!("invalid amplitude for random: {args}"))?;
                Ok(NoiseFunction::Random { amplitude: amp })
            }
            _ => Err(format!(
                "unknown noise function: {name} (expected: none, sine, sawtooth, spike, random)"
            )),
        }
    }
}

impl NoiseFunction {
    /// Evaluate noise(t) at time `t` seconds.
    pub fn eval(&self, t: f64) -> f64 {
        match self {
            NoiseFunction::None => 0.0,
            NoiseFunction::Sine {
                amplitude,
                period_secs,
            } => amplitude * (2.0 * PI * t / period_secs).sin(),
            NoiseFunction::Sawtooth {
                amplitude,
                period_secs,
            } => {
                let phase = (t % period_secs) / period_secs;
                amplitude * (2.0 * phase - 1.0)
            }
            NoiseFunction::Spike {
                multiplier,
                period_secs,
            } => {
                let phase = t % period_secs;
                if phase < 2.0 {
                    *multiplier
                } else {
                    0.0
                }
            }
            NoiseFunction::Random { amplitude } => {
                let mut rng = rand::rng();
                amplitude * rng.random_range(-1.0..=1.0)
            }
        }
    }
}

/// Parse "amplitude:period" where period can have a suffix like "30s" or "1m".
fn parse_amp_period(s: &str) -> Result<(f64, f64), String> {
    let parts: Vec<&str> = s.splitn(2, ':').collect();
    if parts.len() != 2 {
        return Err(format!("expected <amplitude>:<period>, got: {s}"));
    }
    let amp: f64 = parts[0]
        .parse()
        .map_err(|_| format!("invalid amplitude: {}", parts[0]))?;
    let period = parse_duration_secs(parts[1])?;
    Ok((amp, period))
}

/// Parse a duration string like "30s", "1m", "5m", "120" (seconds).
pub fn parse_duration_secs(s: &str) -> Result<f64, String> {
    if let Some(mins) = s.strip_suffix('m') {
        let v: f64 = mins.parse().map_err(|_| format!("invalid duration: {s}"))?;
        Ok(v * 60.0)
    } else if let Some(secs) = s.strip_suffix('s') {
        secs.parse().map_err(|_| format!("invalid duration: {s}"))
    } else {
        // Default: assume seconds
        s.parse().map_err(|_| format!("invalid duration: {s}"))
    }
}

/// The composed rate model.
#[derive(Debug, Clone)]
pub struct RateModel {
    pub base_rate: f64,
    pub scale: ScaleFunction,
    pub noise: NoiseFunction,
    pub duration_secs: f64,
}

impl RateModel {
    /// Instantaneous rate at time `t` in DAGs/minute.
    pub fn rate_at(&self, t: f64) -> f64 {
        let scale = self.scale.eval(t, self.duration_secs);
        let noise = self.noise.eval(t);
        (self.base_rate * scale * (1.0 + noise)).max(1.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_scale_constant() {
        let s = ScaleFunction::Constant;
        assert!((s.eval(0.0, 60.0) - 1.0).abs() < 1e-10);
        assert!((s.eval(30.0, 60.0) - 1.0).abs() < 1e-10);
        assert!((s.eval(60.0, 60.0) - 1.0).abs() < 1e-10);
    }

    #[test]
    fn test_scale_linear() {
        let s = ScaleFunction::Linear { peak: 5.0 };
        assert!((s.eval(0.0, 60.0) - 1.0).abs() < 1e-10);
        assert!((s.eval(30.0, 60.0) - 3.0).abs() < 1e-10);
        assert!((s.eval(60.0, 60.0) - 5.0).abs() < 1e-10);
    }

    #[test]
    fn test_scale_exp() {
        let s = ScaleFunction::Exp { peak: 10.0 };
        assert!((s.eval(0.0, 60.0) - 1.0).abs() < 1e-10);
        assert!((s.eval(60.0, 60.0) - 10.0).abs() < 1e-10);
    }

    #[test]
    fn test_parse_scale_function() {
        assert!(matches!(
            "constant".parse::<ScaleFunction>().unwrap(),
            ScaleFunction::Constant
        ));
        assert!(matches!(
            "linear:5".parse::<ScaleFunction>().unwrap(),
            ScaleFunction::Linear { peak } if (peak - 5.0).abs() < 1e-10
        ));
        assert!(matches!(
            "exp:10".parse::<ScaleFunction>().unwrap(),
            ScaleFunction::Exp { peak } if (peak - 10.0).abs() < 1e-10
        ));
    }

    #[test]
    fn test_parse_noise_function() {
        assert!(matches!(
            "none".parse::<NoiseFunction>().unwrap(),
            NoiseFunction::None
        ));
        let noise: NoiseFunction = "sine:0.3:30s".parse().unwrap();
        assert!(
            matches!(noise, NoiseFunction::Sine { amplitude, period_secs }
            if (amplitude - 0.3).abs() < 1e-10 && (period_secs - 30.0).abs() < 1e-10)
        );
        let noise: NoiseFunction = "random:0.2".parse().unwrap();
        assert!(
            matches!(noise, NoiseFunction::Random { amplitude } if (amplitude - 0.2).abs() < 1e-10)
        );
    }

    #[test]
    fn test_parse_duration() {
        assert!((parse_duration_secs("30s").unwrap() - 30.0).abs() < 1e-10);
        assert!((parse_duration_secs("5m").unwrap() - 300.0).abs() < 1e-10);
        assert!((parse_duration_secs("120").unwrap() - 120.0).abs() < 1e-10);
    }

    #[test]
    fn test_rate_at_constant() {
        let model = RateModel {
            base_rate: 60.0, // 60 DAGs/min
            scale: ScaleFunction::Constant,
            noise: NoiseFunction::None,
            duration_secs: 60.0,
        };
        assert!((model.rate_at(0.0) - 60.0).abs() < 1e-10);
        assert!((model.rate_at(30.0) - 60.0).abs() < 1e-10);
        assert!((model.rate_at(60.0) - 60.0).abs() < 1e-10);
    }

    #[test]
    fn test_rate_at_linear() {
        let model = RateModel {
            base_rate: 60.0,
            scale: ScaleFunction::Linear { peak: 5.0 },
            noise: NoiseFunction::None,
            duration_secs: 60.0,
        };
        // At t=0: 60 × 1.0 = 60
        assert!((model.rate_at(0.0) - 60.0).abs() < 1e-10);
        // At t=30: 60 × 3.0 = 180
        assert!((model.rate_at(30.0) - 180.0).abs() < 1e-10);
        // At t=60: 60 × 5.0 = 300
        assert!((model.rate_at(60.0) - 300.0).abs() < 1e-10);
    }

    #[test]
    fn test_rate_at_with_noise() {
        let model = RateModel {
            base_rate: 60.0,
            scale: ScaleFunction::Constant,
            noise: NoiseFunction::Sine {
                amplitude: 0.5,
                period_secs: 60.0,
            },
            duration_secs: 60.0,
        };
        // At t=0: sine(0) = 0, rate = 60
        assert!((model.rate_at(0.0) - 60.0).abs() < 1e-10);
        // At t=15: sine(π/2) = 1, noise = 0.5, rate = 60 × 1.5 = 90
        assert!((model.rate_at(15.0) - 90.0).abs() < 1e-10);
        // At t=45: sine(3π/2) = -1, noise = -0.5, rate = 60 × 0.5 = 30
        assert!((model.rate_at(45.0) - 30.0).abs() < 1e-10);
    }

    #[test]
    fn test_rate_at_clamps_to_one() {
        let model = RateModel {
            base_rate: 1.0,
            scale: ScaleFunction::Constant,
            noise: NoiseFunction::None,
            duration_secs: 60.0,
        };
        assert!(model.rate_at(0.0) >= 1.0);
    }
}
