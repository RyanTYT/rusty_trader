//! Terminal equity chart for a finished replay.
//!
//! Rendering is behind the `chart` feature so the default backtest build stays
//! free of the plotting dependency.

use textplots::{Chart, Plot, Shape};

use crate::backtester::helpers::results::EquityCurve;

/// Renders `curve` as a terminal line chart.
///
/// The y axis is logarithmic when the equity range spans more than a factor of
/// two, so compounding and drawdowns stay readable over long windows.
pub fn render(label: &str, curve: &EquityCurve) -> String {
    render_values(label, curve.snapshots.iter().map(|s| s.equity))
}

/// Renders a series of equity values as a terminal line chart.
pub fn render_values(label: &str, values: impl Iterator<Item = f64>) -> String {
    let points: Vec<(f32, f32)> = values
        .enumerate()
        .map(|(i, equity)| (i as f32, equity as f32))
        .collect();
    if points.len() < 2 {
        return format!("{label}: not enough equity points to chart");
    }
    let min = points.iter().map(|p| p.1).fold(f32::INFINITY, f32::min);
    let max = points.iter().map(|p| p.1).fold(f32::NEG_INFINITY, f32::max);
    let log_scale = min > 0.0 && max / min > 2.0;
    let plotted: Vec<(f32, f32)> = if log_scale {
        points.iter().map(|(x, y)| (*x, y.ln())).collect()
    } else {
        points
    };
    let y0 = plotted.iter().map(|p| p.1).fold(f32::INFINITY, f32::min);
    let y1 = plotted
        .iter()
        .map(|p| p.1)
        .fold(f32::NEG_INFINITY, f32::max);
    let x1 = plotted.last().map(|p| p.0).unwrap_or(1.0);
    let axis = if log_scale { "equity (ln)" } else { "equity" };
    let mut out = format!("{label} — {axis}\n");
    out.push_str(&format!(
        "{}",
        Chart::new_with_y_range(120, 30, 0.0, x1, y0, y1).lineplot(&Shape::Lines(&plotted))
    ));
    out
}
