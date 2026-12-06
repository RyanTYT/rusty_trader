//! Pure fill-decision logic for the simulated broker. No I/O — unit-testable.
//!
//! Market orders: fill at bar close +/- slippage (bps), quantity signed by
//! direction (+ve buy / -ve sell). Limit orders: fill iff the bar's
//! [low, high] range crosses the limit price, at the limit price. Partial
//! fills are not yet modelled.

use ibapi::orders::{Action, Order};

use crate::database::models_crud::historical_data::historical_data::HistoricalDataFullKeys;

/// IBKR Pro commission model (US stocks), mirroring the rates cited on IBKR's
/// commissions-stocks page (commissions.html).
///
/// - **Fixed**: $0.005/share, $1.00 min/order, + regulatory fees (SEC, FINRA
///   TAF, FINRA CAT). Exchange/clearing/pass-through fees are included.
/// - **Tiered**: $0.0035/share, $0.35 min/order, + regulatory + clearing
///   (NSCC/DTC) + pass-through (NYSE, FINRA) fees.
///
/// Both plans apply a 1% of trade-value cap on the base commission (per
/// IBKR footnote 7 — binds for sub-dollar stocks).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommissionModel {
    /// $0.005/share (min $1.00) plus SEC/TAF/CAT; exchange and clearing are
    /// already included.
    Fixed,
    /// $0.0035/share (min $0.35) plus regulatory, clearing (NSCC/DTC) and
    /// pass-through fees.
    Tiered,
}

impl CommissionModel {
    /// Base per-share commission before minimums, caps and fees.
    pub fn per_share(&self) -> f64 {
        match self {
            Self::Fixed => 0.005,
            Self::Tiered => 0.0035,
        }
    }
    /// Minimum base commission per order.
    pub fn min_per_order(&self) -> f64 {
        match self {
            Self::Fixed => 1.00,
            Self::Tiered => 0.35,
        }
    }
    /// Parse from a string ("fixed" / "tiered"), case-insensitive.
    ///
    /// # Errors
    /// Returns an error naming the accepted values for anything else.
    pub fn from_str(s: &str) -> Result<Self, String> {
        match s.to_lowercase().as_str() {
            "fixed" => Ok(Self::Fixed),
            "tiered" => Ok(Self::Tiered),
            _ => Err(format!(
                "unknown commission model '{s}' (expected 'fixed' or 'tiered')"
            )),
        }
    }

    /// IBKR Pro commission for a single fill.
    ///
    /// `qty` is signed (+buy, −sell); `price` is the fill price. Returns the
    /// total commission in the contract's currency (e.g., USD for a US stock)
    /// — the caller converts to SGD via the FX rate when settling CASH:SGD.
    ///
    /// Rates are from IBKR's commissions-stocks page (FY2025; the SEC fee
    /// changes annually each Oct — adjust `SEC_FEE_RATE` when it does).
    pub fn get_commission(&self, qty: f64, price: f64) -> f64 {
        // Regulatory fees (both Fixed + Tiered).
        const SEC_FEE_RATE: f64 = 0.0000206; // $/USD of aggregate sales (sells only).
        const FINRA_TAF_PER_SHARE: f64 = 0.000195; // sells only.
        const FINRA_TAF_CAP: f64 = 9.79; // max per trade.
        const FINRA_CAT_PER_SHARE: f64 = 0.000003; // both buys + sells.
        // Tiered-only: clearing + pass-through.
        const NSCC_DTC_PER_SHARE: f64 = 0.00020; // clearing.
        const NYSE_PASS_THROUGH: f64 = 0.000175; // × commission.
        const FINRA_PASS_THROUGH: f64 = 0.00056; // × commission.
        const TRADE_VALUE_CAP: f64 = 0.01; // 1% of trade value (sub-dollar stocks).

        let trade_value = qty.abs() * price;
        // Base: max(per_share × |qty|, min_per_order), capped at 1% of trade value.
        let base = (qty.abs() * self.per_share())
            .max(self.min_per_order())
            .min(TRADE_VALUE_CAP * trade_value);

        // FINRA Consolidated Audit Trail fee — both buys + sells.
        let mut total = base + FINRA_CAT_PER_SHARE * qty.abs();

        // SEC fee + FINRA TAF — sells only.
        if qty < 0.0 {
            let sec_fee = SEC_FEE_RATE * trade_value;
            let finra_taf = (FINRA_TAF_PER_SHARE * qty.abs()).min(FINRA_TAF_CAP);
            total += sec_fee + finra_taf;
        }

        // Tiered-only: clearing + pass-through (Fixed includes these in the base).
        if matches!(self, CommissionModel::Tiered) {
            let nscc_dtc = NSCC_DTC_PER_SHARE * qty.abs();
            let nyse_pass = NYSE_PASS_THROUGH * base;
            let finra_pass = FINRA_PASS_THROUGH * base;
            total += nscc_dtc + nyse_pass + finra_pass;
        }

        total
    }
}

/// IBKR spot-currency (IDEALPRO) commission, in USD.
///
/// IBKR charges 0.20 basis points of trade value with a USD 2.00 minimum per
/// order for monthly FX volume up to USD 1 billion; every backtest run sits in
/// that tier. The schedule converts and charges the result to the account's
/// base currency, so the client converts with the same FX rate it filled at.
///
/// Source: <https://www.interactivebrokers.com/en/pricing/commissions-spot-currencies.php>
/// (Tier I: 0.20 basis point × trade value, USD 2.00 minimum per order).
pub fn forex_commission(notional_usd: f64) -> f64 {
    const FX_COMMISSION_BPS: f64 = 0.20; // 0.20 bp = 0.00002 of trade value.
    const FX_COMMISSION_MIN_USD: f64 = 2.00;
    (notional_usd * FX_COMMISSION_BPS / 10_000.0).max(FX_COMMISSION_MIN_USD)
}

// ── Order-driven fill models (the limit-order family) ───────────────────────
// A *resting* order has a FillModel that is evaluated against successive bars
// until it fills (Fill{price}) or is cancelled (EOD). Market + Midprice fill
// immediately; Limit rests until crossed; StopLimit triggers, then rests one
// more bar, then fills only when a later bar crosses its limit. Limit family
// fills at the exact limit price — NO slippage (commission is charged on top
// by the caller, but there is no spread/slippage modeled for limit fills).

// /// The OHLC fields a fill model needs from one bar.
// #[derive(Debug, Clone, Copy)]
// pub struct BarOhlc {
//     pub open: f64,
//     pub high: f64,
//     pub low: f64,
//     pub close: f64,
// }
//
// impl BarOhlc {
//     pub fn from_bar(bar: &HistoricalDataFullKeys) -> Option<Self> {
//         match bar {
//             HistoricalDataFullKeys::Stock(v) => Some(BarOhlc {
//                 open: v.open,
//                 high: v.high,
//                 low: v.low,
//                 close: v.close,
//             }),
//             HistoricalDataFullKeys::Options(v) => Some(BarOhlc {
//                 open: v.open,
//                 high: v.high,
//                 low: v.low,
//                 close: v.close,
//             }),
//             HistoricalDataFullKeys::DailyStock(v) => Some(BarOhlc {
//                 open: v.open,
//                 high: v.high,
//                 low: v.low,
//                 close: v.close,
//             }),
//             _ => None,
//         }
//     }
// }

/// Result of advancing a fill model one bar.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FillEval {
    /// The order fills now at `price`.
    Fill {
        /// Fill price chosen by the model.
        price: f64,
    },
    /// The order stays resting; evaluate again on the next bar.
    Rest,
}

/// The behavior contract for how a resting order fills.
pub trait FillModel: Send + Sync {
    /// Advance by one bar. `&mut self` lets StopLimit persist its trigger state.
    fn evaluate(&mut self, bar: &HistoricalDataFullKeys) -> FillEval;
    /// Whether this order fills immediately on placement (market/midprice) rather
    /// than resting until crossed (limit/stop). Used to fill market entries on the
    /// signal bar instead of deferring them to the next bar.
    fn is_immediate(&self) -> bool {
        false
    }
    /// Deep-copy this model into a new trait object (for cloning the order book).
    fn clone_box(&self) -> Box<dyn FillModel>;
}

impl Clone for Box<dyn FillModel> {
    fn clone(&self) -> Self {
        (**self).clone_box()
    }
}

/// Market order — fills immediately at the bar close ± `slippage_bps` (the
/// real cost of crossing the spread with a market order).
#[derive(Clone)]
pub struct MarketFillModel {
    /// Adverse price move in basis points applied to the close.
    pub slippage_bps: f64,
    /// Buy pays the close plus slippage; sell receives the close minus it.
    pub is_buy: bool,
}
impl FillModel for MarketFillModel {
    fn clone_box(&self) -> Box<dyn FillModel> {
        Box::new((*self).clone())
    }
    fn evaluate(&mut self, bar: &HistoricalDataFullKeys) -> FillEval {
        let dir = if self.is_buy { 1.0 } else { -1.0 };
        FillEval::Fill {
            price: bar.get_price() * (1.0 + dir * self.slippage_bps / 1e4),
        }
    }
    fn is_immediate(&self) -> bool {
        true
    }
}

/// Midprice order — fills immediately at (high + low) / 2.
#[derive(Clone)]
pub struct MidPriceFillModel;
impl FillModel for MidPriceFillModel {
    fn clone_box(&self) -> Box<dyn FillModel> {
        Box::new((*self).clone())
    }
    fn evaluate(&mut self, bar: &HistoricalDataFullKeys) -> FillEval {
        FillEval::Fill {
            price: (bar.get_high_price() + bar.get_low_price()) / 2.0,
        }
    }
    fn is_immediate(&self) -> bool {
        true
    }
}

/// Currency conversion — fills immediately at the rate the client resolved.
///
/// The replay has no FX bars (see [`evaluate`]), so the caller supplies the
/// rate from [`PriceSource::get_current_price`] and the model has nothing left
/// to decide. It exists so a conversion is an ordinary [`FillModel`] in the
/// client's book rather than a separate branch: same lifecycle, same
/// settlement, one difference — it never rests.
///
/// [`PriceSource::get_current_price`]: crate::broker::price_source::PriceSource::get_current_price
#[derive(Clone, Debug, PartialEq)]
pub struct ForexFillModel {
    /// Units of the quote currency per unit of the base currency.
    pub rate: f64,
}
impl ForexFillModel {
    /// Build a model that fills at `rate`.
    pub fn new(rate: f64) -> Self {
        Self { rate }
    }
    /// The conversion's fill price; a forex order never rests.
    pub fn fill(&self) -> f64 {
        self.rate
    }
}
impl FillModel for ForexFillModel {
    fn clone_box(&self) -> Box<dyn FillModel> {
        Box::new((*self).clone())
    }
    fn evaluate(&mut self, _bar: &HistoricalDataFullKeys) -> FillEval {
        FillEval::Fill { price: self.rate }
    }
    fn is_immediate(&self) -> bool {
        true
    }
}

/// Limit order — rests until the bar's range crosses the limit, then fills at
/// the limit price (no slippage).
#[derive(Clone)]
pub struct LimitFillModel {
    /// The resting limit price.
    pub limit: f64,
    /// Buy fills when the low touches the limit; sell when the high does.
    pub is_buy: bool,
}
impl FillModel for LimitFillModel {
    fn clone_box(&self) -> Box<dyn FillModel> {
        Box::new((*self).clone())
    }
    fn evaluate(&mut self, bar: &HistoricalDataFullKeys) -> FillEval {
        let crossed = if self.is_buy {
            bar.get_low_price() <= self.limit
        } else {
            bar.get_high_price() >= self.limit
        };
        if crossed {
            FillEval::Fill { price: self.limit }
        } else {
            FillEval::Rest
        }
    }
}

/// OptimisticLimitFillModel — on cross, fills at open if open is at better price
#[derive(Clone)]
pub struct OptimisticLimitFillModel {
    /// The resting limit price.
    pub limit: f64,
    /// Buy fills at the better of the open and the limit; sell likewise.
    pub is_buy: bool,
}
impl FillModel for OptimisticLimitFillModel {
    fn clone_box(&self) -> Box<dyn FillModel> {
        Box::new((*self).clone())
    }
    fn evaluate(&mut self, bar: &HistoricalDataFullKeys) -> FillEval {
        let crossed = if self.is_buy {
            bar.get_low_price() <= self.limit
        } else {
            bar.get_high_price() >= self.limit
        };
        if crossed {
            let price = if self.is_buy {
                if bar.get_open_price() <= self.limit {
                    bar.get_open_price()
                } else {
                    self.limit
                }
            } else {
                if bar.get_open_price() >= self.limit {
                    bar.get_open_price()
                } else {
                    self.limit
                }
            };
            FillEval::Fill { price }
        } else {
            FillEval::Rest
        }
    }
    fn is_immediate(&self) -> bool {
        false
    }
}

/// Engine-level LMT fill semantics, chosen ONCE at initialisation (first
/// `fill_model_for_order` reads the seam and caches it). Default = classic
/// at-limit cap (`LimitFillModel`). `LIMIT_FILL=optimistic` selects
/// [`OptimisticLimitFillModel`] for ALL LMT orders run-wide — the
/// tape-set pricing form (an open that gaps through the limit fills at
/// the open, py `thorough.py::_process_pending_limits` port). Strategies
/// are untouched: they always emit LMT as normal; only the fill model
/// that decides how the order is filled changes.
/// Engine-level LMT fill semantics, chosen ONCE at initialisation (first
/// `fill_model_for_order` reads the seam and caches it). Default = classic
/// at-limit cap (`LimitFillModel`). `LIMIT_FILL=optimistic` selects
/// [`OptimisticLimitFillModel`] for ALL LMT orders run-wide — the
/// tape-set pricing form (an open that gaps through the limit fills at
/// the open, py `thorough.py::_process_pending_limits` port). Strategies
/// are untouched: they always emit LMT as normal; only the fill model
/// that decides how the order is filled changes.
static LIMIT_FILL_OPTIMISTIC: std::sync::OnceLock<bool> = std::sync::OnceLock::new();

/// Whether LMT orders use the optimistic (gap-aware) fill model.
///
/// Read once from `LIMIT_FILL` (case-insensitive `optimistic`) and cached for
/// the process, so changing the environment mid-run has no effect.
pub(crate) fn optimistic_limits() -> bool {
    *LIMIT_FILL_OPTIMISTIC.get_or_init(|| {
        std::env::var("LIMIT_FILL")
            .map(|v| v.eq_ignore_ascii_case("optimistic"))
            .unwrap_or(false)
    })
}

/// Market stop — fills on breach at `stop ± pct_of_bar×(high−low)` (adverse),
/// the pre-existing orb_general model (used when STOP has no limit_price).
#[derive(Clone)]
pub struct StopMarketFillModel {
    /// Trigger level: buy stops trigger on the high, sell stops on the low.
    pub stop: f64,
    /// Adverse slippage as a fraction of the bar's range.
    pub pct_of_bar: f64,
    /// Buy stops are above the market; sell stops below it.
    pub is_buy: bool,
}
impl FillModel for StopMarketFillModel {
    fn clone_box(&self) -> Box<dyn FillModel> {
        Box::new((*self).clone())
    }
    fn evaluate(&mut self, bar: &HistoricalDataFullKeys) -> FillEval {
        // A close-buy (is_buy=true) exits a short: stop is ABOVE → breach on high.
        // A close-sell (is_buy=false) exits a long: stop is BELOW → breach on low.
        let breached = if self.is_buy {
            bar.get_high_price() >= self.stop
        } else {
            bar.get_low_price() <= self.stop
        };
        if breached {
            let range = bar.get_high_price() - bar.get_low_price();
            let slip = self.pct_of_bar * range;
            let price = if self.is_buy {
                self.stop + slip // buy back higher = worse
            } else {
                self.stop - slip // sell lower = worse
            };
            FillEval::Fill { price }
        } else {
            FillEval::Rest
        }
    }
}

/// Stop-limit — rests until the stop is breached; then (conservatively) rests
/// one MORE bar before it may fill at the limit, only when a later bar crosses
/// it. Fills at the exact limit price (no slippage); gap-through flows to EOD.
#[derive(Clone)]
pub struct StopLimitFillModel {
    /// Trigger level (strict breach: high > stop for buys, low < stop for
    /// sells).
    pub stop: f64,
    /// Price the order fills at once triggered and crossed.
    pub limit: f64,
    /// Direction of the order being filled.
    pub is_buy: bool,
    /// Whether the stop has already been breached.
    pub triggered: bool,
    /// Bars that must still pass after the trigger before a fill may occur.
    pub rest_bars: u8,
}
impl FillModel for StopLimitFillModel {
    fn clone_box(&self) -> Box<dyn FillModel> {
        Box::new((*self).clone())
    }
    fn evaluate(&mut self, bar: &HistoricalDataFullKeys) -> FillEval {
        if !self.triggered {
            let breached = if self.is_buy {
                bar.get_high_price() > self.stop
            } else {
                bar.get_low_price() < self.stop
            };
            if breached {
                self.triggered = true;
                self.rest_bars = 1; // mandatorily rest this + the next bar
            }
            return FillEval::Rest;
        }
        // Triggered: conservatively rest, then fill on a later crossing bar.
        if self.rest_bars > 0 {
            self.rest_bars -= 1;
            return FillEval::Rest;
        }
        let crossed = if self.is_buy {
            bar.get_low_price() <= self.limit
        } else {
            bar.get_high_price() >= self.limit
        };
        if crossed {
            FillEval::Fill { price: self.limit }
        } else {
            FillEval::Rest
        }
    }
}

/// Build a fill model from an emitted order's fields.
///
/// `order_type` is matched as `"LMT"` or `"STP"`. An `STP` with a positive
/// limit is a stop-limit; without one it is a market stop. Everything else
/// (market, `"MIDPRICE"`, `"MIDCLOSE"`, and an `LMT` without a positive limit)
/// fills as a market order at the bar close ± `slippage_bps`.
pub fn fill_model_for_order(order: &Order, slippage_bps: f64) -> Box<dyn FillModel> {
    let is_buy = matches!(order.action, Action::Buy);
    let order_type = match order.order_type.as_ref() {
        Some(v) => v,
        None => {
            panic!("order has no order_type");
        }
    };
    match order_type {
        ibapi::orders::OrderType::Limit => match order.limit_price.filter(|&p| p > 0.0) {
            Some(limit) => {
                // Semantics of plain LMT fills are an ENGINE-LEVEL setting,
                // chosen once at initialisation (LIMIT_FILL env; default =
                // touch = the classic at-limit cap). Strategies always emit
                // LMT as normal; the fill model decides how it fills.
                if optimistic_limits() {
                    Box::new(OptimisticLimitFillModel { limit, is_buy })
                } else {
                    Box::new(LimitFillModel { limit, is_buy })
                }
            }
            None => Box::new(MarketFillModel {
                slippage_bps,
                is_buy,
            }),
        },
        ibapi::orders::OrderType::Stop => {
            let stop = order.aux_price.unwrap_or(0.0);
            match order.limit_price.filter(|&p| p > 0.0) {
                // STP with a limit price = stop-limit (vp_touch).
                Some(limit) => Box::new(StopLimitFillModel {
                    stop,
                    limit,
                    is_buy,
                    triggered: false,
                    rest_bars: 0,
                }),
                // Plain STP = market stop (orb_general — preserved).
                None => Box::new(StopMarketFillModel {
                    stop,
                    pct_of_bar: 0.0,
                    is_buy,
                }),
            }
        }
        _ => Box::new(MarketFillModel {
            slippage_bps,
            is_buy,
        }),
    }
}

/// Advance `model` one bar, treating Forex bars as no-fill.
///
/// Forex bars carry bid/ask OHLC rather than a single OHLC, so the replay
/// lanes never fill FX orders through a [`FillModel`]; FX conversions are
/// settled separately by the caller.
pub fn evaluate(model: &mut dyn FillModel, bar: &HistoricalDataFullKeys) -> FillEval {
    if matches!(bar, HistoricalDataFullKeys::Forex(_)) {
        return FillEval::Rest;
    }
    model.evaluate(bar)
}
