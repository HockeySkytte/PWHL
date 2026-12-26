use std::collections::HashMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use anyhow::{Context, Result};
use serde::Deserialize;

/// Pure-Rust 35-feature no-intercept logistic regression xG model loaded from `models/xg_model.json`.
///
/// Exact inference formula matching `export_utils.py::xg_for`:
/// - Empty net against (`is_ena == true`) => `1.0`
/// - Otherwise `z = intercept + w(StrengthState) + w(ScoreState) + w(BoxID)`
///   and `p = 1.0 / (1.0 + (-z).exp())`.
#[derive(Debug, Clone)]
pub struct XgModel {
    intercept: f64,
    // Pre-indexed O(1) lookup tables for zero-allocation inference:
    // strength: 0=EV, 1=PP, 2=SH
    strength_w: [f64; 3],
    // score: 0="-2", 1="-1", 2="0", 3="1", 4="2"
    score_w: [f64; 5],
    // box: 0="N_or_D", 1..=26 = "O01".."O26"
    box_w: [f64; 27],
    // Fallback for any non-standard feature key if a retrained JSON adds new boxes
    extra: HashMap<String, f64>,
}

impl Default for XgModel {
    fn default() -> Self {
        Self::builtin_default()
    }
}

#[derive(Debug, Deserialize)]
struct XgModelFile {
    model: XgModelInner,
}

#[derive(Debug, Deserialize)]
struct XgModelInner {
    #[serde(default)]
    intercept: f64,
    #[serde(default)]
    coefficients: HashMap<String, f64>,
}

impl XgModel {
    /// Load logistic regression weights from a `models/xg_model.json` file.
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("Failed to read xG model file {}", path.display()))?;
        Self::from_json_str(&raw)
    }

    /// Parse `models/xg_model.json` JSON contents directly.
    pub fn from_json_str(raw: &str) -> Result<Self> {
        let parsed: XgModelFile =
            serde_json::from_str(raw).context("Failed to parse xg_model.json")?;
        Ok(Self::from_parts(
            parsed.model.intercept,
            parsed.model.coefficients,
        ))
    }

    fn from_parts(intercept: f64, coefficients: HashMap<String, f64>) -> Self {
        let mut strength_w = [0.0f64; 3];
        let mut score_w = [0.0f64; 5];
        let mut box_w = [0.0f64; 27];
        let mut extra = HashMap::new();

        for (k, v) in coefficients {
            match k.as_str() {
                "StrengthState_EV" => strength_w[0] = v,
                "StrengthState_PP" => strength_w[1] = v,
                "StrengthState_SH" => strength_w[2] = v,
                "ScoreState_-2" => score_w[0] = v,
                "ScoreState_-1" => score_w[1] = v,
                "ScoreState_0" => score_w[2] = v,
                "ScoreState_1" => score_w[3] = v,
                "ScoreState_2" => score_w[4] = v,
                "BoxID_N_or_D" => box_w[0] = v,
                other => {
                    if let Some(idx) = parse_o_box_index(other.strip_prefix("BoxID_").unwrap_or(""))
                    {
                        box_w[idx] = v;
                    } else {
                        extra.insert(k, v);
                    }
                }
            }
        }

        Self {
            intercept,
            strength_w,
            score_w,
            box_w,
            extra,
        }
    }

    /// Exact built-in coefficients matching the shipped `models/xg_model.json`
    /// (used as fallback if the JSON file is not present at runtime).
    pub fn builtin_default() -> Self {
        Self {
            intercept: 0.0,
            strength_w: [
                -1.8096098567717012, // EV
                -1.3291942688906324, // PP
                -1.243442705386825,  // SH
            ],
            score_w: [
                -0.9483056585979888, // -2
                -0.9589628224668465, // -1
                -1.030986849027948,  // 0
                -0.8468080437935069, // 1
                -0.5971834571628657, // 2
            ],
            box_w: [
                0.0016279694439035285, // N_or_D
                1.1248918300374637,    // O01
                1.1063267999201738,    // O02
                0.12707343176849287,   // O03
                -1.0973724473802764,   // O04
                -1.173489126542612,    // O05
                0.18988534774306562,   // O06
                1.5230958556240997,    // O07
                0.2683320766642373,    // O08
                -0.647751094329342,    // O09
                -0.935673115027433,    // O10
                0.8925692921149317,    // O11
                -1.4272386307485971,   // O12
                -0.4159060675671632,   // O13
                0.37719093195637277,   // O14
                0.68789633820588,      // O15
                0.5254022951141575,    // O16
                -0.3138334117933582,   // O17
                -1.3467754404740788,   // O18
                -0.5745946142798604,   // O19
                -0.194991115190559,    // O20
                0.04101642082897482,   // O21
                -0.37433660203390867,  // O22
                -1.3331485648736074,   // O23
                -0.3364658817322972,   // O24
                -0.28721787626410306,  // O25
                -0.7887614322337047,   // O26
            ],
            extra: HashMap::new(),
        }
    }

    /// Lazily-loaded process-wide xG model singleton (reads `models/xg_model.json` once,
    /// falling back to `builtin_default()`).
    pub fn global() -> &'static Self {
        static MODEL: OnceLock<XgModel> = OnceLock::new();
        MODEL.get_or_init(|| {
            for cand in candidate_xg_paths() {
                if cand.is_file() {
                    if let Ok(m) = Self::load(&cand) {
                        return m;
                    }
                }
            }
            Self::builtin_default()
        })
    }

    /// Predict goal probability for a shot attempt.
    ///
    /// - `strength`: raw strength token such as `"5v5"`, `"5v4"`, `"4v5"`, `"5v5 ENF"`, etc.
    /// - `score_diff`: shooter team goals minus opponent goals (clamped to `[-2, 2]`).
    /// - `box_id`: zone ID (`"O01"`..`"O26"` or any non-`"O*"` mapped to `"N_or_D"`).
    /// - `is_ena`: empty-net-against flag (forces `1.0`).
    #[inline]
    pub fn predict(&self, strength: &str, score_diff: i32, box_id: &str, is_ena: bool) -> f64 {
        if is_ena {
            return 1.0;
        }
        let s_idx = strength_state_index(strength);
        let sc_idx = (score_diff.clamp(-2, 2) + 2) as usize;

        let mut z = self.intercept + self.strength_w[s_idx] + self.score_w[sc_idx];

        let bx = box_id.trim();
        if bx.starts_with('O') {
            if let Some(bi) = parse_o_box_index(bx) {
                z += self.box_w[bi];
            } else if !self.extra.is_empty() {
                let key = format!("BoxID_{bx}");
                if let Some(&w) = self.extra.get(&key) {
                    z += w;
                }
            }
        } else {
            z += self.box_w[0];
        }

        1.0 / (1.0 + (-z).exp())
    }

    /// Predict xG and format to 4 decimal places matching `export_utils.py::xg_for`.
    #[inline]
    pub fn predict_formatted(
        &self,
        strength: &str,
        score_diff: i32,
        box_id: &str,
        is_ena: bool,
    ) -> String {
        format!("{:.4}", self.predict(strength, score_diff, box_id, is_ena))
    }
}

/// Map strength token (`"5v4"`, `"5v5"`, `"4v5"`, etc.) to index: 0=EV, 1=PP, 2=SH.
#[inline]
fn strength_state_index(s: &str) -> usize {
    let token = s.trim().split(' ').next().unwrap_or("");
    let Some((a_s, b_s)) = token.split_once(['v', 'V']) else {
        return 0; // EV
    };
    let (Ok(a), Ok(b)) = (a_s.parse::<i32>(), b_s.parse::<i32>()) else {
        return 0;
    };
    if a == b {
        0 // EV
    } else if a > b {
        1 // PP
    } else {
        2 // SH
    }
}

/// Parse `"O01"`..`"O26"` -> `Some(1..=26)`.
#[inline]
fn parse_o_box_index(bx: &str) -> Option<usize> {
    let rest = bx.strip_prefix('O')?;
    if rest.len() != 2 {
        return None;
    }
    let n: usize = rest.parse().ok()?;
    if (1..=26).contains(&n) {
        Some(n)
    } else {
        None
    }
}

fn candidate_xg_paths() -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(p) = env::var("XG_MODEL_PATH") {
        if !p.trim().is_empty() {
            out.push(PathBuf::from(p));
        }
    }
    if let Ok(root) = env::var("DATA_ROOT") {
        if !root.trim().is_empty() {
            out.push(PathBuf::from(root).join("models").join("xg_model.json"));
        }
    }
    out.push(PathBuf::from("models").join("xg_model.json"));
    out.push(PathBuf::from("..").join("models").join("xg_model.json"));
    if let Ok(exe) = env::current_exe() {
        for anc in exe.ancestors().skip(1).take(5) {
            out.push(anc.join("models").join("xg_model.json"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_load_real_xg_model_and_predictions() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("models")
            .join("xg_model.json");
        let loaded = XgModel::load(&path).expect("load models/xg_model.json");
        let builtin = XgModel::builtin_default();

        // ENA forces 1.0
        assert_eq!(loaded.predict("5v5", 0, "O07", true), 1.0);
        assert_eq!(loaded.predict_formatted("5v5", 0, "O07", true), "1.0000");

        // High slot 5v5 tied (score_diff=0, O07)
        let z_expected: f64 = -1.8096098567717012 - 1.030986849027948 + 1.5230958556240997;
        let p_expected = 1.0 / (1.0 + (-z_expected).exp());
        let p_loaded = loaded.predict("5v5", 0, "O07", false);
        let p_builtin = builtin.predict("5v5", 0, "O07", false);
        assert!((p_loaded - p_expected).abs() < 1e-12);
        assert!((p_builtin - p_expected).abs() < 1e-12);

        // PP + clamped score_diff (-5 -> -2) + O11
        let z_pp: f64 = -1.3291942688906324 - 0.9483056585979888 + 0.8925692921149317;
        let p_pp = 1.0 / (1.0 + (-z_pp).exp());
        assert!((loaded.predict("5v4", -5, "O11", false) - p_pp).abs() < 1e-12);

        // SH + clamped score_diff (+4 -> +2) + defensive zone -> N_or_D
        let z_sh: f64 = -1.243442705386825 - 0.5971834571628657 + 0.0016279694439035285;
        let p_sh = 1.0 / (1.0 + (-z_sh).exp());
        assert!((loaded.predict("4v5", 4, "D05", false) - p_sh).abs() < 1e-12);

        // Unparseable strength defaults to EV; empty box_id maps to N_or_D
        let z_ev_nd: f64 = -1.8096098567717012 - 1.030986849027948 + 0.0016279694439035285;
        let p_ev_nd = 1.0 / (1.0 + (-z_ev_nd).exp());
        assert!((loaded.predict("ENF", 0, "", false) - p_ev_nd).abs() < 1e-12);
    }
}
