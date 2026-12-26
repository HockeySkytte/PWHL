use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use anyhow::{Context, Result};
use serde::Deserialize;

/// A single rink zone polygon with precomputed AABB bounding box for fast rejection.
#[derive(Debug, Clone)]
struct ZonePolygon {
    id: &'static str,
    min_x: f64,
    max_x: f64,
    min_y: f64,
    max_y: f64,
    points: Vec<(f64, f64)>,
}

/// GeoJSON rink zone polygon classifier loaded from `static/zones.json` (58 polygons:
/// `O01`..`O26`, `N01`..`N06`, `D01`..`D26`), matching `export_utils.py` and `game_page_api.py`.
#[derive(Debug, Clone, Default)]
pub struct ZoneClassifier {
    polygons: Vec<ZonePolygon>,
}

#[derive(Debug, Deserialize)]
struct FeatureCollection {
    features: Vec<Feature>,
}

#[derive(Debug, Deserialize)]
struct Feature {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    properties: Option<FeatureProps>,
    geometry: Option<Geometry>,
}

#[derive(Debug, Deserialize)]
struct FeatureProps {
    #[serde(default)]
    id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Geometry {
    #[serde(default)]
    coordinates: Vec<Vec<Vec<f64>>>,
}

impl ZoneClassifier {
    /// Load rink zone polygons from a GeoJSON `FeatureCollection` file (e.g. `static/zones.json`).
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("Failed to read zones GeoJSON {}", path.display()))?;
        Self::from_json_str(&raw)
    }

    /// Parse a GeoJSON `FeatureCollection` string into a `ZoneClassifier`.
    pub fn from_json_str(raw: &str) -> Result<Self> {
        let fc: FeatureCollection =
            serde_json::from_str(raw).context("Failed to parse zones.json")?;
        let mut polygons = Vec::with_capacity(fc.features.len());

        for feat in fc.features {
            let raw_id = feat
                .properties
                .as_ref()
                .and_then(|p| p.id.as_deref())
                .or(feat.id.as_deref())
                .unwrap_or("")
                .trim();
            if raw_id.is_empty() {
                continue;
            }
            let Some(ring) = feat
                .geometry
                .as_ref()
                .and_then(|g| g.coordinates.first())
            else {
                continue;
            };

            let mut points = Vec::with_capacity(ring.len());
            let mut min_x = f64::INFINITY;
            let mut max_x = f64::NEG_INFINITY;
            let mut min_y = f64::INFINITY;
            let mut max_y = f64::NEG_INFINITY;

            for pt in ring {
                if pt.len() < 2 {
                    continue;
                }
                let x = pt[0];
                let y = pt[1];
                if !x.is_finite() || !y.is_finite() {
                    continue;
                }
                if x < min_x {
                    min_x = x;
                }
                if x > max_x {
                    max_x = x;
                }
                if y < min_y {
                    min_y = y;
                }
                if y > max_y {
                    max_y = y;
                }
                points.push((x, y));
            }
            if points.len() < 3 {
                continue;
            }

            polygons.push(ZonePolygon {
                id: intern_static_zone_id(raw_id),
                min_x,
                max_x,
                min_y,
                max_y,
                points,
            });
        }

        Ok(Self { polygons })
    }

    /// Lazily-loaded process-wide `ZoneClassifier` singleton from `static/zones.json`.
    pub fn global() -> &'static Self {
        static ZONES: OnceLock<ZoneClassifier> = OnceLock::new();
        ZONES.get_or_init(|| {
            for cand in candidate_zones_paths() {
                if cand.is_file() {
                    if let Ok(z) = Self::load(&cand) {
                        return z;
                    }
                }
            }
            tracing::warn!("zones.json not found on disk; ZoneClassifier will return None");
            Self::default()
        })
    }

    /// Number of loaded zone polygons (58 for standard `static/zones.json`).
    pub fn len(&self) -> usize {
        self.polygons.len()
    }

    pub fn is_empty(&self) -> bool {
        self.polygons.is_empty()
    }

    /// Classify normalized rink coordinates `(x in [-100, 100], y in [-42.5, 42.5])`
    /// into the first matching polygon's `BoxID` (`O01..O26`, `N01..N06`, `D01..D26`).
    #[inline]
    pub fn classify(&self, x: f64, y: f64) -> Option<&'static str> {
        if !x.is_finite() || !y.is_finite() {
            return None;
        }
        for poly in &self.polygons {
            if x < poly.min_x || x > poly.max_x || y < poly.min_y || y > poly.max_y {
                continue;
            }
            if point_in_poly(x, y, &poly.points) {
                return Some(poly.id);
            }
        }
        None
    }
}

/// Ray-casting point-in-polygon matching `export_utils.py::point_in_poly` exactly.
#[inline]
fn point_in_poly(px: f64, py: f64, poly: &[(f64, f64)]) -> bool {
    let n = poly.len();
    if n < 3 {
        return false;
    }
    let mut inside = false;
    let mut j = n - 1;
    for i in 0..n {
        let (xi, yi) = poly[i];
        let (xj, yj) = poly[j];
        let intersect = ((yi > py) != (yj > py))
            && (px < (xj - xi) * (py - yi) / (yj - yi + 1e-9) + xi);
        if intersect {
            inside = !inside;
        }
        j = i;
    }
    inside
}

/// Map the 58 canonical zone IDs directly to `&'static str` without leaking;
/// any unexpected custom ID is leaked once.
fn intern_static_zone_id(id: &str) -> &'static str {
    match id {
        "O01" => "O01",
        "O02" => "O02",
        "O03" => "O03",
        "O04" => "O04",
        "O05" => "O05",
        "O06" => "O06",
        "O07" => "O07",
        "O08" => "O08",
        "O09" => "O09",
        "O10" => "O10",
        "O11" => "O11",
        "O12" => "O12",
        "O13" => "O13",
        "O14" => "O14",
        "O15" => "O15",
        "O16" => "O16",
        "O17" => "O17",
        "O18" => "O18",
        "O19" => "O19",
        "O20" => "O20",
        "O21" => "O21",
        "O22" => "O22",
        "O23" => "O23",
        "O24" => "O24",
        "O25" => "O25",
        "O26" => "O26",
        "N01" => "N01",
        "N02" => "N02",
        "N03" => "N03",
        "N04" => "N04",
        "N05" => "N05",
        "N06" => "N06",
        "D01" => "D01",
        "D02" => "D02",
        "D03" => "D03",
        "D04" => "D04",
        "D05" => "D05",
        "D06" => "D06",
        "D07" => "D07",
        "D08" => "D08",
        "D09" => "D09",
        "D10" => "D10",
        "D11" => "D11",
        "D12" => "D12",
        "D13" => "D13",
        "D14" => "D14",
        "D15" => "D15",
        "D16" => "D16",
        "D17" => "D17",
        "D18" => "D18",
        "D19" => "D19",
        "D20" => "D20",
        "D21" => "D21",
        "D22" => "D22",
        "D23" => "D23",
        "D24" => "D24",
        "D25" => "D25",
        "D26" => "D26",
        other => Box::leak(other.to_string().into_boxed_str()),
    }
}

fn candidate_zones_paths() -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(p) = env::var("STATIC_DIR") {
        if !p.trim().is_empty() {
            out.push(PathBuf::from(p).join("zones.json"));
        }
    }
    if let Ok(root) = env::var("DATA_ROOT") {
        if !root.trim().is_empty() {
            out.push(PathBuf::from(root).join("static").join("zones.json"));
        }
    }
    out.push(PathBuf::from("static").join("zones.json"));
    out.push(PathBuf::from("..").join("static").join("zones.json"));
    if let Ok(exe) = env::current_exe() {
        for anc in exe.ancestors().skip(1).take(5) {
            out.push(anc.join("static").join("zones.json"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_load_real_zones_and_classify() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("static")
            .join("zones.json");
        let zc = ZoneClassifier::load(&path).expect("load static/zones.json");
        assert_eq!(zc.len(), 58);

        // Crease / front of net (O07: x in [83,89], y in [-4,4]..[-7,7])
        assert_eq!(zc.classify(86.0, 0.0), Some("O07"));
        // Behind the net (O02: x in [89,100], y in [-12.5, 12.5])
        assert_eq!(zc.classify(94.0, 0.0), Some("O02"));
        // Inner slot (O11: x in [73,83], y in [-7,7]..[-12,12])
        assert_eq!(zc.classify(78.0, 0.0), Some("O11"));
        // High slot (O15: triangle (73,0),(57,8),(57,-8))
        assert_eq!(zc.classify(62.0, 0.0), Some("O15"));
        // Neutral center (N02: x in [0,25], y in [-17.5, 17.5])
        assert_eq!(zc.classify(10.0, 0.0), Some("N02"));
        // Defensive crease mirror (D07)
        assert_eq!(zc.classify(-86.0, 0.0), Some("D07"));
        // Outside rink
        assert_eq!(zc.classify(150.0, 0.0), None);
        assert_eq!(zc.classify(f64::NAN, 0.0), None);
    }
}
