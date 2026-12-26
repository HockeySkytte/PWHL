use std::collections::HashMap;
use std::sync::OnceLock;

use regex::Regex;
use unicode_normalization::UnicodeNormalization;

/// Compact interned string handle (`Sym(0)` is always the empty string `""`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct Sym(pub u32);

impl Sym {
    pub const EMPTY: Sym = Sym(0);

    #[inline]
    pub fn is_empty(self) -> bool {
        self.0 == 0
    }
}

/// Contiguous string pool storing each distinct string exactly once.
#[derive(Debug, Clone)]
pub struct StringInterner {
    strings: Vec<Box<str>>,
    map: HashMap<Box<str>, Sym>,
}

impl Default for StringInterner {
    fn default() -> Self {
        Self::new()
    }
}

impl StringInterner {
    pub fn new() -> Self {
        let mut s = Self {
            strings: Vec::with_capacity(1024),
            map: HashMap::with_capacity(1024),
        };
        let empty: Box<str> = "".into();
        s.strings.push(empty.clone());
        s.map.insert(empty, Sym::EMPTY);
        s
    }

    #[inline]
    pub fn intern(&mut self, value: &str) -> Sym {
        if value.is_empty() {
            return Sym::EMPTY;
        }
        if let Some(&sym) = self.map.get(value) {
            return sym;
        }
        let sym = Sym(self.strings.len() as u32);
        let boxed: Box<str> = value.into();
        self.strings.push(boxed.clone());
        self.map.insert(boxed, sym);
        sym
    }

    #[inline]
    pub fn get(&self, value: &str) -> Option<Sym> {
        if value.is_empty() {
            return Some(Sym::EMPTY);
        }
        self.map.get(value).copied()
    }

    #[inline]
    pub fn resolve(&self, sym: Sym) -> &str {
        self.strings
            .get(sym.0 as usize)
            .map(|s| s.as_ref())
            .unwrap_or("")
    }

    pub fn len(&self) -> usize {
        self.strings.len()
    }

    pub fn is_empty(&self) -> bool {
        self.strings.len() <= 1
    }
}

/// Exact Rust port of Python `_norm_name(s)`:
/// Unicode NFD decomposition, strip non-spacing combining marks (Mn),
/// lowercase, replace `[^a-z0-9]+` with single ASCII space, trim.
pub fn norm_name(s: &str) -> String {
    if s.is_empty() {
        return String::new();
    }
    let mut out = String::with_capacity(s.len());
    let mut prev_space = true;
    for ch in s.nfd() {
        if is_combining_mark(ch) {
            continue;
        }
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_alphanumeric() {
            out.push(lower);
            prev_space = false;
        } else if !prev_space {
            out.push(' ');
            prev_space = true;
        }
    }
    if out.ends_with(' ') {
        out.pop();
    }
    out
}

/// Returns true for Unicode combining marks (cat `Mn` / combining diacritics).
#[inline]
fn is_combining_mark(ch: char) -> bool {
    let cp = ch as u32;
    matches!(
        cp,
        0x0300..=0x036F
            | 0x1AB0..=0x1AFF
            | 0x1DC0..=0x1DFF
            | 0x20D0..=0x20FF
            | 0xFE20..=0xFE2F
    ) || unicode_normalization::char::canonical_combining_class(ch) != 0
}

/// Extract 11-character YouTube video ID from a URL (matching `_extract_yt_id`).
pub fn extract_yt_id(url: &str) -> String {
    if url.is_empty() {
        return String::new();
    }
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"(?:v=|youtu\.be/|embed/)([A-Za-z0-9_-]{11})").expect("valid yt regex")
    });
    re.captures(url)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_string())
        .unwrap_or_default()
}

/// Parse `" - "`-delimited on-ice player list into trimmed non-empty strings.
pub fn split_on_ice_names(raw: &str) -> Vec<&str> {
    let s = raw.trim();
    if s.is_empty() {
        return Vec::new();
    }
    if s.contains(" - ") {
        s.split(" - ")
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .collect()
    } else if s.contains('|') {
        s.split('|')
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .collect()
    } else {
        vec![s]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_norm_name() {
        assert_eq!(norm_name("Montréal Victoire"), "montreal victoire");
        assert_eq!(norm_name("Ann-Renée Desbiens"), "ann renee desbiens");
        assert_eq!(norm_name("  Marie-Philip   Poulin "), "marie philip poulin");
    }

    #[test]
    fn test_extract_yt_id() {
        assert_eq!(
            extract_yt_id("https://www.youtube.com/watch?v=dQw4w9WgXcQ&t=42s"),
            "dQw4w9WgXcQ"
        );
        assert_eq!(
            extract_yt_id("https://youtu.be/dQw4w9WgXcQ"),
            "dQw4w9WgXcQ"
        );
        assert_eq!(extract_yt_id(""), "");
    }
}
