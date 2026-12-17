//! Shared colors. One place to change them for a terminal theme.

use ratatui::style::Color;

/// Secondary text: labels, hints, empty bars. `Color::DarkGray` (ANSI 8) is about 2:1 on many dark
/// themes; 256-color grey 245 stays readable on both dark and light backgrounds.
pub const DIM: Color = Color::Indexed(245);

/// Accent colors for things that are named, not measured (label keys, types, classes).
const PALETTE: [Color; 8] = [
    Color::Rgb(137, 180, 250),
    Color::Rgb(166, 227, 161),
    Color::Rgb(249, 226, 175),
    Color::Rgb(245, 194, 231),
    Color::Rgb(148, 226, 213),
    Color::Rgb(250, 179, 135),
    Color::Rgb(203, 166, 247),
    Color::Rgb(243, 139, 168),
];

/// Same text, same color, across runs.
pub fn hashed(s: &str) -> Color {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut h = DefaultHasher::new();
    s.hash(&mut h);
    PALETTE[(h.finish() % PALETTE.len() as u64) as usize]
}

/// Color for a plain table cell that carries none of its own: empty values dim, addresses cyan,
/// ports magenta, categorical columns (TYPE, KIND, CLASS...) hashed. `Reset` when nothing fits.
pub fn auto(title: &str, text: &str) -> Color {
    let t = text.trim();
    if matches!(
        t,
        "" | "-" | "<none>" | "<unset>" | "<pending>" | "<unknown>" | "None"
    ) {
        return DIM;
    }
    if t.contains("/TCP") || t.contains("/UDP") || t.contains("/SCTP") {
        return Color::Magenta;
    }
    let addr = |c: char| c.is_ascii_digit() || matches!(c, '.' | ',' | ':' | '/' | ' ');
    if t.contains('.') && t.starts_with(|c: char| c.is_ascii_digit()) && t.chars().all(addr) {
        return Color::Cyan;
    }
    const CATEGORICAL: [&str; 8] = [
        "TYPE",
        "KIND",
        "CLASS",
        "STRATEGY",
        "PROVISIONER",
        "POLICY",
        "ACCESS",
        "MODE",
    ];
    if CATEGORICAL.iter().any(|c| title.contains(c)) {
        return hashed(t);
    }
    Color::Reset
}

/// Fresh objects (seconds, minutes, hours) stand out; old ones recede.
pub fn age(text: &str) -> Color {
    match text.chars().last() {
        Some('s' | 'm' | 'h') => Color::Cyan,
        _ => Color::Reset,
    }
}
