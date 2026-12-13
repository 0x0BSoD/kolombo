//! Shared colors. One place to change them for a terminal theme.

use ratatui::style::Color;

/// Secondary text: labels, hints, empty bars. `Color::DarkGray` (ANSI 8) is about 2:1 on many dark
/// themes; 256-color grey 245 stays readable on both dark and light backgrounds.
pub const DIM: Color = Color::Indexed(245);
