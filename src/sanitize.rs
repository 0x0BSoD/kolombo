//! Text that came from outside (container logs, event messages, API errors) can carry terminal
//! escape sequences. Drawing them as-is would let a pod retitle the window or garble the screen.

/// Removes escape sequences and control characters; a tab becomes four spaces.
pub fn clean(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\x1b' => match chars.next() {
                // CSI: ESC [ parameters, then one final byte 0x40-0x7e
                Some('[') => {
                    for n in chars.by_ref() {
                        if ('\x40'..='\x7e').contains(&n) {
                            break;
                        }
                    }
                }
                // OSC (title, hyperlink...): ESC ] ... ended by BEL or ESC \
                Some(']') => {
                    while let Some(n) = chars.next() {
                        if n == '\x07' {
                            break;
                        }
                        if n == '\x1b' {
                            chars.next_if_eq(&'\\');
                            break;
                        }
                    }
                }
                // two-byte sequences such as ESC c or ESC 7
                _ => {}
            },
            '\t' => out.push_str("    "),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::clean;

    #[test]
    fn strips_colors_tabs_and_controls() {
        assert_eq!(clean("\x1b[31mred\x1b[0m\tx\r"), "red    x");
        assert_eq!(clean("a\x07b\u{9b}c"), "abc");
    }

    #[test]
    fn strips_osc_titles_and_keeps_the_text_after_them() {
        assert_eq!(clean("\x1b]0;pwned\x07after"), "after");
        assert_eq!(clean("\x1b]8;;http://x\x1b\\link\x1b]8;;\x1b\\"), "link");
        assert_eq!(clean("\x1b[?25l\x1b[2Jtext\x1bc"), "text");
    }

    #[test]
    fn a_truncated_sequence_does_not_panic() {
        assert_eq!(clean("ok\x1b"), "ok");
        assert_eq!(clean("ok\x1b[31"), "ok");
        assert_eq!(clean("ok\x1b]0;title"), "ok");
    }
}
