//! `/-l app=web,tier!=db`: a search by label selector, written as for `kubectl get -l`.

use kube::core::{Expression, Selector};

/// True when the search text is a selector, however far it has been typed.
pub fn is_selector(query: &str) -> bool {
    query == "-l" || query.starts_with("-l ")
}

/// None when the query is not (yet) a valid selector.
pub fn parse(query: &str) -> Option<Selector> {
    let body = query.strip_prefix("-l")?.trim();
    let mut terms = Vec::new();
    let (mut depth, mut start) = (0, 0);
    for (i, c) in body.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                terms.push(&body[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    terms.push(&body[start..]);
    terms.into_iter().map(|t| term(t.trim())).collect()
}

fn term(text: &str) -> Option<Expression> {
    if let Some((key, value)) = text.split_once("!=") {
        return Some(Expression::NotEqual(key_of(key)?, value_of(value)?));
    }
    if let Some((key, value)) = text.split_once('=') {
        let value = value.strip_prefix('=').unwrap_or(value);
        return Some(Expression::Equal(key_of(key)?, value_of(value)?));
    }
    if let Some(key) = text.strip_prefix('!') {
        return Some(Expression::DoesNotExist(key_of(key)?));
    }
    let Some((key, rest)) = text.split_once(char::is_whitespace) else {
        return Some(Expression::Exists(key_of(text)?));
    };
    let (operator, set) = rest.trim().split_once('(')?;
    let values = set
        .strip_suffix(')')?
        .split(',')
        .map(value_of)
        .collect::<Option<_>>()?;
    match operator.trim() {
        "in" => Some(Expression::In(key_of(key)?, values)),
        "notin" => Some(Expression::NotIn(key_of(key)?, values)),
        _ => None,
    }
}

fn name(text: &str, extra: &str) -> Option<String> {
    let text = text.trim();
    text.chars()
        .all(|c| c.is_ascii_alphanumeric() || "._-".contains(c) || extra.contains(c))
        .then(|| text.to_string())
}

fn key_of(text: &str) -> Option<String> {
    name(text, "/").filter(|k| !k.is_empty())
}

/// A label value may be empty.
fn value_of(text: &str) -> Option<String> {
    name(text, "")
}

#[cfg(test)]
mod tests {
    use super::*;
    use kube::core::SelectorExt;
    use std::collections::BTreeMap;

    #[test]
    fn selectors_match_like_kubectl() {
        let labels = BTreeMap::from([
            ("app.kubernetes.io/name".to_string(), "web".to_string()),
            ("tier".to_string(), "front".to_string()),
        ]);
        let matches = |q: &str| parse(q).unwrap().matches(&labels);
        for yes in [
            "-l app.kubernetes.io/name=web",
            "-l tier==front,app.kubernetes.io/name",
            "-l tier in (back, front)",
            "-l tier!=db,env!=prod",
            "-l env notin (a,b),!env",
        ] {
            assert!(matches(yes), "{yes}");
        }
        for no in [
            "-l tier=back",
            "-l env",
            "-l !tier",
            "-l tier notin (front)",
        ] {
            assert!(!matches(no), "{no}");
        }
    }

    #[test]
    fn half_typed_selectors_are_invalid() {
        for bad in [
            "-l",
            "-l ",
            "-l app=web,",
            "-l !",
            "-l =x",
            "-l a in (b",
            "-l a b",
            "-l a=b c",
        ] {
            assert!(parse(bad).is_none(), "{bad}");
        }
        assert!(is_selector("-l") && !is_selector("-light") && !is_selector("web"));
    }
}
