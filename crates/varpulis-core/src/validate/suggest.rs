//! "Did you mean?" suggestions using Levenshtein distance.

/// Compute the Levenshtein edit distance between two strings, in characters.
pub fn levenshtein(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    let mut curr = vec![0usize; b.len() + 1];

    for (i, a_ch) in a.chars().enumerate() {
        curr[0] = i + 1;
        for (j, b_ch) in b.iter().enumerate() {
            let cost = usize::from(a_ch != *b_ch);
            curr[j + 1] = (prev[j] + cost).min(prev[j + 1] + 1).min(curr[j] + 1);
        }
        std::mem::swap(&mut prev, &mut curr);
    }

    prev[b.len()]
}

/// Find the closest match in `candidates` for `name`, the first by name
/// among the closest. Returns `None` if none is near: a name is near when at
/// most two of its letters change, and fewer than half of them.
pub fn suggest(name: &str, candidates: &[&str]) -> Option<String> {
    let lower = name.to_lowercase();
    let length = name.chars().count();
    candidates
        .iter()
        .map(|candidate| (levenshtein(&lower, &candidate.to_lowercase()), *candidate))
        .filter(|(distance, _)| *distance <= 2 && 2 * distance < length)
        .min()
        .map(|(_, nearest)| nearest.to_string())
}

/// The function that does what `name` does in other languages.
pub fn usual_name(name: &str) -> Option<&'static str> {
    Some(match name {
        "mean" | "average" => "avg",
        "size" | "length" => "len",
        "str" | "string" => "to_string",
        "int" => "to_int",
        "float" => "to_float",
        "to_lower" => "lower",
        "to_upper" => "upper",
        "power" => "pow",
        "ifnull" => "coalesce",
        _ => return None,
    })
}

/// Build a "did you mean 'X'?" suffix string, or empty if no suggestion.
pub fn did_you_mean(name: &str, candidates: &[&str]) -> String {
    match suggest(name, candidates) {
        Some(s) => format!("; did you mean '{s}'?"),
        None => String::new(),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn test_levenshtein_identical() {
        assert_eq!(levenshtein("hello", "hello"), 0);
    }

    #[test]
    fn test_levenshtein_one_off() {
        assert_eq!(levenshtein("level", "lvl"), 2);
    }

    /// A letter is one, however many bytes it takes.
    #[test]
    fn a_distance_counts_characters() {
        for (a, b, distance) in [
            ("e", "é", 1),
            ("é", "e", 1),
            ("", "été", 3),
            ("été", "", 3),
            ("durée", "duree", 1),
            ("durée", "dure", 1),
            ("温度", "湿度", 1),
        ] {
            assert_eq!(levenshtein(a, b), distance, "{a} {b}");
        }
        assert_eq!(suggest("duree", &["durée"]).as_deref(), Some("durée"));
        assert_eq!(
            suggest("durée", &["débit", "durées"]).as_deref(),
            Some("durées")
        );
        // Three letters of three change.
        assert_eq!(suggest("foo", &["é"]), None);
    }

    #[test]
    fn test_suggest_finds_close_match() {
        let candidates = &["level", "message", "data"];
        assert_eq!(suggest("lvl", candidates), None); // distance 2 but len/2 = 1
        assert_eq!(suggest("leve", candidates), Some("level".to_string()));
        assert_eq!(suggest("mesage", candidates), Some("message".to_string()));
    }

    #[test]
    fn test_suggest_no_match() {
        let candidates = &["level", "message", "data"];
        assert_eq!(suggest("zzzzz", candidates), None);
    }

    /// Two letters at most, and fewer than half of the word.
    #[test]
    fn a_suggestion_is_near() {
        let functions = &[
            "avg", "floor", "len", "lower", "range", "round", "sin", "tan",
        ];
        for (name, near) in [
            ("rnd", None),
            ("rond", Some("round")),
            ("ronud", Some("round")),
            ("flor", Some("floor")),
            ("flwer", Some("floor")),
            ("tn", None),
            ("tam", Some("tan")),
            ("LEN", Some("len")),
            ("rate", None),
            ("random", None),
        ] {
            assert_eq!(suggest(name, functions).as_deref(), near, "{name}");
        }
        // Two as near: the first by name, in whatever order they come.
        assert_eq!(suggest("cat", &["cut", "cap"]).as_deref(), Some("cap"));
        assert_eq!(suggest("cat", &["cap", "cut"]).as_deref(), Some("cap"));
    }

    /// Each names a function the engine has, and is not one itself.
    #[test]
    fn a_usual_name_leads_to_a_function() {
        use super::super::builtins::is_known_function;
        for name in [
            "mean", "average", "size", "length", "str", "string", "int", "float", "to_lower",
            "to_upper", "power", "ifnull",
        ] {
            assert!(!is_known_function(name), "{name}");
            let function = usual_name(name).unwrap();
            assert!(is_known_function(function), "{name}: {function}");
        }
    }

    #[test]
    fn test_did_you_mean_formatting() {
        let candidates = &["count", "sum", "avg"];
        let s = did_you_mean("cont", candidates);
        assert!(s.contains("count"));
    }
}
