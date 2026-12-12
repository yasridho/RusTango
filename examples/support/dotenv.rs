use std::{collections::HashMap, fs};

pub fn read_dotenv(path: &str) -> Result<HashMap<String, String>, ()> {
    let source = fs::read_to_string(path).map_err(|_| ())?;
    let mut values = HashMap::new();
    for line in source.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, value) = line.split_once('=').ok_or(())?;
        let value = value.trim();
        let value = unquote(value);
        values.insert(key.trim().to_owned(), value.to_owned());
    }
    Ok(values)
}

fn unquote(value: &str) -> &str {
    ['"', '\'']
        .into_iter()
        .find_map(|quote| {
            value
                .strip_prefix(quote)
                .and_then(|value| value.strip_suffix(quote))
        })
        .unwrap_or(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quoted_secret_values_keep_dollar_and_hash_characters() {
        assert_eq!(unquote("'abc$def#ghi'"), "abc$def#ghi");
        assert_eq!(unquote("\"abc$def#ghi\""), "abc$def#ghi");
    }
}
