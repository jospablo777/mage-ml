//! Redaction: what the patterns match in the messages becomes a placeholder (`<EMAIL_1>`)
//! before the request leaves, and the answer gets the originals back. The same value is the
//! same placeholder within a request.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::settings::Pattern;

#[derive(Debug, Default)]
pub struct Redacted {
    /// Placeholder to original.
    pub originals: BTreeMap<String, String>,
    by_value: BTreeMap<String, String>,
    counts: BTreeMap<String, usize>,
}

fn luhn(text: &str) -> bool {
    let digits: Vec<u32> = text.chars().filter_map(|c| c.to_digit(10)).collect();
    if digits.len() < 13 {
        return false;
    }
    let sum: u32 = digits
        .iter()
        .rev()
        .enumerate()
        .map(|(i, d)| {
            if i % 2 == 1 {
                let doubled = d * 2;
                if doubled > 9 { doubled - 9 } else { doubled }
            } else {
                *d
            }
        })
        .sum();
    sum.is_multiple_of(10)
}

impl Redacted {
    fn placeholder(&mut self, kind: &str, value: &str) -> String {
        if let Some(found) = self.by_value.get(value) {
            return found.clone();
        }
        let count = self.counts.entry(kind.to_string()).or_default();
        *count += 1;
        let placeholder = format!("<{}_{}>", kind.to_uppercase(), count);
        self.by_value.insert(value.to_string(), placeholder.clone());
        self.originals
            .insert(placeholder.clone(), value.to_string());
        placeholder
    }

    fn text(&mut self, patterns: &[Pattern], text: &str) -> String {
        let mut out = text.to_string();
        for pattern in patterns {
            let mut replaced = String::with_capacity(out.len());
            let mut last = 0;
            for found in pattern.regex.find_iter(&out) {
                if pattern.luhn && !luhn(found.as_str()) {
                    continue;
                }
                replaced.push_str(&out[last..found.start()]);
                replaced.push_str(&self.placeholder(&pattern.name, found.as_str()));
                last = found.end();
            }
            replaced.push_str(&out[last..]);
            out = replaced;
        }
        out
    }

    /// Redacts each message's text in place: a string content, or the text parts of a
    /// list of parts.
    pub fn messages(&mut self, patterns: &[Pattern], messages: &mut Value) {
        if patterns.is_empty() {
            return;
        }
        for message in messages.as_array_mut().into_iter().flatten() {
            match message.get_mut("content") {
                Some(Value::String(text)) => *text = self.text(patterns, text),
                Some(Value::Array(parts)) => {
                    for part in parts {
                        if let Some(Value::String(text)) = part.get_mut("text") {
                            *text = self.text(patterns, text);
                        }
                    }
                }
                _ => {}
            }
        }
    }

    /// The originals back in a text the provider wrote.
    pub fn restore(&self, text: &str) -> String {
        let mut out = text.to_string();
        for (placeholder, original) in &self.originals {
            out = out.replace(placeholder, original);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::Settings;

    #[test]
    fn values_become_placeholders_and_come_back() {
        let settings = Settings::parse(&serde_json::json!({
            "routes": {"m": [{"provider": "openai", "model": "x"}]},
            "redact": ["email", "credit_card", {"name": "order", "pattern": "ORD-\\d+"}]
        }))
        .unwrap();
        let mut messages = serde_json::json!([
            {"role": "user", "content": "Mail ana@shop.io about ORD-17; card 4111 1111 1111 1111, \
                                         not 1234 5678 9012 3456. ana@shop.io again."},
            {"role": "user", "content": [{"type": "text", "text": "cc bob@x.org"}]}
        ]);
        let mut redacted = Redacted::default();
        redacted.messages(&settings.redact, &mut messages);
        let first = messages[0]["content"].as_str().unwrap();
        assert_eq!(
            first,
            "Mail <EMAIL_1> about <ORDER_1>; card <CREDIT_CARD_1>, not 1234 5678 9012 3456. \
             <EMAIL_1> again."
        );
        assert_eq!(messages[1]["content"][0]["text"], "cc <EMAIL_2>");
        assert_eq!(
            redacted.restore("Wrote to <EMAIL_1> and <EMAIL_2> on <ORDER_1>."),
            "Wrote to ana@shop.io and bob@x.org on ORD-17."
        );
    }
}
