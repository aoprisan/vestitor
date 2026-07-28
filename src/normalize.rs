//! URL canonicalization and title normalization — the inputs to both the event
//! id and the dedup comparison.

use std::collections::BTreeSet;
use url::Url;

/// Query parameters that never identify the document, only who sent you to it.
const TRACKING_PARAMS: &[&str] = &[
    "fbclid",
    "gclid",
    "dclid",
    "gbraid",
    "wbraid",
    "msclkid",
    "mc_cid",
    "mc_eid",
    "igshid",
    "ref",
    "ref_src",
    "referrer",
    "source",
    "cmpid",
    "cmp",
    "ncid",
    "partner",
    "sh",
    "__twitter_impression",
    "guccounter",
    "guce_referrer",
    "guce_referrer_sig",
    "smid",
    "s_kwcid",
    "ito",
    "at_medium",
    "at_campaign",
    "spm",
    "share_id",
    "taid",
    "cvid",
];

/// Prefixes covering the whole `utm_*` family and similar vendor namespaces.
const TRACKING_PREFIXES: &[&str] = &["utm_", "at_custom", "pd_rd_", "_hs", "hsa_", "vero_"];

fn is_tracking_param(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    TRACKING_PARAMS.contains(&k.as_str()) || TRACKING_PREFIXES.iter().any(|p| k.starts_with(p))
}

/// Canonicalize a URL for identity purposes.
///
/// Strips the fragment and tracking parameters, drops a leading `www.`, sorts
/// surviving query parameters, and removes a trailing slash. Returns the input
/// trimmed if it will not parse — an unparseable URL is still a usable opaque key.
pub fn canonicalize_url(raw: &str) -> String {
    let trimmed = raw.trim();
    let Ok(mut url) = Url::parse(trimmed) else {
        return trimmed.to_string();
    };

    url.set_fragment(None);

    let kept: Vec<(String, String)> = {
        let mut pairs: Vec<(String, String)> = url
            .query_pairs()
            .filter(|(k, _)| !is_tracking_param(k))
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        pairs.sort();
        pairs
    };
    if kept.is_empty() {
        url.set_query(None);
    } else {
        let mut serializer = form_urlencoded_sorted(&kept);
        // `Serializer` output is already percent-encoded; hand it over verbatim.
        url.set_query(Some(std::mem::take(&mut serializer).as_str()));
    }

    if let Some(host) = url.host_str() {
        let lowered = host.to_ascii_lowercase();
        let stripped = lowered.strip_prefix("www.").unwrap_or(&lowered).to_string();
        // set_host fails on URLs that cannot have one (mailto:, data:); leaving
        // the original host is the correct fallback.
        let _ = url.set_host(Some(&stripped));
    }

    let path = url.path().to_string();
    if path.len() > 1
        && let Some(trimmed_path) = path.strip_suffix('/')
    {
        url.set_path(trimmed_path);
    }

    url.to_string()
}

fn form_urlencoded_sorted(pairs: &[(String, String)]) -> String {
    let mut ser = url::form_urlencoded::Serializer::new(String::new());
    for (k, v) in pairs {
        ser.append_pair(k, v);
    }
    ser.finish()
}

/// Publisher suffixes are noise for comparison: the same wire story carries a
/// different one at every outlet.
const TITLE_SEPARATORS: [&str; 4] = [" | ", " - ", " — ", " – "];

/// Lowercase, strip a trailing publisher tag, and reduce to alphanumeric tokens.
pub fn normalize_title(title: &str) -> String {
    let mut base = title.trim();

    // Only strip a trailing segment when it looks like a publisher tag (short)
    // and enough headline survives to still be distinctive.
    for sep in TITLE_SEPARATORS {
        if let Some(idx) = base.rfind(sep) {
            let (head, tail) = base.split_at(idx);
            let tail = &tail[sep.len()..];
            if tail.split_whitespace().count() <= 4 && head.split_whitespace().count() >= 4 {
                base = head.trim();
                break;
            }
        }
    }

    let mut out = String::with_capacity(base.len());
    let mut last_was_space = true;
    for ch in base.chars() {
        if ch.is_alphanumeric() {
            for lower in ch.to_lowercase() {
                out.push(lower);
            }
            last_was_space = false;
        } else if !last_was_space {
            out.push(' ');
            last_was_space = true;
        }
    }
    out.trim_end().to_string()
}

/// Very common words carry no signal for headline matching and inflate Jaccard
/// overlap between unrelated stories.
const STOPWORDS: &[&str] = &[
    "a", "an", "and", "as", "at", "be", "by", "for", "from", "in", "is", "it", "of", "on", "or",
    "the", "to", "with", "after", "over", "its", "has", "will", "says", "amid",
];

pub fn title_tokens(normalized: &str) -> BTreeSet<String> {
    normalized
        .split_whitespace()
        .filter(|t| t.len() > 1 && !STOPWORDS.contains(t))
        .map(|t| t.to_string())
        .collect()
}

pub fn jaccard(a: &BTreeSet<String>, b: &BTreeSet<String>) -> f64 {
    if a.is_empty() || b.is_empty() {
        return 0.0;
    }
    let intersection = a.intersection(b).count() as f64;
    let union = a.union(b).count() as f64;
    intersection / union
}

/// Crude but dependency-free HTML-to-text for feed summaries, which are usually
/// a paragraph or two of escaped markup.
pub fn html_to_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut in_tag = false;
    for ch in input.chars() {
        match ch {
            '<' => in_tag = true,
            '>' => {
                in_tag = false;
                out.push(' ');
            }
            c if !in_tag => out.push(c),
            _ => {}
        }
    }

    let out = out
        .replace("&nbsp;", " ")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&apos;", "'")
        .replace("&rsquo;", "'")
        .replace("&ldquo;", "\"")
        .replace("&rdquo;", "\"");

    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_tracking_and_normalizes_host() {
        let got = canonicalize_url(
            "https://WWW.Example.com/news/story/?utm_source=x&utm_medium=rss&id=42#top",
        );
        assert_eq!(got, "https://example.com/news/story?id=42");
    }

    #[test]
    fn query_param_order_does_not_change_identity() {
        assert_eq!(
            canonicalize_url("https://example.com/a?b=2&a=1"),
            canonicalize_url("https://example.com/a?a=1&b=2")
        );
    }

    #[test]
    fn unparseable_url_survives_as_opaque_key() {
        assert_eq!(canonicalize_url("  not a url  "), "not a url");
    }

    #[test]
    fn drops_publisher_suffix_but_keeps_short_headlines_intact() {
        assert_eq!(
            normalize_title("Nvidia beats on Q3 revenue guidance | CNBC"),
            "nvidia beats on q3 revenue guidance"
        );
        // Too little headline left over to safely treat the tail as a publisher.
        assert_eq!(normalize_title("Fed cuts - Reuters"), "fed cuts reuters");
    }

    #[test]
    fn html_summaries_reduce_to_plain_text() {
        assert_eq!(
            html_to_text("<p>Revenue rose 12&#39;%</p><br/><b>Q3</b>"),
            "Revenue rose 12'% Q3"
        );
    }

    #[test]
    fn stopwords_do_not_inflate_overlap() {
        let a = title_tokens(&normalize_title("Nvidia to acquire Arm for 40 billion"));
        assert!(!a.contains("to"));
        assert!(a.contains("nvidia"));
    }
}
