//! URL previews (`/preview_url`): fetch a page, read its Open Graph tags, and cache any
//! `og:image` as local media.

use std::time::{Duration, Instant};

use ruma::UserId;
use serde_json::{Map, Value, json, value::RawValue};
use sha2::{Digest, Sha256};

use asaroton_service::places::Places;

use crate::{Error, Federation, Result, outbound::send};

/// Bytes of HTML that are read of a page.
const MAX_HTML_BYTES: usize = 1024 * 1024;
/// Bytes of HTML that are read while the page's head goes on, where its tags are (`youtube.com` puts
/// them behind 830 kB of scripts).
const MAX_HEAD_BYTES: usize = 2 * MAX_HTML_BYTES;
/// Where in a page the tag has to be that names its encoding, in bytes.
const MAX_BEFORE_CHARSET: usize = 4 * 1024;
/// Bytes of an oEmbed answer we are willing to read.
const MAX_OEMBED_BYTES: usize = 64 * 1024;
/// Bytes of image we are willing to cache.
const MAX_IMAGE_BYTES: usize = 10 * 1024 * 1024;
/// The name the fetcher gives itself. It says what it is ("bot") and where a publisher reads
/// about it; it contains `asaroton-url-preview`, as the page there promises. Some publishers
/// let a fetcher with "bot" in its name through to the page and send anything else to their
/// consent page (DPG Media: nu.nl, ad.nl, volkskrant.nl, ...; measured 2026-12-12). It never
/// names another service's fetcher.
const PREVIEW_USER_AGENT: &str = concat!(
    "Mozilla/5.0 (compatible; asaroton-url-preview-bot/",
    env!("CARGO_PKG_VERSION"),
    "; +https://asaroton.org/preview-fetcher/)"
);
/// How long a preview is given again without fetching the page anew.
const PREVIEW_KEPT: Duration = Duration::from_hours(1);
/// How long a page that could not be fetched is not tried again.
const FAILURE_KEPT: Duration = Duration::from_secs(30);
/// Previews kept at most; past it the expired ones go, then all.
const MAX_PREVIEWS_KEPT: usize = 5_000;
/// Bytes of a preview, names and values together. What a page says beyond it is left out.
const MAX_PREVIEW_BYTES: usize = 8 * 1024;
/// Bytes of one text in a preview; a longer title or description is cut.
const MAX_TEXT_BYTES: usize = 2 * 1024;
/// `<meta>` tags looked at in one page.
const MAX_META_TAGS: usize = 1_000;
/// Bytes of JSON-LD read in one page.
const MAX_LINKED_DATA_BYTES: usize = 256 * 1024;
/// Bytes of a picture's type; a longer one is no type.
const MAX_TYPE_BYTES: usize = 100;
/// Previews made at once: each holds a page and a picture in memory, for as long as the site
/// takes to send them. More wait their turn.
const PREVIEWS_AT_ONCE: usize = 32;
/// Of which for one user, so that a user who names slow sites holds up only their own.
const PREVIEWS_AT_ONCE_PER_USER: usize = 8;

/// The previews made lately, and how many are being made.
pub(crate) struct Previews {
    /// By the hash of the address.
    kept: dashmap::DashMap<[u8; 32], Kept>,
    places: Places,
}

struct Kept {
    made: Instant,
    /// `None` for a page that could not be fetched.
    preview: Option<Preview>,
}

/// A preview as it is sent to clients: as text it takes the memory that it is counted for.
#[derive(Clone)]
struct Preview {
    text: Box<RawValue>,
    /// The media ID of its picture.
    picture: Option<String>,
}

impl Kept {
    fn is_current(&self) -> bool {
        let kept_for = if self.preview.is_some() {
            PREVIEW_KEPT
        } else {
            FAILURE_KEPT
        };
        self.made.elapsed() < kept_for
    }
}

impl Default for Previews {
    fn default() -> Self {
        Self {
            kept: dashmap::DashMap::new(),
            places: Places::new(PREVIEWS_AT_ONCE, PREVIEWS_AT_ONCE_PER_USER),
        }
    }
}

impl Previews {
    fn get(&self, address: &[u8; 32]) -> Option<Result<Preview>> {
        let kept = self.kept.get(address)?;
        kept.is_current().then(|| {
            (kept.preview.clone())
                .ok_or_else(|| Error::Protocol("the page could not be fetched a moment ago".into()))
        })
    }

    fn keep(&self, address: [u8; 32], preview: Option<Preview>) {
        if self.kept.len() >= MAX_PREVIEWS_KEPT {
            self.kept.retain(|_, kept| kept.is_current());
            if self.kept.len() >= MAX_PREVIEWS_KEPT {
                self.kept.clear();
            }
        }
        let made = Instant::now();
        self.kept.insert(address, Kept { made, preview });
    }
}

fn address_of(url: &str) -> [u8; 32] {
    Sha256::digest(url.as_bytes()).into()
}

impl Federation {
    /// The preview of an address when it was made in the last hour: it is given again. Each
    /// request fetched the page again and stored another copy of its image (tracker #154).
    /// When the picture had to make room for others since, the preview is made anew.
    async fn kept_preview(&self, address: &[u8; 32]) -> Result<Option<Box<RawValue>>> {
        let Some(preview) = self.previews.get(address).transpose()? else {
            return Ok(None);
        };
        if let Some(picture) = &preview.picture {
            let server = &self.services.config.server_name;
            if self
                .services
                .store
                .get_media(server, picture)
                .await?
                .is_none()
            {
                return Ok(None);
            }
        }
        Ok(Some(preview.text))
    }

    /// Build the OpenGraph-style preview object for a URL, for this user. A page that cannot
    /// be fetched is an error (502 to the client), logged with the site's host and the reason,
    /// never the full URL: the weekly look at the logs sees which causes are common.
    ///
    /// One request at a time makes the preview of an address; the others wait and get what it
    /// found. `count` is asked before one is made, and may refuse it.
    pub async fn preview_url(
        &self,
        user: &UserId,
        url: &str,
        count: &(dyn Fn() -> asaroton_service::Result<()> + Send + Sync),
    ) -> Result<Box<RawValue>> {
        let address = address_of(url);
        if let Some(kept) = self.kept_preview(&address).await? {
            return Ok(kept);
        }
        // The user's own place comes before the turn of the address: who waits behind their own
        // slow pages holds up nobody else who wants to see this one.
        let _place_of_user = self.previews.places.of_one(user).await?;
        let _turn = self.services.preview_turn(&address).await;
        if let Some(kept) = self.kept_preview(&address).await? {
            return Ok(kept);
        }
        count()?;
        let place = self.previews.places.common().await?;
        let result = match self.fetch_preview(url).await {
            Ok(og) => within_size(og),
            Err(e) => Err(e),
        };
        drop(place);
        self.previews.keep(address, result.as_ref().ok().cloned());
        if let Err(e) = &result {
            let host = reqwest::Url::parse(url).map_or_else(|_| "?".to_owned(), |u| host_of(&u));
            tracing::warn!(%host, error = %e, "URL preview failed");
        }
        result.map(|preview| preview.text)
    }

    async fn fetch_preview(&self, url: &str) -> Result<Map<String, Value>> {
        // The URL is the user's choice, and so is everything the page points at: all of it
        // goes through the client that only reaches public addresses.
        let parsed = self.outbound.parse(url)?;
        let get = |url: reqwest::Url| {
            self.outbound
                .request(reqwest::Method::GET, url)
                .header(http::header::USER_AGENT, PREVIEW_USER_AGENT)
        };
        let resp = send(get(parsed.clone())).await.map_err(|e| {
            // Without the URL: it is the user's, and goes into the log.
            Error::Protocol(format!(
                "fetching the page: {}",
                crate::client::error_chain(&e.without_url())
            ))
        })?;
        if is_a_gate(&parsed, resp.url()) {
            // The site did not show us the page: it sent us to another site to be let in
            // first (a consent page, a login). What is there is not a preview of what the
            // user linked, so there is none; an answer without a title shows no card.
            // Logged with both hosts and never the URLs (they are the user's): the weekly look at
            // the logs counts how often each reason leaves a link without a preview.
            tracing::warn!(
                host = %host_of(&parsed),
                gate = %host_of(resp.url()),
                "URL preview: none, the site sent us to a consent or login page on another site"
            );
            return Ok(Map::new());
        }
        if !resp.status().is_success() {
            // A refusal or an error page (a site firewall's "406 WAF Forbidden", a 404) is not
            // the page the user linked: its title would pass for the article's. No preview.
            tracing::warn!(
                host = %host_of(&parsed),
                status = resp.status().as_u16(),
                "URL preview: none, the site answered with an error instead of the page"
            );
            return Ok(Map::new());
        }
        let content_type = resp
            .headers()
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/octet-stream")
            .to_owned();
        let essence = content_type
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let mut og = Map::new();
        if essence.starts_with("image/") {
            let bytes = read_limited(resp, MAX_IMAGE_BYTES).await?;
            self.attach_image(&mut og, bytes, &essence).await;
            return Ok(og);
        }
        if !(essence == "text/html" || essence == "application/xhtml+xml") {
            // Nothing to preview; report what we know.
            if let Some(len) = resp.content_length() {
                og.insert("matrix:size".into(), json!(len));
            }
            return Ok(og);
        }
        // What a preview needs sits in the page's head: a page larger than the limit is read
        // up to it, not refused.
        let bytes = read_page(resp).await?;
        let size = bytes.len();
        let html = page_text(&content_type, bytes).await?;
        let tags = meta_tags(&html);
        for (prop, content) in &tags {
            if prop.starts_with("og:") && !og.contains_key(prop) {
                og.insert(prop.clone(), Value::String(content.clone()));
            }
        }
        // A page without Open Graph often describes itself for Twitter (X) or in schema.org
        // JSON-LD: those fill what is missing, before the plain <title> and description.
        let linked = linked_data(&html);
        let named = |name: &str| tags.iter().find(|(p, _)| p == name).map(|(_, c)| c.clone());
        fill(
            &mut og,
            "og:title",
            named("twitter:title").or_else(|| linked.title.clone()),
        );
        fill(
            &mut og,
            "og:description",
            named("twitter:description").or_else(|| linked.description.clone()),
        );
        fill(
            &mut og,
            "og:image",
            named("twitter:image")
                .or_else(|| named("twitter:image:src"))
                .or_else(|| linked.image.clone()),
        );
        // Still no title or picture: a site that offers oEmbed for the page (Reddit, YouTube,
        // Vimeo, many blogs) names its address in the page. Only the title, the picture and the
        // provider's name are taken from it, never its HTML.
        if (!og.contains_key("og:title") || !og.contains_key("og:image"))
            && let Some(href) = oembed_link(&html)
            && let Ok(oembed_url) = parsed.join(&href)
            && let Ok(oembed_url) = self.outbound.parse(oembed_url.as_str())
            && let Ok(resp) = send(get(oembed_url)).await
            && resp.status().is_success()
            && let Ok(body) = read_limited(resp, MAX_OEMBED_BYTES).await
            && let Ok(Value::Object(oembed)) = serde_json::from_slice::<Value>(&body)
        {
            let text = |key: &str| {
                oembed
                    .get(key)
                    .and_then(Value::as_str)
                    .map(|s| decode_entities(s.trim()))
            };
            fill(&mut og, "og:title", text("title"));
            fill(&mut og, "og:image", text("thumbnail_url"));
            fill(&mut og, "og:site_name", text("provider_name"));
        }
        // The plain HTML title and description come last: a <title> often carries the site's
        // name as well.
        fill(&mut og, "og:title", title_tag(&html));
        fill(&mut og, "og:description", named("description"));
        // Resolve and cache the image. The page's own address goes in any case: a client cannot
        // load it from here, so a preview whose image could not be fetched and stored has none.
        if let Some(Value::String(img)) = og.shift_remove("og:image")
            && let Ok(img_url) = parsed.join(&img)
            && let Ok(img_url) = self.outbound.parse(img_url.as_str())
            && let Ok(resp) = send(get(img_url)).await
            && resp.status().is_success()
        {
            let ct = resp
                .headers()
                .get(http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("image/unknown")
                .split(';')
                .next()
                .unwrap_or("image/unknown")
                .trim()
                .to_ascii_lowercase();
            if let Ok(bytes) = read_limited(resp, MAX_IMAGE_BYTES).await {
                self.attach_image(&mut og, bytes, &ct).await;
            }
        }
        if !["og:title", "og:description", "og:image"]
            .iter()
            .any(|key| og.contains_key(*key))
        {
            // A page that builds its head with JavaScript, or a challenge page that answered
            // 200: a client shows no card for it.
            tracing::warn!(
                host = %host_of(&parsed),
                bytes = size,
                "URL preview: none, the page has no title, description or picture"
            );
        }
        Ok(og)
    }

    /// Store the image locally and describe it in the preview.
    async fn attach_image(&self, og: &mut Map<String, Value>, bytes: Vec<u8>, ct: &str) {
        // The site chose the type as well.
        let ct = if ct.len() <= MAX_TYPE_BYTES {
            ct
        } else {
            "application/octet-stream"
        };
        let size = bytes.len();
        // From the header only: decoding an untrusted image just to learn its size would let a
        // small file claim a large amount of memory.
        let dims = asaroton_service::media::image_dimensions(&bytes);
        match self.services.store_preview_picture(bytes, ct).await {
            Ok(mxc) => {
                og.insert("og:image".into(), json!(mxc));
                og.insert("og:image:type".into(), json!(ct));
                og.insert("matrix:image:size".into(), json!(size));
                if let Some((w, h)) = dims {
                    og.insert("og:image:width".into(), json!(w));
                    og.insert("og:image:height".into(), json!(h));
                }
            }
            Err(e) => {
                tracing::debug!(error = %e, "storing preview image failed");
            }
        }
    }
}

/// Put `value` under `key` unless the preview has that already or the value is empty.
fn fill(og: &mut Map<String, Value>, key: &str, value: Option<String>) {
    if !og.contains_key(key)
        && let Some(value) = value.filter(|v| !v.trim().is_empty())
    {
        og.insert(key.into(), Value::String(value));
    }
}

/// The preview as text, without what is too long: the page chose what is in it, and it is kept
/// in memory for an hour. What clients show comes first; a long title or description is cut, and
/// any other long value (an address, which is of no use in part) is left out.
fn within_size(mut og: Map<String, Value>) -> Result<Preview> {
    const SHOWN: &[&str] = &[
        "og:image",
        "og:image:type",
        "og:image:width",
        "og:image:height",
        "matrix:image:size",
        "og:title",
        "og:description",
        "og:site_name",
        "og:type",
        "og:url",
    ];
    let picture = (og.get("og:image"))
        .and_then(Value::as_str)
        .and_then(|mxc| mxc.strip_prefix("mxc://")?.split_once('/'))
        .map(|(_, id)| id.to_owned());
    let mut text = String::from("{");
    let shown: Vec<_> = SHOWN
        .iter()
        .filter_map(|key| og.shift_remove_entry(*key))
        .collect();
    for (key, mut value) in shown.into_iter().chain(og) {
        if let Value::String(words) = &mut value
            && words.len() > MAX_TEXT_BYTES
        {
            if !matches!(key.as_str(), "og:title" | "og:description" | "og:site_name") {
                continue;
            }
            words.truncate(words.floor_char_boundary(MAX_TEXT_BYTES));
        }
        let (key, value) = (serde_json::to_string(&key)?, serde_json::to_string(&value)?);
        // With the colon, the comma and the last brace.
        if text.len() + key.len() + value.len() + 3 > MAX_PREVIEW_BYTES {
            continue;
        }
        if text.len() > 1 {
            text.push(',');
        }
        text.push_str(&key);
        text.push(':');
        text.push_str(&value);
    }
    text.push('}');
    Ok(Preview {
        text: RawValue::from_string(text)?,
        picture,
    })
}

/// The address of the page's JSON oEmbed answer, from its discovery link
/// (`<link rel="alternate" type="application/json+oembed" href="...">`).
fn oembed_link(html: &str) -> Option<String> {
    let lower = html.to_ascii_lowercase();
    let mut pos = 0;
    while let Some(i) = lower[pos..].find("<link") {
        let start = pos + i;
        let end = lower[start..].find('>').map_or(lower.len(), |e| start + e);
        let tag = &html[start..end];
        let alternate = attr(tag, "rel").is_some_and(|rel| {
            rel.split_ascii_whitespace()
                .any(|r| r.eq_ignore_ascii_case("alternate"))
        });
        let oembed = attr(tag, "type")
            .is_some_and(|t| t.trim().eq_ignore_ascii_case("application/json+oembed"));
        if alternate
            && oembed
            && let Some(href) = attr(tag, "href")
        {
            return Some(decode_entities(href.trim()));
        }
        pos = end;
    }
    None
}

/// The host of a URL for the log: never the rest of it, which is the user's.
fn host_of(url: &reqwest::Url) -> String {
    url.host_str().unwrap_or("?").to_owned()
}

/// Whether a fetch of `asked` that ended at `ended` was sent to a gate: a page on another
/// host that is told, in its address, where to send the visitor back to. That is how consent
/// pages and logins work (`https://consent.example/?callbackUrl=https%3A%2F%2Fnews.example%2F…`),
/// and their title and picture are their own, not the linked page's.
///
/// A plain redirect to another host (a link shortener, a site that moved) names no way back
/// and is followed as before. Neither is the bare name of the host a way back: it says where the
/// visitor came from (`youtu.be` goes to `https://www.youtube.com/watch?v=…&feature=youtu.be`).
fn is_a_gate(asked: &reqwest::Url, ended: &reqwest::Url) -> bool {
    let (Some(from), Some(to)) = (asked.host_str(), ended.host_str()) else {
        return false;
    };
    if from.eq_ignore_ascii_case(to) {
        return false;
    }
    let from = from.to_ascii_lowercase();
    // The way back is often wrapped more than once (the gate's own "accept" address around
    // the page), so a value is unwrapped a few times.
    ended.query_pairs().any(|(_, value)| {
        let mut value = value.into_owned();
        for _ in 0..3 {
            if leads_to(&value.to_ascii_lowercase(), &from) {
                return true;
            }
            let unwrapped = percent_encoding::percent_decode_str(&value)
                .decode_utf8_lossy()
                .into_owned();
            if unwrapped == value {
                break;
            }
            value = unwrapped;
        }
        false
    })
}

/// Whether `text` holds an address at `host`: `//host`, or `host/…` at its beginning.
fn leads_to(text: &str, host: &str) -> bool {
    text.match_indices(host).any(|(at, _)| {
        let rest = &text[at + host.len()..];
        (text[..at].ends_with("//")
            && !rest.starts_with(|c: char| c.is_alphanumeric() || c == '.' || c == '-'))
            || (at == 0 && rest.starts_with('/'))
    })
}

/// A plain HTTP client for URLs from the operator's own configuration (application
/// services). URLs that anyone else chose go through [`crate::outbound::Outbound`].
pub(crate) fn plain_http() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::limited(5))
        .user_agent(concat!("asaroton/", env!("CARGO_PKG_VERSION")))
        .build()
        .unwrap_or_default()
}

/// The beginning of a page: [`MAX_HTML_BYTES`] of it, or more while its head has not ended, up to
/// [`MAX_HEAD_BYTES`]. The rest is not read.
async fn read_page(resp: reqwest::Response) -> Result<Vec<u8>> {
    use futures::StreamExt;
    let mut out = Vec::new();
    // Up to where the end of the head was looked for.
    let mut looked = 0;
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| Error::Protocol(format!("reading the page: {e}")))?;
        let room = MAX_HEAD_BYTES - out.len();
        out.extend_from_slice(&chunk[..chunk.len().min(room)]);
        if out.len() < MAX_HTML_BYTES {
            continue;
        }
        if let Some(end) = head_end(&out[looked..]) {
            out.truncate(MAX_HTML_BYTES.max(looked + end));
            break;
        }
        if out.len() == MAX_HEAD_BYTES {
            break;
        }
        // The tag may be cut in two by the end of this chunk.
        looked = out.len() - END_OF_HEAD.len();
    }
    Ok(out)
}

const END_OF_HEAD: &[u8] = b"</head";
const START_OF_BODY: &[u8] = b"<body";

/// Where the head of a page ends: at its closing tag, or where the body begins.
fn head_end(page: &[u8]) -> Option<usize> {
    let is = |at: usize, tag: &[u8]| {
        (page.get(at..at + tag.len())).is_some_and(|there| there.eq_ignore_ascii_case(tag))
    };
    (0..page.len())
        .filter(|at| page[*at] == b'<')
        .find(|at| is(*at, END_OF_HEAD) || is(*at, START_OF_BODY))
}

async fn read_limited(resp: reqwest::Response, max: usize) -> Result<Vec<u8>> {
    use futures::StreamExt;
    let mut out = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| Error::Protocol(format!("reading body: {e}")))?;
        if out.len() + chunk.len() > max {
            return Err(Error::Protocol("response too large to preview".into()));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

/// The text of a page in the encoding that it names: in the header, or else in one of its first
/// tags (`<meta charset="...">`, or a `content` that ends in `charset=...`). UTF-8 when it names
/// none, and always what a byte order mark says.
async fn page_text(content_type: &str, page: Vec<u8>) -> Result<String> {
    let beginning = String::from_utf8_lossy(&page[..page.len().min(MAX_BEFORE_CHARSET)]);
    let named = |text: &str| {
        let name = attr(text, "charset")?;
        let name = name.split(['"', '\'', ';']).next()?.trim();
        (!name.is_empty()).then(|| name.to_owned())
    };
    let in_tags = || {
        let lower = beginning.to_ascii_lowercase();
        let mut tags = lower.match_indices("<meta");
        tags.find_map(|(at, _)| named(beginning[at..].split('>').next()?))
            // It could not have been read here if that were so.
            .filter(|name| !name.to_ascii_lowercase().starts_with("utf-16"))
    };
    let charset = named(content_type).or_else(in_tags);
    let response = reqwest::Response::from(http::Response::new(page));
    (response
        .text_with_charset(charset.as_deref().unwrap_or("utf-8"))
        .await)
        .map_err(|e| Error::Protocol(format!("reading the page: {e}")))
}

/// `(property-or-name, content)` pairs of `<meta>` tags, in document order.
fn meta_tags(html: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let lower = html.to_ascii_lowercase();
    let mut pos = 0;
    while out.len() < MAX_META_TAGS
        && let Some(i) = lower[pos..].find("<meta")
    {
        let start = pos + i;
        let Some(end_rel) = lower[start..].find('>') else {
            break;
        };
        let tag = &html[start..start + end_rel];
        let prop = attr(tag, "property").or_else(|| attr(tag, "name"));
        let content = attr(tag, "content");
        if let (Some(p), Some(c)) = (prop, content) {
            out.push((p.to_ascii_lowercase(), decode_entities(&c)));
        }
        pos = start + end_rel;
    }
    out
}

/// What a page says about itself in schema.org JSON-LD
/// (`<script type="application/ld+json">`): the title, description and picture of the thing
/// the page is about.
#[derive(Debug, Default, PartialEq)]
struct LinkedData {
    title: Option<String>,
    description: Option<String>,
    image: Option<String>,
}

/// Types whose `name` is the title of what the page shows. For any other type only a
/// `headline` counts: the `name` of an `Organization` or `WebSite` is the publisher's.
const NAMED_TYPES: &[&str] = &[
    "Product",
    "VideoObject",
    "Recipe",
    "Event",
    "Book",
    "Movie",
    "Course",
    "SoftwareApplication",
];

fn linked_data(html: &str) -> LinkedData {
    let lower = html.to_ascii_lowercase();
    let mut documents = Vec::new();
    let mut left = MAX_LINKED_DATA_BYTES;
    let mut pos = 0;
    while let Some(i) = lower[pos..].find("<script") {
        let start = pos + i;
        let Some(open_end) = lower[start..].find('>').map(|e| start + e + 1) else {
            break;
        };
        let Some(close) = lower[open_end..].find("</script").map(|e| open_end + e) else {
            break;
        };
        pos = close;
        let is_linked_data = attr(&html[start..open_end], "type")
            .is_some_and(|t| t.trim().eq_ignore_ascii_case("application/ld+json"));
        if is_linked_data && let Some(rest) = left.checked_sub(close - open_end) {
            left = rest;
            if let Ok(value) = serde_json::from_str::<Value>(&html[open_end..close]) {
                documents.push(value);
            }
        }
    }
    let mut things = Vec::new();
    for document in &documents {
        collect_things(document, &mut things, 0);
    }
    let has_type = |thing: &serde_json::Map<String, Value>| match thing.get("@type") {
        Some(Value::String(t)) => NAMED_TYPES.contains(&t.as_str()),
        Some(Value::Array(ts)) => ts
            .iter()
            .any(|t| t.as_str().is_some_and(|t| NAMED_TYPES.contains(&t))),
        _ => false,
    };
    let text = |thing: &serde_json::Map<String, Value>, key: &str| {
        thing
            .get(key)
            .and_then(Value::as_str)
            .map(|s| decode_entities(s.trim()))
            .filter(|s| !s.is_empty())
    };
    let chosen = things
        .iter()
        .find_map(|thing| text(thing, "headline").map(|title| (thing, title)))
        .or_else(|| {
            things
                .iter()
                .filter(|thing| has_type(thing))
                .find_map(|thing| text(thing, "name").map(|title| (thing, title)))
        });
    let Some((thing, title)) = chosen else {
        return LinkedData::default();
    };
    LinkedData {
        title: Some(title),
        description: text(thing, "description"),
        image: thing
            .get("image")
            .and_then(image_url)
            .or_else(|| thing.get("thumbnailUrl").and_then(image_url)),
    }
}

/// The objects of a JSON-LD document: itself, the items of a list, and a `@graph`.
fn collect_things<'a>(
    value: &'a Value,
    out: &mut Vec<&'a serde_json::Map<String, Value>>,
    depth: usize,
) {
    if depth > 3 {
        return;
    }
    match value {
        Value::Array(items) => {
            for item in items {
                collect_things(item, out, depth + 1);
            }
        }
        Value::Object(thing) => {
            out.push(thing);
            if let Some(graph) = thing.get("@graph") {
                collect_things(graph, out, depth + 1);
            }
        }
        _ => {}
    }
}

/// A JSON-LD picture: an address, an `ImageObject` with a `url`, or a list of either.
fn image_url(value: &Value) -> Option<String> {
    match value {
        Value::String(url) => Some(url.trim().to_owned()).filter(|u| !u.is_empty()),
        Value::Object(image) => image
            .get("url")
            .or_else(|| image.get("contentUrl"))
            .and_then(image_url),
        Value::Array(images) => images.iter().find_map(image_url),
        _ => None,
    }
}

fn title_tag(html: &str) -> Option<String> {
    let lower = html.to_ascii_lowercase();
    let start = lower.find("<title")?;
    let open_end = lower[start..].find('>')? + start + 1;
    let close = lower[open_end..].find("</title>")? + open_end;
    let t = decode_entities(html[open_end..close].trim());
    (!t.is_empty()).then_some(t)
}

/// Value of an HTML attribute inside a tag, quoted with `"` or `'`.
fn attr(tag: &str, name: &str) -> Option<String> {
    let lower = tag.to_ascii_lowercase();
    let mut search = 0;
    while let Some(i) = lower[search..].find(name) {
        let at = search + i;
        let before_ok = at == 0 || !lower.as_bytes()[at - 1].is_ascii_alphanumeric();
        let rest = &tag[at + name.len()..];
        let rest_trim = rest.trim_start();
        if before_ok && rest_trim.starts_with('=') {
            let v = rest_trim[1..].trim_start();
            let quote = v.chars().next()?;
            if quote == '"' || quote == '\'' {
                let end = v[1..].find(quote)?;
                return Some(v[1..=end].to_owned());
            }
            let end = v
                .find(|c: char| c.is_whitespace() || c == '/' || c == '>')
                .unwrap_or(v.len());
            return Some(v[..end].to_owned());
        }
        search = at + name.len();
    }
    None
}

/// Decodes named and numeric character references (`&amp;`, `&#39;`, `&#x27;`, `&eacute;`, ...).
fn decode_entities(s: &str) -> String {
    html_escape::decode_html_entities(s).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sent(og: Map<String, Value>) -> (Preview, Value) {
        let preview = within_size(og).unwrap();
        let value = serde_json::from_str(preview.text.get()).unwrap();
        (preview, value)
    }

    #[test]
    fn a_preview_keeps_to_its_size_whatever_the_page_says() {
        let mut og = Map::new();
        for n in 0..5_000 {
            og.insert(format!("og:a{n}"), json!("x".repeat(100)));
        }
        og.insert("og:audio".into(), json!("https://".repeat(1_000)));
        og.insert("og:title".into(), json!("\u{e9}".repeat(4_000)));
        og.insert("og:image".into(), json!("mxc://example.org/abc"));
        og.insert("og:image:width".into(), json!(640));
        let (preview, value) = sent(og);
        // The picture and the title are there, the title cut between two characters.
        assert_eq!(value["og:image"], "mxc://example.org/abc");
        assert_eq!(preview.picture.as_deref(), Some("abc"));
        assert_eq!(value["og:image:width"], 640);
        assert_eq!(
            value["og:title"],
            json!("\u{e9}".repeat(MAX_TEXT_BYTES / 2))
        );
        // An address in part is of no use.
        assert_eq!(value.get("og:audio"), None);
        assert!(preview.text.get().len() <= MAX_PREVIEW_BYTES);
        // What was there besides is kept as far as it fits.
        assert!(value.as_object().unwrap().len() > 40);
    }

    #[tokio::test]
    async fn a_page_is_read_in_the_encoding_that_it_names() {
        let text =
            async |content_type, page: &[u8]| page_text(content_type, page.to_vec()).await.unwrap();
        for content_type in [
            "text/html; charset=windows-1252",
            "text/html;charset=\"ISO-8859-1\"; x=y",
            "text/html;charset=latin1;x=y",
        ] {
            assert_eq!(text(content_type, b"Caf\xe9").await, "Caf\u{e9}");
        }
        for tag in [
            &br#"<META CharSet="windows-1251">"#[..],
            br#"<meta name="a" content="b"><meta http-equiv="Content-Type" content="text/html; charset=windows-1251">"#,
            b"<meta charset=windows-1251 />",
        ] {
            let page = [tag, b"\xcc\xe8\xf0"].concat();
            assert!(text("text/html", &page).await.ends_with("\u{41c}\u{438}\u{440}"));
            // The header goes before the page.
            assert!(!text("text/html; charset=utf-8", &page).await.contains('\u{41c}'));
        }
        let plain = "Caf\u{e9}".as_bytes();
        assert_eq!(text("text/html", plain).await, "Caf\u{e9}");
        assert_eq!(text("text/html; charset=no-such", plain).await, "Caf\u{e9}");
        let wrong = [b"<meta charset=utf-16>", plain].concat();
        assert!(text("text/html", &wrong).await.ends_with("Caf\u{e9}"));
        let marked = b"\xff\xfeC\0a\0f\0\xe9\0";
        assert_eq!(text("text/html; charset=utf-8", marked).await, "Caf\u{e9}");
    }

    #[test]
    fn what_takes_more_room_as_json_is_counted_as_json() {
        let mut og = Map::new();
        og.insert("og:title".into(), json!("\u{1}".repeat(2_000)));
        og.insert("og:description".into(), json!("ordinary"));
        for n in 0..5_000 {
            og.insert(format!("og:{n}"), json!(""));
        }
        let (preview, value) = sent(og);
        assert!(preview.text.get().len() <= MAX_PREVIEW_BYTES);
        assert_eq!(value.get("og:title"), None);
        assert_eq!(value["og:description"], "ordinary");
    }

    #[test]
    fn an_ordinary_preview_is_kept_whole() {
        let og = json!({
            "og:title": "Kiln \"opening\"", "og:url": "https://example.org/kiln",
            "og:locale": "en_GB", "og:image:width": 640,
        });
        assert_eq!(sent(og.as_object().unwrap().clone()).1, og);
        let (nothing, value) = sent(Map::new());
        assert_eq!((nothing.picture, value), (None, json!({})));
    }

    #[test]
    fn the_previews_kept_are_limited_in_number() {
        let previews = Previews::default();
        let of = |n: usize| {
            let mut og = Map::new();
            og.insert("og:title".into(), json!(n.to_string()));
            within_size(og).unwrap()
        };
        for n in 0..=MAX_PREVIEWS_KEPT {
            previews.keep(address_of(&n.to_string()), Some(of(n)));
        }
        assert!(previews.kept.len() <= MAX_PREVIEWS_KEPT);
        let last = address_of(&MAX_PREVIEWS_KEPT.to_string());
        let kept = previews.get(&last).unwrap().unwrap();
        assert_eq!(kept.text.get(), of(MAX_PREVIEWS_KEPT).text.get());
        previews.keep(last, None);
        assert!(
            previews.get(&last).unwrap().is_err(),
            "a failure is kept too"
        );
    }

    #[test]
    fn reads_open_graph_tags() {
        let html = r#"<html><head><title>T &amp; U</title>
            <meta property="og:title" content="Hello" />
            <meta name="description" content='Desc'>
            <meta property="og:image" content="/img.png"></head></html>"#;
        let tags = meta_tags(html);
        assert_eq!(tags[0], ("og:title".into(), "Hello".into()));
        assert_eq!(tags[1], ("description".into(), "Desc".into()));
        assert_eq!(tags[2].1, "/img.png");
        assert_eq!(title_tag(html).as_deref(), Some("T & U"));
    }

    #[test]
    fn a_page_that_sends_the_visitor_elsewhere_to_be_let_in_is_a_gate() {
        let url = |s: &str| reqwest::Url::parse(s).unwrap();
        let article = url("https://www.nu.nl/economie/6416170/een-artikel.html");
        // The consent page of a news publisher, as it answers: the way back wrapped twice.
        assert!(is_a_gate(
            &article,
            &url(
                "https://myprivacy.dpgmedia.nl/consent?siteKey=abc&callbackUrl=https%3A%2F%2Fwww.nu.nl%2Fprivacy-gate%2Faccept%3FredirectUri%3D%252Feconomie%252F6416170%252Feen-artikel.html"
            )
        ));
        // A login that is told where to return to.
        assert!(is_a_gate(
            &url("https://docs.example.org/page"),
            &url("https://login.example.com/?return_to=https://DOCS.example.org/page")
        ));
        assert!(is_a_gate(
            &url("https://docs.example.org/page"),
            &url("https://login.example.com/?next=docs.example.org/page")
        ));
        // The bare name of the host says where the visitor came from.
        for (asked, ended) in [
            (
                "https://youtu.be/dQw4w9WgXcQ",
                "https://www.youtube.com/watch?v=dQw4w9WgXcQ&feature=youtu.be",
            ),
            (
                "https://short.example/abc",
                "https://news.example.org/story?utm_source=short.example&via=https://short.example.net/",
            ),
        ] {
            assert!(!is_a_gate(&url(asked), &url(ended)), "{ended}");
        }
        // The page itself, also after a redirect within the site.
        assert!(!is_a_gate(&article, &article));
        assert!(!is_a_gate(
            &article,
            &url("https://www.nu.nl/artikel?ref=www.nu.nl")
        ));
        // Another host that names no way back: a shortened link, a site that moved.
        assert!(!is_a_gate(
            &url("https://short.example/abc"),
            &url("https://news.example.org/story?utm_source=feed")
        ));
        assert!(!is_a_gate(
            &url("http://example.org/"),
            &url("https://www.example.org/")
        ));
    }

    #[tokio::test]
    async fn a_page_is_read_until_its_head_has_ended() {
        let read = async |page: String| {
            let chunks: Vec<_> = (page.as_bytes().chunks(10_007))
                .map(|c| Ok::<_, std::io::Error>(c.to_vec()))
                .collect();
            let body = reqwest::Body::wrap_stream(futures::stream::iter(chunks));
            let read = read_page(http::Response::new(body).into()).await.unwrap();
            assert!(page.as_bytes().starts_with(&read));
            read.len()
        };
        let head = |scripts: usize| format!("<html><head>{}<title>T</title>", "s".repeat(scripts));
        let rest = "b".repeat(3 * MAX_HTML_BYTES);
        // A short page as a whole, a long one up to the limit.
        assert_eq!(read(head(100) + "</head>").await, head(100).len() + 7);
        assert_eq!(read(head(100) + "</HEAD>" + &rest).await, MAX_HTML_BYTES);
        // A long head up to its end, wherever a chunk ends.
        for more in 0..12 {
            let long = head(MAX_HTML_BYTES + 5_000 + more);
            assert_eq!(read(long.clone() + "</head>" + &rest).await, long.len());
            assert_eq!(read(long.clone() + "<Body>" + &rest).await, long.len());
        }
        // One that does not end, up to its own limit.
        assert_eq!(read(head(100) + &rest).await, MAX_HEAD_BYTES);
    }

    #[test]
    fn reads_what_a_page_says_about_itself_in_json_ld() {
        // A news article in a @graph, after the publisher's own description.
        let html = r#"<head><script type="application/ld+json">{"@context":"https://schema.org",
            "@graph":[{"@type":"Organization","name":"Daily Clay","logo":"/logo.png"},
            {"@type":"NewsArticle","headline":"Kiln opens &amp; glazes sell out",
             "description":"A busy Saturday.","image":[{"@type":"ImageObject","url":"https://img.example/k.jpg"}]}]}
            </script></head>"#;
        assert_eq!(
            linked_data(html),
            LinkedData {
                title: Some("Kiln opens & glazes sell out".into()),
                description: Some("A busy Saturday.".into()),
                image: Some("https://img.example/k.jpg".into()),
            }
        );
        // A product: its name is the title; a list of documents; the type in upper case.
        let html = r#"<script TYPE="application/ld+json">[{"@type":"WebSite","name":"Shop"},
            {"@type":["Product"],"name":"Stoneware mug","image":"/mug.jpg"}]</script>"#;
        assert_eq!(linked_data(html).title.as_deref(), Some("Stoneware mug"));
        assert_eq!(linked_data(html).image.as_deref(), Some("/mug.jpg"));
        // Only the publisher: no title (its name is not the page's); broken JSON is ignored.
        let html = r#"<script type="application/ld+json">{"@type":"Organization","name":"Daily Clay"}</script>
            <script type="application/ld+json">{"headline": </script>
            <script>var x = {"headline":"not linked data"};</script>"#;
        assert_eq!(linked_data(html), LinkedData::default());
    }

    #[test]
    fn finds_the_json_oembed_address_of_a_page() {
        let html = r#"<head><link rel="stylesheet" href="/s.css">
            <link type="text/xml+oembed" rel="alternate" href="/oembed.xml">
            <LINK REL="Alternate" TYPE="application/json+oembed" HREF="https://forum.example/oembed?url=x&amp;format=json"></head>"#;
        assert_eq!(
            oembed_link(html).as_deref(),
            Some("https://forum.example/oembed?url=x&format=json")
        );
        assert_eq!(oembed_link("<link rel=\"alternate\" href=\"/feed\">"), None);
    }

    #[test]
    fn decodes_numeric_and_named_entities() {
        assert_eq!(
            decode_entities("auto&#x27;s &#233;n caf&eacute; &quot;x&quot; &#39;y&#39;"),
            "auto's én café \"x\" 'y'"
        );
    }
}
