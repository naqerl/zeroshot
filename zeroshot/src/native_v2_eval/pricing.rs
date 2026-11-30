//! Prices for the models an eval measured.
//!
//! Cost is priced from models.dev, the one catalog this crate knows, unless the eval names another
//! source. An eval names the catalog entry for each runtime model identifier it uses, because a
//! model identifier is opaque provider-owned text and never says which catalog entry prices it.
//!
//! The catalog is fetched once per stamp and recorded beside that stamp's evidence, with the source
//! it came from and when it was fetched, so a resumed pass reports the prices the pass that measured
//! the samples reported and never depends on the network again. A fetch that fails leaves cost
//! unmeasured instead of failing the eval, and nothing is recorded, so a later pass tries again.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use openengine_cluster_protocol::{TokenCount, TokenUsage};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The catalog every price comes from when the eval names no other.
pub(crate) const PRICING_SOURCE: &str = "https://models.dev/api.json";

/// A fetch that takes longer than this leaves cost unmeasured rather than delaying the eval.
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// The catalog is far smaller than this; a larger response is refused instead of buffered.
const MAX_CATALOG_BYTES: usize = 32 * 1024 * 1024;
/// Prices are stated per million tokens.
const TOKENS_PER_PRICE: f64 = 1_000_000.0;

/// What one model costs, in US dollars per million tokens, as the catalog stated it.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct ModelPrice {
    pub input: f64,
    pub output: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write: Option<f64>,
}

/// The prices one stamp recorded, so its cost cannot change under a later catalog.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct PricingSnapshot {
    /// The catalog these prices came from, so the report can name the evidence it used.
    #[serde(default = "default_source")]
    pub source: String,
    /// When the prices were fetched, in Unix epoch milliseconds.
    pub fetched_at: u64,
    /// One entry per catalog reference the eval named and the catalog priced.
    pub models: BTreeMap<String, ModelPrice>,
}

/// A snapshot recorded before the source was kept came from the one catalog this crate knows.
fn default_source() -> String {
    PRICING_SOURCE.to_owned()
}

impl PricingSnapshot {
    /// What one sample's usage cost, or `None` when some counter it reports has no price.
    ///
    /// Usage the provider called incomplete is never priced: a partial total would understate the
    /// sample, and the report says the cost is unknown instead. A cache counter the provider
    /// reported is unknown when the catalog states no rate for it, because the tokens were billed
    /// at a rate this stamp did not record.
    pub(crate) fn cost(&self, reference: &str, usage: &TokenUsage) -> Option<f64> {
        let price = self.models.get(reference)?;
        if !usage.complete {
            return None;
        }
        let input = per_million(usage.input_tokens, price.input)?;
        let output = per_million(usage.output_tokens, price.output)?;
        let cache_read = counter(usage.cache_read_input_tokens, price.cache_read)?;
        let cache_write = counter(usage.cache_creation_input_tokens, price.cache_write)?;
        let cost = input + output + cache_read + cache_write;
        cost.is_finite().then_some(cost)
    }
}

/// Cost of one counter at one rate; `None` when the counter is unpriced.
fn per_million(tokens: TokenCount, rate: f64) -> Option<f64> {
    let cost = tokens.get() as f64 * rate / TOKENS_PER_PRICE;
    (rate >= 0.0 && cost.is_finite()).then_some(cost)
}

/// Cost of one counter the catalog may not price; an absent or zero counter costs nothing.
fn counter(tokens: Option<TokenCount>, rate: Option<f64>) -> Option<f64> {
    match tokens {
        None => Some(0.0),
        Some(tokens) if tokens.get() == 0 => Some(0.0),
        Some(tokens) => per_million(tokens, rate.filter(|rate| *rate >= 0.0)?),
    }
}

/// Fetch the catalog and keep only the references this eval named.
pub(crate) async fn fetch(
    source: &str,
    models: &BTreeMap<String, String>,
) -> Result<PricingSnapshot, String> {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::limited(5))
        .connect_timeout(CONNECT_TIMEOUT)
        .user_agent("zeroshot eval")
        .build()
        .map_err(|error| format!("could not initialize HTTPS: {}", describe(error)))?;
    let response = client
        .get(source)
        .timeout(FETCH_TIMEOUT)
        .send()
        .await
        .map_err(|error| format!("could not fetch prices: {}", describe(error)))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("the price catalog answered HTTP {status}"));
    }
    let body = read_bounded(response, MAX_CATALOG_BYTES)
        .await
        .map_err(|error| format!("could not read the price catalog: {}", describe(error)))?
        .ok_or_else(|| format!("the price catalog exceeds {MAX_CATALOG_BYTES} bytes"))?;
    let models = parse_catalog(&body, models)?;
    Ok(PricingSnapshot {
        source: source.to_owned(),
        fetched_at: now_millis(),
        models,
    })
}

/// Read the references this eval named out of one catalog document.
///
/// An entry the catalog does not describe, or describes without a usable price, is simply absent
/// from the result: the eval reports that model's cost as unknown rather than inventing one, and
/// one unfamiliar entry cannot spoil the prices of the others.
pub(crate) fn parse_catalog(
    body: &[u8],
    models: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, ModelPrice>, String> {
    let catalog: BTreeMap<String, Value> = serde_json::from_slice(body)
        .map_err(|error| format!("the price catalog is not a model map: {error}"))?;
    let mut priced = BTreeMap::new();
    for reference in models.values() {
        let Some(entry) = entry(&catalog, reference) else {
            continue;
        };
        let Ok(entry) = serde_json::from_value::<CatalogEntry>(entry.clone()) else {
            continue;
        };
        if let Some(price) = entry.price() {
            priced.insert(reference.clone(), price);
        }
    }
    Ok(priced)
}

/// The catalog entry one `<provider>/<model>` reference names.
///
/// models.dev groups its entries by provider and then by model identifier, so a reference is two
/// lookups. A document that states the whole reference as its own key is read as well, because a
/// mirror may serve that shape and an unrecognized one would silently price nothing.
fn entry<'a>(catalog: &'a BTreeMap<String, Value>, reference: &str) -> Option<&'a Value> {
    let (provider, model) = reference.split_once('/')?;
    let grouped = catalog
        .get(provider)
        .and_then(|provider| provider.get("models"))
        .and_then(|models| models.get(model));
    grouped.or_else(|| catalog.get(reference))
}

/// One catalog entry, of which only the cost is read.
#[derive(Deserialize)]
struct CatalogEntry {
    #[serde(default)]
    cost: Option<CatalogCost>,
}

impl CatalogEntry {
    fn price(self) -> Option<ModelPrice> {
        let cost = self.cost?;
        Some(ModelPrice {
            input: cost.input.and_then(rate)?,
            output: cost.output.and_then(rate)?,
            cache_read: cost.cache_read.and_then(rate),
            cache_write: cost.cache_write.and_then(rate),
        })
    }
}

#[derive(Deserialize)]
struct CatalogCost {
    #[serde(default)]
    input: Option<f64>,
    #[serde(default)]
    output: Option<f64>,
    #[serde(default)]
    cache_read: Option<f64>,
    #[serde(default)]
    cache_write: Option<f64>,
}

fn rate(value: f64) -> Option<f64> {
    (value.is_finite() && value >= 0.0).then_some(value)
}

/// Reads the whole body, or returns `None` as soon as it would exceed `maximum` bytes.
async fn read_bounded(
    response: reqwest::Response,
    maximum: usize,
) -> Result<Option<Vec<u8>>, reqwest::Error> {
    if response
        .content_length()
        .is_some_and(|length| length > maximum as u64)
    {
        return Ok(None);
    }
    let mut contents = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if contents.len().saturating_add(chunk.len()) > maximum {
            return Ok(None);
        }
        contents.extend_from_slice(&chunk);
    }
    Ok(Some(contents))
}

/// Describes a transport failure by its complete cause chain, because reqwest's own text omits the
/// proxy, TLS, connection or timeout cause.
fn describe(error: reqwest::Error) -> String {
    let error = error.without_url();
    let causes = std::iter::successors(
        Some(&error as &(dyn std::error::Error + 'static)),
        |error| error.source(),
    )
    .map(ToString::to_string)
    .collect::<Vec<_>>()
    .join(": ");
    if error.is_timeout() {
        format!(
            "timed out after {} seconds: {causes}",
            FETCH_TIMEOUT.as_secs()
        )
    } else {
        causes
    }
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}
