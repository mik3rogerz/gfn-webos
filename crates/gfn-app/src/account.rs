//! Start-up on a worker thread: spawn the core, sign in (device code) and fetch the library.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{Receiver, Sender};
use std::sync::Arc;
use std::time::Duration;

use gfn_core_client::{CoreClient, CoreEvent, SpawnOptions};
use serde_json::{Value, json};

use crate::{Update, Updates, art, session::sleep_unless_quit};

#[derive(Debug, Clone, Default)]
pub struct Game {
    pub app_id: Value,
    pub title: String,
    pub art: Option<String>,
    /// NVIDIA's genre codes; [`Progress::Genres`] names them.
    pub genres: Vec<String>,
    /// Lower-case title, publisher, developer, stores and genres, for search.
    pub search_text: String,
    pub description: Option<String>,
    /// Such as "PEGI 18".
    pub rating: Option<String>,
    /// ISO 8601, as NVIDIA sends them.
    pub released: Option<String>,
    pub last_played: Option<String>,
    pub publisher: Option<String>,
    pub developer: Option<String>,
    pub hero: Option<String>,
    pub screenshots: Vec<String>,
    pub variants: Vec<Variant>,
}

#[derive(Debug, Clone, Default)]
pub struct Variant {
    pub id: String,
    pub store: String,
    pub selected: bool,
    pub in_library: bool,
    pub hdr: bool,
    pub rtx: bool,
    pub reflex: bool,
}

impl Game {
    /// The core requires `appId == variantId`: launch the store the user picked in GFN.
    pub fn launch_variant(&self) -> Option<&Variant> {
        self.launch_index().map(|index| &self.variants[index])
    }

    pub fn launch_index(&self) -> Option<usize> {
        self.variants
            .iter()
            .position(|v| v.selected)
            .or_else(|| self.variants.iter().position(|v| v.in_library))
            .or((!self.variants.is_empty()).then_some(0))
    }

    /// Whether the store version that would launch streams in HDR.
    pub fn hdr(&self) -> bool {
        self.launch_variant().is_some_and(|v| v.hdr)
    }

    /// The store versions the user can pick from: those they own, or every one if GFN marks none
    /// as owned.
    pub fn owned_variants(&self) -> Vec<usize> {
        let owned: Vec<usize> = (0..self.variants.len()).filter(|&i| self.variants[i].in_library).collect();
        if owned.is_empty() { (0..self.variants.len()).collect() } else { owned }
    }

    /// Launches from this store version from now on; only for this run of the app, GFN's own
    /// choice is not changed.
    pub fn select_variant(&mut self, index: usize) {
        for (i, variant) in self.variants.iter_mut().enumerate() {
            variant.selected = i == index;
        }
    }

    pub fn has_id(&self, id: &str) -> bool {
        self.variants.iter().any(|v| v.id == id) || self.app_id.as_str() == Some(id) || self.app_id.to_string() == id
    }
}

/// One sign-in provider offered on the provider-choice screen: NVIDIA, or a GeForce NOW alliance
/// partner (a regional operator such as Digevo).
#[derive(Debug, Clone)]
pub struct ProviderChoice {
    pub idp_id: String,
    pub code: String,
    pub display_name: String,
}

/// The UI's answer to [`Progress::ChooseProvider`].
#[derive(Debug, Clone)]
pub enum ProviderPrompt {
    /// Sign in with this provider's `idpId`.
    Pick(String),
    /// Load the provider list again.
    Retry,
    /// Abandon sign-in.
    Cancel,
}

pub enum Progress {
    Starting(String),
    /// Discovery offered more than one sign-in provider (NVIDIA and one or more alliance
    /// partners), or it came back degraded. The UI lets the user pick one and answers on `reply`.
    /// `degraded` carries a message when the list could not be loaded in full.
    ChooseProvider {
        providers: Vec<ProviderChoice>,
        default: Option<String>,
        degraded: Option<String>,
        reply: Sender<ProviderPrompt>,
    },
    SignIn { code: String, uri: String, uri_complete: String },
    /// A message on `sign_out` signs this account out and starts a new sign-in.
    SignedIn { core: Arc<CoreClient>, user: String, provider: String, scope: Value, sign_out: Sender<()> },
    Library(Vec<Game>),
    /// Genre code to display name, once known.
    Genres(HashMap<String, String>),
    Failed(String),
}

pub struct Config {
    pub core: PathBuf,
    pub data_dir: PathBuf,
    pub verbose: bool,
}

pub fn start(config: Config, art: Receiver<art::Message>, art_tx: Sender<art::Message>, updates: Updates, quit: Arc<AtomicBool>) {
    let spawned = std::thread::Builder::new().name("gfn-account".into()).spawn({
        let updates = updates.clone();
        move || {
            let send = |progress| {
                let _ = updates.send(Update::Account(progress));
            };
            if let Err(error) = run(&config, art, art_tx, &updates, &quit, &send) {
                send(Progress::Failed(error));
            }
        }
    });
    if let Err(error) = spawned {
        let _ = updates.send(Update::Account(Progress::Failed(format!("start-up thread: {error}"))));
    }
}

fn run(
    config: &Config,
    art: Receiver<art::Message>,
    art_tx: Sender<art::Message>,
    updates: &Updates,
    quit: &AtomicBool,
    send: &dyn Fn(Progress),
) -> Result<(), String> {
    send(Progress::Starting("Starting".into()));
    std::fs::create_dir_all(&config.data_dir).map_err(|e| format!("{}: {e}", config.data_dir.display()))?;
    let (core, events) = CoreClient::spawn(SpawnOptions {
        executable: &config.core,
        data_dir: Some(&config.data_dir),
        shell_version: env!("CARGO_PKG_VERSION"),
        diagnostics: Some(core_log(&config.data_dir, config.verbose)?),
    })
    .map_err(|e| format!("Could not start the GeForce NOW core: {e}"))?;
    let core = Arc::new(core);
    forward_events(events, art_tx);
    art::spawn(Arc::clone(&core), art, updates.clone());

    let call = |method: &str, params: Value, secs: u64| {
        core.request(method, params, Duration::from_secs(secs)).map_err(|e| format!("{method}: {e}"))
    };
    loop {
        let session = signed_in_session(&call, quit, send)?;
        // The core compares this scope by exact equality against its own canonical
        // {generation, providerIdpId, userId} when a game is launched, so it must carry those
        // three fields and nothing else. The provider's display name is passed separately.
        let scope = session_scope(&session);
        // Shown in Settings so the user can confirm which provider the session uses. A service
        // name (for example "NVIDIA" or "Digevo"), not account data, and never sent to the core.
        let provider_name = session_provider_name(&session);
        let user = session["session"]["user"]["displayName"].as_str().unwrap_or("").to_owned();
        let (sign_out, sign_outs) = std::sync::mpsc::channel();
        send(Progress::SignedIn { core: Arc::clone(&core), user, provider: provider_name, scope, sign_out });
        send(Progress::Library(library(&call)?));
        // Codes stand in for names until (or unless) these arrive.
        match call("catalog.definitions.get", json!({}), 30) {
            Ok(definitions) => send(Progress::Genres(genre_names(&definitions))),
            Err(error) => eprintln!("genre names: {error}"),
        }
        // The UI holds the only sender, so this ends when the app does.
        if sign_outs.recv().is_err() {
            return Ok(());
        }
        send(Progress::Starting("Signing out".into()));
        // All saved accounts, not just this one: plain logout switches to another saved
        // account instead of asking for a new sign-in.
        call("auth.accounts.logoutAll", json!({}), 30)?;
    }
}

fn forward_events(events: Receiver<CoreEvent>, art: Sender<art::Message>) {
    let forward = move || {
        for event in events {
            if event.name == "artwork.ready" {
                let url = event.payload["sourceUrl"].as_str().unwrap_or("").to_owned();
                let path = event.payload["filePath"].as_str().map(str::to_owned);
                if art.send(art::Message::Ready { url, path }).is_err() {
                    return;
                }
            }
        }
    };
    if let Err(error) = std::thread::Builder::new().name("gfn-core-events".into()).spawn(forward) {
        eprintln!("core event thread: {error}");
    }
}

/// Core diagnostics go to a file: they can carry account identifiers that should not end up in
/// terminal scrollback.
fn core_log(data_dir: &Path, echo: bool) -> Result<Box<dyn FnMut(&str) + Send>, String> {
    use std::io::Write;
    let path = data_dir.join("core.log");
    let mut file = std::fs::File::create(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    println!("core diagnostics: {}", path.display());
    Ok(Box::new(move |line| {
        let _ = writeln!(file, "{line}");
        if echo {
            eprintln!("core: {line}");
        }
    }))
}

type Call<'a> = dyn Fn(&str, Value, u64) -> Result<Value, String> + 'a;

fn signed_in_session(call: &Call<'_>, quit: &AtomicBool, send: &dyn Fn(Progress)) -> Result<Value, String> {
    let current = call("auth.session.get", json!({}), 10)?;
    if !current["session"].is_null() {
        return Ok(current);
    }
    let provider = choose_provider(call, quit, send)?;
    let start_params = match &provider {
        Some(idp) => json!({ "providerIdpId": idp }),
        None => json!({}),
    };
    let attempt = call("auth.device.start", start_params, 30)?;
    let attempt_id = attempt["attemptId"].clone();
    let text = |key: &str| attempt[key].as_str().unwrap_or("").to_owned();
    send(Progress::SignIn {
        code: text("userCode"),
        uri: text("verificationUri"),
        uri_complete: text("verificationUriComplete"),
    });
    let mut wait = Duration::from_secs(attempt["intervalSeconds"].as_u64().unwrap_or(5));
    loop {
        if sleep_unless_quit(wait, quit) {
            let _ = call("auth.device.cancel", json!({"attemptId": attempt_id}), 10);
            return Err("Sign-in was cancelled".into());
        }
        let poll = call("auth.device.poll", json!({"attemptId": attempt_id}), 30)?;
        match poll["status"].as_str() {
            Some("authorized") => break,
            Some("pending" | "slow_down") => {
                wait = Duration::from_millis(poll["retryAfterMs"].as_u64().unwrap_or(5000).max(1000));
            }
            other => {
                return Err(format!("Sign-in ended ({}): {}", other.unwrap_or("?"), poll["message"].as_str().unwrap_or("")));
            }
        }
    }
    send(Progress::Starting("Signing in".into()));
    call("auth.device.complete", json!({"attemptId": attempt_id, "staySignedIn": true}), 30)
}

/// Picks the sign-in provider before the device-code flow. With a single provider and healthy
/// discovery it returns straight away (the original NVIDIA-only path); otherwise it asks the UI
/// and waits. Returns the chosen `idpId`, or `None` to let the core use its own default.
fn choose_provider(call: &Call<'_>, quit: &AtomicBool, send: &dyn Fn(Progress)) -> Result<Option<String>, String> {
    loop {
        if quit.load(std::sync::atomic::Ordering::Relaxed) {
            return Err("Sign-in was cancelled".into());
        }
        let (providers, default, degraded) = discover_providers(call)?;
        // One provider and a complete list: nothing to choose, keep the direct sign-in.
        if providers.len() <= 1 && degraded.is_none() {
            return Ok(providers.into_iter().next().map(|provider| provider.idp_id));
        }
        let (reply, answer) = std::sync::mpsc::channel();
        send(Progress::ChooseProvider { providers, default, degraded, reply });
        match answer.recv() {
            Ok(ProviderPrompt::Pick(idp)) => return Ok(Some(idp)),
            Ok(ProviderPrompt::Retry) => continue,
            Ok(ProviderPrompt::Cancel) | Err(_) => return Err("Sign-in was cancelled".into()),
        }
    }
}

/// The providers `auth.providers.list` reports, the default's `idpId`, and a message when the
/// list came back degraded (discovery failed and only cached or fallback entries remain). A
/// degraded list is surfaced to the user rather than used to sign in silently.
fn discover_providers(call: &Call<'_>) -> Result<(Vec<ProviderChoice>, Option<String>, Option<String>), String> {
    let discovery = call("auth.providers.list", json!({}), 30)?;
    let providers = discovery["providers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|provider| {
            let idp_id = provider["idpId"].as_str()?.to_owned();
            let code = provider["code"].as_str().unwrap_or_default().to_owned();
            let display_name = provider["displayName"]
                .as_str()
                .filter(|name| !name.is_empty())
                .map_or_else(|| code.clone(), str::to_owned);
            Some(ProviderChoice { idp_id, code, display_name })
        })
        .collect::<Vec<_>>();
    let default = discovery["defaultProviderIdpId"].as_str().map(str::to_owned);
    let degraded = (discovery["discovery"]["state"] == "degraded").then(|| {
        discovery["discovery"]["message"]
            .as_str()
            .filter(|message| !message.is_empty())
            .unwrap_or("The sign-in provider list couldn't be loaded.")
            .to_owned()
    });
    Ok((providers, default, degraded))
}

/// The launch/account scope the shell sends with each request. The core matches it by exact
/// equality against its own `{generation, providerIdpId, userId}`, so this must carry exactly
/// those three fields: any extra key makes `session.create` fail with "different account context".
fn session_scope(session: &Value) -> Value {
    json!({
        "generation": session["generation"],
        "userId": session["session"]["user"]["userId"],
        "providerIdpId": session["session"]["provider"]["idpId"],
    })
}

/// The provider's display name for the Settings line ("NVIDIA", "Digevo"), falling back to its
/// code. Kept out of the scope so it never reaches the core.
fn session_provider_name(session: &Value) -> String {
    let provider = &session["session"]["provider"];
    provider["displayName"]
        .as_str()
        .filter(|name| !name.is_empty())
        .or_else(|| provider["code"].as_str())
        .unwrap_or("")
        .to_owned()
}

const PAGE: u64 = 100;
const MAX_GAMES: usize = 1000;

fn library(call: &Call<'_>) -> Result<Vec<Game>, String> {
    // The shell names the traversal; the core binds every continuation page to it.
    let started = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    let traversal = format!("{}:{}", started.as_millis(), std::process::id());
    let mut games = Vec::new();
    let mut params = json!({"limit": PAGE, "cursor": "", "traversalId": traversal, "catalogRevision": null, "catalogContext": ""});
    loop {
        let page = call("catalog.library.list", params.clone(), 60)?;
        games.extend(page["games"].as_array().into_iter().flatten().map(game));
        if page["hasNextPage"] != true || games.len() >= MAX_GAMES {
            return Ok(games);
        }
        params = json!({
            "limit": PAGE,
            "cursor": page["nextCursor"],
            "traversalId": traversal,
            "catalogRevision": page["catalogRevision"],
            "catalogContext": page["catalogContext"],
        });
    }
}

fn genre_names(definitions: &Value) -> HashMap<String, String> {
    definitions["genres"]["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| Some((item["genre"].as_str()?.to_owned(), item["label"].as_str()?.to_owned())))
        .collect()
}

fn game(value: &Value) -> Game {
    let text = |v: &Value| v.as_str().filter(|s| !s.is_empty()).map(str::to_owned);
    let title = text(&value["title"]).unwrap_or_else(|| "Untitled".into());
    Game {
        app_id: value["id"].clone(),
        art: text(&value["imageUrl"]).or_else(|| text(&value["keyArtUrl"])).or_else(|| text(&value["heroImageUrl"])),
        genres: value["genres"].as_array().into_iter().flatten().filter_map(text).collect(),
        search_text: text(&value["searchText"]).unwrap_or_else(|| title.to_lowercase()),
        title,
        description: text(&value["description"]).map(|d| d.trim().to_owned()),
        rating: rating(&value["contentRatings"]),
        released: text(&value["releaseDate"]),
        last_played: text(&value["lastPlayed"]),
        publisher: text(&value["publisherName"]),
        developer: text(&value["developerName"]),
        hero: text(&value["heroImageUrl"]),
        screenshots: value["screenshotUrls"].as_array().into_iter().flatten().filter_map(text).collect(),
        variants: value["variants"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|v| {
                Some(Variant {
                    id: text(&v["id"])?,
                    store: text(&v["store"]).unwrap_or_default(),
                    selected: v["librarySelected"] == true,
                    in_library: v["inLibrary"] == true,
                    hdr: v["hdr"] == true,
                    rtx: v["rtx"] == true,
                    reflex: v["reflex"] == true,
                })
            })
            .collect(),
    }
}

/// PEGI where the game has it (this app's users are mostly in Europe), otherwise the first rating.
fn rating(ratings: &Value) -> Option<String> {
    let ratings = ratings.as_array()?;
    let rating = ratings.iter().find(|r| r["system"] == "PEGI").or(ratings.first())?;
    let (system, category) = (rating["system"].as_str()?, rating["category"].as_str()?);
    let category = category.strip_prefix(system).map_or(category, |rest| rest.trim_start_matches(['_', ' ']));
    Some(format!("{system} {category}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn library_entries_keep_genres_search_text_and_hdr() {
        let game = game(&json!({
            "id": "cms-1", "title": "Cyberpunk 2077", "genres": ["ACTION", "RPG"], "searchText": "cyberpunk 2077 cd projekt red steam",
            "variants": [{"id": "1001", "store": "STEAM", "librarySelected": true, "inLibrary": true, "hdr": true}],
        }));
        assert_eq!(game.genres, ["ACTION", "RPG"]);
        assert!(game.search_text.contains("projekt"));
        assert!(game.hdr());
        assert_eq!(game.variants[0].store, "STEAM");
        let bare = super::game(&json!({"id": "cms-2", "title": "Portal 2", "variants": [{"id": "620"}]}));
        assert_eq!(bare.search_text, "portal 2");
        assert!(!bare.hdr());
    }

    #[test]
    fn detail_fields_and_the_pegi_rating_are_kept() {
        let game = game(&json!({
            "id": "cms-1", "title": "Cyberpunk 2077", "description": " Night City. ", "releaseDate": "2020-12-10T00:00:00.000000+0000",
            "publisherName": "CD PROJEKT RED", "heroImageUrl": "https://img/hero", "screenshotUrls": ["https://img/1", "", "https://img/2"],
            "contentRatings": [{"system": "ESRB", "category": "M"}, {"system": "PEGI", "category": "PEGI_18"}],
        }));
        assert_eq!(game.description.as_deref(), Some("Night City."));
        assert_eq!(game.rating.as_deref(), Some("PEGI 18"));
        assert_eq!(game.released.as_deref(), Some("2020-12-10T00:00:00.000000+0000"));
        assert_eq!(game.screenshots, ["https://img/1", "https://img/2"]);
        assert_eq!(rating(&json!([{"system": "ESRB", "category": "M"}])).as_deref(), Some("ESRB M"));
        assert_eq!(rating(&json!([])), None);
    }

    #[test]
    fn the_store_picker_offers_owned_versions_and_moves_the_launch() {
        let mut game = game(&json!({"id": "cms-1", "title": "T", "variants": [
            {"id": "1", "store": "STEAM", "librarySelected": true, "inLibrary": true},
            {"id": "2", "store": "EPIC", "inLibrary": false},
            {"id": "3", "store": "XBOX", "inLibrary": true},
        ]}));
        assert_eq!(game.owned_variants(), [0, 2]);
        game.select_variant(2);
        assert_eq!(game.launch_variant().map(|v| v.id.as_str()), Some("3"));
    }

    #[test]
    fn genre_names_come_from_the_definitions_section() {
        let names = genre_names(&json!({"genres": {"metadataKind": "genres", "items": [{"genre": "RPG", "label": "Role-Playing"}, {"genre": "X"}]}}));
        assert_eq!(names, HashMap::from([("RPG".to_owned(), "Role-Playing".to_owned())]));
    }

    #[test]
    fn session_scope_carries_only_the_core_canonical_fields() {
        // The core builds its scope as {generation, providerIdpId, userId} and compares by exact
        // equality on launch; any extra key breaks session.create ("different account context").
        let session = json!({
            "generation": 7,
            "session": {
                "user": {"userId": "u-123", "displayName": "Someone"},
                "provider": {"idpId": "dg", "code": "DIGEVO", "displayName": "Digevo"},
            },
        });
        let scope = session_scope(&session);
        let object = scope.as_object().expect("scope is a JSON object");
        let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, ["generation", "providerIdpId", "userId"]);
        assert_eq!(scope["providerIdpId"], json!("dg"));
        assert_eq!(scope["userId"], json!("u-123"));
        assert_eq!(scope["generation"], json!(7));
        // No provider code or display name leaks into the scope.
        assert!(scope.get("providerCode").is_none());
        assert!(scope.get("providerDisplayName").is_none());
    }

    #[test]
    fn session_provider_name_prefers_display_name_then_code() {
        let with_name = json!({"session": {"provider": {"code": "DIGEVO", "displayName": "Digevo"}}});
        assert_eq!(session_provider_name(&with_name), "Digevo");
        let code_only = json!({"session": {"provider": {"code": "DIGEVO", "displayName": ""}}});
        assert_eq!(session_provider_name(&code_only), "DIGEVO");
        let bare = json!({"session": {"provider": {}}});
        assert_eq!(session_provider_name(&bare), "");
    }

    #[test]
    fn discover_providers_parses_the_list_and_default() {
        let call = |_method: &str, _params: Value, _secs: u64| -> Result<Value, String> {
            Ok(json!({
                "providers": [
                    {"idpId": "nv", "code": "NVIDIA", "displayName": "NVIDIA"},
                    {"idpId": "dg", "code": "DIGEVO", "displayName": "Digevo"},
                ],
                "defaultProviderIdpId": "nv",
                "discovery": {"state": "ready", "message": null},
            }))
        };
        let (providers, default, degraded) = discover_providers(&call).unwrap();
        assert_eq!(providers.len(), 2);
        assert_eq!(providers[1].idp_id, "dg");
        assert_eq!(providers[1].display_name, "Digevo");
        assert_eq!(default.as_deref(), Some("nv"));
        assert!(degraded.is_none());
    }

    #[test]
    fn discover_providers_falls_back_display_name_to_code_and_flags_degraded() {
        let call = |_: &str, _: Value, _: u64| -> Result<Value, String> {
            Ok(json!({
                "providers": [{"idpId": "nv", "code": "NVIDIA", "displayName": ""}],
                "defaultProviderIdpId": "nv",
                "discovery": {"state": "degraded", "message": "Provider discovery failed"},
            }))
        };
        let (providers, _default, degraded) = discover_providers(&call).unwrap();
        assert_eq!(providers[0].display_name, "NVIDIA");
        assert_eq!(degraded.as_deref(), Some("Provider discovery failed"));
    }

    #[test]
    fn choose_provider_takes_the_only_provider_without_prompting() {
        let call = |_: &str, _: Value, _: u64| -> Result<Value, String> {
            Ok(json!({
                "providers": [{"idpId": "nv", "code": "NVIDIA", "displayName": "NVIDIA"}],
                "defaultProviderIdpId": "nv",
                "discovery": {"state": "ready"},
            }))
        };
        let quit = AtomicBool::new(false);
        let prompted = std::cell::Cell::new(false);
        let send = |_: Progress| prompted.set(true);
        let chosen = choose_provider(&call, &quit, &send).unwrap();
        assert_eq!(chosen.as_deref(), Some("nv"));
        assert!(!prompted.get(), "a single provider must not prompt the user");
    }

    #[test]
    fn choose_provider_prompts_when_several_and_returns_the_pick() {
        let call = |_: &str, _: Value, _: u64| -> Result<Value, String> {
            Ok(json!({
                "providers": [
                    {"idpId": "nv", "code": "NVIDIA", "displayName": "NVIDIA"},
                    {"idpId": "dg", "code": "DIGEVO", "displayName": "Digevo"},
                ],
                "defaultProviderIdpId": "nv",
                "discovery": {"state": "ready"},
            }))
        };
        let quit = AtomicBool::new(false);
        let send = |progress: Progress| {
            if let Progress::ChooseProvider { providers, reply, .. } = progress {
                let partner = providers.iter().find(|p| p.code == "DIGEVO").unwrap().idp_id.clone();
                reply.send(ProviderPrompt::Pick(partner)).unwrap();
            }
        };
        let chosen = choose_provider(&call, &quit, &send).unwrap();
        assert_eq!(chosen.as_deref(), Some("dg"));
    }

    #[test]
    fn choose_provider_prompts_on_degraded_discovery_even_with_one_provider() {
        let call = |_: &str, _: Value, _: u64| -> Result<Value, String> {
            Ok(json!({
                "providers": [{"idpId": "nv", "code": "NVIDIA", "displayName": "NVIDIA"}],
                "defaultProviderIdpId": "nv",
                "discovery": {"state": "degraded", "message": "unreachable"},
            }))
        };
        let quit = AtomicBool::new(false);
        let prompted = std::cell::Cell::new(false);
        let send = |progress: Progress| {
            if let Progress::ChooseProvider { degraded, reply, .. } = progress {
                prompted.set(degraded.is_some());
                reply.send(ProviderPrompt::Cancel).unwrap();
            }
        };
        let result = choose_provider(&call, &quit, &send);
        assert!(prompted.get(), "degraded discovery must not sign in silently");
        assert!(result.is_err());
    }
}
