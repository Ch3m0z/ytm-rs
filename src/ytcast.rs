//! Cast from the YouTube Music (and YouTube) apps on a phone: this computer shows up in
//! their cast menu the way a TV with the YouTube app does, under the computer's name.
//!
//! Three parts, all on one thread of their own while Settings › Connections › Cast from
//! phones is on:
//!
//! - SSDP (UDP multicast on port 1900) answers the phones' searches for DIAL devices,
//!   and says the computer is here every minute.
//! - A small DIAL server (HTTP on [`HTTP_PORT`]) describes the device and its "YouTube"
//!   app. A phone casting to it posts a pairing code there.
//! - YouTube's Lounge API: the computer registers as a screen ("LOUNGE_SCREEN") and
//!   keeps a long poll open to YouTube's servers. The pairing code joins the phone to
//!   that screen; from then on what the phone asks for (play this queue, pause, seek,
//!   volume) comes down the poll, and what plays here goes back up to the phone.
//!
//! Commands go to the UI as [`crate::remote::Cmd`]s, the same the Stream Deck socket
//! sends, and the UI's [`Snapshot`] of what's playing is what the phones are told.
//!
//! The YouTube app's screens use theme `cl` and YouTube Music's `m`. Each has a screen
//! of its own, both kept connected; the one a phone last cast from answers.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, Sender, unbounded};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::{mpsc, oneshot, watch};

use crate::remote::{Cmd, Snapshot};

/// The DIAL server's port, on every interface.
pub const HTTP_PORT: u16 = 26542;

const SSDP_ADDR: Ipv4Addr = Ipv4Addr::new(239, 255, 255, 250);
const SSDP_PORT: u16 = 1900;
const DIAL_SERVICE: &str = "urn:dial-multiscreen-org:service:dial:1";
const DIAL_DEVICE: &str = "urn:dial-multiscreen-org:device:dial:1";

const BIND_URL: &str = "https://www.youtube.com/api/lounge/bc/bind";
/// With a secret, which YouTube asks every screen for since December 2026: a screen
/// without one is turned down, and the YouTube Music app ignores it.
const SCREEN_ID_URL: &str = "https://www.youtube.com/api/lounge/pairing/generate_screen_id?enable_screen_id_secret_generation=true";
const TOKEN_URL: &str = "https://www.youtube.com/api/lounge/pairing/get_lounge_token_batch";
const REGISTER_CODE_URL: &str = "https://www.youtube.com/api/lounge/pairing/register_pairing_code";
const GET_CODE_URL: &str = "https://www.youtube.com/api/lounge/pairing/get_pairing_code?ctx=pair";

/// What the screens call themselves to YouTube.
const SCREEN_APP: &str = "ytcr";
const BRAND: &str = "ytm-rs";
const MODEL: &str = "Windows PC";

/// Themes: the YouTube app's and YouTube Music's.
const THEMES: [&str; 2] = ["cl", "m"];

/// Player states as the Lounge API numbers them.
const STATE_PLAYING: i32 = 1;
const STATE_PAUSED: i32 = 2;
const STATE_LOADING: i32 = 3;
const STATE_IDLE: i32 = -1;

/// Longest a request to the DIAL server may be.
const MAX_REQUEST: usize = 16 * 1024;

/// How it's going, for the setting's description.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum Status {
    #[default]
    Off,
    Starting,
    /// Ready to be cast to, under this name.
    Ready(String),
    Failed(String),
}

pub struct Cast {
    cmds: Receiver<Cmd>,
    cmd_tx: Sender<Cmd>,
    state: watch::Sender<Snapshot>,
    stop: Option<oneshot::Sender<()>>,
    /// Phones connected now, over both screens.
    senders: Arc<AtomicUsize>,
    status: Arc<Mutex<Status>>,
    /// "Link with TV code": the last code asked for, and asking for one.
    code: Arc<Mutex<Option<String>>>,
    code_ask: Option<mpsc::UnboundedSender<()>>,
}

impl Cast {
    pub fn new() -> Self {
        let (cmd_tx, cmds) = unbounded();
        let (state, rx) = watch::channel(Snapshot::default());
        drop(rx);
        Self {
            cmds,
            cmd_tx,
            state,
            stop: None,
            senders: Arc::default(),
            status: Arc::default(),
            code: Arc::default(),
            code_ask: None,
        }
    }

    pub fn is_running(&self) -> bool {
        self.stop.is_some()
    }

    /// Whether a phone is connected, which the position is sent to as it moves.
    pub fn has_senders(&self) -> bool {
        self.is_running() && self.senders.load(Ordering::Relaxed) > 0
    }

    pub fn senders(&self) -> usize {
        if self.is_running() { self.senders.load(Ordering::Relaxed) } else { 0 }
    }

    pub fn status(&self) -> Status {
        if !self.is_running() {
            return Status::Off;
        }
        self.status.lock().unwrap().clone()
    }

    /// The TV code last fetched (see [`Self::ask_code`]).
    pub fn code(&self) -> Option<String> {
        self.code.lock().unwrap().clone()
    }

    /// Fetch a "Link with TV code" code: typed into the YouTube app (Settings › Watch on
    /// TV), it links that account's apps to this computer from any network.
    pub fn ask_code(&self) {
        if let Some(ask) = &self.code_ask {
            let _ = ask.send(());
        }
    }

    /// Start, kept going until [`Self::stop`]. `data_dir` keeps the screens' ids, so the
    /// phones that linked to this computer find it again after a restart.
    pub fn start(&mut self, data_dir: PathBuf, wake: impl Fn() + Send + Sync + 'static) {
        if self.stop.is_some() {
            return;
        }
        let (stop_tx, stop_rx) = oneshot::channel();
        let (code_tx, code_rx) = mpsc::unbounded_channel();
        let cmd_tx = self.cmd_tx.clone();
        let state = self.state.subscribe();
        let senders = self.senders.clone();
        let status = self.status.clone();
        let code = self.code.clone();
        *status.lock().unwrap() = Status::Starting;
        let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(wake);
        let spawned = std::thread::Builder::new().name("ytcast".into()).spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(rt) => rt,
                Err(e) => {
                    log::warn!("cast: {e}");
                    *status.lock().unwrap() = Status::Failed(e.to_string());
                    return;
                }
            };
            let ctx = Ctx { data_dir, cmds: cmd_tx, wake, senders, status: status.clone(), code };
            rt.block_on(async move {
                tokio::select! {
                    _ = stop_rx => {}
                    _ = run(ctx, state, code_rx) => {}
                }
            });
        });
        if let Err(e) = spawned {
            log::warn!("cast: {e}");
            return;
        }
        self.stop = Some(stop_tx);
        self.code_ask = Some(code_tx);
    }

    pub fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.code_ask = None;
        self.senders.store(0, Ordering::Relaxed);
        *self.code.lock().unwrap() = None;
    }

    /// Tell the phones about `snap`, if it differs from the last one.
    pub fn publish(&self, snap: &Snapshot) {
        self.state.send_if_modified(|cur| {
            if *cur == *snap {
                false
            } else {
                *cur = snap.clone();
                true
            }
        });
    }

    pub fn drain(&self) -> Vec<Cmd> {
        self.cmds.try_iter().collect()
    }
}

impl Drop for Cast {
    fn drop(&mut self) {
        self.stop();
    }
}

/// What every part of the thread shares.
struct Ctx {
    data_dir: PathBuf,
    cmds: Sender<Cmd>,
    wake: Arc<dyn Fn() + Send + Sync>,
    senders: Arc<AtomicUsize>,
    status: Arc<Mutex<Status>>,
    code: Arc<Mutex<Option<String>>>,
}

/// Kept in `cast.json` in the data folder.
#[derive(Default, Serialize, Deserialize)]
struct Stored {
    /// The DIAL device's UDN.
    #[serde(default)]
    uuid: String,
    /// By theme.
    #[serde(default)]
    screens: HashMap<String, StoredScreen>,
}

#[derive(Default, Clone, Serialize, Deserialize)]
struct StoredScreen {
    #[serde(default)]
    screen_id: String,
    /// The screen id's secret. A screen saved without one is made again.
    #[serde(default)]
    secret: String,
    #[serde(default)]
    device_id: String,
}

fn stored_path(dir: &std::path::Path) -> PathBuf {
    dir.join("cast.json")
}

fn load_stored(dir: &std::path::Path) -> Stored {
    std::fs::read(stored_path(dir)).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default()
}

fn save_stored(dir: &std::path::Path, s: &Stored) {
    if let Ok(text) = serde_json::to_vec_pretty(s) {
        let _ = std::fs::create_dir_all(dir);
        if let Err(e) = std::fs::write(stored_path(dir), text) {
            log::warn!("cast: saving {}: {e}", stored_path(dir).display());
        }
    }
}

/// A random lowercase hex string, `n` long.
fn random_hex(n: usize) -> String {
    use std::hash::{BuildHasher, Hasher};
    let mut out = String::with_capacity(n + 16);
    while out.len() < n {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u128(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0));
        h.write_usize(out.len());
        out.push_str(&format!("{:016x}", h.finish()));
    }
    out.truncate(n);
    out
}

fn random_uuid() -> String {
    let h = random_hex(32);
    format!("{}-{}-4{}-a{}-{}", &h[0..8], &h[8..12], &h[13..16], &h[17..20], &h[20..32])
}

/// The name the phones show: the computer's.
pub fn device_name() -> String {
    let name = std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .ok()
        .map(|n| n.trim().to_owned())
        .filter(|n| !n.is_empty())
        .or_else(|| std::fs::read_to_string("/etc/hostname").ok().map(|n| n.trim().to_owned()).filter(|n| !n.is_empty()));
    name.unwrap_or_else(|| "ytm-rs".to_owned())
}

async fn run(ctx: Ctx, state: watch::Receiver<Snapshot>, mut code_rx: mpsc::UnboundedReceiver<()>) {
    let mut stored = load_stored(&ctx.data_dir);
    if stored.uuid.is_empty() {
        stored.uuid = random_uuid();
    }
    for theme in THEMES {
        let s = stored.screens.entry(theme.to_owned()).or_default();
        if s.device_id.is_empty() {
            s.device_id = random_uuid();
        }
    }
    save_stored(&ctx.data_dir, &stored);
    let stored = Arc::new(Mutex::new(stored));

    let name = device_name();
    let http = match reqwest::Client::builder().connect_timeout(Duration::from_secs(15)).build() {
        Ok(c) => c,
        Err(e) => {
            *ctx.status.lock().unwrap() = Status::Failed(e.to_string());
            return;
        }
    };
    let ctx = Arc::new(ctx);
    let shared = Arc::new(Shared {
        ctx: ctx.clone(),
        name: name.clone(),
        http,
        stored: stored.clone(),
        active: Mutex::new(None),
        list: Mutex::new(CastList::default()),
        snap: Mutex::new(Snapshot::default()),
        cpn: random_hex(16),
        sessions: Mutex::new(Vec::new()),
    });

    let mut sessions = Vec::new();
    for theme in THEMES {
        let (out_tx, out_rx) = mpsc::unbounded_channel();
        let s = Arc::new(Session::new(theme, shared.clone(), out_tx));
        shared.sessions.lock().unwrap().push(s.clone());
        sessions.push((s, out_rx));
    }

    let uuid = stored.lock().unwrap().uuid.clone();
    let mut tasks = tokio::task::JoinSet::new();
    match TcpListener::bind((Ipv4Addr::UNSPECIFIED, HTTP_PORT)).await {
        Ok(listener) => {
            log::info!("cast: DIAL on port {HTTP_PORT} as \"{name}\"");
            tasks.spawn(serve_dial(listener, shared.clone(), uuid.clone()));
        }
        Err(e) => {
            log::warn!("cast: DIAL server on port {HTTP_PORT}: {e}");
            *ctx.status.lock().unwrap() = Status::Failed(format!("port {HTTP_PORT}: {e}"));
            return;
        }
    }
    tasks.spawn(ssdp(uuid.clone()));
    tasks.spawn(ssdp_alive(uuid));
    for (s, out_rx) in sessions {
        tasks.spawn(s.clone().send_loop(out_rx));
        tasks.spawn(s.run());
    }
    tasks.spawn(forward_state(shared.clone(), state));
    let codes = shared.clone();
    tasks.spawn(async move {
        while code_rx.recv().await.is_some() {
            let code = codes.pairing_code().await;
            match code {
                Ok(code) => {
                    *codes.ctx.code.lock().unwrap() = Some(code);
                }
                Err(e) => log::warn!("cast: TV code: {e:#}"),
            }
            (codes.ctx.wake)();
        }
    });
    *ctx.status.lock().unwrap() = Status::Ready(name);
    (ctx.wake)();
    while tasks.join_next().await.is_some() {}
}

/// The queue a phone cast, as it last said.
#[derive(Default, Clone)]
struct CastList {
    ids: Vec<String>,
    list_id: Option<String>,
    /// Where in `ids` the song asked for last is.
    index: usize,
    ctt: Option<String>,
    params: Option<String>,
}

struct Shared {
    ctx: Arc<Ctx>,
    name: String,
    http: reqwest::Client,
    stored: Arc<Mutex<Stored>>,
    /// The theme of the screen a phone last connected to or cast from: the one told about
    /// playback.
    active: Mutex<Option<&'static str>>,
    list: Mutex<CastList>,
    /// What's playing, as last heard from the UI.
    snap: Mutex<Snapshot>,
    /// A "client playback nonce" for the phones.
    cpn: String,
    sessions: Mutex<Vec<Arc<Session>>>,
}

impl Shared {
    fn session(&self, theme: &str) -> Option<Arc<Session>> {
        self.sessions.lock().unwrap().iter().find(|s| s.theme == theme).cloned()
    }

    fn active_session(&self) -> Option<Arc<Session>> {
        let theme = (*self.active.lock().unwrap())?;
        self.session(theme)
    }

    fn set_active(&self, theme: &'static str) {
        let mut a = self.active.lock().unwrap();
        if *a != Some(theme) {
            log::info!("cast: phones on the \"{theme}\" screen are in charge");
            *a = Some(theme);
        }
    }

    fn count_senders(&self) {
        let n: usize = self.sessions.lock().unwrap().iter().map(|s| s.remotes.lock().unwrap().len()).sum();
        let before = self.ctx.senders.swap(n, Ordering::Relaxed);
        if before != n {
            (self.ctx.wake)();
        }
    }

    fn cmd(&self, cmd: Cmd) {
        log::debug!("cast: {cmd:?}");
        let _ = self.ctx.cmds.send(cmd);
        (self.ctx.wake)();
    }

    /// The "Link with TV code" code, from the YouTube app's screen.
    async fn pairing_code(&self) -> anyhow::Result<String> {
        let s = self.session("cl").ok_or_else(|| anyhow::anyhow!("no screen"))?;
        let (token, screen_id, secret, device_id) = {
            let b = s.bind.lock().unwrap();
            (b.token.clone(), b.screen_id.clone(), b.secret.clone().unwrap_or_default(), s.device_id.clone())
        };
        let (Some(token), Some(screen_id)) = (token, screen_id) else {
            anyhow::bail!("not connected to YouTube yet");
        };
        let form = [
            ("access_type", "permanent"),
            ("app", SCREEN_APP),
            ("lounge_token", token.as_str()),
            ("screen_id", screen_id.as_str()),
            ("screen_name", self.name.as_str()),
            ("device_id", device_id.as_str()),
            ("screenId", screen_id.as_str()),
            ("screenIdSecret", secret.as_str()),
            ("screen_id_secret", secret.as_str()),
            ("enforce_screen_id_secret_validation", "true"),
        ];
        let code = self.http.post(GET_CODE_URL).form(&form).send().await?.error_for_status()?.text().await?;
        let code = code.trim().to_owned();
        anyhow::ensure!(!code.is_empty() && code.len() < 64, "unexpected answer");
        // Shown in groups of three, as TVs do.
        let grouped = code.as_bytes().chunks(3).map(|c| String::from_utf8_lossy(c).into_owned()).collect::<Vec<_>>().join(" ");
        Ok(grouped)
    }

    /// The `nowPlaying` message for `snap`, with `state` instead of the snapshot's own.
    fn now_playing(&self, snap: &Snapshot, state: Option<i32>) -> Msg {
        let Some(id) = &snap.id else {
            return ("nowPlaying".into(), Vec::new());
        };
        let list = self.list.lock().unwrap().clone();
        let state = state.unwrap_or(if snap.playing { STATE_PLAYING } else { STATE_PAUSED });
        let mut p = vec![
            ("videoId".to_owned(), id.clone()),
            ("currentTime".to_owned(), snap.position.to_string()),
            ("duration".to_owned(), snap.duration.to_string()),
            ("cpn".to_owned(), self.cpn.clone()),
            ("loadedTime".to_owned(), snap.duration.to_string()),
            ("state".to_owned(), state.to_string()),
            ("seekableStartTime".to_owned(), "0".to_owned()),
            ("seekableEndTime".to_owned(), snap.duration.to_string()),
        ];
        if let Some(i) = list_index(&list, id) {
            if let Some(l) = &list.list_id {
                p.push(("listId".to_owned(), l.clone()));
            }
            p.push(("currentIndex".to_owned(), i.to_string()));
            if let Some(c) = &list.ctt {
                p.push(("ctt".to_owned(), c.clone()));
            }
            if let Some(c) = &list.params {
                p.push(("params".to_owned(), c.clone()));
            }
        }
        ("nowPlaying".into(), p)
    }

    fn state_change(&self, snap: &Snapshot) -> Msg {
        let state = if snap.id.is_none() {
            STATE_IDLE
        } else if snap.playing {
            STATE_PLAYING
        } else {
            STATE_PAUSED
        };
        (
            "onStateChange".into(),
            vec![
                ("state".to_owned(), state.to_string()),
                ("currentTime".to_owned(), snap.position.to_string()),
                ("duration".to_owned(), snap.duration.to_string()),
                ("loadedTime".to_owned(), snap.duration.to_string()),
                ("seekableStartTime".to_owned(), "0".to_owned()),
                ("seekableEndTime".to_owned(), snap.duration.to_string()),
                ("cpn".to_owned(), self.cpn.clone()),
            ],
        )
    }

    fn volume(&self, snap: &Snapshot) -> Msg {
        let v = (snap.volume * 100.0).round().clamp(0.0, 100.0) as u32;
        ("onVolumeChanged".into(), vec![("volume".to_owned(), v.to_string()), ("muted".to_owned(), (v == 0).to_string())])
    }

    fn prev_next(&self, snap: &Snapshot) -> Msg {
        let has_prev = snap.index.is_some_and(|i| i > 0);
        let has_next = !snap.up_next.is_empty();
        ("onHasPreviousNextChanged".into(), vec![("hasPrevious".to_owned(), has_prev.to_string()), ("hasNext".to_owned(), has_next.to_string())])
    }

    /// Everything a phone that just connected is told.
    fn full_state(&self) -> Vec<Msg> {
        let snap = self.snap.lock().unwrap().clone();
        vec![
            self.prev_next(&snap),
            self.now_playing(&snap, None),
            self.state_change(&snap),
            self.volume(&snap),
            ("onAutoplayModeChanged".into(), vec![("autoplayMode".to_owned(), "UNSUPPORTED".to_owned())]),
        ]
    }
}

/// Where `id` is in the cast list: at or after the last place asked for, else anywhere.
fn list_index(list: &CastList, id: &str) -> Option<usize> {
    if list.ids.get(list.index).is_some_and(|i| i == id) {
        return Some(list.index);
    }
    list.ids.iter().skip(list.index).position(|i| i == id).map(|p| p + list.index).or_else(|| list.ids.iter().position(|i| i == id))
}

/// A message to a phone: its name and payload.
type Msg = (String, Vec<(String, String)>);

/// The bind parameters of one screen's connection.
#[derive(Default)]
struct Bind {
    screen_id: Option<String>,
    secret: Option<String>,
    token: Option<String>,
    sid: Option<String>,
    gsessionid: Option<String>,
    rid: u64,
    aid: i64,
    ofs: u64,
}

struct Session {
    theme: &'static str,
    shared: Arc<Shared>,
    device_id: String,
    bind: Mutex<Bind>,
    out: mpsc::UnboundedSender<Vec<Msg>>,
    /// Phones connected: their device ids.
    remotes: Mutex<Vec<String>>,
    /// The bind is up (SID known).
    up: watch::Sender<bool>,
}

impl Session {
    fn new(theme: &'static str, shared: Arc<Shared>, out: mpsc::UnboundedSender<Vec<Msg>>) -> Self {
        let device_id = shared.stored.lock().unwrap().screens.get(theme).map(|s| s.device_id.clone()).unwrap_or_else(random_uuid);
        let saved = shared.stored.lock().unwrap().screens.get(theme).cloned().filter(|s| !s.screen_id.is_empty() && !s.secret.is_empty());
        let (screen_id, secret) = saved.map(|s| (s.screen_id, s.secret)).unzip();
        let (up, _) = watch::channel(false);
        Self {
            theme,
            shared,
            device_id,
            bind: Mutex::new(Bind { screen_id, secret, ..Default::default() }),
            out,
            remotes: Mutex::new(Vec::new()),
            up,
        }
    }

    fn send(&self, msgs: Vec<Msg>) {
        if !msgs.is_empty() {
            let _ = self.out.send(msgs);
        }
    }

    fn common(&self, b: &Bind) -> Vec<(&'static str, String)> {
        vec![
            ("device", "LOUNGE_SCREEN".to_owned()),
            ("id", self.device_id.clone()),
            ("obfuscatedGaiaId", String::new()),
            ("name", self.shared.name.clone()),
            ("app", SCREEN_APP.to_owned()),
            ("theme", self.theme.to_owned()),
            ("capabilities", "dsp,mic,dpa,ntb,mus".to_owned()),
            ("cst", "m".to_owned()),
            ("mdxVersion", "2".to_owned()),
            ("loungeIdToken", b.token.clone().unwrap_or_default()),
            ("VER", "8".to_owned()),
            ("v", "2".to_owned()),
            ("zx", random_hex(12)),
            ("t", "1".to_owned()),
            ("screenIdSecret", b.secret.clone().unwrap_or_default()),
            ("enforce_screen_id_secret_validation", "true".to_owned()),
        ]
    }

    fn device_info() -> String {
        serde_json::json!({
            "brand": BRAND,
            "model": MODEL,
            "year": 0,
            "os": "Windows",
            "osVersion": "10.0",
            "chipset": "",
            "clientName": "TVHTML5",
            "dialAdditionalDataSupportLevel": "unsupported",
            "mdxDialServerType": "MDX_DIAL_SERVER_TYPE_UNKNOWN",
        })
        .to_string()
    }

    fn url(params: Vec<(&'static str, String)>) -> String {
        let mut q = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in params {
            q.append_pair(k, &v);
        }
        format!("{BIND_URL}?{}", q.finish())
    }

    fn init_url(&self) -> String {
        let mut b = self.bind.lock().unwrap();
        let mut p = self.common(&b);
        p.push(("deviceInfo", Self::device_info()));
        p.push(("RID", b.rid.to_string()));
        p.push(("CVER", "1".to_owned()));
        b.rid += 1;
        Self::url(p)
    }

    fn rpc_url(&self) -> String {
        let b = self.bind.lock().unwrap();
        let mut p = self.common(&b);
        p.push(("RID", "rpc".to_owned()));
        p.push(("SID", b.sid.clone().unwrap_or_default()));
        p.push(("CI", "0".to_owned()));
        p.push(("AID", b.aid.to_string()));
        p.push(("gsessionid", b.gsessionid.clone().unwrap_or_default()));
        p.push(("TYPE", "xmlhttp".to_owned()));
        Self::url(p)
    }

    /// The URL and form to send `msgs` with.
    fn send_request(&self, msgs: &[Msg]) -> (String, Vec<(String, String)>) {
        let mut b = self.bind.lock().unwrap();
        let mut p = self.common(&b);
        p.push(("deviceInfo", Self::device_info()));
        p.push(("SID", b.sid.clone().unwrap_or_default()));
        p.push(("RID", b.rid.to_string()));
        p.push(("AID", b.aid.to_string()));
        p.push(("gsessionid", b.gsessionid.clone().unwrap_or_default()));
        b.rid += 1;
        let mut form = vec![("count".to_owned(), msgs.len().to_string()), ("ofs".to_owned(), b.ofs.to_string())];
        for (i, (name, payload)) in msgs.iter().enumerate() {
            form.push((format!("req{i}__sc"), name.clone()));
            for (k, v) in payload {
                form.push((format!("req{i}_{k}"), v.clone()));
            }
        }
        b.ofs += msgs.len() as u64;
        (Self::url(p), form)
    }

    /// Send what's queued, in order, once the bind is up.
    async fn send_loop(self: Arc<Self>, mut out: mpsc::UnboundedReceiver<Vec<Msg>>) {
        let mut up = self.up.subscribe();
        while let Some(mut msgs) = out.recv().await {
            // Several queued at once go together.
            while let Ok(more) = out.try_recv() {
                msgs.extend(more);
            }
            if !*up.borrow_and_update() {
                // Nobody would hear it before the bind: a phone gets the whole state when it
                // connects anyway.
                continue;
            }
            let (url, form) = self.send_request(&msgs);
            let names: Vec<&str> = msgs.iter().map(|(n, _)| n.as_str()).collect();
            log::debug!("cast ({}): sending {names:?}", self.theme);
            match self.shared.http.post(&url).form(&form).timeout(Duration::from_secs(15)).send().await {
                Ok(r) if r.status().is_success() => {}
                Ok(r) => log::info!("cast ({}): sending {names:?}: {}", self.theme, r.status()),
                Err(e) => log::info!("cast ({}): sending {names:?}: {e}", self.theme),
            }
        }
    }

    /// Stay connected to YouTube for as long as the thread runs.
    async fn run(self: Arc<Self>) {
        let mut wait = Duration::from_secs(2);
        loop {
            let started = Instant::now();
            match self.connect().await {
                Ok(()) => wait = Duration::from_secs(2),
                Err(e) => {
                    log::warn!("cast ({}): {e:#}", self.theme);
                    if started.elapsed() > Duration::from_secs(120) {
                        wait = Duration::from_secs(2);
                    }
                }
            }
            self.up.send_replace(false);
            self.remotes.lock().unwrap().clear();
            self.shared.count_senders();
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(Duration::from_secs(120));
        }
    }

    async fn screen_id(&self, fresh: bool) -> anyhow::Result<String> {
        if !fresh && let Some(id) = self.bind.lock().unwrap().screen_id.clone() {
            return Ok(id);
        }
        let v: Value = self.shared.http.get(SCREEN_ID_URL).timeout(Duration::from_secs(20)).send().await?.error_for_status()?.json().await?;
        let id = v["screenId"].as_str().map(str::trim).filter(|i| !i.is_empty() && i.len() < 200).ok_or_else(|| anyhow::anyhow!("no screen id in YouTube's answer"))?.to_owned();
        let secret = v["screenIdSecret"].as_str().filter(|s| !s.is_empty()).ok_or_else(|| anyhow::anyhow!("no screen id secret in YouTube's answer"))?.to_owned();
        log::info!("cast ({}): new screen", self.theme);
        {
            let mut b = self.bind.lock().unwrap();
            b.screen_id = Some(id.clone());
            b.secret = Some(secret.clone());
        }
        {
            let mut stored = self.shared.stored.lock().unwrap();
            let s = stored.screens.entry(self.theme.to_owned()).or_default();
            s.screen_id = id.clone();
            s.secret = secret;
            s.device_id = self.device_id.clone();
            save_stored(&self.shared.ctx.data_dir, &stored);
        }
        Ok(id)
    }

    /// The lounge token for `screen_id`, and how long until it should be fetched again.
    async fn token(&self, screen_id: &str) -> anyhow::Result<(String, Duration)> {
        let v: Value = self.shared.http.post(TOKEN_URL).form(&[("screen_ids", screen_id)]).timeout(Duration::from_secs(20)).send().await?.error_for_status()?.json().await?;
        let screen = &v["screens"][0];
        let token = screen["loungeToken"].as_str().filter(|t| !t.is_empty()).ok_or_else(|| anyhow::anyhow!("no lounge token in YouTube's answer"))?;
        let refresh = screen["refreshIntervalInMillis"].as_u64().or_else(|| screen["refreshIntervalMs"].as_u64()).unwrap_or(1_123_200_000);
        // Fetched again well before it runs out; never sooner than a minute.
        let refresh = Duration::from_millis(refresh).clamp(Duration::from_secs(60), Duration::from_secs(24 * 3600));
        Ok((token.to_owned(), refresh))
    }

    /// One connection: a screen and token, the bind, then long polls until the token is
    /// due again or YouTube drops the session.
    async fn connect(&self) -> anyhow::Result<()> {
        let had_id = self.bind.lock().unwrap().screen_id.is_some();
        let mut screen_id = self.screen_id(false).await?;
        let (token, refresh) = match self.token(&screen_id).await {
            Ok(t) => t,
            Err(e) if had_id => {
                log::info!("cast ({}): the saved screen has no token ({e:#}); making a new one", self.theme);
                screen_id = self.screen_id(true).await?;
                self.token(&screen_id).await?
            }
            Err(e) => return Err(e),
        };
        {
            let mut b = self.bind.lock().unwrap();
            b.token = Some(token);
            b.sid = None;
            b.gsessionid = None;
            b.rid = 41000 + (random_hex(4).chars().fold(0u64, |a, c| a * 16 + c.to_digit(16).unwrap_or(0) as u64) % 9000);
            b.aid = 3;
            b.ofs = 0;
        }
        let url = self.init_url();
        let resp = self.shared.http.post(&url).form(&[("count", "0")]).timeout(Duration::from_secs(20)).send().await?;
        if matches!(resp.status().as_u16(), 401 | 403) {
            // The screen (or its secret) isn't accepted any more: a new one next time.
            let mut b = self.bind.lock().unwrap();
            b.screen_id = None;
            b.secret = None;
            anyhow::bail!("YouTube turned the screen down ({})", resp.status());
        }
        let body = resp.error_for_status()?.bytes().await?;
        let mut buf = body.to_vec();
        let msgs = drain_messages(&mut buf);
        for m in &msgs {
            self.note(m);
        }
        anyhow::ensure!(self.bind.lock().unwrap().sid.is_some(), "YouTube didn't open a session");
        self.up.send_replace(true);
        log::info!("cast ({}): connected to YouTube", self.theme);
        for m in msgs {
            if m.name == "loungeStatus" {
                self.handle(m);
            }
        }
        let due = tokio::time::Instant::now() + refresh;
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(due) => {
                    log::info!("cast ({}): refreshing the lounge token", self.theme);
                    return Ok(());
                }
                polled = self.poll() => polled?,
            }
        }
    }

    /// One long poll, until YouTube ends it (which it does every few minutes).
    async fn poll(&self) -> anyhow::Result<()> {
        let url = self.rpc_url();
        let mut resp = self.shared.http.get(&url).send().await?;
        let status = resp.status();
        if !status.is_success() {
            // The session is gone (400, 404, 410): start over.
            anyhow::bail!("long poll: {status}");
        }
        let mut buf = Vec::new();
        loop {
            // YouTube sends a "noop" every half minute or so; silence means a dead line.
            let chunk = match tokio::time::timeout(Duration::from_secs(90), resp.chunk()).await {
                Ok(chunk) => chunk?,
                Err(_) => return Ok(()),
            };
            let Some(chunk) = chunk else { return Ok(()) };
            buf.extend_from_slice(&chunk);
            if buf.len() > 4 << 20 {
                anyhow::bail!("long poll: too much without a whole message");
            }
            for m in drain_messages(&mut buf) {
                self.note(&m);
                self.handle(m);
            }
        }
    }

    /// Bookkeeping every message gets: the session's ids, and the last one seen.
    fn note(&self, m: &Incoming) {
        let mut b = self.bind.lock().unwrap();
        match m.name.as_str() {
            "c" => {
                if let Some(sid) = m.args.first().and_then(Value::as_str) {
                    b.sid = Some(sid.to_owned());
                }
            }
            "S" => {
                if let Some(g) = m.args.first().and_then(Value::as_str) {
                    b.gsessionid = Some(g.to_owned());
                }
            }
            _ => {}
        }
        b.aid = b.aid.max(m.aid);
    }

    /// A message from YouTube: a phone connecting, or asking for something.
    fn handle(&self, m: Incoming) {
        let shared = &self.shared;
        let p = m.args.first().cloned().unwrap_or(Value::Null);
        let s = |k: &str| -> Option<String> {
            match &p[k] {
                Value::String(s) => Some(s.clone()),
                Value::Number(n) => Some(n.to_string()),
                Value::Bool(b) => Some(b.to_string()),
                _ => None,
            }
        };
        match m.name.as_str() {
            "c" | "S" | "noop" => {}
            "loungeStatus" => {
                let devices: Vec<Value> = s("devices").and_then(|d| serde_json::from_str(&d).ok()).unwrap_or_default();
                let remotes: Vec<String> = devices
                    .iter()
                    .filter(|d| d["type"].as_str() == Some("REMOTE_CONTROL"))
                    .filter_map(|d| d["id"].as_str().map(str::to_owned))
                    .collect();
                let joined = {
                    let mut r = self.remotes.lock().unwrap();
                    let joined = remotes.iter().any(|id| !r.contains(id));
                    *r = remotes;
                    joined
                };
                shared.count_senders();
                if joined {
                    shared.set_active(self.theme);
                    log::info!("cast ({}): a phone connected", self.theme);
                    self.send(shared.full_state());
                }
            }
            "remoteConnected" => {
                if let Some(id) = s("id") {
                    let mut r = self.remotes.lock().unwrap();
                    if !r.contains(&id) {
                        r.push(id);
                    }
                }
                shared.count_senders();
                shared.set_active(self.theme);
                log::info!("cast ({}): {} connected", self.theme, s("name").unwrap_or_default());
                self.send(shared.full_state());
            }
            "remoteDisconnected" => {
                if let Some(id) = s("id") {
                    self.remotes.lock().unwrap().retain(|r| *r != id);
                }
                shared.count_senders();
            }
            "getNowPlaying" => {
                let snap = shared.snap.lock().unwrap().clone();
                self.send(vec![shared.now_playing(&snap, None)]);
            }
            "getPartyGamesMode" => {
                self.send(vec![("onPartyGamesModeChanged".into(), vec![("isActive".to_owned(), "false".to_owned())])]);
            }
            "getVolume" => {
                let snap = shared.snap.lock().unwrap().clone();
                self.send(vec![shared.volume(&snap)]);
            }
            "setPlaylist" => {
                shared.set_active(self.theme);
                let ids: Vec<String> = s("videoIds").map(|v| v.split(',').filter(|i| !i.is_empty()).map(str::to_owned).collect()).unwrap_or_default();
                let video = s("videoId");
                let mut index = s("currentIndex").and_then(|i| i.parse::<usize>().ok()).unwrap_or(0);
                let ids = if ids.is_empty() { video.iter().cloned().collect() } else { ids };
                if let Some(v) = &video
                    && ids.get(index) != Some(v)
                {
                    index = ids.iter().position(|i| i == v).unwrap_or(0);
                }
                if ids.is_empty() {
                    return;
                }
                let start = s("currentTime").and_then(|t| t.parse::<f64>().ok()).filter(|t| t.is_finite() && *t > 0.0).unwrap_or(0.0);
                *shared.list.lock().unwrap() = CastList { ids: ids.clone(), list_id: s("listId"), index, ctt: s("ctt"), params: s("params") };
                // The phone waits to hear it's loading.
                let mut snap = shared.snap.lock().unwrap().clone();
                snap.id = Some(ids[index].clone());
                snap.position = start as u64;
                self.send(vec![shared.now_playing(&snap, Some(STATE_LOADING))]);
                shared.cmd(Cmd::CastPlay { ids, index, start: Duration::from_secs_f64(start) });
            }
            "updatePlaylist" => {
                let ids: Vec<String> = s("videoIds").map(|v| v.split(',').filter(|i| !i.is_empty()).map(str::to_owned).collect()).unwrap_or_default();
                {
                    let mut l = shared.list.lock().unwrap();
                    l.ids = ids.clone();
                    if let Some(id) = s("listId") {
                        l.list_id = Some(id);
                    }
                    let playing = shared.snap.lock().unwrap().id.clone();
                    if let Some(i) = playing.and_then(|p| l.ids.iter().position(|i| *i == p)) {
                        l.index = i;
                    }
                }
                if !ids.is_empty() {
                    shared.cmd(Cmd::CastUpdate { ids });
                }
                let snap = shared.snap.lock().unwrap().clone();
                self.send(vec![shared.now_playing(&snap, None), shared.prev_next(&snap)]);
            }
            "play" => shared.cmd(Cmd::Play),
            "pause" => shared.cmd(Cmd::Pause),
            "stopVideo" => shared.cmd(Cmd::Pause),
            "next" => shared.cmd(Cmd::Next),
            "previous" => shared.cmd(Cmd::Prev),
            "seekTo" => {
                if let Some(t) = s("newTime").and_then(|t| t.parse::<f64>().ok()).filter(|t| t.is_finite() && *t >= 0.0) {
                    shared.cmd(Cmd::Seek(Duration::from_secs_f64(t)));
                    // Answered right away, so the phone's bar doesn't jump back.
                    let mut snap = shared.snap.lock().unwrap().clone();
                    snap.position = t as u64;
                    self.send(vec![shared.state_change(&snap)]);
                }
            }
            "setVolume" => {
                let muted = s("muted").is_some_and(|m| m.eq_ignore_ascii_case("true"));
                if let Some(v) = s("volume").and_then(|v| v.parse::<f32>().ok()) {
                    let v = if muted { 0.0 } else { (v / 100.0).clamp(0.0, 1.0) };
                    shared.cmd(Cmd::SetVolume(v));
                    self.send(vec![("onVolumeChanged".into(), vec![("volume".to_owned(), ((v * 100.0).round() as u32).to_string()), ("muted".to_owned(), muted.to_string())])]);
                }
            }
            "setAutoplayMode" => {
                self.send(vec![("onAutoplayModeChanged".into(), vec![("autoplayMode".to_owned(), "UNSUPPORTED".to_owned())])]);
            }
            other => log::debug!("cast ({}): ignored {other}", self.theme),
        }
    }

    async fn register_code(&self, code: &str) -> anyhow::Result<()> {
        // A phone may cast before the screen is up: wait for it a little.
        let mut up = self.up.subscribe();
        let _ = tokio::time::timeout(Duration::from_secs(15), up.wait_for(|u| *u)).await;
        let (screen_id, secret) = {
            let b = self.bind.lock().unwrap();
            (b.screen_id.clone().ok_or_else(|| anyhow::anyhow!("no screen yet"))?, b.secret.clone().unwrap_or_default())
        };
        let form = [
            ("access_type", "permanent"),
            ("app", SCREEN_APP),
            ("pairing_code", code),
            ("screen_id", screen_id.as_str()),
            ("screen_name", self.shared.name.as_str()),
            ("device_id", self.device_id.as_str()),
            ("screenIdSecret", secret.as_str()),
            ("screen_id_secret", secret.as_str()),
            ("enforce_screen_id_secret_validation", "true"),
        ];
        self.shared.http.post(REGISTER_CODE_URL).form(&form).timeout(Duration::from_secs(15)).send().await?.error_for_status()?;
        log::info!("cast ({}): paired with a phone", self.theme);
        Ok(())
    }
}

/// A message from YouTube: `[aid, [name, args...]]`.
#[derive(Debug)]
struct Incoming {
    aid: i64,
    name: String,
    args: Vec<Value>,
}

/// Take the whole messages at the start of `buf` out of it. YouTube's answers are
/// chunks, each its length on a line and then a JSON array of messages.
fn drain_messages(buf: &mut Vec<u8>) -> Vec<Incoming> {
    /// What the start of the buffer holds.
    enum Next {
        /// Nothing whole yet.
        Wait,
        /// Junk up to here, to drop.
        Skip(usize),
        /// A chunk, ending here.
        Chunk(usize, Value),
    }
    /// The JSON value `text` starts with, `offset` into the buffer.
    fn json_at(text: &str, offset: usize) -> Next {
        let mut values = serde_json::Deserializer::from_str(text).into_iter::<Value>();
        match values.next() {
            Some(Ok(v)) => Next::Chunk(offset + values.byte_offset(), v),
            Some(Err(e)) if e.is_eof() => Next::Wait,
            None => Next::Wait,
            // Unreadable: on to the next line.
            Some(Err(_)) => Next::Skip(offset + text.find('\n').map_or(text.len(), |i| i + 1).max(1)),
        }
    }
    let mut out = Vec::new();
    loop {
        let next = {
            let valid = match std::str::from_utf8(buf) {
                Ok(t) => t,
                Err(e) => std::str::from_utf8(&buf[..e.valid_up_to()]).unwrap_or_default(),
            };
            let trimmed = valid.trim_start();
            let skipped = valid.len() - trimmed.len();
            match trimmed.find('\n') {
                _ if trimmed.is_empty() => {
                    if valid.len() == buf.len() {
                        Next::Skip(buf.len())
                    } else {
                        Next::Wait
                    }
                }
                // An array without its length line.
                _ if trimmed.starts_with('[') => json_at(trimmed, skipped),
                None => Next::Wait,
                // Not a length: a line to skip (a ")]}'" guard, say).
                Some(nl) if !trimmed[..nl].trim().chars().all(|c| c.is_ascii_digit()) => Next::Skip(skipped + nl + 1),
                Some(nl) => json_at(&trimmed[nl + 1..], skipped + nl + 1),
            }
        };
        match next {
            Next::Wait => return out,
            Next::Skip(n) => {
                buf.drain(..n.min(buf.len()));
                if buf.is_empty() {
                    return out;
                }
            }
            Next::Chunk(n, value) => {
                buf.drain(..n.min(buf.len()));
                let Value::Array(items) = value else { continue };
                for item in items {
                    let Some(item) = item.as_array() else { continue };
                    let aid = item.first().and_then(Value::as_i64).unwrap_or(0);
                    let Some(body) = item.get(1).and_then(Value::as_array) else { continue };
                    let Some(name) = body.first().and_then(Value::as_str) else { continue };
                    out.push(Incoming { aid, name: name.to_owned(), args: body[1..].to_vec() });
                }
            }
        }
    }
}

/// Tell the phones on the active screen what changed in the UI's snapshot.
async fn forward_state(shared: Arc<Shared>, mut state: watch::Receiver<Snapshot>) {
    let mut last: Option<(Snapshot, Instant)> = None;
    // The phones follow the position by what's sent, as a TV sends it every few seconds.
    let mut progress_at = Instant::now();
    loop {
        if state.changed().await.is_err() {
            return;
        }
        let snap = state.borrow_and_update().clone();
        *shared.snap.lock().unwrap() = snap.clone();
        // Where the playing song is in the phone's list, for next time.
        if let Some(id) = &snap.id {
            let mut l = shared.list.lock().unwrap();
            if let Some(i) = list_index(&l, id) {
                l.index = i;
            }
        }
        let Some(session) = shared.active_session() else {
            last = Some((snap, Instant::now()));
            continue;
        };
        if session.remotes.lock().unwrap().is_empty() {
            last = Some((snap, Instant::now()));
            continue;
        }
        let mut msgs = Vec::new();
        match &last {
            None => msgs = shared.full_state(),
            Some((prev, at)) => {
                let song = prev.id != snap.id;
                let playing = prev.playing != snap.playing;
                // Where it would be had it just played on.
                let expected = if prev.playing { prev.position + at.elapsed().as_secs() } else { prev.position };
                let jumped = snap.position.abs_diff(expected) > 2 || prev.duration != snap.duration;
                let tick = snap.playing && progress_at.elapsed() >= Duration::from_secs(5);
                if song || playing || jumped || tick {
                    msgs.push(shared.now_playing(&snap, None));
                    msgs.push(shared.state_change(&snap));
                    progress_at = Instant::now();
                }
                if song || prev.index != snap.index || prev.up_next.len() != snap.up_next.len() {
                    msgs.push(shared.prev_next(&snap));
                }
                if (prev.volume - snap.volume).abs() > 0.005 {
                    msgs.push(shared.volume(&snap));
                }
            }
        }
        // Only the position moved on, as the phone expects: what was last sent still holds,
        // and stays the time base the next position is checked against.
        if !msgs.is_empty() || last.is_none() {
            last = Some((snap, Instant::now()));
        }
        session.send(msgs);
    }
}

// --- DIAL ---------------------------------------------------------------------------

/// Whether a DIAL request with this `Origin` is let through: not from a web page (DIAL
/// 2.1's rule), so the apps' `package:com.google.ios.youtube` and the like are.
fn dial_origin_allowed(origin: &str) -> bool {
    let o = origin.trim().to_ascii_lowercase();
    !(o.starts_with("http:") || o.starts_with("https:") || o.starts_with("file:") || o == "null")
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;").replace('\'', "&apos;")
}

async fn serve_dial(listener: TcpListener, shared: Arc<Shared>, uuid: String) {
    let uuid = Arc::new(uuid);
    loop {
        let Ok((stream, peer)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(200)).await;
            continue;
        };
        let (shared, uuid) = (shared.clone(), uuid.clone());
        tokio::spawn(async move {
            if let Err(e) = tokio::time::timeout(Duration::from_secs(30), dial_request(stream, peer, &shared, &uuid)).await.unwrap_or_else(|_| Err(anyhow::anyhow!("timed out"))) {
                log::debug!("cast: DIAL request from {peer}: {e:#}");
            }
        });
    }
}

struct Request {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Request {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
}

async fn read_request(stream: &mut TcpStream) -> anyhow::Result<Request> {
    let mut buf = Vec::with_capacity(1024);
    let head_end = loop {
        let mut chunk = [0u8; 2048];
        let n = stream.read(&mut chunk).await?;
        anyhow::ensure!(n > 0, "closed");
        buf.extend_from_slice(&chunk[..n]);
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i;
        }
        anyhow::ensure!(buf.len() < MAX_REQUEST, "request too long");
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let mut lines = head.split("\r\n");
    let first = lines.next().unwrap_or_default();
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let path = parts.next().unwrap_or_default().to_owned();
    let headers: Vec<(String, String)> = lines.filter_map(|l| l.split_once(':')).map(|(k, v)| (k.trim().to_owned(), v.trim().to_owned())).collect();
    let len = headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("content-length")).and_then(|(_, v)| v.parse::<usize>().ok()).unwrap_or(0);
    anyhow::ensure!(len <= MAX_REQUEST, "body too long");
    let mut body = buf[head_end + 4..].to_vec();
    while body.len() < len {
        let mut chunk = [0u8; 2048];
        let n = stream.read(&mut chunk).await?;
        anyhow::ensure!(n > 0, "closed");
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(len);
    Ok(Request { method, path, headers, body })
}

async fn respond(stream: &mut TcpStream, status: &str, headers: &[(&str, String)], body: &str) -> anyhow::Result<()> {
    let mut out = format!("HTTP/1.1 {status}\r\n");
    for (k, v) in headers {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    out.push_str(&format!("Content-Length: {}\r\nConnection: close\r\n\r\n", body.len()));
    out.push_str(body);
    stream.write_all(out.as_bytes()).await?;
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(())
}

async fn dial_request(mut stream: TcpStream, peer: SocketAddr, shared: &Shared, uuid: &str) -> anyhow::Result<()> {
    let req = read_request(&mut stream).await?;
    // A web page could post a pairing code of its owner's here: what a browser sends from
    // a page (an http, https or file origin) is refused, as DIAL says. The YouTube apps
    // send an origin too, `package:` and the app's id, which is let through.
    if let Some(origin) = req.header("origin")
        && !dial_origin_allowed(origin)
    {
        log::info!("cast: refused a DIAL request from {peer} with origin {origin}");
        return respond(&mut stream, "403 Forbidden", &[], "").await;
    }
    let local = stream.local_addr()?;
    let host = match local.ip() {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(IpAddr::V6(v6)),
        ip => ip,
    };
    let base = format!("http://{host}:{HTTP_PORT}");
    // Some phones put the app's name right after the Application-URL, slash or not.
    let path = req.path.split('?').next().unwrap_or_default().replace("//", "/");
    let path = path.trim_end_matches('/');
    log::debug!("cast: DIAL {} {path} from {peer}", req.method);
    match (req.method.as_str(), path) {
        ("GET", "/ssdp/device-desc.xml" | "/dd.xml" | "") => {
            let xml = format!(
                concat!(
                    "<?xml version=\"1.0\"?>\n",
                    "<root xmlns=\"urn:schemas-upnp-org:device-1-0\">\n",
                    "  <specVersion><major>1</major><minor>0</minor></specVersion>\n",
                    "  <URLBase>{base}</URLBase>\n",
                    "  <device>\n",
                    "    <deviceType>urn:dial-multiscreen-org:device:dial:1</deviceType>\n",
                    "    <friendlyName>{name}</friendlyName>\n",
                    "    <manufacturer>{brand}</manufacturer>\n",
                    "    <modelName>{model}</modelName>\n",
                    "    <UDN>uuid:{uuid}</UDN>\n",
                    "    <serviceList>\n",
                    "      <service>\n",
                    "        <serviceType>urn:dial-multiscreen-org:service:dial:1</serviceType>\n",
                    "        <serviceId>urn:dial-multiscreen-org:serviceId:dial</serviceId>\n",
                    "        <controlURL>/ssdp/notfound</controlURL>\n",
                    "        <eventSubURL>/ssdp/notfound</eventSubURL>\n",
                    "        <SCPDURL>/ssdp/notfound</SCPDURL>\n",
                    "      </service>\n",
                    "    </serviceList>\n",
                    "  </device>\n",
                    "</root>\n"
                ),
                base = base,
                name = xml_escape(&shared.name),
                brand = BRAND,
                model = xml_escape(MODEL),
                uuid = uuid,
            );
            respond(&mut stream, "200 OK", &[("Content-Type", "application/xml; charset=utf-8".into()), ("Application-URL", format!("{base}/apps/")), ("Access-Control-Expose-Headers", "Application-URL".into())], &xml).await
        }
        ("GET", "/apps/YouTube") => {
            // As a TV's YouTube app says it: with the screen phones join (the YouTube app's,
            // which YouTube Music casts to as well).
            let extra = shared
                .session("cl")
                .and_then(|s| {
                    let screen = s.bind.lock().unwrap().screen_id.clone()?;
                    Some(format!(
                        "<additionalData><brand>{BRAND}</brand><model>{model}</model><screenId>{screen}</screenId><theme>cl</theme><deviceId>{device}</deviceId></additionalData>",
                        model = xml_escape(MODEL),
                        screen = xml_escape(&screen),
                        device = xml_escape(&s.device_id),
                    ))
                })
                .unwrap_or_default();
            let xml = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<service xmlns=\"urn:dial-multiscreen-org:schemas:dial\" dialVer=\"2.1\"><name>YouTube</name><options allowStop=\"false\"/><state>running</state><link rel=\"run\" href=\"run\"/>{extra}</service>\n"
            );
            respond(&mut stream, "200 OK", &[("Content-Type", "text/xml; charset=utf-8".into())], &xml).await
        }
        ("POST", "/apps/YouTube") => {
            let body = String::from_utf8_lossy(&req.body).into_owned();
            let form: HashMap<String, String> = url::form_urlencoded::parse(body.as_bytes()).into_owned().collect();
            let theme = match form.get("theme").map(String::as_str) {
                Some("m") => "m",
                _ => "cl",
            };
            let Some(code) = form.get("pairingCode").filter(|c| !c.is_empty()) else {
                log::info!("cast: a launch from {peer} without a pairing code");
                return respond(&mut stream, "400 Bad Request", &[], "").await;
            };
            log::info!("cast: {peer} is casting (theme {theme})");
            let Some(session) = shared.session(theme) else {
                return respond(&mut stream, "503 Service Unavailable", &[], "").await;
            };
            shared.set_active(theme);
            match session.register_code(code).await {
                Ok(()) => respond(&mut stream, "201 Created", &[("Location", format!("{base}/apps/YouTube/run"))], "").await,
                Err(e) => {
                    log::warn!("cast: pairing with {peer}: {e:#}");
                    respond(&mut stream, "503 Service Unavailable", &[], "").await
                }
            }
        }
        ("DELETE", p) if p.starts_with("/apps/YouTube") => respond(&mut stream, "405 Method Not Allowed", &[], "").await,
        ("POST", "/apps/YouTube/dial_data") => respond(&mut stream, "501 Not Implemented", &[], "").await,
        ("OPTIONS", _) => respond(&mut stream, "204 No Content", &[("Allow", "GET, POST, DELETE, OPTIONS".into())], "").await,
        _ => respond(&mut stream, "404 Not Found", &[], "").await,
    }
}

// --- SSDP ---------------------------------------------------------------------------

/// The computer's IPv4 addresses on its networks, with their netmasks.
fn local_ipv4s() -> Vec<(Ipv4Addr, Ipv4Addr)> {
    let mut out: Vec<(Ipv4Addr, Ipv4Addr)> = if_addrs::get_if_addrs()
        .unwrap_or_default()
        .into_iter()
        .filter(|i| !i.is_loopback())
        .filter_map(|i| match i.addr {
            if_addrs::IfAddr::V4(v4) if !v4.ip.is_link_local() => Some((v4.ip, v4.netmask)),
            _ => None,
        })
        .collect();
    if out.is_empty()
        && let Some(ip) = route_to(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8)))
    {
        out.push((ip, Ipv4Addr::new(255, 255, 255, 0)));
    }
    out
}

/// The address this computer would reach `to` from.
fn route_to(to: IpAddr) -> Option<Ipv4Addr> {
    let s = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    s.connect((to, 9)).ok()?;
    match s.local_addr().ok()?.ip() {
        IpAddr::V4(v4) if !v4.is_unspecified() => Some(v4),
        _ => None,
    }
}

/// Our address on the network `from` is on.
fn address_for(from: Ipv4Addr, ips: &[(Ipv4Addr, Ipv4Addr)]) -> Option<Ipv4Addr> {
    ips.iter()
        .find(|(ip, mask)| u32::from(*ip) & u32::from(*mask) == u32::from(from) & u32::from(*mask))
        .map(|(ip, _)| *ip)
        .or_else(|| route_to(IpAddr::V4(from)))
}

fn ssdp_socket() -> std::io::Result<std::net::UdpSocket> {
    use socket2::{Domain, Protocol, Socket, Type};
    let s = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    s.set_reuse_address(true)?;
    s.bind(&SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, SSDP_PORT)).into())?;
    let mut joined = false;
    for (ip, _) in local_ipv4s() {
        match s.join_multicast_v4(&SSDP_ADDR, &ip) {
            Ok(()) => joined = true,
            Err(e) => log::debug!("cast: SSDP on {ip}: {e}"),
        }
    }
    if !joined {
        s.join_multicast_v4(&SSDP_ADDR, &Ipv4Addr::UNSPECIFIED)?;
    }
    s.set_nonblocking(true)?;
    Ok(s.into())
}

fn server_header() -> String {
    format!("{}/{} UPnP/1.1 ytm-rs/{}", std::env::consts::OS, "10.0", env!("CARGO_PKG_VERSION"))
}

/// Answer phones searching for DIAL devices.
async fn ssdp(uuid: String) {
    let socket = loop {
        match ssdp_socket().and_then(UdpSocket::from_std) {
            Ok(s) => break s,
            Err(e) => {
                log::warn!("cast: SSDP on port {SSDP_PORT}: {e}");
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        }
    };
    log::info!("cast: answering SSDP searches");
    let mut ips = local_ipv4s();
    let mut ips_at = Instant::now();
    let mut buf = [0u8; 4096];
    loop {
        let Ok((n, from)) = socket.recv_from(&mut buf).await else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let text = String::from_utf8_lossy(&buf[..n]);
        if !text.starts_with("M-SEARCH") {
            continue;
        }
        let st = text.lines().filter_map(|l| l.split_once(':')).find(|(k, _)| k.trim().eq_ignore_ascii_case("ST")).map(|(_, v)| v.trim().to_owned());
        let Some(st) = st else { continue };
        let own = format!("uuid:{uuid}");
        let st = if st == DIAL_SERVICE || st == DIAL_DEVICE || st == "upnp:rootdevice" || st == own {
            st
        } else if st == "ssdp:all" {
            DIAL_SERVICE.to_owned()
        } else {
            continue;
        };
        let SocketAddr::V4(from4) = from else { continue };
        if ips_at.elapsed() > Duration::from_secs(60) {
            ips = local_ipv4s();
            ips_at = Instant::now();
        }
        let Some(ip) = address_for(*from4.ip(), &ips) else { continue };
        let reply = format!(
            "HTTP/1.1 200 OK\r\nCACHE-CONTROL: max-age=1800\r\nEXT:\r\nLOCATION: http://{ip}:{HTTP_PORT}/ssdp/device-desc.xml\r\nSERVER: {server}\r\nST: {st}\r\nUSN: uuid:{uuid}::{st}\r\nBOOTID.UPNP.ORG: 1\r\nCONFIGID.UPNP.ORG: 1\r\n\r\n",
            server = server_header(),
        );
        log::debug!("cast: SSDP search from {from} for {st}");
        let _ = socket.send_to(reply.as_bytes(), from).await;
    }
}

/// Say the computer is here, on every network, now and every minute.
async fn ssdp_alive(uuid: String) {
    loop {
        for (ip, _) in local_ipv4s() {
            let Ok(s) = std::net::UdpSocket::bind((ip, 0)) else { continue };
            let _ = s.set_multicast_ttl_v4(2);
            for nt in [DIAL_DEVICE, DIAL_SERVICE, "upnp:rootdevice"] {
                let msg = format!(
                    "NOTIFY * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nCACHE-CONTROL: max-age=1800\r\nLOCATION: http://{ip}:{HTTP_PORT}/ssdp/device-desc.xml\r\nNT: {nt}\r\nNTS: ssdp:alive\r\nSERVER: {server}\r\nUSN: uuid:{uuid}::{nt}\r\nBOOTID.UPNP.ORG: 1\r\nCONFIGID.UPNP.ORG: 1\r\n\r\n",
                    server = server_header(),
                );
                let _ = s.send_to(msg.as_bytes(), (SSDP_ADDR, SSDP_PORT));
            }
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_are_read_whole_and_split_ones_wait() {
        let mut buf = b"58\n[[0,[\"c\",\"SID123\",\"\",8]]\n,[1,[\"S\",\"gsess\"]]\n]\n30\n[[2,[\"noop\"]]]\n".to_vec();
        let msgs = drain_messages(&mut buf);
        let names: Vec<_> = msgs.iter().map(|m| (m.aid, m.name.as_str())).collect();
        assert_eq!(names, [(0, "c"), (1, "S"), (2, "noop")]);
        assert_eq!(msgs[0].args[0], "SID123");
        assert!(buf.iter().all(u8::is_ascii_whitespace));

        let whole = b"120\n[[5,[\"setPlaylist\",{\"videoId\":\"abc\",\"videoIds\":\"x,abc,y\",\"currentIndex\":\"1\",\"currentTime\":\"3\"}]]]\n";
        let mut buf = whole[..40].to_vec();
        assert!(drain_messages(&mut buf).is_empty());
        buf.extend_from_slice(&whole[40..]);
        let msgs = drain_messages(&mut buf);
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].aid, 5);
        assert_eq!(msgs[0].name, "setPlaylist");
        assert_eq!(msgs[0].args[0]["videoIds"], "x,abc,y");
    }

    #[test]
    fn the_list_index_prefers_the_place_asked_for() {
        let list = CastList { ids: vec!["a".into(), "b".into(), "a".into()], index: 2, ..Default::default() };
        assert_eq!(list_index(&list, "a"), Some(2));
        assert_eq!(list_index(&list, "b"), Some(1));
        assert_eq!(list_index(&list, "z"), None);
    }

    #[test]
    fn apps_get_through_and_web_pages_dont() {
        assert!(dial_origin_allowed("package:com.google.android.youtube"));
        assert!(dial_origin_allowed("package:com.google.ios.youtubemusic"));
        assert!(!dial_origin_allowed("https://evil.example"));
        assert!(!dial_origin_allowed("HTTP://192.168.1.2"));
        assert!(!dial_origin_allowed("file://"));
        assert!(!dial_origin_allowed("null"));
    }

    #[test]
    fn uuids_look_like_uuids() {
        let u = random_uuid();
        assert_eq!(u.len(), 36);
        assert_eq!(u.matches('-').count(), 4);
    }
}
