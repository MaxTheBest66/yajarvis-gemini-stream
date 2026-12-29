use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use futures_util::{SinkExt, StreamExt};
use gemini_rt_common::{
    GEMINI_API_BASE, WsStream, bidi_ws_url, build_http_client, clip_text, connect_gemini_ws,
    connect_ws, emit_pcm_chunks, gemini_declarations, proxy_from_network, scribe_language_code,
    setting_bool, setting_str, setting_str_raw, setting_u64, stt_language_codes, tts_language_code,
};
use jarvis_plugin_sdk::{
    Map, Plugin, Response, Value, json,
    process::{self, HostLink},
};
use reqwest::Client;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;

const MAX_UTTERANCE_BYTES: usize = 32_000 * 25; // 25s @ 16kHz 16-bit mono
const PRE_ROLL_MAX_BYTES: usize = 32_000 * 5 / 10; // 500ms pre-roll
const ECHO_TAIL_MS: u64 = 550;
const ALSA_START_LATENCY_MS: u64 = 180;

// jarvisd sends the full 3.0s (96,000 B) st.ring preroll to third-party Realtime plugins
// as a rapid burst (200ms / 6,400B chunks every 20ms). Trim it before STT so the wake word
// «Джарвис» is never transcribed into garbage prefixes like «Да, есть» or «Здравствуйте».
const JARVIS_PREROLL_FULL_BYTES: usize = 96_000;
const JARVIS_PREROLL_DETECT_BYTES: usize = 88_000;
const BURST_CHUNK_MIN_BYTES: usize = 1_920; // 60ms
const BURST_MAX_WALL_MS: u64 = 550;
const BURST_DETECT_MAX_WALL_MS: u128 = 900;
const MAX_OPEN_MS_FOR_PREROLL_TRIM: u128 = 2_200;
const VAD_FRAME_BYTES: usize = 640; // 20ms @ 16kHz s16le

const SCRIBE_MAX_KEYTERMS: usize = 100;
const SCRIBE_MAX_KEYTERM_CHARS: usize = 50;
const SCRIBE_MAX_KEYTERMS_TOTAL_CHARS: usize = 1000;

fn parse_stt_keyterms(raw: &str) -> Vec<String> {
    let mut terms = Vec::new();
    let mut seen = HashSet::new();
    let mut total_chars = 0usize;

    'outer: for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        for seg in trimmed.split([',', ';']) {
            if terms.len() >= SCRIBE_MAX_KEYTERMS {
                break 'outer;
            }
            let normalized = seg.split_whitespace().collect::<Vec<_>>().join(" ");
            if normalized.is_empty() {
                continue;
            }
            let clipped: String = normalized
                .chars()
                .take(SCRIBE_MAX_KEYTERM_CHARS)
                .collect::<String>()
                .trim_end()
                .to_string();
            if clipped.is_empty() || !seen.insert(clipped.clone()) {
                continue;
            }
            let term_chars = clipped.chars().count();
            if total_chars + term_chars > SCRIBE_MAX_KEYTERMS_TOTAL_CHARS {
                continue;
            }
            total_chars += term_chars;
            terms.push(clipped);
        }
    }

    terms
}

struct InitialPrerollFilter {
    done: bool,
    trim_bytes: usize,
    tail_keep_bytes: usize,
    started_at: Option<Instant>,
    buf: Vec<u8>,
}

impl InitialPrerollFilter {
    fn new(open_elapsed_ms: u128, enabled_cfg: bool, trim_ms: u64) -> Self {
        let enabled = enabled_cfg && open_elapsed_ms < MAX_OPEN_MS_FOR_PREROLL_TRIM;
        let trim_bytes = (trim_ms.clamp(2000, 3000) as usize) * 32;
        let tail_keep_bytes = JARVIS_PREROLL_FULL_BYTES.saturating_sub(trim_bytes);
        Self {
            done: !enabled,
            trim_bytes,
            tail_keep_bytes,
            started_at: None,
            buf: Vec::new(),
        }
    }

    fn finish_with_buf(&mut self, wall_ms: u128) -> (Vec<u8>, Option<(usize, usize, u128)>) {
        self.done = true;
        let total = self.buf.len();
        if total >= JARVIS_PREROLL_DETECT_BYTES && wall_ms <= BURST_DETECT_MAX_WALL_MS {
            let drop_bytes = self
                .trim_bytes
                .min(total.saturating_sub(self.tail_keep_bytes));
            let kept = self.buf.split_off(drop_bytes);
            self.buf.clear();
            (kept, Some((total, drop_bytes, wall_ms)))
        } else {
            (std::mem::take(&mut self.buf), None)
        }
    }

    fn push(&mut self, pcm: Vec<u8>, now: Instant) -> Option<(Vec<u8>, Option<(usize, usize, u128)>)> {
        if self.done {
            return Some((pcm, None));
        }
        let start = *self.started_at.get_or_insert(now);
        let wall_ms = now.saturating_duration_since(start).as_millis();
        let chunk_len = pcm.len();
        self.buf.extend_from_slice(&pcm);

        if self.buf.len() >= JARVIS_PREROLL_FULL_BYTES && wall_ms <= BURST_DETECT_MAX_WALL_MS {
            self.done = true;
            let total = self.buf.len();
            let drop_bytes = self.trim_bytes.min(total);
            let kept = self.buf.split_off(drop_bytes);
            self.buf.clear();
            return Some((kept, Some((total, drop_bytes, wall_ms))));
        }

        if chunk_len < BURST_CHUNK_MIN_BYTES || wall_ms >= u128::from(BURST_MAX_WALL_MS) {
            return Some(self.finish_with_buf(wall_ms));
        }

        None
    }

    fn flush_if_timed_out(&mut self, now: Instant) -> Option<(Vec<u8>, Option<(usize, usize, u128)>)> {
        if self.done || self.buf.is_empty() {
            return None;
        }
        let start = self.started_at?;
        let wall_ms = now.saturating_duration_since(start).as_millis();
        if wall_ms >= u128::from(BURST_MAX_WALL_MS) {
            return Some(self.finish_with_buf(wall_ms));
        }
        None
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EchoGuard {
    MuteWhileSpeaking,
    LowSensitivity,
    Off,
}

impl EchoGuard {
    fn parse(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "low_sensitivity" => Self::LowSensitivity,
            "off" => Self::Off,
            _ => Self::MuteWhileSpeaking,
        }
    }
}

#[derive(Clone, Debug)]
struct StreamConfig {
    api_key: String,
    elevenlabs_api_key: String,
    stt_model: String,
    language: String,
    stt_keyterms: Vec<String>,
    llm_model: String,
    tts_model: String,
    voice: String,
    echo_guard: EchoGuard,
    silence_ms: u64,
    close_after_music: bool,
    trim_wake_preroll: bool,
    wake_preroll_trim_ms: u64,
    use_jarvis_vpn: bool,
    proxy_url: String,
    prompt_compact: bool,
    prompt_cache_mode: bool,
    prompt_session_only_history: bool,
    prompt_keep_music: bool,
    prompt_keep_ha_in_system: bool,
    prompt_keep_memory_in_system: bool,
}

impl StreamConfig {
    fn from_map(m: &Map<String, Value>) -> Self {
        Self {
            api_key: setting_str_raw(m, "api_key"),
            elevenlabs_api_key: setting_str_raw(m, "elevenlabs_api_key"),
            stt_model: setting_str(m, "stt_model", "gemini-transcribe-1"),
            language: setting_str(m, "language", "ru-en"),
            stt_keyterms: parse_stt_keyterms(&setting_str_raw(m, "stt_keyterms")),
            llm_model: setting_str(m, "llm_model", "gemini-3.5-flash-lite"),
            tts_model: setting_str(m, "tts_model", "gemini-3.8-flash-lite-tts"),
            voice: setting_str(m, "voice", "Orus"),
            echo_guard: EchoGuard::parse(&setting_str(m, "echo_guard", "mute_while_speaking")),
            silence_ms: setting_u64(m, "silence_ms", 1500, 400, 3000),
            close_after_music: setting_bool(m, "close_after_music", true),
            trim_wake_preroll: setting_bool(m, "trim_wake_preroll", true),
            wake_preroll_trim_ms: setting_u64(m, "wake_preroll_trim_ms", 2900, 2000, 3000),
            use_jarvis_vpn: setting_bool(m, "use_jarvis_vpn", true),
            proxy_url: setting_str_raw(m, "proxy_url"),
            prompt_compact: setting_bool(m, "prompt_compact", false),
            prompt_cache_mode: setting_bool(m, "prompt_cache_mode", false),
            prompt_session_only_history: setting_bool(m, "prompt_session_only_history", false),
            prompt_keep_music: setting_bool(m, "prompt_keep_music", true),
            prompt_keep_ha_in_system: setting_bool(m, "prompt_keep_ha_in_system", false),
            prompt_keep_memory_in_system: setting_bool(m, "prompt_keep_memory_in_system", false),
        }
    }

    fn is_scribe_stt(&self) -> bool {
        self.stt_model.starts_with("scribe_")
    }

    fn is_gemini_live_stt(&self) -> bool {
        self.stt_model.contains("-live") && !self.is_scribe_stt()
    }

    fn is_live_stt(&self) -> bool {
        self.is_scribe_stt() || self.is_gemini_live_stt()
    }
}

enum StreamCmd {
    Feed(Vec<u8>),
    Say(String),
    Close,
}

struct PooledClient {
    proxy_url: String,
    client: Client,
}

struct StreamPlugin {
    host: HostLink,
    cfg: Arc<RwLock<StreamConfig>>,
    http: Arc<Mutex<Option<PooledClient>>>,
    sessions: Arc<Mutex<HashMap<String, mpsc::Sender<StreamCmd>>>>,
}

impl StreamPlugin {
    fn new(settings: Map<String, Value>, host: HostLink) -> Self {
        Self {
            host,
            cfg: Arc::new(RwLock::new(StreamConfig::from_map(&settings))),
            http: Arc::new(Mutex::new(None)),
            sessions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn http_client(&self, proxy_url: &str) -> Result<Client, String> {
        let mut guard = self.http.lock().unwrap();
        if let Some(p) = guard.as_ref()
            && p.proxy_url == proxy_url
        {
            return Ok(p.client.clone());
        }
        let client = build_http_client(proxy_url, true)?;
        *guard = Some(PooledClient {
            proxy_url: proxy_url.to_string(),
            client: client.clone(),
        });
        Ok(client)
    }

    async fn open_session(&self, params: Value) -> Result<Value, String> {
        let id = params["id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("realtime.open: отсутствует id")?
            .to_string();
        let instructions = params["instructions"].as_str().unwrap_or("").to_string();
        let req_voice = params["voice"].as_str().unwrap_or("").trim().to_string();
        let tools = params["tools"].as_array().cloned().unwrap_or_default();

        let cfg = self.cfg.read().unwrap().clone();
        if cfg.api_key.is_empty() {
            return Err("Не задан Gemini API ключ в настройках плагина Gemini Поток".into());
        }
        if cfg.is_scribe_stt() && cfg.elevenlabs_api_key.is_empty() {
            return Err(
                "Не задан ElevenLabs API ключ в настройках плагина Gemini Поток (нужен для Scribe Realtime)"
                    .into(),
            );
        }
        let voice = if !cfg.voice.is_empty() {
            cfg.voice.clone()
        } else if !req_voice.is_empty() {
            req_voice
        } else {
            "Orus".into()
        };

        let (effective_proxy, proxy_mode) = if !cfg.proxy_url.is_empty() {
            (cfg.proxy_url.clone(), "custom_proxy")
        } else if cfg.use_jarvis_vpn {
            match self
                .host
                .call("network", Value::Null, Duration::from_secs(2))
                .await
            {
                Ok(v) => {
                    let p = proxy_from_network(&v)?;
                    let mode = if p.is_empty() { "direct" } else { "vpn" };
                    (p, mode)
                }
                Err(e) => {
                    eprintln!("[gemini-stream] network RPC unavailable ({e}), using direct");
                    (String::new(), "direct")
                }
            }
        } else {
            (String::new(), "direct")
        };

        let http = self.http_client(&effective_proxy)?;

        let t0 = Instant::now();
        let initial_stt = if cfg.is_live_stt() {
            Some(connect_live_stt(&cfg, &effective_proxy).await?)
        } else {
            None
        };
        let open_elapsed_ms = t0.elapsed().as_millis();
        eprintln!(
            "[gemini-stream] session {id} ready in {open_elapsed_ms}ms (stt={}, lang={}, keyterms={}, llm={}, tts={}, voice={voice}, silence={}ms, net={proxy_mode})",
            cfg.stt_model,
            cfg.language,
            cfg.stt_keyterms.len(),
            cfg.llm_model,
            cfg.tts_model,
            cfg.silence_ms
        );

        let (tx, rx) = mpsc::channel::<StreamCmd>(256);
        {
            let mut map = self.sessions.lock().unwrap();
            if let Some(old) = map.insert(id.clone(), tx.clone()) {
                let _ = old.try_send(StreamCmd::Close);
            }
        }

        let host = self.host.clone();
        let sessions = self.sessions.clone();
        let model_label = format!("{} + {}", cfg.llm_model, cfg.tts_model);
        tokio::spawn(async move {
            run_stream_session(
                id,
                cfg,
                effective_proxy,
                voice,
                instructions,
                tools,
                http,
                initial_stt,
                open_elapsed_ms,
                rx,
                host,
                sessions,
            )
            .await;
        });

        Ok(json!({
            "rate": 24000,
            "model": model_label
        }))
    }

    fn feed(&self, params: Value) -> Result<Value, String> {
        let id = params["id"].as_str().unwrap_or("");
        let pcm_b64 = params["pcm"].as_str().unwrap_or("");
        if pcm_b64.is_empty() {
            return Ok(Value::Null);
        }
        let Ok(raw) = B64.decode(pcm_b64) else {
            return Ok(Value::Null);
        };
        if raw.len() < 2 {
            return Ok(Value::Null);
        }
        let tx = self.sessions.lock().unwrap().get(id).cloned();
        if let Some(tx) = tx {
            let _ = tx.try_send(StreamCmd::Feed(raw));
        }
        Ok(Value::Null)
    }

    fn say(&self, params: Value) -> Result<Value, String> {
        let id = params["id"].as_str().unwrap_or("");
        let text = params["text"].as_str().unwrap_or("").trim();
        if text.is_empty() {
            return Ok(Value::Null);
        }
        let tx = self
            .sessions
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or("Сессия Gemini Поток не открыта")?;
        tx.try_send(StreamCmd::Say(text.to_string()))
            .map_err(|_| "Очередь сессии переполнена".to_string())?;
        Ok(Value::Null)
    }

    fn close_session(&self, params: Value) -> Result<Value, String> {
        let id = params["id"].as_str().unwrap_or("");
        if let Some(tx) = self.sessions.lock().unwrap().remove(id) {
            let _ = tx.try_send(StreamCmd::Close);
        }
        Ok(Value::Null)
    }
}

impl Plugin for StreamPlugin {
    fn configure(&self, settings: Map<String, Value>) {
        *self.cfg.write().unwrap() = StreamConfig::from_map(&settings);
    }

    fn stop(&self) {
        let mut map = self.sessions.lock().unwrap();
        for (_, tx) in map.drain() {
            let _ = tx.try_send(StreamCmd::Close);
        }
    }

    fn request(&self, method: &str, params: Value) -> Response<'_> {
        match method {
            "realtime.open" => Box::pin(self.open_session(params)),
            "realtime.feed" => {
                let r = self.feed(params);
                Box::pin(async move { r })
            }
            "realtime.say" => {
                let r = self.say(params);
                Box::pin(async move { r })
            }
            "realtime.close" => {
                let r = self.close_session(params);
                Box::pin(async move { r })
            }
            _ => {
                let err = format!("Неизвестный метод: {method}");
                Box::pin(async move { Err(err) })
            }
        }
    }
}

/// Low-floor adaptive min-tracking RMS VAD that works accurately across BOTH low mic_boost_db (0..5 dB,
/// where AEC3+NS room noise is ~10-40 RMS and quiet night speech is ~80-250 RMS) AND high mic_boost_db (+19 dB)!
struct AdaptiveVad {
    noise_rms: f32,
    speaking: bool,
    speech_ms: u64,
    silence_ms: u64,
    onset_ms: u64,
    barge_in_ms: u64,
    peak_rms: f32,
    quiet_frames: u32,
}

impl AdaptiveVad {
    fn new() -> Self {
        // Start with a conservative quiet floor so speech on frame 1 (buffered right after
        // the wake word!) triggers immediately and never poisons noise_rms!
        Self {
            noise_rms: 25.0,
            speaking: false,
            speech_ms: 0,
            silence_ms: 0,
            onset_ms: 0,
            barge_in_ms: 0,
            peak_rms: 0.0,
            quiet_frames: 0,
        }
    }

    fn frame_rms(pcm_le: &[u8]) -> f32 {
        let samples = pcm_le.len() / 2;
        if samples == 0 {
            return 0.0;
        }
        let mut sum_sq: f64 = 0.0;
        for c in pcm_le.chunks_exact(2) {
            let v = i16::from_le_bytes([c[0], c[1]]) as f64;
            sum_sq += v * v;
        }
        (sum_sq / samples as f64).sqrt() as f32
    }

    fn frame_ms(pcm_le: &[u8]) -> u64 {
        ((pcm_le.len() / 2) as u64 * 1000 / 16_000).max(1)
    }

    fn reset_turn(&mut self) {
        self.speaking = false;
        self.speech_ms = 0;
        self.silence_ms = 0;
        self.onset_ms = 0;
        self.barge_in_ms = 0;
        self.peak_rms = 0.0;
    }

    /// Returns `(speech_started_now, speech_ended_now, barge_in_now, rms)`.
    fn process(
        &mut self,
        pcm_le: &[u8],
        silence_target_ms: u64,
        bot_is_playing: bool,
        echo_guard: EchoGuard,
    ) -> (bool, bool, bool, f32) {
        let rms = Self::frame_rms(pcm_le);
        let dt = Self::frame_ms(pcm_le);

        if bot_is_playing && !self.speaking {
            if echo_guard == EchoGuard::MuteWhileSpeaking {
                self.barge_in_ms = 0;
                return (false, false, false, rms);
            }
            let barge_thresh = match echo_guard {
                EchoGuard::LowSensitivity => (self.noise_rms * 5.0).max(2000.0),
                _ => (self.noise_rms * 3.2).max(self.noise_rms + 450.0).max(500.0),
            };
            if rms > barge_thresh {
                self.barge_in_ms += dt;
                if self.barge_in_ms >= 220 {
                    self.speaking = true;
                    self.speech_ms = self.barge_in_ms;
                    self.silence_ms = 0;
                    self.barge_in_ms = 0;
                    self.peak_rms = rms;
                    return (true, false, true, rms);
                }
            } else {
                self.barge_in_ms = 0;
            }
            return (false, false, false, rms);
        }

        // Adapt noise floor smoothly: drop immediately on quieter frames, creep upward only on
        // sustained steady ambient noise (like +19 dB room hiss or fan noise).
        if rms < self.noise_rms {
            self.noise_rms = (self.noise_rms * 0.70 + rms * 0.30).max(10.0);
            self.quiet_frames = self.quiet_frames.saturating_add(1);
        } else if !self.speaking {
            if self.quiet_frames < 8 && rms < 600.0 {
                // Fast initial calibration during quiet lead-in before speech starts.
                self.noise_rms = (self.noise_rms * 0.85 + rms * 0.15).min(600.0);
            } else if rms < self.noise_rms * 1.8 {
                self.noise_rms = (self.noise_rms * 0.98 + rms * 0.02).min(2500.0);
            }
            self.quiet_frames = self.quiet_frames.saturating_add(1);
        }

        // Works from 0 dB quiet night speech (rms ~70-150) all the way to +19 dB (noise ~450, speech ~2500)!
        let start_thresh = (self.noise_rms * 2.1).max(self.noise_rms + 45.0).max(65.0);
        let cont_thresh = (self.noise_rms * 1.5).max(self.noise_rms + 25.0).max(40.0);

        if !self.speaking {
            if rms > start_thresh {
                self.onset_ms += dt;
                if self.onset_ms >= 40 {
                    self.speaking = true;
                    self.speech_ms = self.onset_ms;
                    self.silence_ms = 0;
                    self.onset_ms = 0;
                    self.peak_rms = rms;
                    return (true, false, false, rms);
                }
            } else {
                self.onset_ms = 0;
            }
            (false, false, false, rms)
        } else {
            self.speech_ms += dt;
            if rms > self.peak_rms {
                self.peak_rms = rms;
            }
            if rms < cont_thresh {
                self.silence_ms += dt;
                if self.speech_ms >= 260 && self.silence_ms >= silence_target_ms {
                    self.reset_turn();
                    return (false, true, false, rms);
                }
            } else {
                self.silence_ms = 0;
            }
            if self.speech_ms >= 25_000 {
                self.reset_turn();
                return (false, true, false, rms);
            }
            (false, false, false, rms)
        }
    }
}

enum LiveStt {
    Gemini(WsStream),
    Scribe(WsStream),
}

fn build_scribe_ws_url(model: &str, language: &str, keyterms: &[String]) -> String {
    let mut url = url::Url::parse("wss://api.elevenlabs.io/v1/speech-to-text/realtime")
        .expect("valid Scribe WS base URL");
    {
        let mut qp = url.query_pairs_mut();
        qp.append_pair("model_id", model);
        qp.append_pair("audio_format", "pcm_16000");
        qp.append_pair("commit_strategy", "manual");
        if let Some(code) = scribe_language_code(language) {
            qp.append_pair("language_code", code);
        }
        if model == "scribe_v3_live"
            && matches!(
                language.trim().to_ascii_lowercase().as_str(),
                "ru-en" | "uk-en" | "auto"
            )
        {
            qp.append_pair("multilang_mode", "true");
        }
        for term in keyterms {
            qp.append_pair("keyterms", term);
        }
    }
    url.into()
}

async fn connect_scribe_ws_once(
    api_key: &str,
    model: &str,
    language: &str,
    keyterms: &[String],
    proxy_url: &str,
) -> Result<WsStream, String> {
    let url = build_scribe_ws_url(model, language, keyterms);
    let mut ws = connect_ws(&url, &[("xi-api-key", api_key)], proxy_url).await?;
    let wait = async {
        while let Some(item) = ws.next().await {
            let msg = item.map_err(|e| format!("Scribe setup recv: {e}"))?;
            match msg {
                Message::Text(t) => {
                    let v: Value =
                        serde_json::from_str(&t).map_err(|e| format!("Scribe JSON: {e}"))?;
                    let mt = v["message_type"].as_str().unwrap_or("");
                    if mt == "session_started" {
                        return Ok(());
                    }
                    if matches!(
                        mt,
                        "auth_error" | "error" | "quota_exceeded" | "rate_limited" | "input_error"
                    ) {
                        let detail = v["error"].as_str().unwrap_or(mt);
                        return Err(format!("Scribe ({model}): {detail}"));
                    }
                }
                Message::Binary(b) => {
                    let v: Value =
                        serde_json::from_slice(&b).map_err(|e| format!("Scribe JSON: {e}"))?;
                    let mt = v["message_type"].as_str().unwrap_or("");
                    if mt == "session_started" {
                        return Ok(());
                    }
                    if matches!(
                        mt,
                        "auth_error" | "error" | "quota_exceeded" | "rate_limited" | "input_error"
                    ) {
                        let detail = v["error"].as_str().unwrap_or(mt);
                        return Err(format!("Scribe ({model}): {detail}"));
                    }
                }
                Message::Close(f) => {
                    return Err(format!(
                        "Scribe WS closed on setup: {}",
                        f.map(|x| format!("{} {}", x.code, x.reason))
                            .unwrap_or_default()
                    ));
                }
                Message::Ping(p) => {
                    let _ = ws.send(Message::Pong(p)).await;
                }
                _ => {}
            }
        }
        Err("Scribe WS EOF before session_started".into())
    };
    tokio::time::timeout(Duration::from_secs(10), wait)
        .await
        .map_err(|_| format!("Таймаут подключения Scribe ({model})"))??;
    Ok(ws)
}

async fn connect_scribe_ws(
    api_key: &str,
    model: &str,
    language: &str,
    keyterms: &[String],
    proxy_url: &str,
) -> Result<WsStream, String> {
    match connect_scribe_ws_once(api_key, model, language, keyterms, proxy_url).await {
        Ok(ws) => Ok(ws),
        Err(err)
            if !keyterms.is_empty()
                && !err.contains("auth_error")
                && !err.contains("quota_exceeded")
                && !err.contains("rate_limited")
                && !err.contains("Таймаут")
                && !err.contains("TCP connect")
                && !err.contains("Прокси") =>
        {
            eprintln!(
                "[gemini-stream] Scribe ({model}) rejected keyterms in URL ({}), retrying with update_keyterms",
                clip_text(&err, 160)
            );
            let mut ws = connect_scribe_ws_once(api_key, model, language, &[], proxy_url).await?;
            let msg = json!({
                "message_type": "update_keyterms",
                "keyterms": keyterms
            });
            if let Err(e) = ws.send(Message::Text(msg.to_string().into())).await {
                eprintln!("[gemini-stream] Scribe update_keyterms send failed: {e}");
            }
            Ok(ws)
        }
        Err(err) => Err(err),
    }
}

async fn connect_live_stt(cfg: &StreamConfig, proxy_url: &str) -> Result<LiveStt, String> {
    if cfg.is_scribe_stt() {
        let ws = connect_scribe_ws(
            &cfg.elevenlabs_api_key,
            &cfg.stt_model,
            &cfg.language,
            &cfg.stt_keyterms,
            proxy_url,
        )
        .await?;
        Ok(LiveStt::Scribe(ws))
    } else {
        let ws = connect_stt_ws(&cfg.api_key, &cfg.stt_model, &cfg.language, proxy_url).await?;
        Ok(LiveStt::Gemini(ws))
    }
}

fn spawn_stt_worker(
    stt: LiveStt,
    cmd_rx: mpsc::Receiver<SttMsg>,
    ev_tx: mpsc::UnboundedSender<SttEvent>,
) {
    match stt {
        LiveStt::Gemini(ws) => spawn_live_stt_worker(ws, cmd_rx, ev_tx),
        LiveStt::Scribe(ws) => spawn_scribe_stt_worker(ws, cmd_rx, ev_tx),
    }
}

async fn connect_stt_ws(
    api_key: &str,
    model: &str,
    language: &str,
    proxy_url: &str,
) -> Result<WsStream, String> {
    let url = bidi_ws_url(api_key);
    let mut ws = connect_gemini_ws(&url, proxy_url).await?;
    let lang_codes = stt_language_codes(language);
    let input_audio_tx = if lang_codes.is_empty() {
        json!({})
    } else {
        json!({"languageCodes": lang_codes})
    };
    let setup = json!({
        "setup": {
            "model": format!("models/{model}"),
            "generationConfig": {
                "responseModalities": ["TEXT"]
            },
            "inputAudioTranscription": input_audio_tx
        }
    });
    ws.send(Message::Text(setup.to_string().into()))
        .await
        .map_err(|e| format!("STT setup send: {e}"))?;

    let wait = async {
        while let Some(item) = ws.next().await {
            let msg = item.map_err(|e| format!("STT setup recv: {e}"))?;
            match msg {
                Message::Text(t) => {
                    let v: Value =
                        serde_json::from_str(&t).map_err(|e| format!("STT JSON: {e}"))?;
                    if v.get("setupComplete").is_some() {
                        return Ok(());
                    }
                    if let Some(err) = v.get("error") {
                        return Err(format!("STT setup error: {err}"));
                    }
                }
                Message::Binary(b) => {
                    let v: Value =
                        serde_json::from_slice(&b).map_err(|e| format!("STT JSON: {e}"))?;
                    if v.get("setupComplete").is_some() {
                        return Ok(());
                    }
                    if let Some(err) = v.get("error") {
                        return Err(format!("STT setup error: {err}"));
                    }
                }
                Message::Close(f) => {
                    return Err(format!(
                        "STT WS closed on setup: {}",
                        f.map(|x| format!("{} {}", x.code, x.reason))
                            .unwrap_or_default()
                    ));
                }
                Message::Ping(p) => {
                    let _ = ws.send(Message::Pong(p)).await;
                }
                _ => {}
            }
        }
        Err("STT WS EOF before setupComplete".into())
    };
    tokio::time::timeout(Duration::from_secs(10), wait)
        .await
        .map_err(|_| format!("Таймаут подключения STT ({model})"))??;
    Ok(ws)
}

fn wrap_pcm16_wav(pcm: &[u8], sample_rate: u32) -> Vec<u8> {
    let data_len = pcm.len() as u32;
    let byte_rate = sample_rate * 2;
    let mut wav = Vec::with_capacity(44 + pcm.len());
    wav.extend_from_slice(b"RIFF");
    wav.extend_from_slice(&(36 + data_len).to_le_bytes());
    wav.extend_from_slice(b"WAVEfmt ");
    wav.extend_from_slice(&16u32.to_le_bytes());
    wav.extend_from_slice(&1u16.to_le_bytes()); // PCM
    wav.extend_from_slice(&1u16.to_le_bytes()); // mono
    wav.extend_from_slice(&sample_rate.to_le_bytes());
    wav.extend_from_slice(&byte_rate.to_le_bytes());
    wav.extend_from_slice(&2u16.to_le_bytes()); // block align
    wav.extend_from_slice(&16u16.to_le_bytes()); // bits/sample
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&data_len.to_le_bytes());
    wav.extend_from_slice(pcm);
    wav
}

/// Batch REST transcription for `gemini-transcribe-1` / `gemini-3.5-transcribe`.
/// Uses `/v1beta/interactions` when language hints are configured, with automatic fallback to `:generateContent`.
async fn batch_transcribe(
    http: &Client,
    api_key: &str,
    stt_model: &str,
    language: &str,
    pcm_16k: &[u8],
) -> Result<String, String> {
    let wav = wrap_pcm16_wav(pcm_16k, 16_000);
    let wav_b64 = B64.encode(&wav);
    let codes = stt_language_codes(language);

    if !codes.is_empty() {
        let url = format!("{GEMINI_API_BASE}/interactions");
        let body = json!({
            "model": stt_model,
            "input": [{
                "type": "audio",
                "data": &wav_b64,
                "mime_type": "audio/wav"
            }],
            "generation_config": {
                "transcription_config": {
                    "language_codes": codes
                }
            },
            "store": false
        });
        let resp = http
            .post(&url)
            .header("x-goog-api-key", api_key)
            .json(&body)
            .send()
            .await;
        match resp {
            Ok(r) if r.status().is_success() => {
                let val: Value = r
                    .json()
                    .await
                    .map_err(|e| format!("Batch STT Interactions JSON: {e}"))?;
                let mut texts = Vec::new();
                if let Some(outputs) = val.get("outputs").and_then(Value::as_array) {
                    for o in outputs {
                        if let Some(t) = o.get("text").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) {
                            texts.push(t.to_string());
                        }
                    }
                }
                if texts.is_empty()
                    && let Some(steps) = val.get("steps").and_then(Value::as_array)
                {
                    for s in steps {
                        if let Some(content) = s.get("content").and_then(Value::as_array) {
                            for c in content {
                                if let Some(t) = c.get("text").and_then(Value::as_str).map(str::trim).filter(|x| !x.is_empty()) {
                                    texts.push(t.to_string());
                                }
                            }
                        }
                    }
                }
                return Ok(texts.join(" "));
            }
            Ok(r) if r.status().as_u16() == 400 => {
                let err = r.text().await.unwrap_or_default();
                eprintln!(
                    "[gemini-stream] batch STT /interactions returned 400 ({}), falling back to generateContent",
                    clip_text(&err, 140)
                );
            }
            Ok(r) => {
                let st = r.status();
                let err = r.text().await.unwrap_or_default();
                return Err(format!("Batch STT HTTP {st}: {}", clip_text(&err, 220)));
            }
            Err(e) => return Err(format!("Batch STT HTTP: {e}")),
        }
    }

    let url = format!("{GEMINI_API_BASE}/models/{stt_model}:generateContent");
    let body = json!({
        "contents": [{
            "role": "user",
            "parts": [{
                "inlineData": {
                    "mimeType": "audio/wav",
                    "data": &wav_b64
                }
            }]
        }]
    });
    let resp = http
        .post(&url)
        .header("x-goog-api-key", api_key)
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("Batch STT HTTP: {e}"))?;
    if !resp.status().is_success() {
        let st = resp.status();
        let err = resp.text().await.unwrap_or_default();
        return Err(format!("Batch STT HTTP {st}: {}", clip_text(&err, 220)));
    }
    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("Batch STT JSON: {e}"))?;
    let mut parts_text = Vec::new();
    if let Some(parts) = val
        .pointer("/candidates/0/content/parts")
        .and_then(Value::as_array)
    {
        for p in parts {
            let t = p
                .pointer("/audioTranscription/text")
                .and_then(Value::as_str)
                .or_else(|| p.get("text").and_then(Value::as_str))
                .unwrap_or("")
                .trim();
            if !t.is_empty() {
                parts_text.push(t.to_string());
            }
        }
    }
    Ok(parts_text.join(" "))
}

enum SttMsg {
    Audio(Vec<u8>),
    EndStream,
    Close,
}

enum SttEvent {
    Interim(String),
    Final(String),
    TurnComplete,
    Closed(String),
}

fn spawn_live_stt_worker(
    ws: WsStream,
    mut cmd_rx: mpsc::Receiver<SttMsg>,
    ev_tx: mpsc::UnboundedSender<SttEvent>,
) {
    tokio::spawn(async move {
        let (mut sink, mut stream) = ws.split();
        loop {
            tokio::select! {
                biased;
                cmd = cmd_rx.recv() => {
                    match cmd {
                        Some(SttMsg::Audio(pcm)) => {
                            let msg = json!({
                                "realtimeInput": {
                                    "audio": {
                                        "mimeType": "audio/pcm;rate=16000",
                                        "data": B64.encode(&pcm)
                                    }
                                }
                            });
                            if let Err(e) = sink.send(Message::Text(msg.to_string().into())).await {
                                let _ = ev_tx.send(SttEvent::Closed(format!("send audio: {e}")));
                                break;
                            }
                        }
                        Some(SttMsg::EndStream) => {
                            let msg = json!({"realtimeInput": {"audioStreamEnd": true}});
                            if let Err(e) = sink.send(Message::Text(msg.to_string().into())).await {
                                let _ = ev_tx.send(SttEvent::Closed(format!("send end: {e}")));
                                break;
                            }
                        }
                        Some(SttMsg::Close) | None => {
                            let _ = sink.send(Message::Close(None)).await;
                            break;
                        }
                    }
                }
                incoming = stream.next() => {
                    let Some(item) = incoming else {
                        let _ = ev_tx.send(SttEvent::Closed("EOF".into()));
                        break;
                    };
                    let msg = match item {
                        Ok(m) => m,
                        Err(e) => {
                            let _ = ev_tx.send(SttEvent::Closed(format!("read: {e}")));
                            break;
                        }
                    };
                    let txt = match msg {
                        Message::Text(t) => t.to_string(),
                        Message::Binary(b) => match String::from_utf8(b.to_vec()) {
                            Ok(s) => s,
                            Err(_) => continue,
                        },
                        Message::Ping(p) => {
                            let _ = sink.send(Message::Pong(p)).await;
                            continue;
                        }
                        Message::Close(f) => {
                            let why = f.map(|x| format!("{} {}", x.code, x.reason)).unwrap_or_else(|| "closed".into());
                            let _ = ev_tx.send(SttEvent::Closed(why));
                            break;
                        }
                        _ => continue,
                    };
                    let Ok(v) = serde_json::from_str::<Value>(&txt) else {
                        continue;
                    };
                    if let Some(sc) = v.get("serverContent") {
                        if let Some(t) = sc.pointer("/interimInputTranscription/text").and_then(Value::as_str)
                            && !t.trim().is_empty()
                        {
                            let _ = ev_tx.send(SttEvent::Interim(t.trim().to_string()));
                        }
                        if let Some(t) = sc.pointer("/inputTranscription/text").and_then(Value::as_str)
                            && !t.trim().is_empty()
                        {
                            let _ = ev_tx.send(SttEvent::Final(t.trim().to_string()));
                        }
                        if sc["generationComplete"].as_bool() == Some(true)
                            || sc["turnComplete"].as_bool() == Some(true)
                        {
                            let _ = ev_tx.send(SttEvent::TurnComplete);
                        }
                    }
                }
            }
        }
    });
}

fn spawn_scribe_stt_worker(
    ws: WsStream,
    mut cmd_rx: mpsc::Receiver<SttMsg>,
    ev_tx: mpsc::UnboundedSender<SttEvent>,
) {
    tokio::spawn(async move {
        let (mut sink, mut stream) = ws.split();
        loop {
            tokio::select! {
                biased;
                cmd = cmd_rx.recv() => {
                    match cmd {
                        Some(SttMsg::Audio(pcm)) => {
                            let msg = json!({
                                "message_type": "input_audio_chunk",
                                "audio_base_64": B64.encode(&pcm),
                                "commit": false,
                                "sample_rate": 16000
                            });
                            if let Err(e) = sink.send(Message::Text(msg.to_string().into())).await {
                                let _ = ev_tx.send(SttEvent::Closed(format!("scribe send audio: {e}")));
                                break;
                            }
                        }
                        Some(SttMsg::EndStream) => {
                            let msg = json!({
                                "message_type": "input_audio_chunk",
                                "audio_base_64": "",
                                "commit": true,
                                "sample_rate": 16000
                            });
                            if let Err(e) = sink.send(Message::Text(msg.to_string().into())).await {
                                let _ = ev_tx.send(SttEvent::Closed(format!("scribe send commit: {e}")));
                                break;
                            }
                        }
                        Some(SttMsg::Close) | None => {
                            let _ = sink.send(Message::Close(None)).await;
                            break;
                        }
                    }
                }
                incoming = stream.next() => {
                    let Some(item) = incoming else {
                        let _ = ev_tx.send(SttEvent::Closed("EOF".into()));
                        break;
                    };
                    let msg = match item {
                        Ok(m) => m,
                        Err(e) => {
                            let _ = ev_tx.send(SttEvent::Closed(format!("read: {e}")));
                            break;
                        }
                    };
                    let txt = match msg {
                        Message::Text(t) => t.to_string(),
                        Message::Binary(b) => match String::from_utf8(b.to_vec()) {
                            Ok(s) => s,
                            Err(_) => continue,
                        },
                        Message::Ping(p) => {
                            let _ = sink.send(Message::Pong(p)).await;
                            continue;
                        }
                        Message::Close(f) => {
                            let why = f.map(|x| format!("{} {}", x.code, x.reason)).unwrap_or_else(|| "closed".into());
                            let _ = ev_tx.send(SttEvent::Closed(why));
                            break;
                        }
                        _ => continue,
                    };
                    let Ok(v) = serde_json::from_str::<Value>(&txt) else {
                        continue;
                    };
                    match v["message_type"].as_str().unwrap_or("") {
                        "partial_transcript" => {
                            if let Some(t) = v["text"].as_str().map(str::trim).filter(|s| !s.is_empty()) {
                                let _ = ev_tx.send(SttEvent::Interim(t.to_string()));
                            }
                        }
                        "committed_transcript" | "committed_transcript_with_timestamps" => {
                            if let Some(t) = v["text"].as_str().map(str::trim).filter(|s| !s.is_empty()) {
                                let _ = ev_tx.send(SttEvent::Final(t.to_string()));
                            }
                            let _ = ev_tx.send(SttEvent::TurnComplete);
                        }
                        "keyterms_updated" => {
                            eprintln!(
                                "[gemini-stream] Scribe keyterms updated: count={}",
                                v["keyterm_count"]
                            );
                        }
                        "keyterms_update_rejected" => {
                            eprintln!(
                                "[gemini-stream] Scribe keyterms rejected: {}",
                                clip_text(&txt, 180)
                            );
                        }
                        mt @ (
                            "error"
                            | "auth_error"
                            | "quota_exceeded"
                            | "input_error"
                            | "rate_limited"
                            | "commit_throttled"
                            | "transcriber_error"
                        ) => {
                            let detail = v["error"].as_str().unwrap_or(mt);
                            let _ = ev_tx.send(SttEvent::Closed(format!("{mt}: {detail}")));
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }
    });
}

#[derive(Clone, Debug, Default)]
struct PromptModules {
    persona: String,
    music_rules: String,
    city: String,
    room: String,
    now_line: String,
    ha_snapshot: String,
    memory_dossier: String,
}

#[derive(Clone, Debug, Default)]
struct SessionContext {
    now_line: String,
    ha_snapshot: String,
    memory_dossier: String,
    session_only_history: bool,
}

fn parse_prompt_modules(raw: &str) -> PromptModules {
    let text = raw.trim();
    if text.is_empty() {
        return PromptModules::default();
    }

    let first_para = text.split("\n\n").next().unwrap_or("").trim();
    let (persona, music_rules) = if let Some(idx) = first_para.find("Музыка (Tidal):") {
        (
            first_para[..idx].trim().to_string(),
            first_para[idx..].trim().to_string(),
        )
    } else {
        (first_para.to_string(), String::new())
    };

    let mut city = String::new();
    if let Some(idx) = text.find("Хозяин живёт в городе ") {
        let after = &text[idx + "Хозяин живёт в городе ".len()..];
        let end = after
            .find(['—', '-', '.', '\n', ','])
            .unwrap_or(after.len());
        city = after[..end].trim().to_string();
    }

    let mut room = String::new();
    if let Some(idx) = text.find("Колонка стоит в комнате «") {
        let after = &text[idx + "Колонка стоит в комнате «".len()..];
        if let Some(end) = after.find('»') {
            room = after[..end].trim().to_string();
        }
    } else if let Some(idx) = text.find("находится в комнате ") {
        let after = &text[idx + "находится в комнате ".len()..];
        let end = after.find(['.', ',', '\n', '(']).unwrap_or(after.len());
        room = after[..end].trim().to_string();
    }

    let now_line = text
        .lines()
        .map(str::trim)
        .find(|l| l.starts_with("Сейчас "))
        .unwrap_or("")
        .to_string();

    let mut ha_snapshot = String::new();
    if let Some(idx) = text.find("Home Assistant:") {
        let after_ha = &text[idx..];
        let body_start = after_ha.find("\n[").map(|p| p + 1).unwrap_or(0);
        let slice = &after_ha[body_start..];
        let end = slice
            .find("\n\nКолонка стоит в комнате")
            .or_else(|| slice.find("Колонка стоит в комнате"))
            .or_else(|| slice.find("\nОтвечай кратко"))
            .unwrap_or(slice.len());
        ha_snapshot = slice[..end].trim().to_string();
    }

    let mut memory_dossier = String::new();
    if let Some(idx) = text.find("Что ты знаешь о хозяине") {
        let slice = &text[idx..];
        let end = slice
            .find("Последние реплики дословно")
            .or_else(|| slice.find("Говори в характере"))
            .unwrap_or(slice.len());
        memory_dossier = slice[..end].trim().to_string();
    }

    // If raw doesn't contain any YaJarvis markers, treat the whole string as persona.
    let has_markers = !city.is_empty()
        || !room.is_empty()
        || !now_line.is_empty()
        || !ha_snapshot.is_empty()
        || !memory_dossier.is_empty()
        || !music_rules.is_empty()
        || text.contains("Постоянное правило колонки:");

    let persona = if has_markers {
        persona
    } else {
        text.to_string()
    };

    PromptModules {
        persona,
        music_rules,
        city,
        room,
        now_line,
        ha_snapshot,
        memory_dossier,
    }
}

fn strip_verbatim_history(raw: &str) -> String {
    if let Some(start) = raw.find("Последние реплики дословно")
        && let Some(rel_end) = raw[start..].find("Говори в характере")
    {
        let mut out = String::with_capacity(raw.len() - rel_end);
        out.push_str(raw[..start].trim_end());
        out.push_str("\n\n");
        out.push_str(raw[start + rel_end..].trim_start());
        out
    } else {
        raw.to_string()
    }
}

const COMPACT_TIDAL_RULES: &str = "Музыка (Tidal): «трек/песня X» -> play_music(query=\"трек X\"); «альбом/группа — альбом» -> query=\"альбом <группа> <альбом>\"; «группа X» -> query=\"группа X\"; «плейлист/микс X» -> query=\"плейлист X\"; «мой плейлист/любимые» -> query=\"мне нравится\". Иностранные названия пиши латиницей. Шаффл -> tidal_shuffle.";
const DEFAULT_PERSONA: &str = "Ты — «Джарвис», голосовой помощник в умной колонке. Говори кратко, живо и по делу на русском.";

fn build_session_prompt(raw: &str, cfg: &StreamConfig) -> (String, SessionContext, bool) {
    let mods = parse_prompt_modules(raw);
    let ctx = SessionContext {
        now_line: mods.now_line.clone(),
        ha_snapshot: mods.ha_snapshot.clone(),
        memory_dossier: mods.memory_dossier.clone(),
        session_only_history: cfg.prompt_session_only_history,
    };

    if !cfg.prompt_compact && !cfg.prompt_cache_mode {
        let base = if raw.trim().is_empty() {
            DEFAULT_PERSONA.to_string()
        } else if cfg.prompt_session_only_history {
            strip_verbatim_history(raw)
        } else {
            raw.to_string()
        };
        let prompt = format!(
            "{base}\nОтвечай кратко, естественно для озвучивания голосом, без Markdown, звёздочек и маркированных списков. Если нужно вызвать инструмент, не пиши текст перед вызовом — сначала вызови инструмент, а потом кратко ответь один раз по результату."
        );
        return (prompt, ctx, false);
    }

    // Dynamic sections stay out of systemInstruction whenever prompt_cache_mode is enabled.
    let include_time = !cfg.prompt_cache_mode && !mods.now_line.is_empty();
    let include_ha = !cfg.prompt_cache_mode && cfg.prompt_keep_ha_in_system && !mods.ha_snapshot.is_empty();
    let include_memory = !cfg.prompt_cache_mode
        && cfg.prompt_keep_memory_in_system
        && !cfg.prompt_session_only_history
        && !mods.memory_dossier.is_empty();

    let needs_context_tool = cfg.prompt_cache_mode
        || !cfg.prompt_keep_ha_in_system
        || (!cfg.prompt_keep_memory_in_system && !cfg.prompt_session_only_history);

    let mut sections: Vec<String> = Vec::with_capacity(7);

    // 1. Persona (static)
    let persona = if mods.persona.is_empty() {
        DEFAULT_PERSONA.to_string()
    } else {
        mods.persona.clone()
    };
    sections.push(persona);

    // 2. Output format (static)
    sections.push("Имя: «Джарвис». Язык: русский (отвечай кратко, для озвучки голосом, без Markdown, звёздочек и списков).".into());

    // 3. Static location
    let mut loc_parts = Vec::new();
    if !mods.city.is_empty() {
        loc_parts.push(format!("Город: {}.", mods.city));
    }
    if !mods.room.is_empty() {
        loc_parts.push(format!("Комната колонки: {}.", mods.room));
    }
    if !loc_parts.is_empty() {
        sections.push(loc_parts.join(" "));
    }

    // 4. Music module (static)
    if cfg.prompt_keep_music {
        if !cfg.prompt_compact && !mods.music_rules.is_empty() {
            sections.push(mods.music_rules.clone());
        } else {
            sections.push(COMPACT_TIDAL_RULES.into());
        }
    } else {
        sections.push("Музыка: используй play_music, music_control, tidal_list_playlists, tidal_shuffle.".into());
    }

    // 5. Optional dynamic modules (only when cache mode is off and explicitly enabled)
    if include_time {
        sections.push(mods.now_line.clone());
    }
    if include_ha {
        sections.push(format!("Home Assistant:\n{}", mods.ha_snapshot));
    }
    if include_memory {
        sections.push(mods.memory_dossier.clone());
    }

    // 6. Compact static rules (no duplicates, no YouTube video essay)
    let mut rules = vec![
        "Правила:".to_string(),
        "- Не пиши текст перед вызовом инструмента — сначала вызови инструмент, затем кратко ответь по результату (для запуска/переключения музыки достаточно 1–2 слов: «Включил», «Готово»).".to_string(),
    ];
    if needs_context_tool {
        let mut items = vec!["дату/время (time)", "снимок устройств и датчиков дома (home)"];
        if !cfg.prompt_session_only_history {
            items.push("досье памяти (memory)");
        }
        rules.push(format!(
            "- Актуальные {} запрашивай через get_context(section). Прошлые разговоры — через recall_conversation.",
            items.join(", ")
        ));
    } else if !cfg.prompt_session_only_history {
        rules.push("- Прошлые разговоры ищи через recall_conversation.".to_string());
    }
    rules.push("- Вызывай end_conversation ТОЛЬКО по явной просьбе замолчать, остановиться или уйти; после вызова ничего не говори.".to_string());
    sections.push(rules.join("\n"));

    (sections.join("\n\n"), ctx, needs_context_tool)
}

fn get_context_tool_decl() -> Value {
    json!({
        "name": "get_context",
        "description": "Получить актуальные динамические данные колонки: текущие дату и время (time), снимок устройств и датчиков Home Assistant (home), досье памяти (memory) или всё сразу (all).",
        "parametersJsonSchema": {
            "type": "object",
            "properties": {
                "section": {
                    "type": "string",
                    "enum": ["time", "home", "memory", "all"],
                    "description": "Раздел контекста"
                }
            },
            "required": ["section"]
        }
    })
}

fn resolve_get_context(ctx: &SessionContext, args: &Value) -> String {
    let section = args["section"].as_str().unwrap_or("all").trim().to_ascii_lowercase();
    let time_str = if ctx.now_line.is_empty() {
        "Текущее время недоступно.".to_string()
    } else {
        ctx.now_line.clone()
    };
    let home_str = if ctx.ha_snapshot.is_empty() {
        "Список устройств Home Assistant не передан — используй home_assistant(action=\"search\").".to_string()
    } else {
        ctx.ha_snapshot.clone()
    };
    let mem_str = if ctx.session_only_history {
        "История прошлых диалогов отключена (режим одного диалога). При явном вопросе о прошлом используй recall_conversation.".to_string()
    } else if ctx.memory_dossier.is_empty() {
        "Досье пустое; для прошлых разговоров используй recall_conversation.".to_string()
    } else {
        ctx.memory_dossier.clone()
    };

    match section.as_str() {
        "time" => time_str,
        "home" => home_str,
        "memory" => mem_str,
        _ => {
            let mut parts = vec![time_str, home_str];
            if !ctx.session_only_history {
                parts.push(mem_str);
            }
            parts.join("\n\n")
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_stream_session(
    id: String,
    cfg: StreamConfig,
    effective_proxy: String,
    voice: String,
    instructions: String,
    tools: Vec<Value>,
    http: Client,
    initial_stt: Option<LiveStt>,
    open_elapsed_ms: u128,
    mut rx: mpsc::Receiver<StreamCmd>,
    host: HostLink,
    sessions: Arc<Mutex<HashMap<String, mpsc::Sender<StreamCmd>>>>,
) {
    let is_live_stt = cfg.is_live_stt();
    let mut preroll_filter = InitialPrerollFilter::new(
        open_elapsed_ms,
        cfg.trim_wake_preroll,
        cfg.wake_preroll_trim_ms,
    );
    let mut vad = AdaptiveVad::new();
    let mut pre_roll: VecDeque<Vec<u8>> = VecDeque::new();
    let mut pre_roll_bytes: usize = 0;
    let mut utterance_buf: Vec<u8> = Vec::new();
    let mut stt_send_buf: Vec<u8> = Vec::with_capacity(6400);

    // Live STT worker channels (read continuously in tokio::select! so Binary frames are NEVER dropped!)
    let (mut stt_cmd_tx, mut stt_ev_rx): (
        Option<mpsc::Sender<SttMsg>>,
        Option<mpsc::UnboundedReceiver<SttEvent>>,
    ) = if let Some(stt) = initial_stt {
        let (ctx, crx) = mpsc::channel(128);
        let (etx, erx) = mpsc::unbounded_channel();
        spawn_stt_worker(stt, crx, etx);
        (Some(ctx), Some(erx))
    } else {
        (None, None)
    };

    let mut stt_final_buf = String::new();
    let mut stt_interim_buf = String::new();
    let mut stt_sent_bytes: usize = 0;
    let mut stt_end_sent_at: Option<Instant> = None;
    let mut stt_last_text_at: Option<Instant> = None;
    let mut stt_last_used = Instant::now();
    let mut initial_speech_notified = false;
    let first_audio_emitted = Arc::new(AtomicBool::new(false));

    let history = Arc::new(tokio::sync::Mutex::new(Vec::<Value>::new()));
    let playback_end: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
    let closing_after_music = Arc::new(AtomicBool::new(false));
    let mut active_cancel: Option<watch::Sender<bool>> = None;
    let mut active_turn_running = false;
    let (turn_done_tx, mut turn_done_rx) = mpsc::unbounded_channel::<()>();

    // Batch STT results come back asynchronously without blocking Feed!
    let (batch_stt_tx, mut batch_stt_rx) =
        mpsc::unbounded_channel::<(Result<String, String>, Instant)>();
    let mut batch_stt_inflight = false;

    let (full_instructions, session_ctx, needs_context_tool) =
        build_session_prompt(&instructions, &cfg);
    let session_ctx = Arc::new(session_ctx);
    let mut tool_decls = gemini_declarations(&tools, false, cfg.prompt_compact);
    if needs_context_tool && !tool_decls.iter().any(|d| d["name"] == "get_context") {
        tool_decls.push(get_context_tool_decl());
        tool_decls.sort_by(|a, b| {
            a["name"]
                .as_str()
                .unwrap_or("")
                .cmp(b["name"].as_str().unwrap_or(""))
        });
    }
    eprintln!(
        "[gemini-stream] {id} prompt: raw={}ch -> final={}ch (compact={}, cache={}, session_only={}, music={}, ha={}, mem={}), tools={}",
        instructions.len(),
        full_instructions.len(),
        cfg.prompt_compact,
        cfg.prompt_cache_mode,
        cfg.prompt_session_only_history,
        cfg.prompt_keep_music,
        cfg.prompt_keep_ha_in_system,
        cfg.prompt_keep_memory_in_system,
        tool_decls.len()
    );

    let mut tick = tokio::time::interval(Duration::from_millis(120));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    macro_rules! process_ready_pcm {
        ($ready_pcm:expr, $trim_info:expr) => {{
            if let Some((total_b, dropped_b, wall_ms)) = $trim_info {
                eprintln!(
                    "[gemini-stream] {id} trimmed jarvisd preroll: burst={total_b}B ({}ms audio in {wall_ms}ms), dropped={dropped_b}B, kept={}B",
                    total_b / 32,
                    $ready_pcm.len()
                );
            }
            for frame in $ready_pcm.chunks(VAD_FRAME_BYTES) {
                if frame.len() < 2 {
                    continue;
                }
                let frame_vec = frame.to_vec();
                let now = Instant::now();
                let bot_playing = active_turn_running
                    || playback_end
                        .lock()
                        .unwrap()
                        .is_some_and(|end| now < end + Duration::from_millis(ECHO_TAIL_MS));

                let (started, ended, barged_in, rms) =
                    vad.process(&frame_vec, cfg.silence_ms, bot_playing, cfg.echo_guard);

                if barged_in {
                    eprintln!("[gemini-stream] {id} barge-in (rms={rms:.0})");
                    if let Some(cancel) = active_cancel.take() {
                        let _ = cancel.send(true);
                    }
                    active_turn_running = false;
                    *playback_end.lock().unwrap() = None;
                    let _ = host.realtime_event(&id, "speech_started", Value::Null, false).await;
                }

                // Echo guard: do NOT feed speaker's own TTS audio into STT!
                if bot_playing && cfg.echo_guard == EchoGuard::MuteWhileSpeaking && !barged_in {
                    continue;
                }

                if started && !barged_in {
                    // Only send speech_started before first bot audio (prevents accidental flush!).
                    if !initial_speech_notified && !first_audio_emitted.load(Ordering::Acquire) {
                        initial_speech_notified = true;
                        let _ = host.realtime_event(&id, "speech_started", Value::Null, false).await;
                    }
                    utterance_buf.clear();
                    while let Some(chunk) = pre_roll.pop_front() {
                        pre_roll_bytes = pre_roll_bytes.saturating_sub(chunk.len());
                        if utterance_buf.len() < MAX_UTTERANCE_BYTES {
                            utterance_buf.extend_from_slice(&chunk);
                        }
                        if is_live_stt {
                            stt_send_buf.extend_from_slice(&chunk);
                        }
                    }
                }

                if is_live_stt {
                    // Reconnect live STT WS if it closed or approached 100s idle timeout.
                    if (stt_cmd_tx.is_none() || stt_last_used.elapsed() > Duration::from_secs(95))
                        && (vad.speaking || rms > 40.0)
                    {
                        if let Ok(stt) = connect_live_stt(&cfg, &effective_proxy).await {
                            let (ctx, crx) = mpsc::channel(128);
                            let (etx, erx) = mpsc::unbounded_channel();
                            spawn_stt_worker(stt, crx, etx);
                            stt_cmd_tx = Some(ctx);
                            stt_ev_rx = Some(erx);
                            stt_last_used = Instant::now();
                        }
                    }

                    // Stream mic audio continuously while not bot-muted (or while speaking),
                    // so even very soft speech at mic_boost_db=5 reaches Google's neural STT!
                    if !bot_playing || barged_in {
                        if vad.speaking || ended || rms > 25.0 || stt_sent_bytes > 0 {
                            if utterance_buf.len() < MAX_UTTERANCE_BYTES {
                                utterance_buf.extend_from_slice(&frame_vec);
                            }
                            stt_send_buf.extend_from_slice(&frame_vec);
                            if stt_send_buf.len() >= 3200 || ended {
                                if let Some(tx) = &stt_cmd_tx {
                                    let chunk = std::mem::take(&mut stt_send_buf);
                                    stt_sent_bytes += chunk.len();
                                    let _ = tx.try_send(SttMsg::Audio(chunk));
                                    stt_last_used = Instant::now();
                                } else {
                                    stt_send_buf.clear();
                                }
                            }
                        }
                    }

                    if ended && stt_sent_bytes > 0 && stt_end_sent_at.is_none() {
                        eprintln!(
                            "[gemini-stream] {id} VAD end (noise={:.0}, sent={}B), flushing live STT",
                            vad.noise_rms, stt_sent_bytes
                        );
                        if let Some(tx) = &stt_cmd_tx {
                            let _ = tx.try_send(SttMsg::EndStream);
                            stt_end_sent_at = Some(Instant::now());
                        }
                    }
                } else {
                    // Batch STT mode (`gemini-transcribe-1` / `gemini-3.5-transcribe`)
                    if vad.speaking || ended {
                        if utterance_buf.len() < MAX_UTTERANCE_BYTES {
                            utterance_buf.extend_from_slice(&frame_vec);
                        }
                        if ended && !utterance_buf.is_empty() && !batch_stt_inflight {
                            let pcm_clip = std::mem::take(&mut utterance_buf);
                            let dur_ms = (pcm_clip.len() / 32) as u64;
                            eprintln!(
                                "[gemini-stream] {id} VAD end batch (dur={dur_ms}ms, noise={:.0})",
                                vad.noise_rms
                            );
                            batch_stt_inflight = true;
                            let _ = host.realtime_event(&id, "working", json!(1), false).await;
                            let t_end = Instant::now();
                            let http_c = http.clone();
                            let key_c = cfg.api_key.clone();
                            let model_c = cfg.stt_model.clone();
                            let lang_c = cfg.language.clone();
                            let tx_c = batch_stt_tx.clone();
                            tokio::spawn(async move {
                                let res = batch_transcribe(&http_c, &key_c, &model_c, &lang_c, &pcm_clip).await;
                                let _ = tx_c.send((res, t_end));
                            });
                        }
                    } else {
                        pre_roll_bytes += frame_vec.len();
                        pre_roll.push_back(frame_vec);
                        while pre_roll_bytes > PRE_ROLL_MAX_BYTES {
                            if let Some(front) = pre_roll.pop_front() {
                                pre_roll_bytes = pre_roll_bytes.saturating_sub(front.len());
                            } else {
                                break;
                            }
                        }
                    }
                }
            }
        }};
    }

    // Helper closure-style macro to launch an LLM->TTS turn cleanly.
    macro_rules! launch_turn {
        ($transcript:expr, $t_end:expr) => {{
            stt_final_buf.clear();
            stt_interim_buf.clear();
            stt_send_buf.clear();
            utterance_buf.clear();
            stt_end_sent_at = None;
            stt_last_text_at = None;
            if let Some(clean) = sanitize_transcript(&$transcript) {
                let stt_ms = $t_end.elapsed().as_millis();
                eprintln!(
                    "[gemini-stream] {id} STT ({}, {stt_ms}ms): {}",
                    cfg.stt_model,
                    clip_text(&clean, 120)
                );
                let _ = host
                    .realtime_event(&id, "user", Value::String(clean.clone()), true)
                    .await;
                if let Some(cancel) = active_cancel.take() {
                    let _ = cancel.send(true);
                }
                let (cancel_tx, cancel_rx) = watch::channel(false);
                active_cancel = Some(cancel_tx);
                active_turn_running = true;

                let id_c = id.clone();
                let cfg_c = cfg.clone();
                let voice_c = voice.clone();
                let instr_c = full_instructions.clone();
                let decls_c = tool_decls.clone();
                let http_c = http.clone();
                let host_c = host.clone();
                let hist_c = history.clone();
                let ctx_c = session_ctx.clone();
                let pb_c = playback_end.clone();
                let fa_c = first_audio_emitted.clone();
                let cam_c = closing_after_music.clone();
                let done_tx = turn_done_tx.clone();

                tokio::spawn(async move {
                    run_llm_tts_turn(
                        id_c,
                        cfg_c,
                        voice_c,
                        instr_c,
                        decls_c,
                        clean,
                        $t_end,
                        stt_ms,
                        http_c,
                        host_c,
                        hist_c,
                        ctx_c,
                        pb_c,
                        fa_c,
                        cam_c,
                        cancel_rx,
                    )
                    .await;
                    let _ = done_tx.send(());
                });
            } else {
                eprintln!(
                    "[gemini-stream] {id} ignored noise/wake transcript: {:?}",
                    $transcript
                );
            }
        }};
    }

    loop {
        tokio::select! {
            biased;
            _ = turn_done_rx.recv() => {
                active_turn_running = false;
            }
            Some((res, t_end)) = batch_stt_rx.recv() => {
                batch_stt_inflight = false;
                let _ = host.realtime_event(&id, "working", json!(-1), false).await;
                match res {
                    Ok(text) => {
                        if !text.trim().is_empty() {
                            launch_turn!(text, t_end);
                        } else {
                            eprintln!("[gemini-stream] {id} batch STT empty ({}ms)", t_end.elapsed().as_millis());
                        }
                    }
                    Err(e) => {
                        eprintln!("[gemini-stream] {id} batch STT error: {e}");
                        let _ = host.realtime_event(&id, "error", Value::String(e), false).await;
                    }
                }
            }
            Some(ev) = async {
                match stt_ev_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match ev {
                    SttEvent::Interim(t) => {
                        let bot_busy = active_turn_running
                            || closing_after_music.load(Ordering::Acquire)
                            || playback_end
                                .lock()
                                .unwrap()
                                .is_some_and(|end| Instant::now() < end + Duration::from_millis(ECHO_TAIL_MS));
                        if bot_busy {
                            stt_final_buf.clear();
                            stt_interim_buf.clear();
                            continue;
                        }
                        stt_interim_buf = t;
                        stt_last_text_at = Some(Instant::now());
                        if !initial_speech_notified && !first_audio_emitted.load(Ordering::Acquire) {
                            initial_speech_notified = true;
                            let _ = host.realtime_event(&id, "speech_started", Value::Null, false).await;
                        }
                    }
                    SttEvent::Final(t) => {
                        let bot_busy = active_turn_running
                            || closing_after_music.load(Ordering::Acquire)
                            || playback_end
                                .lock()
                                .unwrap()
                                .is_some_and(|end| Instant::now() < end + Duration::from_millis(ECHO_TAIL_MS));
                        if bot_busy {
                            stt_final_buf.clear();
                            stt_interim_buf.clear();
                            continue;
                        }
                        if stt_final_buf.is_empty() || t.len() >= stt_final_buf.len() {
                            stt_final_buf = t;
                        } else {
                            stt_final_buf.push(' ');
                            stt_final_buf.push_str(&t);
                        }
                        stt_last_text_at = Some(Instant::now());
                        if !initial_speech_notified && !first_audio_emitted.load(Ordering::Acquire) {
                            initial_speech_notified = true;
                            let _ = host.realtime_event(&id, "speech_started", Value::Null, false).await;
                        }
                    }
                    SttEvent::TurnComplete => {
                        let bot_busy = active_turn_running
                            || closing_after_music.load(Ordering::Acquire)
                            || playback_end
                                .lock()
                                .unwrap()
                                .is_some_and(|end| Instant::now() < end + Duration::from_millis(ECHO_TAIL_MS));
                        if bot_busy {
                            stt_final_buf.clear();
                            stt_interim_buf.clear();
                            stt_end_sent_at = None;
                            stt_last_text_at = None;
                            stt_sent_bytes = 0;
                            continue;
                        }
                        let t_end = stt_end_sent_at.take().unwrap_or_else(Instant::now);
                        stt_last_text_at = None;
                        stt_sent_bytes = 0;
                        let text = if !stt_final_buf.trim().is_empty() {
                            std::mem::take(&mut stt_final_buf)
                        } else {
                            std::mem::take(&mut stt_interim_buf)
                        };
                        stt_interim_buf.clear();
                        utterance_buf.clear();
                        stt_send_buf.clear();
                        vad.reset_turn();
                        if !text.trim().is_empty() {
                            launch_turn!(text, t_end);
                        }
                    }
                    SttEvent::Closed(why) => {
                        eprintln!("[gemini-stream] {id} live STT WS closed: {why}");
                        stt_cmd_tx = None;
                        stt_ev_rx = None;
                        // If we were waiting for finalization, fall back to any accumulated text or REST transcribe!
                        if let Some(t_end) = stt_end_sent_at.take() {
                            let text = if !stt_final_buf.trim().is_empty() {
                                std::mem::take(&mut stt_final_buf)
                            } else {
                                std::mem::take(&mut stt_interim_buf)
                            };
                            stt_interim_buf.clear();
                            if !text.trim().is_empty() {
                                launch_turn!(text, t_end);
                            }
                        }
                    }
                }
            }
            _ = tick.tick() => {
                if !closing_after_music.load(Ordering::Acquire)
                    && let Some((ready_pcm, trim_info)) = preroll_filter.flush_if_timed_out(Instant::now())
                {
                    process_ready_pcm!(ready_pcm, trim_info);
                }

                // Safety net 1: if audioStreamEnd was sent and live STT didn't emit turnComplete within 1.5s,
                // flush whatever final/interim transcript we already have (never hang 5s!).
                if let Some(sent_at) = stt_end_sent_at
                    && sent_at.elapsed() >= Duration::from_millis(1500)
                {
                    stt_end_sent_at = None;
                    stt_last_text_at = None;
                    stt_sent_bytes = 0;
                    let text = if !stt_final_buf.trim().is_empty() {
                        std::mem::take(&mut stt_final_buf)
                    } else {
                        std::mem::take(&mut stt_interim_buf)
                    };
                    stt_interim_buf.clear();
                    if !text.trim().is_empty() {
                        eprintln!("[gemini-stream] {id} STT soft-flush after 1.5s");
                        launch_turn!(text, sent_at);
                    } else if !utterance_buf.is_empty() && !batch_stt_inflight {
                        // Last-resort fallback to batch gemini-transcribe-1 so user is NEVER ignored!
                        let pcm = std::mem::take(&mut utterance_buf);
                        batch_stt_inflight = true;
                        let _ = host.realtime_event(&id, "working", json!(1), false).await;
                        let http_c = http.clone();
                        let key_c = cfg.api_key.clone();
                        let lang_c = cfg.language.clone();
                        let tx_c = batch_stt_tx.clone();
                        tokio::spawn(async move {
                            let res = batch_transcribe(&http_c, &key_c, "gemini-transcribe-1", &lang_c, &pcm).await;
                            let _ = tx_c.send((res, sent_at));
                        });
                    }
                }

                // Safety net 2: if live STT emitted interim/final text, VAD didn't trigger end yet,
                // and no new STT text arrived for silence_ms + 300ms while mic is quiet, flush now!
                if is_live_stt
                    && stt_end_sent_at.is_none()
                    && !active_turn_running
                    && let Some(last_t) = stt_last_text_at
                    && last_t.elapsed() >= Duration::from_millis(cfg.silence_ms + 300)
                    && (!stt_final_buf.is_empty() || !stt_interim_buf.is_empty())
                {
                    if let Some(tx) = &stt_cmd_tx {
                        let _ = tx.try_send(SttMsg::EndStream);
                        stt_end_sent_at = Some(Instant::now());
                    }
                }
            }
            cmd = rx.recv() => {
                match cmd {
                    Some(StreamCmd::Close) | None => {
                        if let Some(cancel) = active_cancel.take() {
                            let _ = cancel.send(true);
                        }
                        if let Some(tx) = stt_cmd_tx.take() {
                            let _ = tx.try_send(SttMsg::Close);
                        }
                        break;
                    }
                    Some(StreamCmd::Say(text)) => {
                        if let Some(cancel) = active_cancel.take() {
                            let _ = cancel.send(true);
                        }
                        let (cancel_tx, cancel_rx) = watch::channel(false);
                        active_cancel = Some(cancel_tx);
                        active_turn_running = true;
                        let http_c = http.clone();
                        let cfg_c = cfg.clone();
                        let voice_c = voice.clone();
                        let host_c = host.clone();
                        let id_c = id.clone();
                        let pb_c = playback_end.clone();
                        let fa_c = first_audio_emitted.clone();
                        let done_tx = turn_done_tx.clone();
                        tokio::spawn(async move {
                            let mut first_audio = false;
                            if let Err(e) = stream_tts_sentence(
                                &http_c,
                                &cfg_c.api_key,
                                &cfg_c.tts_model,
                                &cfg_c.language,
                                &voice_c,
                                &text,
                                &host_c,
                                &id_c,
                                &mut first_audio,
                                &pb_c,
                                &fa_c,
                                &cancel_rx,
                                None,
                            )
                            .await
                            {
                                eprintln!("[gemini-stream] {id_c} say TTS error: {e}");
                                let _ = host_c.realtime_event(&id_c, "error", Value::String(e), false).await;
                            }
                            let _ = done_tx.send(());
                        });
                    }
                    Some(StreamCmd::Feed(pcm)) => {
                        if closing_after_music.load(Ordering::Acquire) {
                            continue;
                        }
                        let Some((ready_pcm, trim_info)) = preroll_filter.push(pcm, Instant::now()) else {
                            continue;
                        };
                        process_ready_pcm!(ready_pcm, trim_info);
                    }
                }
            }
        }
    }

    sessions.lock().unwrap().remove(&id);
    eprintln!("[gemini-stream] session {id} ended");
}

struct SentenceSplitter {
    buf: String,
}

impl SentenceSplitter {
    fn new() -> Self {
        Self { buf: String::new() }
    }

    fn push(&mut self, delta: &str) -> Vec<String> {
        self.buf.push_str(delta);
        let mut ready = Vec::new();
        loop {
            let Some(cut) = self.find_split() else {
                break;
            };
            let chunk = self.buf[..cut].to_string();
            self.buf.drain(..cut);
            let clean = clean_for_tts(&chunk);
            if !clean.is_empty() {
                ready.push(clean);
            }
        }
        ready
    }

    fn flush(&mut self) -> Option<String> {
        let rest = std::mem::take(&mut self.buf);
        let clean = clean_for_tts(&rest);
        if clean.is_empty() { None } else { Some(clean) }
    }

    fn find_split(&self) -> Option<usize> {
        let bytes = self.buf.as_bytes();
        let mut non_ws = 0usize;
        for (idx, ch) in self.buf.char_indices() {
            if !ch.is_whitespace() {
                non_ws += 1;
            }
            let next_idx = idx + ch.len_utf8();
            if ch == '\n' && non_ws >= 6 {
                return Some(next_idx);
            }
            if matches!(ch, '.' | '!' | '?' | '…') && non_ws >= 14 && next_idx < bytes.len() {
                let next_ch = self.buf[next_idx..].chars().next().unwrap_or(' ');
                if next_ch.is_whitespace() {
                    let prev = self.buf[..idx].trim_end();
                    let last_word = prev.split_whitespace().last().unwrap_or("");
                    if !(ch == '.'
                        && last_word.chars().count() <= 2
                        && last_word.chars().all(char::is_alphabetic))
                    {
                        return Some(next_idx);
                    }
                }
            }
            if matches!(ch, ';' | ':') && non_ws >= 80 && next_idx < bytes.len() {
                let next_ch = self.buf[next_idx..].chars().next().unwrap_or(' ');
                if next_ch.is_whitespace() {
                    return Some(next_idx);
                }
            }
        }
        None
    }
}

fn clean_for_tts(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut prev_space = true;
    for ch in s.chars() {
        if matches!(ch, '*' | '`' | '#' | '_') {
            continue;
        }
        if ch.is_whitespace() {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push(ch);
            prev_space = false;
        }
    }
    out.trim().to_string()
}

#[derive(Default)]
struct LlmTurnOut {
    full_text: String,
    model_parts: Vec<Value>,
    tool_calls: Vec<(String, Value)>,
    suppressed_text: bool,
    prompt_tokens: u64,
    cached_tokens: u64,
    output_tokens: u64,
    ttft_ms: Option<u128>,
}

#[allow(clippy::too_many_arguments)]
async fn run_llm_tts_turn(
    id: String,
    cfg: StreamConfig,
    voice: String,
    instructions: String,
    tool_decls: Vec<Value>,
    user_text: String,
    turn_start: Instant,
    stt_ms: u128,
    http: Client,
    host: HostLink,
    history: Arc<tokio::sync::Mutex<Vec<Value>>>,
    session_ctx: Arc<SessionContext>,
    playback_end: Arc<Mutex<Option<Instant>>>,
    first_audio_emitted: Arc<AtomicBool>,
    closing_after_music: Arc<AtomicBool>,
    cancel_rx: watch::Receiver<bool>,
) {
    let _ = host.realtime_event(&id, "working", json!(1), false).await;
    let working_cleared = Arc::new(AtomicBool::new(false));
    let first_audio_ms = Arc::new(Mutex::new(None::<u128>));

    {
        let mut h = history.lock().await;
        h.push(json!({"role": "user", "parts": [{"text": user_text}]}));
        if h.len() > 20 {
            let drain = h.len() - 20;
            h.drain(..drain);
        }
    }

    let (tts_tx, mut tts_rx) = mpsc::unbounded_channel::<String>();
    let http_tts = http.clone();
    let cfg_tts = cfg.clone();
    let voice_tts = voice.clone();
    let host_tts = host.clone();
    let id_tts = id.clone();
    let pb_tts = playback_end.clone();
    let fa_tts = first_audio_emitted.clone();
    let cancel_tts = cancel_rx.clone();
    let wc_tts = working_cleared.clone();
    let fam_tts = first_audio_ms.clone();

    let tts_task = tokio::spawn(async move {
        let mut first_audio_seen = false;
        while let Some(sentence) = tts_rx.recv().await {
            if *cancel_tts.borrow() {
                break;
            }
            let first_cb = Some((turn_start, wc_tts.clone(), fam_tts.clone()));
            if let Err(e) = stream_tts_sentence(
                &http_tts,
                &cfg_tts.api_key,
                &cfg_tts.tts_model,
                &cfg_tts.language,
                &voice_tts,
                &sentence,
                &host_tts,
                &id_tts,
                &mut first_audio_seen,
                &pb_tts,
                &fa_tts,
                &cancel_tts,
                first_cb,
            )
            .await
            {
                eprintln!("[gemini-stream] {id_tts} TTS error: {e}");
                let _ = host_tts
                    .realtime_event(&id_tts, "error", Value::String(format!("TTS: {e}")), false)
                    .await;
                break;
            }
        }
    });

    let mut total_bot_text = String::new();
    let mut llm_ttft_ms: Option<u128> = None;
    let mut started_music = false;

    for _round in 0..6 {
        if *cancel_rx.borrow() {
            break;
        }
        let contents = history.lock().await.clone();
        let mut splitter = SentenceSplitter::new();

        let llm_res = stream_llm_round(
            &http,
            &cfg.api_key,
            &cfg.llm_model,
            &instructions,
            &contents,
            &tool_decls,
            &tts_tx,
            &mut splitter,
            &cancel_rx,
        )
        .await;

        let out = match llm_res {
            Ok(o) => o,
            Err(e) => {
                eprintln!("[gemini-stream] {id} LLM error: {e}");
                let _ = host
                    .realtime_event(&id, "error", Value::String(format!("LLM: {e}")), false)
                    .await;
                break;
            }
        };

        if llm_ttft_ms.is_none() {
            llm_ttft_ms = out.ttft_ms;
        }

        if let Some(tail) = splitter.flush()
            && !*cancel_rx.borrow()
        {
            let _ = tts_tx.send(tail);
        }

        if !out.suppressed_text && !out.full_text.trim().is_empty() {
            if !total_bot_text.is_empty() {
                total_bot_text.push(' ');
            }
            total_bot_text.push_str(out.full_text.trim());
        }

        eprintln!(
            "[gemini-stream] {id} llm usage: prompt={} cached={} out={} tools={}{}",
            out.prompt_tokens,
            out.cached_tokens,
            out.output_tokens,
            out.tool_calls.len(),
            if out.suppressed_text { " (suppressed pre-tool text)" } else { "" }
        );

        if out.tool_calls.is_empty() {
            if !out.model_parts.is_empty() {
                history
                    .lock()
                    .await
                    .push(json!({"role": "model", "parts": out.model_parts}));
            }
            break;
        }

        history
            .lock()
            .await
            .push(json!({"role": "model", "parts": out.model_parts}));

        let mut futs = Vec::with_capacity(out.tool_calls.len());
        for (name, args) in out.tool_calls {
            let host_t = host.clone();
            let id_t = id.clone();
            let ctx_t = session_ctx.clone();
            futs.push(async move {
                let res = if name == "get_context" {
                    resolve_get_context(&ctx_t, &args)
                } else {
                    match host_t.realtime_tool(&id_t, &name, args.clone()).await {
                        Ok(s) => s,
                        Err(e) => format!("Ошибка инструмента: {e}"),
                    }
                };
                (name, args, res)
            });
        }
        let tool_results = futures_util::future::join_all(futs).await;
        if *cancel_rx.borrow() {
            break;
        }

        let mut taken_by_speaker = false;
        let mut resp_parts = Vec::with_capacity(tool_results.len());
        for (name, args, res) in tool_results {
            if res.contains("Не повторяй действие и не озвучивай подтверждение") {
                taken_by_speaker = true;
            }
            let is_music_start = name == "play_music"
                || (name == "music_control"
                    && matches!(
                        args["action"].as_str().unwrap_or(""),
                        "play" | "resume" | "next" | "prev"
                    ));
            if is_music_start
                && !res.starts_with("Ошибка")
                && !res.starts_with("Не удалось")
                && !res.starts_with("Ничего не нашёл")
                && !res.starts_with("Сейчас ничего не играет")
            {
                started_music = true;
                if cfg.close_after_music {
                    closing_after_music.store(true, Ordering::Release);
                }
            }
            resp_parts.push(json!({
                "functionResponse": {
                    "name": name,
                    "response": { "result": res }
                }
            }));
        }

        history
            .lock()
            .await
            .push(json!({"role": "user", "parts": resp_parts}));

        if taken_by_speaker {
            eprintln!("[gemini-stream] {id} tool taken by speaker, skipping Round-2 TTS");
            break;
        }
    }

    drop(tts_tx);
    let _ = tts_task.await;

    if !working_cleared.swap(true, Ordering::AcqRel) {
        let _ = host.realtime_event(&id, "working", json!(-1), false).await;
    }

    let bot_clean = clean_for_tts(&total_bot_text);
    if !bot_clean.is_empty() && !*cancel_rx.borrow() {
        let _ = host
            .realtime_event(&id, "bot", Value::String(bot_clean.clone()), false)
            .await;
    }

    let first_audio = *first_audio_ms.lock().unwrap();
    eprintln!(
        "[gemini-stream] {id} turn stats: stt={stt_ms}ms llm_ttft={}ms first_audio={}ms total={}ms bot={}",
        llm_ttft_ms
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into()),
        first_audio
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into()),
        turn_start.elapsed().as_millis(),
        clip_text(&bot_clean, 100)
    );

    if started_music && cfg.close_after_music && !*cancel_rx.borrow() {
        let wait = playback_end
            .lock()
            .unwrap()
            .map(|end| end.saturating_duration_since(Instant::now()) + Duration::from_millis(350))
            .unwrap_or(Duration::from_millis(350))
            .min(Duration::from_secs(8));
        tokio::time::sleep(wait).await;
        if !*cancel_rx.borrow() {
            eprintln!("[gemini-stream] {id} auto-closing session after music start");
            let _ = host.realtime_event(&id, "closed", Value::Null, false).await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn stream_llm_round(
    http: &Client,
    api_key: &str,
    model: &str,
    instructions: &str,
    contents: &[Value],
    tool_decls: &[Value],
    tts_tx: &mpsc::UnboundedSender<String>,
    splitter: &mut SentenceSplitter,
    cancel_rx: &watch::Receiver<bool>,
) -> Result<LlmTurnOut, String> {
    let url = format!("{GEMINI_API_BASE}/models/{model}:streamGenerateContent?alt=sse");
    let mut body = json!({
        "systemInstruction": {"parts": [{"text": instructions}]},
        "contents": contents,
        "generationConfig": {
            "thinkingConfig": { "thinkingLevel": "MINIMAL" }
        }
    });
    if !tool_decls.is_empty() {
        body["tools"] = json!([{"functionDeclarations": tool_decls}]);
    }

    let t0 = Instant::now();
    let resp = http
        .post(&url)
        .header("x-goog-api-key", api_key)
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("HTTP send: {e}"))?;

    if !resp.status().is_success() {
        let status = resp.status();
        let err_body = resp.text().await.unwrap_or_default();
        return Err(format!("HTTP {status}: {}", clip_text(&err_body, 220)));
    }

    let mut out = LlmTurnOut::default();
    let mut stream = resp.bytes_stream();
    let mut line_buf = Vec::<u8>::new();
    let mut deferred_text = String::new();
    let mut streaming_unlocked = false;

    while let Some(chunk_res) = stream.next().await {
        if *cancel_rx.borrow() {
            break;
        }
        let chunk = chunk_res.map_err(|e| format!("SSE read: {e}"))?;
        line_buf.extend_from_slice(&chunk);

        while let Some(pos) = line_buf.iter().position(|&b| b == b'\n') {
            let line_bytes: Vec<u8> = line_buf.drain(..=pos).collect();
            let line = String::from_utf8_lossy(&line_bytes);
            let trimmed = line.trim();
            let Some(data) = trimmed.strip_prefix("data:") else {
                continue;
            };
            let data = data.trim();
            if data.is_empty() || data == "[DONE]" {
                continue;
            }
            let Ok(ev) = serde_json::from_str::<Value>(data) else {
                continue;
            };

            if let Some(u) = ev.get("usageMetadata") {
                out.prompt_tokens = u["promptTokenCount"].as_u64().unwrap_or(out.prompt_tokens);
                out.cached_tokens = u["cachedContentTokenCount"]
                    .as_u64()
                    .unwrap_or(out.cached_tokens);
                out.output_tokens = u["candidatesTokenCount"]
                    .as_u64()
                    .unwrap_or(out.output_tokens);
            }

            if let Some(parts) = ev
                .pointer("/candidates/0/content/parts")
                .and_then(Value::as_array)
            {
                for part in parts {
                    if let Some(fc) = part.get("functionCall") {
                        let name = fc["name"].as_str().unwrap_or("").to_string();
                        let args = fc.get("args").cloned().unwrap_or_else(|| json!({}));
                        if !name.is_empty() {
                            out.tool_calls.push((name, args));
                            out.model_parts.push(part.clone());
                        }
                    } else if let Some(txt) = part.get("text").and_then(Value::as_str)
                        && !txt.is_empty()
                    {
                        if out.ttft_ms.is_none() {
                            out.ttft_ms = Some(t0.elapsed().as_millis());
                        }
                        out.full_text.push_str(txt);
                        if streaming_unlocked {
                            for sentence in splitter.push(txt) {
                                let _ = tts_tx.send(sentence);
                            }
                        } else {
                            deferred_text.push_str(txt);
                            if out.tool_calls.is_empty() && deferred_text.chars().count() >= 60 {
                                streaming_unlocked = true;
                                for sentence in splitter.push(&deferred_text) {
                                    let _ = tts_tx.send(sentence);
                                }
                                deferred_text.clear();
                            }
                        }
                    }
                }
            }
        }
    }

    if !streaming_unlocked && !deferred_text.is_empty() {
        if out.tool_calls.is_empty() {
            for sentence in splitter.push(&deferred_text) {
                let _ = tts_tx.send(sentence);
            }
        } else {
            // Suppress short premature filler (e.g. "Включил.") when a tool call was also emitted.
            out.suppressed_text = true;
        }
    }

    if !out.full_text.is_empty() && !out.suppressed_text {
        out.model_parts.insert(0, json!({"text": out.full_text}));
    }

    Ok(out)
}

#[allow(clippy::too_many_arguments)]
async fn stream_tts_sentence(
    http: &Client,
    api_key: &str,
    tts_model: &str,
    language: &str,
    voice: &str,
    text: &str,
    host: &HostLink,
    id: &str,
    first_audio_seen: &mut bool,
    playback_end: &Arc<Mutex<Option<Instant>>>,
    first_audio_emitted: &Arc<AtomicBool>,
    cancel_rx: &watch::Receiver<bool>,
    first_hook: Option<(Instant, Arc<AtomicBool>, Arc<Mutex<Option<u128>>>)>,
) -> Result<(), String> {
    let url = format!("{GEMINI_API_BASE}/interactions");
    let mut speech_cfg = json!({ "voice": voice });
    let lang_code = tts_language_code(language);
    if let Some(code) = lang_code {
        speech_cfg["language"] = json!(code);
    }
    let body = json!({
        "model": tts_model,
        "input": [{
            "type": "user_input",
            "content": [{
                "type": "text",
                "text": text
            }]
        }],
        "response_format": { "type": "audio" },
        "generation_config": {
            "speech_config": [speech_cfg]
        },
        "stream": true,
        "store": false
    });

    let mut resp = http
        .post(&url)
        .header("x-goog-api-key", api_key)
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("TTS HTTP send: {e}"))?;

    if !resp.status().is_success() {
        let status = resp.status();
        let err_body = resp.text().await.unwrap_or_default();
        if status.as_u16() == 400
            && lang_code.is_some()
            && err_body.to_ascii_lowercase().contains("language")
        {
            eprintln!(
                "[gemini-stream] TTS rejected language ({}), retrying without language field",
                clip_text(&err_body, 140)
            );
            let fallback_body = json!({
                "model": tts_model,
                "input": [{
                    "type": "user_input",
                    "content": [{
                        "type": "text",
                        "text": text
                    }]
                }],
                "response_format": { "type": "audio" },
                "generation_config": {
                    "speech_config": [{ "voice": voice }]
                },
                "stream": true,
                "store": false
            });
            resp = http
                .post(&url)
                .header("x-goog-api-key", api_key)
                .json(&fallback_body)
                .send()
                .await
                .map_err(|e| format!("TTS HTTP retry send: {e}"))?;
            if !resp.status().is_success() {
                let st2 = resp.status();
                let eb2 = resp.text().await.unwrap_or_default();
                return Err(format!("TTS HTTP {st2}: {}", clip_text(&eb2, 220)));
            }
        } else {
            return Err(format!("TTS HTTP {status}: {}", clip_text(&err_body, 220)));
        }
    }

    let mut stream = resp.bytes_stream();
    let mut line_buf = Vec::<u8>::new();
    let mut first_chunk_in_sentence = true;

    while let Some(chunk_res) = stream.next().await {
        if *cancel_rx.borrow() {
            break;
        }
        let chunk = chunk_res.map_err(|e| format!("TTS SSE read: {e}"))?;
        line_buf.extend_from_slice(&chunk);

        while let Some(pos) = line_buf.iter().position(|&b| b == b'\n') {
            let line_bytes: Vec<u8> = line_buf.drain(..=pos).collect();
            let line = String::from_utf8_lossy(&line_bytes);
            let trimmed = line.trim();
            let Some(data) = trimmed.strip_prefix("data:") else {
                continue;
            };
            let data = data.trim();
            if data.is_empty() || data == "[DONE]" {
                continue;
            }
            let Ok(ev) = serde_json::from_str::<Value>(data) else {
                continue;
            };
            match ev["event_type"].as_str().unwrap_or("") {
                "step.delta" => {
                    if ev.pointer("/delta/type").and_then(Value::as_str) == Some("audio")
                        && let Some(b64) = ev.pointer("/delta/data").and_then(Value::as_str)
                        && !b64.is_empty()
                        && let Ok(raw) = B64.decode(b64)
                    {
                        let sent = emit_pcm_chunks(host, id, &raw, first_audio_seen).await?;
                        if sent > 0 {
                            first_audio_emitted.store(true, Ordering::Release);
                            if let Some((t_start, wc, fam)) = &first_hook {
                                if !wc.swap(true, Ordering::AcqRel) {
                                    let _ = host.realtime_event(id, "working", json!(-1), false).await;
                                }
                                let mut g = fam.lock().unwrap();
                                if g.is_none() {
                                    *g = Some(t_start.elapsed().as_millis());
                                }
                            }
                            let ms = (sent as u64) / 48; // 24kHz * 2 bytes = 48 bytes/ms
                            let now = Instant::now();
                            let mut pb = playback_end.lock().unwrap();
                            let cur = pb.unwrap_or(now);
                            let pad = if first_chunk_in_sentence && cur <= now {
                                first_chunk_in_sentence = false;
                                ALSA_START_LATENCY_MS
                            } else {
                                0
                            };
                            let base = cur.max(now);
                            *pb = Some(base + Duration::from_millis(pad + ms));
                        }
                    }
                }
                "error" => {
                    return Err(format!(
                        "TTS stream error: {}",
                        clip_text(&ev.to_string(), 200)
                    ));
                }
                _ => {}
            }
        }
    }

    Ok(())
}

fn strip_audio_tags(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let chars: Vec<char> = raw.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let ch = chars[i];
        if ch == '(' || ch == '[' {
            let close = if ch == '(' { ')' } else { ']' };
            if let Some(rel_end) = chars[i + 1..].iter().position(|&c| c == close)
                && rel_end <= 32
                && !chars[i + 1..i + 1 + rel_end].iter().any(|&c| c == '(' || c == '[')
            {
                i += rel_end + 2;
                if !out.ends_with(' ') {
                    out.push(' ');
                }
                continue;
            }
        }
        out.push(ch);
        i += 1;
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn sanitize_transcript(raw: &str) -> Option<String> {
    const WAKE_PREFIXES: &[&str] = &[
        "эй джарвис",
        "hey jarvis",
        "джарвис",
        "жарвис",
        "джарис",
        "jarvis",
        "алиса",
        "alice",
    ];
    const SHORT_ALLOWED: &[&str] = &[
        "да", "не", "ну", "ок", "ok", "на", "во", "эй", "но", "ты", "я",
    ];

    fn trim_edges(s: &str) -> &str {
        s.trim_matches(|c: char| {
            c.is_whitespace() || matches!(c, ',' | '.' | '!' | '?' | ':' | ';' | '—' | '-' | '…' | '"' | '\'')
        })
    }

    let cleaned_tags = strip_audio_tags(raw);
    let mut cur = trim_edges(&cleaned_tags);
    loop {
        let lower = cur.to_lowercase();
        let mut stripped = false;
        for prefix in WAKE_PREFIXES {
            if lower.starts_with(prefix) {
                let p_chars = prefix.chars().count();
                let byte_end = cur
                    .char_indices()
                    .nth(p_chars)
                    .map(|(idx, _)| idx)
                    .unwrap_or(cur.len());
                let after = &cur[byte_end..];
                let valid_boundary = after.is_empty()
                    || after.chars().next().is_some_and(|c| {
                        c.is_whitespace()
                            || matches!(c, ',' | '.' | '!' | '?' | ':' | ';' | '—' | '-')
                    });
                if valid_boundary {
                    cur = trim_edges(after);
                    stripped = true;
                    break;
                }
            }
        }
        if !stripped {
            break;
        }
    }

    if cur.is_empty() {
        return None;
    }
    let alnum: Vec<char> = cur.chars().filter(|c| c.is_alphanumeric()).collect();
    if alnum.is_empty() {
        return None;
    }
    if alnum.len() <= 2 {
        let has_digit = alnum.iter().any(|c| c.is_ascii_digit());
        let lowered: String = alnum.iter().flat_map(|c| c.to_lowercase()).collect();
        if !has_digit && !SHORT_ALLOWED.contains(&lowered.as_str()) {
            return None;
        }
    }
    Some(cur.to_string())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let _ = rustls_rustcrypto::provider().install_default();
    if let Err(e) = process::serve_rpc(|init, host| {
        Ok(Box::new(StreamPlugin::new(init.settings, host)))
    })
    .await
    {
        eprintln!("[gemini-stream] fatal: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::{
        InitialPrerollFilter, StreamConfig, build_scribe_ws_url, build_session_prompt,
        parse_prompt_modules, parse_stt_keyterms, resolve_get_context, sanitize_transcript,
    };
    use gemini_rt_common::{
        gemini_declarations, proxy_from_network, scribe_language_code, stt_language_codes,
        tts_language_code,
    };
    use jarvis_plugin_sdk::{Map, json};
    use std::time::{Duration, Instant};

    fn sample_yajarvis_prompt(now: &str, light_state: &str, history_line: &str) -> String {
        format!(
            "Ты — «Джарвис», голосовой помощник в умной колонке. Говоришь по-русски. Музыка (Tidal): если хозяин говорит «трек …» — вызывай play_music.\n\n\
             Хозяин живёт в городе Минск — погода, время и новости по умолчанию для него.\n\n\
             Если нужные показатели уже даны в контексте — отвечай сразу числами и фактами без пауз и без фраз «секунду, гляну». Быстрые локальные инструменты вызывай молча.\n\n\
             Что ты знаешь о хозяине (досье, копится всё время):\n- Колонка находится в комнате Bedroom.\n\n\
             Конспект недавних разговоров:\n26.12: Слушал Tidal.\n\n\
             Последние реплики дословно (время — у хозяина):\n{history_line}\n{}\n\n\
             Говори в характере, который описан в самом начале.\n\n\
             Постоянное правило колонки: когда сам подбираешь видео, выбирай то, что понятно БЕЗ экрана. Подходят подкасты, интервью, беседы, лекции, рассказы и аудиокниги.\n\n\
             Если нужные данные уже есть в контексте — сразу называй их в ответе, без «Секунду, гляну» и «Сейчас проверю». Для быстрых локальных инструментов вызывай инструмент молча.\n\n\
             {now}\n\n\
             Home Assistant: полный доступ к умному дому.\n[Bedroom]\nlight.main «Основной свет»: {light_state}\n\n\
             Колонка стоит в комнате «Bedroom». Если хозяин не назвал комнату — имеется в виду эта комната.",
            "20:00 Человек: включи музыку\n20:00 Джарвис: Включил.\n".repeat(12)
        )
    }

    #[test]
    fn prompt_cache_mode_is_invariant_across_time_ha_and_history() {
        let mut cfg = StreamConfig::from_map(&Map::new());
        assert!(!cfg.prompt_compact);
        assert!(!cfg.prompt_cache_mode);
        assert!(!cfg.prompt_session_only_history);
        cfg.prompt_compact = true;
        cfg.prompt_cache_mode = true;
        cfg.prompt_session_only_history = true;
        let p1 = sample_yajarvis_prompt(
            "Сейчас 28.12.2026 20:57, понедельник.",
            "включено",
            "20:32 Человек: Ты чей? My Daily Discovery",
        );
        let p2 = sample_yajarvis_prompt(
            "Сейчас 28.12.2026 22:15, понедельник.",
            "выключено",
            "21:55 Человек: включи свет\n21:56 Человек: выключи свет",
        );
        let (out1, ctx1, need_tool1) = build_session_prompt(&p1, &cfg);
        let (out2, ctx2, need_tool2) = build_session_prompt(&p2, &cfg);
        assert!(need_tool1 && need_tool2);
        assert_eq!(out1, out2, "cached systemInstruction must be byte-for-byte identical");
        assert!(out1.len() < p1.len());
        assert!(!out1.contains("20:57"));
        assert!(!out1.contains("Ты чей"));
        assert!(!out1.contains("Постоянное правило колонки"));
        assert!(!out1.contains("light.main"));
        assert!(out1.contains("Музыка (Tidal)"));
        assert!(out1.contains("Город: Минск."));
        assert!(out1.contains("Комната колонки: Bedroom."));

        assert!(resolve_get_context(&ctx1, &json!({"section": "time"})).contains("20:57"));
        assert!(resolve_get_context(&ctx2, &json!({"section": "home"})).contains("выключено"));
        let mem = resolve_get_context(&ctx1, &json!({"section": "memory"}));
        assert!(mem.contains("отключена"));
        let all = resolve_get_context(&ctx1, &json!({"section": "all"}));
        assert!(all.contains("20:57") && all.contains("включено") && !all.contains("досье"));
    }

    #[test]
    fn prompt_modules_respect_music_ha_and_memory_toggles() {
        let raw = sample_yajarvis_prompt(
            "Сейчас 28.12.2026 21:00, понедельник.",
            "включено",
            "20:00 Человек: тест",
        );
        let mods = parse_prompt_modules(&raw);
        assert_eq!(mods.city, "Минск");
        assert_eq!(mods.room, "Bedroom");
        assert!(mods.ha_snapshot.contains("light.main"));
        assert!(mods.memory_dossier.contains("Конспект недавних разговоров"));
        assert!(!mods.memory_dossier.contains("20:00 Человек: тест"));

        let mut cfg = StreamConfig::from_map(&Map::new());
        cfg.prompt_compact = true;
        cfg.prompt_cache_mode = true;
        cfg.prompt_session_only_history = true;
        cfg.prompt_keep_music = false;
        let (no_music, _, _) = build_session_prompt(&raw, &cfg);
        assert!(!no_music.contains("альбом/группа"));
        assert!(no_music.contains("play_music"));

        cfg.prompt_cache_mode = false;
        cfg.prompt_keep_ha_in_system = true;
        cfg.prompt_keep_memory_in_system = true;
        cfg.prompt_session_only_history = false;
        let (with_dyn, ctx_dyn, need_tool) = build_session_prompt(&raw, &cfg);
        assert!(!need_tool);
        assert!(with_dyn.contains("light.main"));
        assert!(with_dyn.contains("21:00"));
        assert!(with_dyn.contains("Конспект недавних разговоров"));
        assert!(!with_dyn.contains("20:00 Человек: тест"));
        assert!(resolve_get_context(&ctx_dyn, &json!({"section": "memory"})).contains("досье"));
    }

    #[test]
    fn gemini_declarations_compact_shrinks_descriptions_and_keeps_schema() {
        let schema = json!({"type": "object", "properties": {"query": {"type": "string"}}});
        let tools = vec![
            json!({
                "type": "function",
                "name": "play_music",
                "description": "Очень длинное описание инструмента ".repeat(20),
                "parameters": schema.clone()
            }),
            json!({
                "type": "function",
                "name": "bluetooth",
                "description": "Длинное описание bluetooth ".repeat(10)
            }),
        ];
        let full = gemini_declarations(&tools, false, false);
        let compact = gemini_declarations(&tools, false, true);
        assert_eq!(compact[0]["name"], "bluetooth");
        assert_eq!(compact[1]["name"], "play_music");
        assert_eq!(compact[1]["parametersJsonSchema"], schema);
        assert!(
            compact[1]["description"].as_str().unwrap().len()
                < full[1]["description"].as_str().unwrap().len()
        );
    }

    #[test]
    fn sanitize_transcript_filters_wake_and_noise() {
        assert_eq!(sanitize_transcript("Jarvis"), None);
        assert_eq!(sanitize_transcript("Джарвис!"), None);
        assert_eq!(sanitize_transcript("up"), None);
        assert_eq!(sanitize_transcript("my"), None);
        assert_eq!(sanitize_transcript("hm."), None);
        assert_eq!(sanitize_transcript("..."), None);
        assert_eq!(sanitize_transcript("да").as_deref(), Some("да"));
        assert_eq!(sanitize_transcript("7:30").as_deref(), Some("7:30"));
        assert_eq!(
            sanitize_transcript("Джарвис, включи мой микс 2.").as_deref(),
            Some("включи мой микс 2")
        );
        assert_eq!(
            sanitize_transcript("жарвис, включи музыку").as_deref(),
            Some("включи музыку")
        );
        assert_eq!(
            sanitize_transcript("(кашляет) какая погода").as_deref(),
            Some("какая погода")
        );
        assert_eq!(
            sanitize_transcript("[laughter] привет").as_deref(),
            Some("привет")
        );
        assert_eq!(
            sanitize_transcript("Jarvis, my mix three.").as_deref(),
            Some("my mix three")
        );
        assert_eq!(
            sanitize_transcript("какая погода").as_deref(),
            Some("какая погода")
        );
    }

    #[test]
    fn preroll_filter_trims_full_3s_burst_and_keeps_hold() {
        let t0 = Instant::now();
        let mut f = InitialPrerollFilter::new(350, true, 2900);
        // 15 chunks x 6,400 B = 96,000 B (3.0s) in 280ms
        let mut out = None;
        for i in 0..15 {
            let chunk = vec![(i as u8).wrapping_add(1); 6_400];
            let res = f.push(chunk, t0 + Duration::from_millis(i * 20));
            if i < 14 {
                assert!(res.is_none());
            } else {
                out = res;
            }
        }
        let (kept, info) = out.expect("15th chunk should trigger trim");
        assert_eq!(kept.len(), 3_200);
        assert_eq!(info, Some((96_000, 92_800, 280)));
        assert!(kept.iter().all(|&b| b == 15));

        // Subsequent hold chunks pass straight through untouched
        let hold1 = vec![0xAA; 6_400];
        let hold2 = vec![0xBB; 6_400];
        let (p1, i1) = f.push(hold1.clone(), t0 + Duration::from_millis(300)).unwrap();
        let (p2, i2) = f.push(hold2.clone(), t0 + Duration::from_millis(320)).unwrap();
        assert_eq!(p1, hold1);
        assert_eq!(p2, hold2);
        assert!(i1.is_none() && i2.is_none());

        // Custom trim_ms = 2700 -> drops 86,400 B, keeps 9,600 B
        let mut f_custom = InitialPrerollFilter::new(300, true, 2700);
        let (kept_c, info_c) = f_custom.push(vec![7; 96_000], t0).unwrap();
        assert_eq!(kept_c.len(), 9_600);
        assert_eq!(info_c, Some((96_000, 86_400, 0)));
    }

    #[test]
    fn preroll_filter_preserves_short_burst_and_slow_open_and_flushes_on_timeout() {
        let t0 = Instant::now();
        // Disabled via config -> never trims
        let mut f_off = InitialPrerollFilter::new(300, false, 2900);
        let (kept_off, info_off) = f_off.push(vec![5; 96_000], t0).unwrap();
        assert_eq!(kept_off.len(), 96_000);
        assert!(info_off.is_none());

        // Short play_reply burst (2 x 6,400 B + 640 B live chunk) -> no trim
        let mut f = InitialPrerollFilter::new(300, true, 2900);
        assert!(f.push(vec![1; 6_400], t0).is_none());
        assert!(f.push(vec![2; 6_400], t0 + Duration::from_millis(20)).is_none());
        let (kept, info) = f.push(vec![3; 640], t0 + Duration::from_millis(40)).unwrap();
        assert_eq!(kept.len(), 13_440);
        assert!(info.is_none());

        // Slow open (>= 2200ms) -> disabled, never trims even >= 96 KB
        let mut f_slow = InitialPrerollFilter::new(2_500, true, 2900);
        let (kept, info) = f_slow.push(vec![9; 96_000], t0).unwrap();
        assert_eq!(kept.len(), 96_000);
        assert!(info.is_none());

        // Timeout flush when no more chunks arrive
        let mut f_to = InitialPrerollFilter::new(300, true, 2900);
        assert!(f_to.push(vec![4; 6_400], t0).is_none());
        assert!(f_to.flush_if_timed_out(t0 + Duration::from_millis(200)).is_none());
        let (kept, info) = f_to.flush_if_timed_out(t0 + Duration::from_millis(600)).unwrap();
        assert_eq!(kept.len(), 6_400);
        assert!(info.is_none());
    }

    #[test]
    fn language_helpers_map_all_presets() {
        assert_eq!(stt_language_codes("ru-en"), vec!["ru-RU", "en-US"]);
        assert_eq!(stt_language_codes("ru"), vec!["ru-RU"]);
        assert_eq!(stt_language_codes("en"), vec!["en-US"]);
        assert_eq!(stt_language_codes("uk-en"), vec!["uk-UA", "en-US"]);
        assert!(stt_language_codes("auto").is_empty());

        assert_eq!(scribe_language_code("ru-en"), Some("ru"));
        assert_eq!(scribe_language_code("ru"), Some("ru"));
        assert_eq!(scribe_language_code("en"), Some("en"));
        assert_eq!(scribe_language_code("uk-en"), Some("uk"));
        assert_eq!(scribe_language_code("auto"), None);

        assert_eq!(tts_language_code("ru-en"), Some("ru-RU"));
        assert_eq!(tts_language_code("ru"), Some("ru-RU"));
        assert_eq!(tts_language_code("en"), Some("en-US"));
        assert_eq!(tts_language_code("uk-en"), Some("uk-UA"));
        assert_eq!(tts_language_code("auto"), None);
    }

    #[test]
    fn scribe_ws_url_sets_language_and_multilang_mode() {
        let u2 = build_scribe_ws_url("scribe_v2_realtime", "ru-en", &[]);
        assert!(u2.contains("model_id=scribe_v2_realtime"));
        assert!(u2.contains("language_code=ru"));
        assert!(!u2.contains("multilang_mode"));

        let u3 = build_scribe_ws_url("scribe_v3_live", "ru-en", &[]);
        assert!(u3.contains("model_id=scribe_v3_live"));
        assert!(u3.contains("language_code=ru"));
        assert!(u3.contains("multilang_mode=true"));

        let u3_ru = build_scribe_ws_url("scribe_v3_live", "ru", &[]);
        assert!(u3_ru.contains("language_code=ru"));
        assert!(!u3_ru.contains("multilang_mode"));

        let u2_en = build_scribe_ws_url("scribe_v2_realtime", "en", &[]);
        assert!(u2_en.contains("language_code=en"));

        let u2_auto = build_scribe_ws_url("scribe_v2_realtime", "auto", &[]);
        assert!(!u2_auto.contains("language_code="));
    }

    #[test]
    fn parse_stt_keyterms_handles_delimiters_comments_dedup_and_limits() {
        let raw = "\n# comment line\nTeppo, Теппо; Teppo\n  My   Mix  \n\n";
        assert_eq!(
            parse_stt_keyterms(raw),
            vec!["Teppo".to_string(), "Теппо".to_string(), "My Mix".to_string()]
        );

        let long = "a".repeat(80);
        let clipped = parse_stt_keyterms(&long);
        assert_eq!(clipped.len(), 1);
        assert_eq!(clipped[0].chars().count(), 50);

        let many = (0..150)
            .map(|i| format!("t{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let parsed_many = parse_stt_keyterms(&many);
        assert_eq!(parsed_many.len(), 100);

        // 25 unique 45-char terms -> 22 * 45 = 990 <= 1000, 23rd would be 1035 > 1000
        let total_cap_input = (0..25)
            .map(|i| format!("{:02}{}", i, "x".repeat(43)))
            .collect::<Vec<_>>()
            .join("\n");
        let parsed_cap = parse_stt_keyterms(&total_cap_input);
        assert_eq!(parsed_cap.len(), 22);
        assert_eq!(
            parsed_cap.iter().map(|s| s.chars().count()).sum::<usize>(),
            990
        );
    }

    #[test]
    fn scribe_ws_url_encodes_keyterms() {
        let terms = vec!["Teppo".into(), "Теппо".into(), "My Mix".into()];
        let u = build_scribe_ws_url("scribe_v2_realtime", "ru-en", &terms);
        let parsed = url::Url::parse(&u).expect("valid URL");
        let kt: Vec<(String, String)> = parsed
            .query_pairs()
            .filter(|(k, _)| k == "keyterms")
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        assert_eq!(
            kt,
            vec![
                ("keyterms".into(), "Teppo".into()),
                ("keyterms".into(), "Теппо".into()),
                ("keyterms".into(), "My Mix".into()),
            ]
        );
    }

    #[test]
    fn proxy_from_network_handles_vpn_direct_and_error() {
        assert_eq!(
            proxy_from_network(&json!({"socks": "127.0.0.1:1080", "user": "u:1", "pass": "p@ss"})).unwrap(),
            "socks5h://u%3A1:p%40ss@127.0.0.1:1080"
        );
        assert_eq!(
            proxy_from_network(&json!({"socks": "127.0.0.1:1080"})).unwrap(),
            "socks5h://127.0.0.1:1080"
        );
        assert_eq!(proxy_from_network(&json!({})).unwrap(), "");
        assert!(proxy_from_network(&json!({"error": "VPN blocked"})).is_err());
    }
}
