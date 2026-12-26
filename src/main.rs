use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use futures_util::{SinkExt, StreamExt};
use gemini_rt_common::{
    GEMINI_API_BASE, WsStream, bidi_ws_url, build_http_client, clip_text, connect_gemini_ws,
    emit_pcm_chunks, gemini_declarations, setting_bool, setting_str, setting_str_raw, setting_u64,
};
use jarvis_plugin_sdk::{
    Map, Plugin, Response, Value, json,
    process::{self, HostLink},
};
use reqwest::Client;
use std::{
    collections::{HashMap, VecDeque},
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
    stt_model: String,
    llm_model: String,
    tts_model: String,
    voice: String,
    echo_guard: EchoGuard,
    silence_ms: u64,
    close_after_music: bool,
    proxy_url: String,
}

impl StreamConfig {
    fn from_map(m: &Map<String, Value>) -> Self {
        Self {
            api_key: setting_str_raw(m, "api_key"),
            stt_model: setting_str(m, "stt_model", "gemini-transcribe-1"),
            llm_model: setting_str(m, "llm_model", "gemini-3.5-flash-lite"),
            tts_model: setting_str(m, "tts_model", "gemini-3.8-flash-lite-tts"),
            voice: setting_str(m, "voice", "Orus"),
            echo_guard: EchoGuard::parse(&setting_str(m, "echo_guard", "mute_while_speaking")),
            silence_ms: setting_u64(m, "silence_ms", 1500, 400, 3000),
            close_after_music: setting_bool(m, "close_after_music", true),
            proxy_url: setting_str_raw(m, "proxy_url"),
        }
    }

    fn is_live_stt(&self) -> bool {
        self.stt_model.contains("-live")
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
        let voice = if !cfg.voice.is_empty() {
            cfg.voice.clone()
        } else if !req_voice.is_empty() {
            req_voice
        } else {
            "Orus".into()
        };
        let http = self.http_client(&cfg.proxy_url)?;

        let t0 = Instant::now();
        let stt_ws = if cfg.is_live_stt() {
            Some(connect_stt_ws(&cfg.api_key, &cfg.stt_model, &cfg.proxy_url).await?)
        } else {
            None
        };
        eprintln!(
            "[gemini-stream] session {id} ready in {}ms (stt={}, llm={}, tts={}, voice={voice}, silence={}ms)",
            t0.elapsed().as_millis(),
            cfg.stt_model,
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
                voice,
                instructions,
                tools,
                http,
                stt_ws,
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

async fn connect_stt_ws(api_key: &str, model: &str, proxy_url: &str) -> Result<WsStream, String> {
    let url = bidi_ws_url(api_key);
    let mut ws = connect_gemini_ws(&url, proxy_url).await?;
    let setup = json!({
        "setup": {
            "model": format!("models/{model}"),
            "generationConfig": {
                "responseModalities": ["TEXT"]
            },
            "inputAudioTranscription": {}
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
async fn batch_transcribe(
    http: &Client,
    api_key: &str,
    stt_model: &str,
    pcm_16k: &[u8],
) -> Result<String, String> {
    let wav = wrap_pcm16_wav(pcm_16k, 16_000);
    let url = format!("{GEMINI_API_BASE}/models/{stt_model}:generateContent");
    let body = json!({
        "contents": [{
            "role": "user",
            "parts": [{
                "inlineData": {
                    "mimeType": "audio/wav",
                    "data": B64.encode(&wav)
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

#[allow(clippy::too_many_arguments)]
async fn run_stream_session(
    id: String,
    cfg: StreamConfig,
    voice: String,
    instructions: String,
    tools: Vec<Value>,
    http: Client,
    initial_stt_ws: Option<WsStream>,
    mut rx: mpsc::Receiver<StreamCmd>,
    host: HostLink,
    sessions: Arc<Mutex<HashMap<String, mpsc::Sender<StreamCmd>>>>,
) {
    let is_live_stt = cfg.is_live_stt();
    let mut vad = AdaptiveVad::new();
    let mut pre_roll: VecDeque<Vec<u8>> = VecDeque::new();
    let mut pre_roll_bytes: usize = 0;
    let mut utterance_buf: Vec<u8> = Vec::new();
    let mut stt_send_buf: Vec<u8> = Vec::with_capacity(6400);

    // Live STT worker channels (read continuously in tokio::select! so Binary frames are NEVER dropped!)
    let (mut stt_cmd_tx, mut stt_ev_rx): (
        Option<mpsc::Sender<SttMsg>>,
        Option<mpsc::UnboundedReceiver<SttEvent>>,
    ) = if let Some(ws) = initial_stt_ws {
        let (ctx, crx) = mpsc::channel(128);
        let (etx, erx) = mpsc::unbounded_channel();
        spawn_live_stt_worker(ws, crx, etx);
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

    let full_instructions = if instructions.trim().is_empty() {
        "Ты Джарвис, голосовой ассистент. Отвечай кратко, естественно и живо на русском языке, без Markdown, звёздочек и списков. Если нужно вызвать инструмент, не пиши текст перед вызовом — сначала вызови инструмент, а потом кратко ответь один раз по результату.".into()
    } else {
        format!(
            "{instructions}\nОтвечай кратко, естественно для озвучивания голосом, без Markdown, звёздочек и маркированных списков. Если нужно вызвать инструмент, не пиши текст перед вызовом — сначала вызови инструмент, а потом кратко ответь один раз по результату."
        )
    };
    let tool_decls = gemini_declarations(&tools, false);

    let mut tick = tokio::time::interval(Duration::from_millis(120));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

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
                        let tx_c = batch_stt_tx.clone();
                        tokio::spawn(async move {
                            let res = batch_transcribe(&http_c, &key_c, "gemini-transcribe-1", &pcm).await;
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
                        let now = Instant::now();
                        let bot_playing = active_turn_running
                            || playback_end
                                .lock()
                                .unwrap()
                                .is_some_and(|end| now < end + Duration::from_millis(ECHO_TAIL_MS));

                        let (started, ended, barged_in, rms) =
                            vad.process(&pcm, cfg.silence_ms, bot_playing, cfg.echo_guard);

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
                                if let Ok(ws) = connect_stt_ws(&cfg.api_key, &cfg.stt_model, &cfg.proxy_url).await {
                                    let (ctx, crx) = mpsc::channel(128);
                                    let (etx, erx) = mpsc::unbounded_channel();
                                    spawn_live_stt_worker(ws, crx, etx);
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
                                        utterance_buf.extend_from_slice(&pcm);
                                    }
                                    stt_send_buf.extend_from_slice(&pcm);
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
                                    utterance_buf.extend_from_slice(&pcm);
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
                                    let tx_c = batch_stt_tx.clone();
                                    tokio::spawn(async move {
                                        let res = batch_transcribe(&http_c, &key_c, &model_c, &pcm_clip).await;
                                        let _ = tx_c.send((res, t_end));
                                    });
                                }
                            } else {
                                pre_roll_bytes += pcm.len();
                                pre_roll.push_back(pcm);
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
            futs.push(async move {
                let res = match host_t.realtime_tool(&id_t, &name, args.clone()).await {
                    Ok(s) => s,
                    Err(e) => format!("Ошибка инструмента: {e}"),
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
            "speech_config": [{ "voice": voice }]
        },
        "stream": true,
        "store": false
    });

    let resp = http
        .post(&url)
        .header("x-goog-api-key", api_key)
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("TTS HTTP send: {e}"))?;

    if !resp.status().is_success() {
        let status = resp.status();
        let err_body = resp.text().await.unwrap_or_default();
        return Err(format!("TTS HTTP {status}: {}", clip_text(&err_body, 220)));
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

fn sanitize_transcript(raw: &str) -> Option<String> {
    const WAKE_PREFIXES: &[&str] = &[
        "эй джарвис",
        "hey jarvis",
        "джарвис",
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

    let mut cur = trim_edges(raw);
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
    use super::sanitize_transcript;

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
            sanitize_transcript("Jarvis, my mix three.").as_deref(),
            Some("my mix three")
        );
        assert_eq!(
            sanitize_transcript("какая погода").as_deref(),
            Some("какая погода")
        );
    }
}
