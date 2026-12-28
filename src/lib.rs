use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use jarvis_plugin_sdk::{Map, Value, json, process::HostLink};
use reqwest::Client;
use rustls::pki_types::ServerName;
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use tokio_rustls::{TlsConnector, client::TlsStream};
use tokio_tungstenite::{WebSocketStream, client_async};
use url::Url;

pub type WsStream = WebSocketStream<TlsStream<TcpStream>>;

pub const GEMINI_HOST: &str = "generativelanguage.googleapis.com";
pub const GEMINI_API_BASE: &str = "https://generativelanguage.googleapis.com/v1beta";

pub fn bidi_ws_url(api_key: &str) -> String {
    format!(
        "wss://{GEMINI_HOST}/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent?key={api_key}"
    )
}

pub fn language_code(lang: &str) -> &'static str {
    match lang.trim().to_ascii_lowercase().as_str() {
        "en" | "en-us" => "en-US",
        "uk" | "uk-ua" | "uk-en" => "uk-UA",
        "de" | "de-de" => "de-DE",
        _ => "ru-RU",
    }
}

pub fn stt_language_codes(lang: &str) -> Vec<&'static str> {
    match lang.trim().to_ascii_lowercase().as_str() {
        "ru-en" => vec!["ru-RU", "en-US"],
        "ru" => vec!["ru-RU"],
        "en" => vec!["en-US"],
        "uk-en" => vec!["uk-UA", "en-US"],
        "auto" => vec![],
        _ => vec!["ru-RU", "en-US"],
    }
}

pub fn scribe_language_code(lang: &str) -> Option<&'static str> {
    match lang.trim().to_ascii_lowercase().as_str() {
        "ru-en" | "ru" => Some("ru"),
        "en" => Some("en"),
        "uk-en" => Some("uk"),
        "auto" => None,
        _ => Some("ru"),
    }
}

pub fn tts_language_code(lang: &str) -> Option<&'static str> {
    match lang.trim().to_ascii_lowercase().as_str() {
        "ru-en" | "ru" => Some("ru-RU"),
        "en" => Some("en-US"),
        "uk-en" => Some("uk-UA"),
        "auto" => None,
        _ => Some("ru-RU"),
    }
}

fn percent_encode_userinfo(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push_str(&format!("{b:02X}"));
        }
    }
    out
}

/// Convert YaJarvis `network` RPC reply into a SOCKS5h proxy URL (or empty string for direct).
pub fn proxy_from_network(network: &Value) -> Result<String, String> {
    if let Some(err) = network["error"].as_str().filter(|s| !s.is_empty()) {
        return Err(err.to_string());
    }
    if let Some(socks) = network["socks"].as_str().map(str::trim).filter(|s| !s.is_empty()) {
        let user = network["user"].as_str().unwrap_or("");
        let pass = network["pass"].as_str().unwrap_or("");
        if !user.is_empty() || !pass.is_empty() {
            return Ok(format!(
                "socks5h://{}:{}@{socks}",
                percent_encode_userinfo(user),
                percent_encode_userinfo(pass)
            ));
        }
        return Ok(format!("socks5h://{socks}"));
    }
    Ok(String::new())
}

pub fn setting_str(m: &Map<String, Value>, key: &str, default: &str) -> String {
    m.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| default.to_owned())
}

pub fn setting_str_raw(m: &Map<String, Value>, key: &str) -> String {
    m.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
        .to_owned()
}

pub fn setting_bool(m: &Map<String, Value>, key: &str, default: bool) -> bool {
    match m.get(key) {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"),
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        _ => default,
    }
}

pub fn setting_u64(m: &Map<String, Value>, key: &str, default: u64, min: u64, max: u64) -> u64 {
    let raw = match m.get(key) {
        Some(Value::Number(n)) => n.as_u64().or_else(|| n.as_f64().map(|f| f as u64)),
        Some(Value::String(s)) => s.trim().parse::<u64>().ok(),
        _ => None,
    };
    raw.unwrap_or(default).clamp(min, max)
}

pub fn build_tls_config(http1_only: bool) -> Result<rustls::ClientConfig, String> {
    let provider = Arc::new(rustls_rustcrypto::provider());
    let roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let mut cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS config: {e}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    if http1_only {
        cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    }
    Ok(cfg)
}

pub fn normalize_proxy_for_reqwest(proxy_url: &str) -> String {
    let p = proxy_url.trim();
    if let Some(rest) = p.strip_prefix("socks5://") {
        format!("socks5h://{rest}")
    } else {
        p.to_owned()
    }
}

pub fn build_http_client(proxy_url: &str, streaming: bool) -> Result<Client, String> {
    let tls_cfg = build_tls_config(false)?;
    let mut builder = Client::builder()
        .no_proxy()
        .use_preconfigured_tls(tls_cfg)
        .connect_timeout(Duration::from_secs(10))
        .tcp_keepalive(Duration::from_secs(20))
        .pool_idle_timeout(Duration::from_secs(90))
        .user_agent("yajarvis-gemini-realtime/1.0");

    if streaming {
        builder = builder.read_timeout(Duration::from_secs(30));
    } else {
        builder = builder.timeout(Duration::from_secs(25));
    }

    let p = normalize_proxy_for_reqwest(proxy_url);
    if !p.is_empty() {
        let proxy = reqwest::Proxy::all(&p).map_err(|e| format!("Неверный прокси: {e}"))?;
        builder = builder.proxy(proxy);
    }

    builder.build().map_err(|e| format!("HTTP клиент: {e}"))
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3])
                && let Ok(val) = u8::from_str_radix(hex, 16)
            {
                out.push(val);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

async fn connect_tcp_with_proxy(
    target_host: &str,
    target_port: u16,
    proxy_url: &str,
) -> Result<TcpStream, String> {
    let p = proxy_url.trim();
    if p.is_empty() {
        let tcp = TcpStream::connect((target_host, target_port))
            .await
            .map_err(|e| format!("TCP connect: {e}"))?;
        let _ = tcp.set_nodelay(true);
        return Ok(tcp);
    }

    let parsed = Url::parse(p).map_err(|e| format!("Неверный URL прокси: {e}"))?;
    let scheme = parsed.scheme().to_ascii_lowercase();
    let proxy_host = parsed
        .host_str()
        .ok_or_else(|| "В прокси не указан хост".to_string())?;
    let proxy_port = parsed.port_or_known_default().unwrap_or(match scheme.as_str() {
        "socks5" | "socks5h" => 1080,
        "https" => 443,
        _ => 8080,
    });

    let mut tcp = TcpStream::connect((proxy_host, proxy_port))
        .await
        .map_err(|e| format!("Прокси недоступен: {e}"))?;
    let _ = tcp.set_nodelay(true);

    let user = if !parsed.username().is_empty() {
        Some(percent_decode(parsed.username()))
    } else {
        None
    };
    let pass = parsed.password().map(percent_decode).unwrap_or_default();

    match scheme.as_str() {
        "socks5" | "socks5h" => {
            if user.is_some() {
                tcp.write_all(&[0x05, 0x02, 0x00, 0x02])
                    .await
                    .map_err(|e| format!("SOCKS5 greeting: {e}"))?;
            } else {
                tcp.write_all(&[0x05, 0x01, 0x00])
                    .await
                    .map_err(|e| format!("SOCKS5 greeting: {e}"))?;
            }
            let mut reply = [0u8; 2];
            tcp.read_exact(&mut reply)
                .await
                .map_err(|e| format!("SOCKS5 method reply: {e}"))?;
            if reply[0] != 0x05 {
                return Err("SOCKS5: неверная версия ответа".into());
            }
            match reply[1] {
                0x00 => {}
                0x02 => {
                    let u = user.unwrap_or_default();
                    let ub = u.as_bytes();
                    let pb = pass.as_bytes();
                    if ub.len() > 255 || pb.len() > 255 {
                        return Err("SOCKS5: логин/пароль слишком длинные".into());
                    }
                    let mut auth = Vec::with_capacity(3 + ub.len() + pb.len());
                    auth.push(0x01);
                    auth.push(ub.len() as u8);
                    auth.extend_from_slice(ub);
                    auth.push(pb.len() as u8);
                    auth.extend_from_slice(pb);
                    tcp.write_all(&auth)
                        .await
                        .map_err(|e| format!("SOCKS5 auth write: {e}"))?;
                    let mut a_rep = [0u8; 2];
                    tcp.read_exact(&mut a_rep)
                        .await
                        .map_err(|e| format!("SOCKS5 auth reply: {e}"))?;
                    if a_rep[1] != 0x00 {
                        return Err("SOCKS5: неверный логин или пароль прокси".into());
                    }
                }
                other => return Err(format!("SOCKS5: неподдерживаемый метод авторизации {other}")),
            }

            let hb = target_host.as_bytes();
            if hb.len() > 255 {
                return Err("SOCKS5: слишком длинный хост".into());
            }
            let mut req = Vec::with_capacity(7 + hb.len());
            req.extend_from_slice(&[0x05, 0x01, 0x00, 0x03, hb.len() as u8]);
            req.extend_from_slice(hb);
            req.extend_from_slice(&target_port.to_be_bytes());
            tcp.write_all(&req)
                .await
                .map_err(|e| format!("SOCKS5 connect write: {e}"))?;

            let mut hdr = [0u8; 4];
            tcp.read_exact(&mut hdr)
                .await
                .map_err(|e| format!("SOCKS5 connect reply: {e}"))?;
            if hdr[1] != 0x00 {
                return Err(format!("SOCKS5 connect ошибка код {}", hdr[1]));
            }
            match hdr[3] {
                0x01 => {
                    let mut skip = [0u8; 6];
                    tcp.read_exact(&mut skip)
                        .await
                        .map_err(|e| format!("SOCKS5 ipv4 tail: {e}"))?;
                }
                0x03 => {
                    let mut ln = [0u8; 1];
                    tcp.read_exact(&mut ln)
                        .await
                        .map_err(|e| format!("SOCKS5 domain len: {e}"))?;
                    let mut skip = vec![0u8; ln[0] as usize + 2];
                    tcp.read_exact(&mut skip)
                        .await
                        .map_err(|e| format!("SOCKS5 domain tail: {e}"))?;
                }
                0x04 => {
                    let mut skip = [0u8; 18];
                    tcp.read_exact(&mut skip)
                        .await
                        .map_err(|e| format!("SOCKS5 ipv6 tail: {e}"))?;
                }
                other => return Err(format!("SOCKS5: неизвестный тип адреса {other}")),
            }
            Ok(tcp)
        }
        "http" => {
            let mut req = format!(
                "CONNECT {target_host}:{target_port} HTTP/1.1\r\nHost: {target_host}:{target_port}\r\n"
            );
            if let Some(u) = user {
                let cred = B64.encode(format!("{u}:{pass}"));
                req.push_str(&format!("Proxy-Authorization: Basic {cred}\r\n"));
            }
            req.push_str("\r\n");
            tcp.write_all(req.as_bytes())
                .await
                .map_err(|e| format!("HTTP CONNECT write: {e}"))?;
            let mut buf = Vec::with_capacity(512);
            let mut tmp = [0u8; 1];
            while buf.len() < 8192 {
                tcp.read_exact(&mut tmp)
                    .await
                    .map_err(|e| format!("HTTP CONNECT read: {e}"))?;
                buf.push(tmp[0]);
                if buf.ends_with(b"\r\n\r\n") {
                    break;
                }
            }
            let head = String::from_utf8_lossy(&buf);
            let first_line = head.lines().next().unwrap_or("");
            if !first_line.contains(" 200 ") {
                return Err(format!("HTTP CONNECT отклонён: {first_line}"));
            }
            Ok(tcp)
        }
        other => Err(format!("Неподдерживаемая схема прокси для WebSocket: {other}")),
    }
}

pub async fn connect_ws(
    ws_url: &str,
    extra_headers: &[(&str, &str)],
    proxy_url: &str,
) -> Result<WsStream, String> {
    use tokio_tungstenite::tungstenite::{
        client::IntoClientRequest,
        http::header::{HeaderName, HeaderValue},
    };
    let parsed = Url::parse(ws_url).map_err(|e| format!("Неверный WS URL: {e}"))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| "В WS URL не указан хост".to_string())?
        .to_string();
    let port = parsed
        .port_or_known_default()
        .unwrap_or(if parsed.scheme() == "ws" { 80 } else { 443 });

    let mut req = ws_url
        .into_client_request()
        .map_err(|e| format!("WS request: {e}"))?;
    for &(name, value) in extra_headers {
        let h_name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|e| format!("WS header name {name}: {e}"))?;
        let h_val =
            HeaderValue::from_str(value).map_err(|e| format!("WS header value {name}: {e}"))?;
        req.headers_mut().insert(h_name, h_val);
    }

    let connect_fut = async {
        let tcp = connect_tcp_with_proxy(&host, port, proxy_url).await?;
        let tls_cfg = build_tls_config(true)?;
        let connector = TlsConnector::from(Arc::new(tls_cfg));
        let server_name =
            ServerName::try_from(host.clone()).map_err(|e| format!("DNS name: {e}"))?;
        let tls = connector
            .connect(server_name, tcp)
            .await
            .map_err(|e| format!("TLS handshake: {e}"))?;
        let (ws, _resp) = client_async(req, tls)
            .await
            .map_err(|e| format!("WebSocket handshake: {e}"))?;
        Ok::<WsStream, String>(ws)
    };
    tokio::time::timeout(Duration::from_secs(12), connect_fut)
        .await
        .map_err(|_| format!("Таймаут подключения WebSocket к {host}"))?
}

pub async fn connect_gemini_ws(ws_url: &str, proxy_url: &str) -> Result<WsStream, String> {
    connect_ws(ws_url, &[], proxy_url).await
}

fn compact_tool_description(name: &str, raw: &str) -> String {
    match name {
        "bluetooth" => "Bluetooth колонки: status (узнать статус), pair (сопряжение), off (выключить).".into(),
        "delayed_action" => "Выполнить команду ПОЗЖЕ («выключи свет через 30 мин», «в 23:00 ...»): action=set|list|cancel. Не для таймеров/будильников.".into(),
        "edit_memory" => "Изменить долгую память о хозяине: запомнить, исправить или забыть факт.".into(),
        "end_conversation" => "Завершить диалог ТОЛЬКО по явной просьбе замолчать/остановиться/уйти. После вызова ничего не говори.".into(),
        "get_weather" => "Погода сейчас и прогноз на сегодня/завтра/послезавтра. Если город не назван, не передавай его.".into(),
        "home_assistant" => "Умный дом Home Assistant (свет, климат, розетки, пылесос, датчики, сценарии, списки дел). Неизвестные entity_id ищи через action=search или get_context(home).".into(),
        "music_control" => "Управление плеером (Tidal/Bluetooth): пауза, продолжить, следующее/дальше, предыдущее, перемотка (без «назад» — вперёд), лайк, повтор, стоп, что играет.".into(),
        "play_music" => "Включить музыку в Tidal (основной сервис). Для плейлиста начинай query с «плейлист », для любимых — «мои лайки», для «включи музыку» — «музыка». Переключение трека — через music_control.".into(),
        "recall_conversation" => "Поиск по архиву прошлых разговоров, когда пользователь ссылается на прошлое.".into(),
        "schedule" => "Локальные будильники (action=set_alarm, всегда для «разбуди»/«будильник»), таймеры (set_timer), напоминания, cancel/remaining/extend/snooze/dismiss/set_default_alarm_music.".into(),
        "set_speaker_volume" => "Громкость колонки 0..10. Без level — узнать текущую; с level — выставить.".into(),
        "speaker_scenario" => "Регулярные сценарии колонки по фразе или ежедневному расписанию.".into(),
        "tidal_list_playlists" => "Список плейлистов, миксов (My Daily Discovery, My Mix 1–8) и альбомов в Tidal.".into(),
        "tidal_shuffle" => "Перемешать (шаффл) текущую очередь Tidal.".into(),
        _ => {
            if raw.chars().count() > 240 {
                clip_text(raw, 240)
            } else {
                raw.to_string()
            }
        }
    }
}

/// Convert YaJarvis tools to Gemini `functionDeclarations` sorted deterministically by name
/// (maximizing implicit prompt cache hits across turns and sessions).
pub fn gemini_declarations(tools: &[Value], non_blocking: bool, compact: bool) -> Vec<Value> {
    let mut decls: Vec<Value> = tools
        .iter()
        .filter(|tool| tool["type"] == "function")
        .filter_map(|tool| {
            let name = tool["name"].as_str()?.trim();
            if name.is_empty() {
                return None;
            }
            let raw_desc = tool["description"].as_str().unwrap_or("");
            let desc = if compact {
                compact_tool_description(name, raw_desc)
            } else {
                raw_desc.to_string()
            };
            let mut decl = json!({
                "name": name,
                "description": desc
            });
            if let Some(schema) = tool.get("parameters").filter(|s| s.is_object()) {
                decl["parametersJsonSchema"] = schema.clone();
            }
            if non_blocking {
                decl["behavior"] = json!("NON_BLOCKING");
            }
            Some(decl)
        })
        .collect();
    decls.sort_by(|a, b| {
        let na = a["name"].as_str().unwrap_or("");
        let nb = b["name"].as_str().unwrap_or("");
        na.cmp(nb)
    });
    decls
}

/// Emit raw 24 kHz 16-bit LE mono PCM to YaJarvis host in safe chunks, filtering leading
/// tiny <=4-byte all-zero artifacts. Returns number of PCM bytes actually emitted.
pub async fn emit_pcm_chunks(
    host: &HostLink,
    id: &str,
    raw_pcm: &[u8],
    first_audio_seen: &mut bool,
) -> Result<usize, String> {
    let even_len = raw_pcm.len() & !1;
    if even_len == 0 {
        return Ok(0);
    }
    let slice = &raw_pcm[..even_len];
    if !*first_audio_seen && slice.len() <= 4 && slice.iter().all(|&b| b == 0) {
        return Ok(0);
    }
    *first_audio_seen = true;

    const CHUNK_BYTES: usize = 16_384; // ~341 ms @ 24 kHz 16-bit mono
    let mut sent = 0usize;
    for chunk in slice.chunks(CHUNK_BYTES) {
        if chunk.is_empty() {
            continue;
        }
        host.realtime_event(id, "audio", Value::String(B64.encode(chunk)), false)
            .await?;
        sent += chunk.len();
    }
    Ok(sent)
}

pub fn clip_text(s: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (i, ch) in s.chars().enumerate() {
        if i >= max_chars {
            out.push('…');
            break;
        }
        out.push(ch);
    }
    out
}

pub fn is_quota_or_search_error(msg: &str) -> bool {
    let m = msg.to_ascii_lowercase();
    m.contains("quota") || m.contains("resource_exhausted") || m.contains("google_search") || m.contains("googlesearch")
}
