# YaJarvis Gemini Stream (STT → LLM → TTS, Rust)

Автономный нативный **Realtime-плагин** (`api: 2`, `provides: ["realtime"]`, `permissions: ["network"]`) на чистом Rust для **YaJarvis (`0.11.8+`)**, реализующий потоковый текстовый конвейер **STT → LLM → TTS** на моделях Google Gemini и ElevenLabs Scribe Realtime.

Работает прямо на колонке (`arm64` и `armv7`), занимает ~2.5 МБ на диске и ~1 МБ RAM в простое.

---

## Что умеет (`v1.4.3`)

- **Гибкий потоковый конвейер STT → LLM → TTS:**
  - **STT:** Google Gemini (`gemini-transcribe-1`, `gemini-3.5-transcribe`, `gemini-transcribe-live-1`, `gemini-3.5-transcribe-live`) **или ElevenLabs Scribe Realtime** (`scribe_v2_realtime`, `scribe_v3_live` — потоковое распознавание по WebSocket за `~160–200 мс`).
  - **LLM:** стриминг ответа по предложениям (`gemini-3.5-flash-lite`, `gemini-3.1-flash-lite`, `gemini-helium`, `gemini-3.5-flash`).
  - **TTS:** потоковый синтез 24 кГц PCM (`gemini-3.8-flash-lite-tts`, `gemini-3.8-flash-tts`) через `POST /v1beta/interactions` (`stream: true`).
- **Встроенный VPN YaJarvis и свой прокси:** через право `network` (`min_core: "0.11.8"`) Gemini и ElevenLabs Scribe автоматически работают через встроенный VPN колонки (SOCKS5h маршрут плагинов), либо через указанный вручную `proxy_url`.
- **Выбор языка (`language`):** `ru-en` (по умолчанию: русский основной, но английские названия/термины тоже распознаются и озвучиваются), `ru`, `en`, `uk-en`, `auto` — передаётся в Gemini STT, ElevenLabs Scribe и Gemini TTS.
- **Словарь для STT (ElevenLabs Scribe `keyterms`):** поле `stt_keyterms` принимает список редких слов, ников артистов и названий через запятую, `;` или с новой строки (до 100 слов, до 50 символов на слово, суммарно до 1000 символов). Передаётся в `scribe_v2_realtime` / `scribe_v3_live` через URL-параметры WebSocket с автоматическим fallback на `update_keyterms`.
- **Обрезка слова активации (`preroll`):** ядро YaJarvis отправляет сторонним Realtime-плагинам полный 3-секундный буфер (`96 КБ`), включая слово «Джарвис», которое STT часто превращает в ложные префиксы («Да, есть», «Здравствуйте» и т. п.). Плагин детектирует эту стартовую пачку и обрезает её до отправки в STT (ползунок `2000–3000 мс`, по умолчанию `2900 мс`), экономя ещё и 3 секунды аудио на каждом запросе.
- **Модульность промпта, сжатие и кэш Gemini (`get_context`, по умолчанию выключено):** в YaJarvis `0.11.9+` оптимизация системного промпта встроена прямо в ядро (**Ассистент → Память**), поэтому в плагине `prompt_compact`, `prompt_cache_mode` и `prompt_session_only_history` по умолчанию `false`. При необходимости их можно включить вручную для старых версий ядра.
  - `prompt_compact` сжимает `systemInstruction` (убирает воду, дубликаты правил ядра и YouTube-простыню) и описания инструментов `tools` с сохранением всех `parametersJsonSchema`.
  - `prompt_cache_mode` принудительно выносит все динамические данные (дату/время, снимок устройств Home Assistant, досье памяти) в мгновенный локальный Function Calling инструмент `get_context(section)`, благодаря чему `systemInstruction` остаётся байт-в-байт неизменным между разговорами для implicit caching Gemini.
  - `prompt_session_only_history` хранит историю диалога только пока открыта текущая сессия; после закрытия контекст полностью очищается (прошлые разговоры при явном запросе доступны через `recall_conversation`).
  - Реальный замер на колонке: системный промпт **`42 КБ → 1.8 КБ`**, входные токены **`~14 500 → ~4 600`** (в ~3.2 раза меньше).
- **Защита от эха и строгий командный стиль:** `echo_guard: mute_while_speaking` глушит микрофон на время собственного ответа (+550 мс хвост), пока локальные триггерные фразы («Стоп» и др.) продолжают работать. Очищаются фонетические варианты wake-слова (`Джарвис` / `жарвис` / `джарис` / `Jarvis` / `Алиса`) и теги звуковых событий `(...)` / `[...]`. Опциональное автозакрытие диалога после запуска музыки (`close_after_music`).

---

## Настройки (4 секции в веб-панели)

### 1. Подключение и ключи
- **`api_key`** — ключ Google AI Studio (Paid Tier).
- **`elevenlabs_api_key`** — ключ ElevenLabs (нужен только для `scribe_v2_realtime` / `scribe_v3_live`).
- **`use_jarvis_vpn`** — использовать встроенный VPN YaJarvis (`true` по умолчанию).
- **`proxy_url`** — свой прокси (`socks5://user:pass@host:port` или `http://host:port`), используется вместо встроенного VPN, если заполнен.

### 2. Модели и голос
- **`stt_model`** — `gemini-transcribe-1` *(по умолчанию)*, `gemini-3.5-transcribe`, `gemini-transcribe-live-1`, `gemini-3.5-transcribe-live`, `scribe_v2_realtime`, `scribe_v3_live`.
- **`llm_model`** — `gemini-3.5-flash-lite` *(по умолчанию)*, `gemini-3.1-flash-lite`, `gemini-helium`, `gemini-3.5-flash`.
- **`tts_model`** — `gemini-3.8-flash-lite-tts` *(по умолчанию)*, `gemini-3.8-flash-tts`.
- **`voice`** — голос озвучки (`Orus`, `Fola`, `Puck`, `Kore`, `Charon`, `Sulafat` и др.).
- **`language`** — `ru-en` *(по умолчанию)*, `ru`, `en`, `uk-en`, `auto`.
- **`stt_keyterms`** — словарь редких слов/ников для ElevenLabs Scribe через запятую, `;` или с новой строки (например: `Teppo, Теппо`; строки с `#` игнорируются; пусто — выключено).

### 3. Диалог и микрофон
- **`silence_ms`** — пауза конца фразы, ползунок `400–3000 мс` (`1500 мс` по умолчанию).
- **`echo_guard`** — `mute_while_speaking` *(по умолчанию)*, `low_sensitivity`, `off`.
- **`close_after_music`** — закрывать диалог после включения музыки (`true` по умолчанию).
- **`trim_wake_preroll`** — обрезать 3-секундный `preroll` со словом активации (`true` по умолчанию).
- **`wake_preroll_trim_ms`** — сколько обрезать из `preroll`, ползунок `2000–3000 мс` (`2900 мс` по умолчанию, оставляет `100 мс` перед командой).

### 4. Модульность промпта и кэш
- **`prompt_compact`** — сжимать системный промпт и описания инструментов (`false` по умолчанию; в `0.11.9+` настраивается в ядре).
- **`prompt_cache_mode`** — принудительно выносить динамику в локальный `get_context` для кэша (`false` по умолчанию; в `0.11.9+` настраивается в ядре).
- **`prompt_session_only_history`** — история только на время текущего диалога (`false` по умолчанию; в `0.11.9+` настраивается в ядре).
- **`prompt_keep_music`** — держать короткие правила музыки/Tidal в системном промпте (`true` по умолчанию).
- **`prompt_keep_ha_in_system`** — держать снимок Home Assistant в системном промпте (`false` по умолчанию).
- **`prompt_keep_memory_in_system`** — держать досье памяти в системном промпте (`false` по умолчанию).

---

## Установка
1. Скачайте `jarvis-plugin-arm64.zip` (`aarch64`: Станция Лайт, 2, Миди, Макс и др.) или `jarvis-plugin-armv7.zip` (`armv7`: Станция Мини, 1 и др.) из раздела **Releases**.
2. В веб-панели YaJarvis откройте **Плагины → Установить из файла** (или обновите `.zip` в карточке плагина на `0.11.8.1`).
3. Заполните ключи в секции **«Подключение и ключи»**.
4. В разделе **Профиль → Движок** выберите **«Gemini Поток (STT-LLM-TTS)»**.

## Сборка из исходников
Все зависимости — 100% pure Rust (`rustls-rustcrypto`, без OpenSSL и C-тулчейнов):

```bash
rustup target add armv7-unknown-linux-musleabihf aarch64-unknown-linux-musl
cargo test
cargo build --release --target armv7-unknown-linux-musleabihf
cargo build --release --target aarch64-unknown-linux-musl
python pack_rust_plugin.py
```

## Станции на Android

Для Яндекс Станции 1 на Android нужен отдельный пакет `jarvis-plugin-android-arm64.zip`: программа для Linux-станций на Android не подходит. Пакет собирается из готового `jarvis-plugin-arm64.zip`, нужен Android NDK r25 или новее:

```sh
sh scripts/android.sh путь/к/jarvis-plugin-arm64.zip
```

Релизный workflow добавляет этот пакет в релиз сам.
