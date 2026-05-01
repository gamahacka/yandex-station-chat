# -*- coding: utf-8 -*-
"""
Интерактивный чат с Яндекс.Станцией через Glagol WebSocket.
Поддерживает транслит, persistent connection, лог в файл,
определение голоса (Алиса / Захар / Кузя), стриминговые ответы.

Команды чата:
  /help           список команд
  /clear          очистить экран
  /raw <text>     отправить как есть, без транслита
  /reconnect      пересоединить WebSocket
  /log on|off     включить или выключить лог в файл
  /quit, /exit    выйти
"""
import websocket
import requests
import json
import uuid
import time
import ssl
import re
import os
import sys
import io
import socket

# UTF-8 stdout (для Windows)
if hasattr(sys.stdout, "buffer"):
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

# ============================================================================
# Конфиг — заполни перед запуском
# ============================================================================
OAUTH_TOKEN  = "y0_YOUR_OAUTH_TOKEN_HERE"   # токен Яндекса (см. README)
DEVICE_IP    = "192.168.1.100"              # IP колонки (fallback если mDNS не сработал)
DEVICE_ID    = "YOUR_DEVICE_ID"             # device_id из приложения Дом с Алисой
PLATFORM     = "cucumber"                   # cucumber = Станция Мини/Мидл/Макс
LOG_FILE     = "alice_chat.log"
MDNS_TIMEOUT = 4  # секунд на поиск по mDNS

# ============================================================================
# mDNS autodiscovery
# ============================================================================
def discover_device_ip(device_id, timeout=MDNS_TIMEOUT):
    """
    Ищет колонку по device_id через mDNS (_yandexio._tcp.local.).
    Возвращает (ip, port) если нашёл, иначе None.
    Требует: pip install zeroconf
    """
    try:
        from zeroconf import Zeroconf, ServiceBrowser
    except ImportError:
        return None

    found = {}
    done = __import__("threading").Event()

    class Listener:
        def add_service(self, zc, type_, name):
            info = zc.get_service_info(type_, name)
            if not info:
                return
            props = {
                (k.decode() if isinstance(k, bytes) else k):
                (v.decode() if isinstance(v, bytes) else v)
                for k, v in info.properties.items()
            }
            if props.get("deviceId") == device_id and info.addresses:
                found["ip"]   = socket.inet_ntoa(info.addresses[0])
                found["port"] = info.port
                done.set()
        def remove_service(self, *a): pass
        def update_service(self, *a): pass

    zc = Zeroconf()
    ServiceBrowser(zc, "_yandexio._tcp.local.", Listener())
    done.wait(timeout)
    zc.close()
    if found:
        return found["ip"], found["port"]
    return None

# ============================================================================
# Транслит лат → кир (длинные паттерны первыми)
# ============================================================================
TRANSLIT_MAP = [
    ("shch", "щ"), ("sch", "щ"), ("zh", "ж"), ("kh", "х"),
    ("ts", "ц"),   ("ch", "ч"), ("sh", "ш"), ("yu", "ю"),
    ("ya", "я"),   ("yo", "ё"), ("ye", "е"), ("yi", "и"),
    ("eh", "э"),   ("yh", "ы"),
    ("a", "а"), ("b", "б"), ("v", "в"), ("g", "г"), ("d", "д"),
    ("e", "е"), ("z", "з"), ("i", "и"), ("j", "й"), ("k", "к"),
    ("l", "л"), ("m", "м"), ("n", "н"), ("o", "о"), ("p", "п"),
    ("r", "р"), ("s", "с"), ("t", "т"), ("u", "у"), ("f", "ф"),
    ("h", "х"), ("c", "к"), ("y", "й"), ("q", "к"), ("x", "кс"),
    ("w", "в"),
]

def has_cyrillic(text):
    return any('Ѐ' <= c <= 'ӿ' for c in text)

def maybe_translit(text):
    if has_cyrillic(text):
        return text
    result = []
    s = text.lower()
    i = 0
    while i < len(s):
        if not s[i].isalpha():
            result.append(s[i]); i += 1; continue
        matched = False
        for lat, cyr in TRANSLIT_MAP:
            if s[i:i+len(lat)] == lat:
                result.append(cyr); i += len(lat); matched = True; break
        if not matched:
            result.append(s[i]); i += 1
    return "".join(result)

# ============================================================================
# Glagol API
# ============================================================================
def get_glagol_token():
    """Получает session token для подключения к колонке."""
    try:
        r = requests.get(
            f"https://quasar.yandex.ru/glagol/token?device_id={DEVICE_ID}&platform={PLATFORM}",
            headers={"Authorization": f"OAuth {OAUTH_TOKEN}"},
            timeout=10
        )
        r.raise_for_status()
        j = r.json()
        if "token" not in j:
            raise RuntimeError(f"unexpected response: {j}")
        return j["token"]
    except requests.exceptions.RequestException as e:
        raise RuntimeError(f"Не удалось получить Glagol token (проверь интернет и OAUTH_TOKEN): {e}")

def connect_ws():
    """Открывает WS соединение к колонке."""
    ws = websocket.create_connection(
        f"wss://{DEVICE_IP}:1961",
        sslopt={"cert_reqs": ssl.CERT_NONE},
        timeout=15
    )
    try:
        import socket as _s
        ws.sock.setsockopt(_s.SOL_SOCKET, _s.SO_KEEPALIVE, 1)
    except Exception:
        pass
    return ws

def drain_socket(ws, secs=0.15):
    """Сливает события из буфера перед отправкой нового запроса."""
    end = time.time() + secs
    while time.time() < end:
        try:
            ws.settimeout(max(0.01, end - time.time()))
            ws.recv()
        except websocket.WebSocketTimeoutException:
            return
        except Exception:
            return

def send_and_capture(ws, glagol_token, text, max_wait=8.0):
    """
    Отправляет text через sendText и ждёт vinsResponse.
    Возвращает event с vinsResponse или None.
    """
    drain_socket(ws, 0.15)

    request_id = str(uuid.uuid4())
    ws.send(json.dumps({
        "conversationToken": glagol_token,
        "id": request_id,
        "sentTime": int(time.time() * 1000),
        "payload": {"command": "sendText", "text": text}
    }))

    deadline = time.time() + max_wait
    result = None

    while time.time() < deadline:
        try:
            ws.settimeout(max(0.1, deadline - time.time()))
            data = json.loads(ws.recv())
        except websocket.WebSocketTimeoutException:
            continue
        except Exception:
            raise

        if "vinsResponse" in data:
            event_rid = data.get("requestId")
            inner_rid = None
            try:
                inner_rid = data["vinsResponse"].get("header", {}).get("request_id")
            except: pass

            matches_us = (event_rid == request_id) or (inner_rid == request_id) or \
                         (event_rid is None and inner_rid is None)
            if matches_us:
                result = data
                try:
                    if data["vinsResponse"].get("response", {}).get("is_streaming"):
                        break
                except: pass
                try:
                    if data["vinsResponse"].get("voice_response", {}).get("output_speech", {}).get("text"):
                        break
                except: pass

        if data.get("state", {}).get("aliceState", "") == "IDLE" and result:
            break

    return result

# ============================================================================
# Парсинг ответа
# ============================================================================
SPEAKER_NAMES = {
    "zahar":               "Захар (Кузя)",
    "zahar.gpu":           "Захар (Кузя)",
    "alyss":               "Алиса",
    "alyss.gpu":           "Алиса",
    "shitova":             "Алиса",
    "shitova.gpu":         "Алиса",
    "emotional_alice":     "Алиса",
    "emotional_alice.gpu": "Алиса",
    "ermil":               "Эрмил",
    "ermil.gpu":           "Эрмил",
    "jane":                "Джейн",
    "oksana":              "Оксана",
}

JOKE_EMOTIONS = {"calm_happy", "happy"}

def parse_response(data):
    """Извлекает из vinsResponse: text, emotion, voice_label, directives, streaming."""
    if not data:
        return None
    vins = data.get("vinsResponse", {})
    resp = vins.get("response", {})
    vr = vins.get("voice_response", {})

    text = None
    if vr.get("output_speech", {}).get("text"):
        text = vr["output_speech"]["text"]
    elif resp.get("cards"):
        for c in resp["cards"]:
            if c.get("text"):
                text = c["text"]; break

    streaming = resp.get("is_streaming", False)

    voice_label = None
    emotion = None
    if text:
        m = re.search(r'<speaker\s+voice="([^"]+)"', text)
        if m:
            voice_id = m.group(1)
            voice_label = SPEAKER_NAMES.get(voice_id, voice_id)
        m = re.search(r'emotion="([^"]+)"', text)
        if m:
            emotion = m.group(1)
        text = re.sub(r'<[^>]+>', '', text).strip()

    directives = []
    for d in resp.get("directives", []):
        n = d.get("name", "")
        if "timer" in n: directives.append("таймер")
        elif "alarm" in n: directives.append("будильник")
        elif "reminder" in n: directives.append("напоминание")

    state = data.get("state", {})
    player_title = state.get("playerState", {}).get("title", "")
    playing = state.get("playing", False)

    return {
        "text": text,
        "voice_label": voice_label,
        "emotion": emotion,
        "streaming": streaming,
        "directives": directives,
        "player_title": player_title,
        "playing": playing,
    }

def format_alice_line(parsed):
    """Готовит строку для печати."""
    if not parsed:
        return "Алиса: [нет ответа от колонки]"
    text = parsed["text"]
    if text:
        prefix = ""
        if parsed["voice_label"]:
            prefix += f"[{parsed['voice_label']}] "
        if parsed["emotion"] in JOKE_EMOTIONS:
            prefix += "[шутка] "
        elif parsed["emotion"]:
            prefix += f"[{parsed['emotion']}] "
        line = f"Алиса: {prefix}{text}"
        if parsed["directives"]:
            line += f"\n  {', '.join(parsed['directives'])}"
        return line
    if parsed["streaming"]:
        return "Алиса: [стриминговый ответ — текст не передаётся, слушай колонку]"
    if parsed["directives"]:
        return f"Алиса: [{', '.join(parsed['directives'])}]"
    if parsed["playing"] and parsed["player_title"]:
        return f"Алиса: [играет: {parsed['player_title']}]"
    return "Алиса: [тихая обработка]"

# ============================================================================
# Лог
# ============================================================================
class Logger:
    def __init__(self, path, enabled=True):
        self.path = path
        self.enabled = enabled
    def write(self, line):
        if not self.enabled: return
        try:
            with open(self.path, "a", encoding="utf-8") as f:
                f.write(time.strftime("%Y-%m-%d %H:%M:%S\t") + line + "\n")
        except Exception:
            pass

# ============================================================================
# Main loop
# ============================================================================
def main():
    global DEVICE_IP

    print("=" * 60)
    print("Чат с Алисой через Glagol")
    print("Команды: /help  /raw <text>  /reconnect  /log on|off  /quit")
    print("=" * 60)

    log = Logger(LOG_FILE, enabled=False)

    print(f"Ищу колонку {DEVICE_ID} по mDNS...", end=" ", flush=True)
    discovered = discover_device_ip(DEVICE_ID)
    if discovered:
        ip, port = discovered
        if ip != DEVICE_IP:
            print(f"IP обновился: {DEVICE_IP} -> {ip}")
            DEVICE_IP = ip
        else:
            print(f"нашёл: {DEVICE_IP}")
    else:
        print(f"не ответил, использую {DEVICE_IP}")

    try:
        glagol_token = get_glagol_token()
    except RuntimeError as e:
        print(f"Ошибка: {e}")
        return
    print("Glagol token получен")

    ws = None
    first_connect = [True]
    def ensure_ws():
        nonlocal ws
        if ws is None:
            ws = connect_ws()
            if first_connect[0]:
                print(f"Подключён к {DEVICE_IP}:1961")
                first_connect[0] = False
    try:
        ensure_ws()
    except Exception as e:
        print(f"Не удалось подключиться к колонке: {e}")
        return
    print()

    while True:
        try:
            text = input("Вы: ").strip()
        except (KeyboardInterrupt, EOFError):
            print()
            break
        if not text:
            continue

        low = text.lower()
        if low in ("/quit", "/exit", "выход", "exit", "quit"):
            break
        if low == "/help":
            print(__doc__.strip())
            continue
        if low == "/clear":
            os.system("cls" if os.name == "nt" else "clear")
            continue
        if low == "/reconnect":
            try:
                if ws:
                    try: ws.close()
                    except: pass
                ws = None
                glagol_token = get_glagol_token()
                ensure_ws()
                print("Переподключено")
            except Exception as e:
                print(f"Ошибка переподключения: {e}")
            continue
        if low.startswith("/log"):
            arg = low[4:].strip()
            if arg == "":
                print(f"Лог {'включён' if log.enabled else 'выключен'}. Файл: {os.path.abspath(log.path)}")
            elif arg == "on":
                log.enabled = True
                print(f"Лог включён: {os.path.abspath(log.path)}")
            elif arg == "off":
                log.enabled = False
                print("Лог выключен")
            else:
                print("Использование: /log on | /log off | /log")
            continue

        raw = False
        if low.startswith("/raw "):
            text = text[5:]; raw = True

        converted = text if raw else maybe_translit(text)
        if not raw and converted != text:
            print(f"  [{converted}]")
        log.write(f"USER\t{converted}")

        data = None
        for attempt in range(3):
            try:
                ensure_ws()
                data = send_and_capture(ws, glagol_token, converted)
                break
            except Exception as e:
                msg = str(e).lower()
                quiet = any(k in msg for k in ("already closed", "broken pipe", "connection reset", "wsserror"))
                try:
                    if ws: ws.close()
                except: pass
                ws = None
                if not quiet and attempt == 0:
                    print(f"  [переподключение: {e}]")
                if attempt == 2:
                    print(f"  [не удалось после 3 попыток: {e}]")

        parsed = parse_response(data) if data else None
        line = format_alice_line(parsed)
        print(line)
        if parsed and parsed["text"]:
            log.write(f"ALICE\t{parsed['text']}")
        else:
            log.write(f"ALICE\t[no text]")
        print()

    try:
        if ws: ws.close()
    except: pass
    print("Чат завершён.")
    if log.enabled:
        print(f"Лог: {os.path.abspath(log.path)}")

if __name__ == "__main__":
    main()
