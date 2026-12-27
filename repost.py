import time
import base64
import json
import uuid
import requests
import re
import os
import asyncio
import random
from datetime import datetime, timedelta, timezone

from telethon.sync import TelegramClient
from telethon.sessions import StringSession
from telegram import Bot, InlineKeyboardMarkup, InlineKeyboardButton
import urllib.parse

# ==================== 🔧 НАСТРОЙКИ (из GitHub Secrets) ====================
API_ID = os.getenv('API_ID')
API_HASH = os.getenv('API_HASH')
SESSION_NAME = 'gigachat_telegram_reposter'

SOURCE_CHANNEL_ENTITIES = [
    'brand_shop_usa',
    'brand_shop_in_russia',
    'shoppogolikhm'
]
MAX_MESSAGES_TO_CHECK = 20

BOT_TOKEN = os.getenv('BOT_TOKEN')
TARGET_CHANNEL = '@rnduseu'

# 🔹 Ссылки на менеджеров (из GitHub Secrets)
TG_MANAGER_URL = os.getenv('TG_MANAGER_URL', 'https://t.me/mazemc')
MAX_MANAGER_URL = os.getenv('MAX_MANAGER_URL', 'https://max.ru/u/f9LHodD0cOJtEr3BsshdQTSCXEmc_uyhKiSPqN9iMAPmv01OY61zDUVL2zc')
TG_USE_START_PARAM = os.getenv('TG_USE_START_PARAM', 'false').lower() == 'true'

API_KEY = os.getenv('GIGACHAT_API_KEY')
PRICE_INCREMENT = 1000

# ==================== 🖼 ФИЛЬТР «ТОЛЬКО С ФОТО» ====================
# Товарный пост без фотографии НЕ публикуется.
# Факт-посты о брендах идут отдельно и от этого правила НЕ зависят.
# Отключить фильтр при необходимости: секрет/переменная REQUIRE_PHOTO=false
REQUIRE_PHOTO = os.getenv('REQUIRE_PHOTO', 'true').strip().lower() != 'false'
MAX_MEDIA_BYTES = 10 * 1024 * 1024
IMAGE_EXTS = ('.jpg', '.jpeg', '.png', '.webp', '.bmp', '.gif')

# ==================== МОДЕЛИ GIGACHAT ====================
# Имена моделей на api.giga.chat (legacy 'GigaChat' отдаёт 404 с 25.12.2026)
MODEL_HASHTAGS = 'GigaChat-2'
MODEL_FACTS = 'GigaChat-2'
# Запасные модели: если основную переименуют/уберут, хештеги не отвалятся молча
GIGACHAT_FALLBACK_MODELS = ('GigaChat-2', 'GigaChat-3-Lightning', 'GigaChat-2-Pro', 'GigaChat-3-Pro')

# ==================== Сокращения для каналов ====================
CHANNEL_SHORTCODES = {
    'shoppogolikhm': 'sh',
    'brand_shop_usa': 'bu',
    'brand_shop_in_russia': 'br',
}

# ==================== Единые хештеги брендов ====================
BRAND_HASHTAGS = {
    'Nike': 'nike',
    'Adidas': 'adidas',
    'Puma': 'puma',
    'Reebok': 'reebok',
    'Tommy Hilfiger': 'tommyhilfiger',
    'Calvin Klein': 'calvinklein',
    'Ralph Lauren': 'ralphlauren',
    "Levi's": 'levis',
    'Gucci': 'gucci',
    'Prada': 'prada',
    'Zara': 'zara',
    'H&M': 'hm',
    'Louis Vuitton': 'louisvuitton',
    'Chanel': 'chanel',
    'Dior': 'dior',
    'MAC': 'maccosmetics',
    'The North Face': 'northface',
    'Oysho': 'oysho',
    'Guess': 'guess',
    'DKNY': 'dkny',
    "Victoria's Secret": 'victoriassecret',
    'Armani': 'armani',
    'Valentino': 'valentino',
    'Karl Lagerfeld': 'karllagerfeld',
    'Moschino': 'moschino',
    'Vikolo': 'vikolo',
    'Michael Kors': 'michaelkors',
    'Coach': 'coach',
    'Fendi': 'fendi',
    'Versace': 'versace',
    'Dolce & Gabbana': 'dolcegabbana',
    'Burberry': 'burberry',
    'Givenchy': 'givenchy',
    'Balenciaga': 'balenciaga',
    'Saint Laurent': 'saintlaurent',
    'Off-White': 'offwhite',
    'Supreme': 'supreme',
    'Abercrombie & Fitch': 'abercrombie',
    'Hollister': 'hollister',
    'Gap': 'gap',
    'Mango': 'mango',
    'Diesel': 'diesel',
    'Benetton': 'benetton',
    'Max Mara': 'maxmara',
    'Furla': 'furla',
    'Coccinelle': 'coccinelle',
    "Tod's": 'tods',
    'Salvatore Ferragamo': 'ferragamo',
}

BRAND_FACTS_TOPICS = list(BRAND_HASHTAGS.keys())
BRANDS_EXTRA_FILE = 'brands_extra.json'

def _load_extra_brands():
    if os.path.exists(BRANDS_EXTRA_FILE):
        try:
            with open(BRANDS_EXTRA_FILE, 'r', encoding='utf-8') as f:
                for display, slug in json.load(f).items():
                    BRAND_HASHTAGS.setdefault(display, slug)
        except Exception as e:
            print(f"⚠️ brands_extra: {e}")

_load_extra_brands()
BRAND_FACTS_TOPICS = list(BRAND_HASHTAGS.keys())

def register_brand(display, slug):
    """Авто-добавление нового бренда в словарь (grounded, из текста)."""
    BRAND_HASHTAGS[display] = slug
    extra = {}
    if os.path.exists(BRANDS_EXTRA_FILE):
        try:
            with open(BRANDS_EXTRA_FILE, 'r', encoding='utf-8') as f:
                extra = json.load(f)
        except Exception:
            extra = {}
    extra[display] = slug
    with open(BRANDS_EXTRA_FILE, 'w', encoding='utf-8') as f:
        json.dump(extra, f, ensure_ascii=False, indent=2)
    print(f"🆕 Новый бренд добавлен в словарь: {display} -> #{slug}")
BRAND_FACT_LAST_POST_FILE = 'last_brand_fact_post.txt'
BRAND_FACT_INTERVAL_DAYS = 1
LAST_PUBLISHED_BRAND_FILE = 'last_published_brand.txt'
FACTS_HISTORY_FILE = 'facts_history.json'
MAX_FACTS_HISTORY = 50

# ==================== Аспекты для фактов ====================
FACT_ASPECTS = [
    "история создания бренда",
    "основатель и его биография",
    "первый продукт или коллекция",
    "скандальный или спорный момент",
    "инновация или прорыв",
    "связь с искусством или культурой",
    "благотворительность и социальные проекты",
    "неожиданный факт о производстве",
    "влияние на моду и тренды",
    "редкий или малоизвестный факт",
    "сотрудничество с другими брендами",
    "изменение логотипа или айдентики",
    "расширение в новые страны",
    "культовый продукт или бестселлер",
    "экологические инициативы",
    "технологии и материалы",
    "знаменитые амбассадоры бренда",
    "архитектура магазинов",
    "упаковка и фирменный стиль",
    "связь с кино или музыкой"
]

# 🔹 Категории товаров для хештегов
CATEGORY_KEYWORDS = {
    'обувь': ['кроссовки', 'ботинки', 'туфли', 'кеды', 'сникеры', 'сапоги', 'ботильоны', 'лоферы', 'мокасины', 'sandals', 'shoes', 'sneakers', 'boots'],
    'одежда': ['футболка', 'рубашка', 'джинсы', 'брюки', 'куртка', 'пальто', 'платье', 'юбка', 'свитер', 'худи', 'толстовка', 'ветровка', 'жилет', 'шорты', 'coat', 'jacket', 'shirt', 'dress', 'jeans', 'pants', 'hoodie', 'sweater'],
    'очки': ['очки', 'солнцезащитные', 'sunglasses', 'glasses', 'eyewear'],
    'сумка': ['сумка', 'рюкзак', 'портфель', 'кошелек', 'bag', 'backpack', 'wallet', 'purse'],
    'аксессуары': ['ремень', 'шапка', 'шарф', 'перчатки', 'belt', 'hat', 'scarf', 'gloves', 'accessories']
}

ALLOWED_CATEGORIES = {f"#{c}" for c in CATEGORY_KEYWORDS}

GIGACHAT_PROMPT_TEMPLATE = """
Ты — помощник по созданию хештегов для товаров в Telegram-канале.
Внимательно изучи описание исходного объявления и пойми, что за товар продаётся.
Ищи подсказки во всём тексте: тип товара, название модели, размеры (EU/US, S/M/L), материал, назначение.
Примеры: "Air Force", "New Balance 530", "42 EU" → обувь; "худи", "оверсайз", "размер L" → одежда.

Правила:
1. Первый хештег: #в_наличии (если есть "В НАЛИЧИИ" или "available") ИЛИ #доставка (если доставка под заказ).
2. Второй хештег: категория товара — выбери ОДИН из: #обувь #одежда #очки #сумка #аксессуары.
   Если по описанию НЕЛЬЗЯ уверенно определить категорию — ПРОПУСТИ этот хештег совсем.
   ЗАПРЕЩЕНО писать #товар и любые категории вне списка. Не угадывай наугад.
3. Третий хештег: бренд — если ты УВЕРЕННО узнаёшь бренд В ТЕКСТЕ, напиши его латинским slug-хештегом (маленькие буквы, без пробелов), например #coccinelle #nike.
   Можно использовать бренды вне списка, но ТОЛЬКО если название бренда реально присутствует в тексте.
   Если бренд не распознан — пропусти его, не выдумывай.

Формат: 2 или 3 хештега через пробел, начиная с решётки. Никаких пояснений.

Текст:
{{text}}
""".format(allowed_hashtags=' '.join(f'#{v}' for v in BRAND_HASHTAGS.values()))

LAST_PROCESSED_FILE = 'last_processed.json'
FAILED_POSTS_FILE = 'failed_posts.txt'
PUBLISHED_SOURCE_POSTS_FILE = 'published_source_posts.txt'
SKIPPED_NO_PHOTO_FILE = 'skipped_no_photo.txt'

_access_token = None
_token_expires_at = 0

requests.packages.urllib3.disable_warnings(requests.packages.urllib3.exceptions.InsecureRequestWarning)

# ==================== Вспомогательные функции ====================

def load_last_processed():
    if os.path.exists(LAST_PROCESSED_FILE):
        try:
            with open(LAST_PROCESSED_FILE, 'r') as f:
                data = json.load(f)
                data = {str(k): int(v) for k, v in data.items()}
                # Если RESET_STATE=1, сбрасываю на 5 постов назад для теста
                if os.getenv('RESET_STATE') == '1':
                    for key in data:
                        data[key] = max(0, data[key] - 100)
                    print(f"🔄 RESET_STATE: сбросил last_processed на 100 постов назад: {data}")
                    
                    # Очищаем published_source_posts.txt для теста кросспостинга
                    if os.path.exists(PUBLISHED_SOURCE_POSTS_FILE):
                        open(PUBLISHED_SOURCE_POSTS_FILE, 'w').close()
                        print(f"🧹 RESET_STATE: очистил {PUBLISHED_SOURCE_POSTS_FILE}")
                return data
        except Exception as e:
            print(f"⚠️ Ошибка загрузки {LAST_PROCESSED_FILE}: {e}")
    return {}

def save_last_processed(channel, msg_id):
    data = load_last_processed()
    data[channel] = msg_id
    with open(LAST_PROCESSED_FILE, 'w') as f:
        json.dump(data, f, indent=2)

def load_published_source_posts():
    if os.path.exists(PUBLISHED_SOURCE_POSTS_FILE):
        with open(PUBLISHED_SOURCE_POSTS_FILE, 'r') as f:
            return set(line.strip() for line in f if line.strip())
    return set()

def is_source_post_published(entity, msg_id):
    return f"{entity}:{msg_id}" in load_published_source_posts()

def mark_source_post_as_published(entity, msg_id):
    with open(PUBLISHED_SOURCE_POSTS_FILE, 'a') as f:
        f.write(f"{entity}:{msg_id}\n")

def is_post_failed(channel, msg_id):
    if os.path.exists(FAILED_POSTS_FILE):
        with open(FAILED_POSTS_FILE, 'r') as f:
            for line in f:
                if line.strip() == f"{channel}:{msg_id}":
                    return True
    return False

def mark_post_as_failed(channel, msg_id):
    with open(FAILED_POSTS_FILE, 'a') as f:
        f.write(f"{channel}:{msg_id}\n")

def is_post_skipped_no_photo(channel, msg_id):
    """Пост уже отбракован по отсутствию фото — повторно не проверяем."""
    if os.path.exists(SKIPPED_NO_PHOTO_FILE):
        with open(SKIPPED_NO_PHOTO_FILE, 'r') as f:
            return f"{channel}:{msg_id}" in (line.strip() for line in f)
    return False

def mark_post_skipped_no_photo(channel, msg_id):
    with open(SKIPPED_NO_PHOTO_FILE, 'a') as f:
        f.write(f"{channel}:{msg_id}\n")

def message_has_photo(msg):
    """
    True, только если в сообщении есть настоящая фотография.
    Не считаются фото: видео, GIF/анимации, стикеры, документы-не-картинки,
    превью ссылок (MessageMediaWebPage) и голый текст.
    """
    if getattr(msg, 'photo', None):
        return True
    doc = getattr(msg, 'document', None)
    if doc is None:
        return False
    if getattr(msg, 'sticker', None) or getattr(msg, 'gif', None) or getattr(msg, 'video', None):
        return False
    mime = (getattr(doc, 'mime_type', '') or '').lower()
    return mime.startswith('image/')

def is_valid_image_file(path):
    """Файл скачан, не пустой, в пределах лимита и реально является картинкой."""
    if not path or not os.path.exists(path):
        return False
    size = os.path.getsize(path)
    if size <= 0 or size > MAX_MEDIA_BYTES:
        return False
    if os.path.splitext(path)[1].lower() not in IMAGE_EXTS:
        return False
    try:
        with open(path, 'rb') as f:
            head = f.read(12)
    except Exception:
        return False
    return (head.startswith(b'\xff\xd8\xff')                 # JPEG
            or head.startswith(b'\x89PNG\r\n\x1a\n')       # PNG
            or (head[:4] == b'RIFF' and head[8:12] == b'WEBP')  # WEBP
            or head.startswith(b'GIF8')                        # GIF
            or head.startswith(b'BM'))                         # BMP

def save_last_published_brand(brand_name: str):
    with open(LAST_PUBLISHED_BRAND_FILE, 'w') as f:
        f.write(brand_name)

def load_last_published_brand() -> str:
    if os.path.exists(LAST_PUBLISHED_BRAND_FILE):
        with open(LAST_PUBLISHED_BRAND_FILE, 'r') as f:
            return f.read().strip()
    return None

def get_last_brand_fact_date():
    if os.path.exists(BRAND_FACT_LAST_POST_FILE):
        with open(BRAND_FACT_LAST_POST_FILE, 'r') as f:
            date_str = f.read().strip()
            try:
                return datetime.fromisoformat(date_str)
            except:
                return None
    return None

def set_last_brand_fact_date():
    with open(BRAND_FACT_LAST_POST_FILE, 'w') as f:
        f.write(datetime.now().isoformat())

def load_facts_history():
    if os.path.exists(FACTS_HISTORY_FILE):
        try:
            with open(FACTS_HISTORY_FILE, 'r', encoding='utf-8') as f:
                return json.load(f)
        except:
            return {}
    return {}

def save_facts_history(history):
    if len(history) > MAX_FACTS_HISTORY:
        sorted_history = dict(sorted(history.items(), key=lambda x: x[1], reverse=True)[:MAX_FACTS_HISTORY])
        history = sorted_history
    with open(FACTS_HISTORY_FILE, 'w', encoding='utf-8') as f:
        json.dump(history, f, ensure_ascii=False, indent=2)

def normalize_text(text):
    return ' '.join(text.lower().split())

def is_duplicate_fact(new_fact, brand, history, threshold=0.6):
    new_normalized = normalize_text(new_fact)
    new_words = set(new_normalized.split())
    
    for key, old_fact in history.items():
        if key.startswith(brand.lower() + "_"):
            old_normalized = normalize_text(old_fact)
            old_words = set(old_normalized.split())
            if len(new_words) == 0 or len(old_words) == 0:
                continue
            similarity = len(new_words & old_words) / len(new_words | old_words)
            if similarity > threshold:
                return True
    return False

# ==================== GIGACHAT API ====================

def get_gigachat_token():
    global _access_token, _token_expires_at
    if _access_token and time.time() < _token_expires_at - 60:
        return _access_token
    
    try:
        decoded = base64.b64decode(API_KEY.strip()).decode('utf-8')
        client_id, client_secret = decoded.split(':', 1)
        credentials = f"{client_id}:{client_secret}"
        basic_auth = base64.b64encode(credentials.encode('utf-8')).decode('utf-8')
        
        url = "https://ngw.devices.sberbank.ru:9443/api/v2/oauth"
        headers = {
            'Authorization': f'Basic {basic_auth}',
            'Content-Type': 'application/x-www-form-urlencoded',
            'RqUID': str(uuid.uuid4()),
            'Accept': 'application/json'
        }
        data = {'scope': 'GIGACHAT_API_PERS'}
        
        response = requests.post(url, headers=headers, data=data, verify=False, timeout=30)
        
        if response.status_code == 200:
            token_data = response.json()
            _access_token = token_data['access_token']
            _token_expires_at = token_data['expires_at'] / 1000
            print("✅ Токен GigaChat получен/обновлён")
            return _access_token
        else:
            raise Exception(f"GigaChat OAuth error {response.status_code}: {response.text}")
    except Exception as e:
        print(f"❌ Ошибка получения токена GigaChat: {e}")
        raise

def call_gigachat(prompt: str, model: str, max_tokens: int = 100, temperature: float = 0.3, _tried=None) -> str:
    token = get_gigachat_token()
    url = "https://api.giga.chat/v1/chat/completions"
    
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/json',
        'Accept': 'application/json'
    }
    
    payload = {
        'model': model,
        'messages': [{'role': 'user', 'content': prompt}],
        'temperature': temperature,
        'max_tokens': max_tokens,
        'stream': False
    }
    
    try:
        response = requests.post(url, headers=headers, json=payload, verify=False, timeout=60)
        
        if response.status_code == 200:
            result = response.json()
            return result['choices'][0]['message']['content'].strip()
        elif response.status_code == 401:
            global _access_token
            _access_token = None
            return call_gigachat(prompt, model, max_tokens, temperature, _tried)
        elif response.status_code == 402:
            raise Exception("💰 Payment Required — закончились токены!")
        elif response.status_code == 404:
            # Модель недоступна под этим именем — пробуем запасные (без зацикливания)
            tried = set(_tried or ()) | {model}
            for fb in GIGACHAT_FALLBACK_MODELS:
                if fb in tried:
                    continue
                print(f"⚠️ Модель '{model}' не найдена (404), пробую запасную '{fb}'")
                return call_gigachat(prompt, fb, max_tokens, temperature, tried)
            raise Exception(f"🔍 Модель '{model}' не найдена, запасные тоже недоступны")
        else:
            raise Exception(f"GigaChat API error {response.status_code}: {response.text}")
    except requests.exceptions.Timeout:
        raise Exception("Таймаут запроса к GigaChat")
    except requests.exceptions.ConnectionError:
        raise Exception("Ошибка подключения к GigaChat")
    except Exception as e:
        print(f"❌ Ошибка вызова GigaChat: {e}")
        raise

def detect_category(text):
    """Определяет категорию товара по ключевым словам"""
    text_lower = text.lower()
    for category, keywords in CATEGORY_KEYWORDS.items():
        for keyword in keywords:
            if keyword in text_lower:
                return f"#{category}"
    return None  # категория не определена — хештег не ставим

def detect_availability(text):
    """Определяет статус наличия"""
    text_lower = text.lower()
    if "в наличии" in text_lower or "available" in text_lower or "ready" in text_lower:
        return "#в_наличии"
    else:
        return "#доставка"

BRAND_ALIASES = {
    'nike': ['найк'], 'adidas': ['адидас', 'адик'], 'puma': ['пума'],
    'reebok': ['рибок', 'рибук'], 'zara': ['зара'], 'gucci': ['гуччи', 'гучи'],
    'prada': ['прада'], 'chanel': ['шанель'], 'dior': ['диор'],
    'burberry': ['бербери', 'берберри'], 'versace': ['версаче', 'версачи'],
    'armani': ['армани'], 'calvinklein': ['кельвинкляйн'],
    'tommyhilfiger': ['томмихилфигер'], 'ralphlauren': ['ральфлорен', 'ральфлаурен'],
    'karllagerfeld': ['карллагерфельд'], 'michaelkors': ['майклкорс'],
    'coach': ['коуч'], 'guess': ['гесс'], 'diesel': ['дизель'],
    'northface': ['норсфейс'], 'balenciaga': ['баленсиага'],
    'coccinelle': ['кошинель', 'коччинелле'], 'furla': ['фурла'], 'maxmara': ['максмара'],
}
STOP_WORDS = {'the','and','for','with','size','original','available','sale','new','hot',
              'top','best','price','rub','usd','eur','delivery','shop','store','brand',
              'fashion','style','luxury','premium','quality','men','women','unisex','order','stock','free'}

def _norm_text(s):
    return re.sub(r'[^a-zа-я0-9]', '', (s or '').lower())

def brand_from_text(text):
    """Бренд, реально упомянутый в тексте (канонический тег из словаря/алиасов)."""
    t = _norm_text(text)
    if not t:
        return None
    for brand, tag in BRAND_HASHTAGS.items():
        nb = _norm_text(brand)
        if nb and nb in t:
            return f"#{tag}"
        for a in BRAND_ALIASES.get(tag, []):
            if a in t:
                return f"#{tag}"
    return None

def has_product_signal(text):
    """Есть ли в тексте признаки товара (а не только цена/эмодзи)."""
    t = (text or '').lower()
    if detect_category(text) or brand_from_text(text):
        return True
    if any(w not in STOP_WORDS for w in re.findall(r'[a-z]{3,}', t)):
        return True
    if re.search(r'\b\d{2}(?:[.,]5)?\s*(?:eu|us|uk|ru)\b', t):
        return True
    if re.search(r'(?:размер|size)\s*[:\-]?\s*(?:xs|s|m|l|xl|xxl|\d{2})\b', t):
        return True
    return False

def _category_evidence(text):
    """Не-брендовые признаки категории: размеры обуви/одежды или модель (латинские токены вне брендов)."""
    t = (text or '').lower()
    if re.search(r'\b\d{2}(?:[.,]5)?\s*(?:eu|us|uk|ru)\b', t):
        return True
    if re.search(r'(?:размер|size)\s*[:\-]?\s*(?:xs|s|m|l|xl|xxl|\d{2})\b', t):
        return True
    brandset = set(BRAND_HASHTAGS.values()) | {_norm_text(b) for b in BRAND_HASHTAGS}
    brandset |= {a for als in BRAND_ALIASES.values() for a in als}
    toks = [w for w in re.findall(r'[a-z]{3,}', t) if w not in STOP_WORDS]
    return any(w not in brandset for w in toks)

def call_gigachat_for_hashtags(text: str) -> str:
    """
    Grounding-гейт: теги ставим ТОЛЬКО если есть основание в тексте.
    - категория: из ИИ или ключевых слов, но лишь при has_product_signal
    - бренд: канонический из словаря/алиасов; ИИ-бренд принимаем только если он
      реально встречается в тексте; новый grounded-бренд авто-добавляется в словарь
    - пустой текст (цена+эмодзи) -> только #доставка / #в_наличии
    """
    availability = detect_availability(text)
    signal = has_product_signal(text)
    known_brand = brand_from_text(text)
    ai_raw = ''
    ai_category = None
    ai_brand = None
    try:
        prompt = GIGACHAT_PROMPT_TEMPLATE.format(text=text)
        ai_raw = call_gigachat(prompt=prompt, model=MODEL_HASHTAGS, max_tokens=80, temperature=0.2)
        tags = [h.lower().strip('.,!;:') for h in re.findall(r'#\S+', ai_raw)]
        ai_category = next((h for h in tags if h in ALLOWED_CATEGORIES), None)
        for h in tags:
            if h in ALLOWED_CATEGORIES or h in ('#в_наличии', '#доставка'):
                continue
            ai_brand = h.lstrip('#')
            break
    except Exception as e:
        print(f"⚠️ GigaChat (хештеги) ошибка: {e}")

    # grounding ИИ-бренда: принимаем только если название есть в тексте
    grounded_ai = None
    if ai_brand:
        nb = _norm_text(ai_brand)
        if nb and nb in _norm_text(text):
            grounded_ai = ai_brand
            for tag, aliases in BRAND_ALIASES.items():
                if grounded_ai == tag or grounded_ai in aliases:
                    grounded_ai = tag
                    break
    brand_tag = known_brand
    if not brand_tag and grounded_ai:
        if grounded_ai in BRAND_HASHTAGS.values():
            brand_tag = f"#{grounded_ai}"
        else:
            register_brand(grounded_ai.capitalize(), grounded_ai)
            brand_tag = f"#{grounded_ai}"

    kw_cat = detect_category(text)
    if kw_cat:
        category = kw_cat
    elif ai_category and _category_evidence(text):
        category = ai_category
    else:
        category = None
    parts = [availability]
    if category:
        parts.append(category)
    if brand_tag:
        parts.append(brand_tag)
    result = ' '.join(parts)
    print(f"🏷 {result} | сигнал={signal} | ИИ: {ai_raw.strip()!r}")
    return result

def generate_brand_fact(brand_name: str) -> str:
    """Генерирует УНИКАЛЬНЫЙ факт о бренде с защитой от повторов"""
    history = load_facts_history()
    aspect = random.choice(FACT_ASPECTS)
    request_id = str(uuid.uuid4())[:8]
    
    print(f"🎲 Аспект факта: {aspect}")
    
    prompt = f"""Ты — эксперт по истории моды. Придумай УНИКАЛЬНЫЙ факт о бренде {brand_name}.
Сфокусируйся на: {aspect}

Требования:
1. КОНКРЕТНЫЙ факт (даты, имена, цифры если возможно)
2. Избегай общих фраз вроде "бренд основан в..."
3. Найди НЕОБЫЧНЫЙ или МАЛОИЗВЕСТНЫЙ момент
4. 1-2 эмодзи по теме
5. 2-3 предложения максимум
6. Пиши живо и интересно

ID запроса: {request_id}

Факт:"""
    
    for attempt in range(3):
        try:
            temp = 0.8 + (attempt * 0.1)  # 0.8 → 0.9 → 1.0
            response = call_gigachat(prompt=prompt, model=MODEL_FACTS, max_tokens=150, temperature=temp)
            
            if attempt > 0 and is_duplicate_fact(response, brand_name, history):
                print(f"⚠️ Факт похож на предыдущие, пробую снова (попытка {attempt + 2})...")
                continue
            
            history_key = f"{brand_name.lower()}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            history[history_key] = response
            save_facts_history(history)
            
            print(f"✅ Уникальный факт сгенерирован (попытка {attempt + 1})")
            return response
            
        except Exception as e:
            print(f"⚠️ Ошибка генерации факта: {e}")
            if attempt == 2:
                return f"Бренд {brand_name} — один из самых влиятельных в мире моды. 💫"
    
    return f"Бренд {brand_name} — легенда мировой моды. ✨"

# ==================== ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ ====================

def extract_and_increase_price(text):
    """Находит цену в тексте и добавляет +1000₽"""
    match = re.search(r'(\d{3,})\s*₽?', text)
    if match:
        original_price = int(match.group(1))
        return original_price + PRICE_INCREMENT
    return None

def remove_contacts(text):
    cleaned_text = re.sub(r'@\w+', '', text)
    return re.sub(r'\s+', ' ', cleaned_text).strip()

# ==================== ПУБЛИКАЦИЯ В TELEGRAM ====================


async def publish_via_max(bot_token, channel_chat_id, text, media_paths, buttons=None):
    """Публикация поста в MAX (фото + caption + inline-кнопки)."""
    import aiohttp
    BASE = "https://platform-api2.max.ru"
    headers = {"Authorization": bot_token, "Accept": "application/json"}

    async def upload_photo(session, path):
        # Шаг 1: Получаем URL для загрузки
        async with session.post(f"{BASE}/uploads?type=image", headers=headers) as r:
            if r.status != 200:
                print(f"⚠️ MAX /uploads err {r.status}: {await r.text()}")
                return None
            up = await r.json()
        
        upload_url = up.get("url")
        if not upload_url:
            print(f"⚠️ MAX /uploads: нет url в ответе: {up}")
            return None
        
        # Шаг 2: Загружаем файл через multipart/form-data
        data = aiohttp.FormData()
        data.add_field('data', open(path, 'rb'), filename='image.jpg', content_type='image/jpeg')
        
        async with session.post(upload_url, data=data) as r2:
            if r2.status not in (200, 201, 204):
                print(f"⚠️ MAX upload err {r2.status}: {await r2.text()}")
                return None
            result = await r2.json()
        
        # Извлекаем token из ответа
        token = None
        if "photos" in result:
            for photo_id, photo_data in result["photos"].items():
                token = photo_data.get("token")
                if token:
                    break
        
        if not token:
            print(f"⚠️ MAX upload: нет token в ответе: {result}")
            return None
        
        return token

    conn = aiohttp.TCPConnector(ssl=False)
    async with aiohttp.ClientSession(connector=conn) as session:
        # Загружаем фото
        photo_tokens = []
        if media_paths:
            for mp in media_paths:
                token = await upload_photo(session, mp)
                if token:
                    photo_tokens.append(token)

        # Формируем attachments
        attachments = []
        for token in photo_tokens:
            attachments.append({
                "type": "image",
                "payload": {"token": token}
            })
        
        # Добавляем inline keyboard
        if buttons:
            keyboard_buttons = []
            for label, url in buttons:
                keyboard_buttons.append({
                    "type": "link",
                    "text": label,
                    "url": url
                })
            if keyboard_buttons:
                attachments.append({
                    "type": "inline_keyboard",
                    "payload": {"buttons": [keyboard_buttons]}
                })

        # Формируем тело сообщения
        body = {"text": text}
        if attachments:
            body["attachments"] = attachments

        # Отправляем сообщение с chat_id в query parameter
        async with session.post(
            f"{BASE}/messages?chat_id={channel_chat_id}",
            headers={**headers, "Content-Type": "application/json"},
            json=body
        ) as r:
            resp = await r.text()
            if r.status in (200, 201):
                print(f"✅ MAX опубликован: chat_id={channel_chat_id}")
                return True
            else:
                print(f"⚠️ MAX /messages err {r.status}: {resp[:300]}")
                return False



async def get_max_channel_chat_id(bot_token):
    """Находит chat_id первого канала, где бот админ."""
    import aiohttp
    BASE = "https://platform-api2.max.ru"
    conn = aiohttp.TCPConnector(ssl=False)  # SSL off: Минцифры CA not in standard bundles
    async with aiohttp.ClientSession(connector=conn) as session:
        async with session.get(f"{BASE}/chats", headers={"Authorization": bot_token}) as r:
            if r.status != 200:
                print(f"⚠️ MAX /chats err {r.status}: {await r.text()}"); return None
            data = await r.json()
    for ch in data.get("chats", []):
        if ch.get("type") == "channel" and ch.get("status") in ("admin", "member"):
            return ch.get("chat_id")
    return None

async def publish_via_bot(bot_token, channel, text, media_paths, buttons=None):
    """
    Публикует пост с кнопками.
    buttons: список кортежей [(текст_кнопки, url), ...]
    """
    bot = Bot(token=bot_token)
    reply_markup = None
    
    if buttons and len(buttons) > 0:
        keyboard = []
        for i in range(0, len(buttons), 2):
            row = [InlineKeyboardButton(txt, url=url) for txt, url in buttons[i:i+2]]
            keyboard.append(row)
        reply_markup = InlineKeyboardMarkup(keyboard)

    if media_paths:
        for i, media_path in enumerate(media_paths):
            with open(media_path, 'rb') as media_file:
                if i == 0:
                    await bot.send_photo(chat_id=channel, photo=media_file, caption=text, reply_markup=reply_markup)
                else:
                    await bot.send_photo(chat_id=channel, photo=media_file)
    else:
        await bot.send_message(chat_id=channel, text=text, reply_markup=reply_markup)

# ==================== ОСНОВНОЙ БЛОК ====================

if __name__ == "__main__":
    required_vars = ['API_ID', 'API_HASH', 'BOT_TOKEN', 'GIGACHAT_API_KEY']
    for var in required_vars:
        if not os.getenv(var):
            raise EnvironmentError(f"❌ Переменная окружения {var} не задана!")

    os.makedirs('downloads', exist_ok=True)
    # 🕒 Публикуем только днём по МСК (08:00-22:00); ночью пропуск даже если cron опоздал
    _now_msk = datetime.now(timezone(timedelta(hours=3)))
    if not (8 <= _now_msk.hour < 23):
        print(f"🌙 {_now_msk:%H:%M} МСК — ночь, публикация пропущена (окно 08:00-23:00)")
        raise SystemExit(0)
    only_brand_fact = os.getenv('ONLY_BRAND_FACT') == '1'

    if only_brand_fact:
        print("🎯 Режим: ТОЛЬКО факт-пост.")
        posts_with_media = []
        last_processed = {}
    else:
        last_processed = load_last_processed()

    # ==================== MAX (кросспостинг) ====================
    MAX_BOT_TOKEN = os.getenv('MAX_BOT_TOKEN')
    MAX_CHAT_ID = os.getenv('MAX_CHANNEL_ID')  # использую MAX_CHANNEL_ID из Secrets
    if MAX_BOT_TOKEN and MAX_CHAT_ID:
        print(f"📣 MAX активен: chat_id={MAX_CHAT_ID} (из Secrets)")
    elif MAX_BOT_TOKEN:
        print("⚠️ MAX_BOT_TOKEN задан, но MAX_CHANNEL_ID нет — кросспостинг выключен")
        MAX_BOT_TOKEN = None
print(f"Последние ID по каналам: {last_processed}")
force_full_repost = os.getenv('FORCE_FULL_REPOST') == '1'
if force_full_repost:
    print("🔄 Принудительный режим")

posts_with_media = []
_session = StringSession(os.getenv('TELEGRAM_SESSION')) if os.getenv('TELEGRAM_SESSION') else SESSION_NAME
def _need_auth():
    raise SystemExit("❌ Telegram-сессия не авторизована. Перевыпусти TELEGRAM_SESSION (python make_session.py) и обнови GitHub Secret.")

client = TelegramClient(_session, int(API_ID), API_HASH)
client.start(phone=_need_auth)
with client:
    for entity in ([] if only_brand_fact else SOURCE_CHANNEL_ENTITIES):
        last_id = last_processed.get(entity, 0)
        if force_full_repost:
            print(f"🔄 Запрашиваю последние {MAX_MESSAGES_TO_CHECK} постов из {entity}")
            all_messages = list(client.iter_messages(entity, limit=MAX_MESSAGES_TO_CHECK))
        else:
            print(f"🔍 Проверяю {entity}, пропускаю ID ≤ {last_id}")
            all_messages = [msg for msg in client.iter_messages(entity, limit=MAX_MESSAGES_TO_CHECK) if msg.id > last_id]

        for msg in all_messages:
            if (is_post_failed(entity, msg.id)
                or is_source_post_published(entity, msg.id)
                or is_post_skipped_no_photo(entity, msg.id)):
                continue
            original_text = (msg.raw_text or "").strip()
            if not original_text:
                continue

            # 🖼 Товарный пост обязан содержать фото. Факт-посты сюда не попадают.
            if REQUIRE_PHOTO and not message_has_photo(msg):
                print(f"⏭ Пропуск поста {msg.id} в {entity}: нет фото")
                mark_post_skipped_no_photo(entity, msg.id)
                continue

            media_path = None
            if msg.media:
                try:
                    path = client.download_media(msg.media, file=f"downloads/{msg.id}_media")
                    if path and os.path.exists(path) and os.path.getsize(path) <= MAX_MEDIA_BYTES:
                        media_path = path
                except Exception as e:
                    print(f"⚠️ Ошибка скачивания медиа для {msg.id}: {e}")

            # 🖼 Фото не скачалось / битое / не картинка — тоже не публикуем
            if REQUIRE_PHOTO and not is_valid_image_file(media_path):
                print(f"⏭ Пропуск поста {msg.id} в {entity}: фото не скачалось или невалидно")
                mark_post_skipped_no_photo(entity, msg.id)
                continue

            posts_with_media.append({'entity': entity, 'msg_id': msg.id, 'text': original_text, 'media_path': media_path})
            print(f"✅ Найден НОВЫЙ пост {msg.id} в {entity}")

# Публикация товарных постов
published_count = 0
if posts_with_media:
    posts_with_media.sort(key=lambda x: x['msg_id'])
    for i, item in enumerate(posts_with_media):
        if i > 0:
            time.sleep(3)  # ⏱ Защита от flood control
        
        entity = item['entity']
        msg_id = item['msg_id']
        text = item['text']
        media_path = item['media_path']

        print(f"\n🔄 Публикую пост {msg_id} из {entity}")
        try:
            cleaned_text = remove_contacts(text)
            
            # 🔹 Вычисляем цену: оригинал + 1000₽
            final_price = extract_and_increase_price(cleaned_text)
            
            # 🔹 Генерация 2–3 хештегов (категория — только если товар понятен)
            hashtags = call_gigachat_for_hashtags(cleaned_text)

            # === ОПРЕДЕЛЕНИЕ БРЕНДА ===
            detected_brand = None
            hashtags_lower = hashtags.lower()
            for brand, hashtag in BRAND_HASHTAGS.items():
                if f"#{hashtag}" in hashtags_lower:
                    detected_brand = brand
                    break
            if not detected_brand:
                cleaned_text_lower = cleaned_text.lower()
                for brand, hashtag in BRAND_HASHTAGS.items():
                    brand_clean = brand.lower().replace('’', '').replace('&', '').replace('.', '')
                    if brand_clean in cleaned_text_lower:
                        detected_brand = brand
                        break

            # === ФОРМИРОВАНИЕ КАПШН С ЦЕНОЙ ===
            # 🔹 Добавляем цену в начало поста, если она найдена
            if final_price:
                formatted_price = f"{final_price:,}".replace(',', ' ')
                caption_text = f"💰 Цена: {formatted_price}₽\n\n{hashtags}"
            else:
                caption_text = hashtags

            # === ФОРМИРОВАНИЕ КНОПОК ЗАКАЗА ===
            short_code = CHANNEL_SHORTCODES.get(entity, entity[:2])
            product_id = f"{short_code}-{msg_id}"

            # 🔹 Кнопка TG
            if TG_USE_START_PARAM:
                tg_button_url = f"{TG_MANAGER_URL}?start={product_id}"
            else:
                order_text = f"хочу заказать товар {product_id}\n{hashtags}"
                if final_price:
                    order_text += f"\nЦена: {final_price} ₽"
                tg_button_url = f"{TG_MANAGER_URL}?text={urllib.parse.quote(order_text)}"

            # 🔹 Кнопка MAX
            max_button_url = MAX_MANAGER_URL
            if "?product=" not in max_button_url and "&product=" not in max_button_url:
                separator = "?" if "?" not in max_button_url else "&"
                max_button_url = f"{max_button_url}{separator}product={product_id}"

            # 🔹 Кнопки: короткие названия
            buttons = [
                ("🛒 TG", tg_button_url),
                ("⚡ MAX", max_button_url),
            ]

            # 🔹 УБРАНА ПОДСКАЗКА ПРО MAX!
            # Больше не добавляем "💡 При заказе в MAX укажите код..."

            media_paths = [media_path] if media_path else []

            # 🖼 Последняя страховка: без фото товарный пост не отправляем
            if REQUIRE_PHOTO and not media_paths:
                print(f"⏭ Пропуск поста {msg_id} из {entity}: нет фото, публикация отменена")
                mark_post_skipped_no_photo(entity, msg_id)
                continue

            # === ПУБЛИКАЦИЯ С ПОВТОРНЫМИ ПОПЫТКАМИ ===
            max_retries = 3
            for attempt in range(max_retries):
                try:
                    asyncio.run(publish_via_bot(
                        BOT_TOKEN, 
                        TARGET_CHANNEL, 
                        caption_text,
                        media_paths, 
                        buttons=buttons
                    ))
                    print(f"✅ Успешно опубликован пост {msg_id}")
                    
                    # 🔹 Кросспостинг в MAX (если настроен)
                    if MAX_BOT_TOKEN and MAX_CHAT_ID:
                        try:
                            asyncio.run(publish_via_max(
                                MAX_BOT_TOKEN, MAX_CHAT_ID,
                                caption_text, media_paths,
                                buttons=buttons
                            ))
                            print(f"✅ MAX: пост {msg_id} опубликован")
                        except Exception as e:
                            print(f"⚠️ MAX publish err: {e}")
                    
                    break
                except Exception as e:
                    error_msg = str(e)
                    if "Flood control" in error_msg and attempt < max_retries - 1:
                        match = re.search(r"Retry in (\d+) seconds", error_msg)
                        wait_time = int(match.group(1)) + 1 if match else 5
                        print(f"⏳ Flood control, жду {wait_time}с (попытка {attempt+1}/{max_retries})")
                        time.sleep(wait_time)
                    else:
                        raise

            if detected_brand:
                save_last_published_brand(detected_brand)
                print(f"🔖 Сохранён бренд: {detected_brand}")
            mark_source_post_as_published(entity, msg_id)
            save_last_processed(entity, msg_id)
            published_count += 1

        except Exception as e:
            print(f"❌ Ошибка публикации {msg_id}: {e}")
            mark_post_as_failed(entity, msg_id)

    print(f"\n✅ Всего опубликовано постов: {published_count}")
else:
    print("❌ Нет новых постов для публикации.")

# ==================== ФАКТ-ПОСТЫ ====================
force_fact = os.getenv('FORCE_BRAND_FACT') == '1' or only_brand_fact
last_fact_date = get_last_brand_fact_date()
now = datetime.now()
should_post_fact = force_fact or last_fact_date is None or (now - last_fact_date) >= timedelta(days=BRAND_FACT_INTERVAL_DAYS)

if should_post_fact:
    print("🔄 Планируется публикация факт-поста о бренде...")
    brand = load_last_published_brand()
    if not brand or brand not in BRAND_HASHTAGS:
        brand = random.choice(BRAND_FACTS_TOPICS)
        print(f"⚠️ Последний бренд не найден, используем случайный: {brand}")
    else:
        print(f"🧠 Факт-пост о бренде: {brand}")

    fact_text = generate_brand_fact(brand)
    brand_hashtag = BRAND_HASHTAGS.get(brand, brand.lower().replace(' ', '').replace('&', 'and').replace('’', ''))
    caption = f"✨ {fact_text}\n\n#мода #бренды #{brand_hashtag} #fact"
    print(f"📤 Публикуем факт-пост: {caption[:60]}...")

    time.sleep(5)

    # Кнопки для факт-поста
    brand_for_search = urllib.parse.quote(brand)
    fact_buttons = [
        ("🛒 TG", f"{TG_MANAGER_URL}?text=Хочу%20посмотреть%20товары%20{brand_for_search}"),
        ("⚡ MAX", f"{MAX_MANAGER_URL}?search={brand_for_search}"),
    ]

    try:
        asyncio.run(publish_via_bot(
            BOT_TOKEN, 
            TARGET_CHANNEL, 
            caption, 
            media_paths=[],
            buttons=fact_buttons
        ))
        if MAX_BOT_TOKEN and MAX_CHAT_ID:
            try:
                asyncio.run(publish_via_max(
                    MAX_BOT_TOKEN, MAX_CHAT_ID,
                    caption, media_paths=[],
                    buttons=fact_buttons
                ))
            except Exception as e:
                print(f"⚠️ MAX fact-пост err: {e}")
        print("✅ Факт-пост опубликован в Telegram")
        if not only_brand_fact:
            set_last_brand_fact_date()
        print(f"✅ Успешно опубликован факт-пост о бренде: {brand}")
    except Exception as e:
        print(f"⚠️ Факт-пост не опубликован: {e}")
