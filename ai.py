"""Нейросеть: комментарии через paxsenix.

Провайдер выбран пользователем в ТЗ — это OpenAI-совместимый агрегатор, поэтому
здесь голый httpx к /v1/chat/completions, а не SDK какого-либо вендора.

Модуль не знает про flet и про движок: на вход текст поста и настройки, на
выход строка комментария либо None. None — это «не получилось», и решает, что с
этим делать, вызывающий: пустой комментарий отправлять нельзя.
"""

from __future__ import annotations

import asyncio
import time

import httpx

import db
from models import BASE_URL, CHAT_PATH, RATE_LIMIT_RPM

TIMEOUT = 45.0
RETRIES = 3
MAX_POST_CHARS = 4000   # длинный пост режем: комментарий пишется по смыслу, не по букве

# Языки, для которых просить модель «отвечай на языке X» осмысленно. langdetect
# возвращает коды вроде 'zh-cn', их отдаём как есть — модель разберётся.
_LANG_NAMES = {
    "ru": "русском", "uk": "украинском", "en": "английском", "de": "немецком",
    "fr": "французском", "es": "испанском", "it": "итальянском",
    "pt": "португальском", "pl": "польском", "tr": "турецком",
    "ar": "арабском", "fa": "персидском", "hi": "хинди", "id": "индонезийском",
    "vi": "вьетнамском", "th": "тайском", "ja": "японском", "ko": "корейском",
    "zh-cn": "китайском", "zh-tw": "китайском", "kk": "казахском",
    "uz": "узбекском", "az": "азербайджанском", "hy": "армянском",
    "ka": "грузинском", "be": "белорусском",
}


# ---------- лимит ----------
# Ключ один на весь процесс, значит и ведро одно: считать лимит на папку значило
# бы ловить 429 при двух работающих одновременно.

class _Bucket:
    def __init__(self, per_minute):
        self.per_minute = per_minute
        self._hits: list[float] = []
        self._lock = asyncio.Lock()

    async def take(self):
        async with self._lock:
            while True:
                now = time.monotonic()
                self._hits = [t for t in self._hits if now - t < 60.0]
                if len(self._hits) < self.per_minute:
                    self._hits.append(now)
                    return
                # Держим _lock во время сна намеренно: очередь на ключ должна
                # быть честной, иначе одна задача будет отбирать слоты у остальных.
                await asyncio.sleep(60.0 - (now - self._hits[0]) + 0.05)


_bucket = _Bucket(RATE_LIMIT_RPM)


# ---------- язык ----------

def detect_language(text):
    """Код языка текста или None, если определить не вышло.

    langdetect по умолчанию недетерминирован — один и тот же текст даёт разные
    ответы. Сажаем seed, иначе комментарии к одному посту разъезжались бы по
    языкам от запуска к запуску.
    """
    text = (text or "").strip()
    if len(text) < 12:
        return None
    try:
        from langdetect import DetectorFactory, detect

        DetectorFactory.seed = 0
        return detect(text)
    except Exception:
        return None


def language_hint(code):
    if not code:
        return None
    name = _LANG_NAMES.get(code.lower())
    return (f"Пиши ответ на {name} языке." if name
            else f"Пиши ответ на том же языке, что и текст (код языка: {code}).")


# ---------- запрос ----------

async def chat(messages, model, key=None, timeout=TIMEOUT):
    """Один запрос к paxsenix. Возвращает (текст, ошибка): что-то одно из двух.

    Ошибку отдаём строкой, а не исключением: движку её писать в лог, а панели —
    показывать под кнопкой «Проверить».
    """
    key = key if key is not None else db.get_setting("paxsenix_key", "")
    if not key:
        return None, "ключ paxsenix не задан"

    payload = {"model": model, "messages": messages}
    headers = {"Authorization": f"Bearer {key}",
               "Content-Type": "application/json"}
    url = BASE_URL.rstrip("/") + CHAT_PATH
    last = "не получилось"

    async with httpx.AsyncClient(timeout=timeout) as client:
        for attempt in range(RETRIES):
            await _bucket.take()
            try:
                r = await client.post(url, json=payload, headers=headers)
            except Exception as e:
                last = f"{type(e).__name__}: {e}"
            else:
                if r.status_code == 200:
                    try:
                        data = r.json()
                        text = (data["choices"][0]["message"]["content"] or "").strip()
                    except Exception:
                        return None, f"непонятный ответ: {r.text[:200]}"
                    if not text:
                        return None, "модель вернула пустой ответ"
                    return text, None
                if r.status_code in (401, 403):
                    # Ключ не починится повтором.
                    return None, f"ключ не принят ({r.status_code})"
                last = f"HTTP {r.status_code}: {r.text[:160]}"
                if r.status_code not in (429, 500, 502, 503, 504):
                    return None, last
            if attempt + 1 < RETRIES:
                await asyncio.sleep(2 ** attempt)
    return None, last


async def _ask(text, prompt, model, match_language, empty_error):
    """Общее тело comment() и reply(): промпт человека в system, текст в user.

    prompt — то, что человек написал в «Настройках»; мы его не переписываем, а
    только дописываем требование по языку, если оно включено.
    """
    body = (text or "").strip()
    if not body:
        return None, empty_error
    if len(body) > MAX_POST_CHARS:
        body = body[:MAX_POST_CHARS]

    system = prompt or ""
    if match_language:
        hint = language_hint(detect_language(body))
        if hint:
            system = f"{system}\n{hint}".strip()

    return await chat(
        [{"role": "system", "content": system},
         {"role": "user", "content": body}],
        model)


async def comment(post_text, prompt, model, match_language=True):
    """Комментарий к посту. Возвращает (текст, ошибка)."""
    return await _ask(post_text, prompt, model, match_language,
                      "в посте нет текста")


async def reply(message_text, prompt, model, match_language=True):
    """Ответ на сообщение в ЛС. Возвращает (текст, ошибка).

    От comment() отличается только промптом. Короткую реплику вроде «привет»
    detect_language не опознает — тогда хинта по языку просто не будет, и
    модель ответит на языке промпта.
    """
    return await _ask(message_text, prompt, model, match_language,
                      "в сообщении нет текста")


async def check_key(key=None, model=None):
    """Проба ключа для кнопки «Проверить». Возвращает (ок, что показать)."""
    from models import DEFAULT_MODEL

    text, err = await chat(
        [{"role": "user", "content": "Ответь одним словом: работает"}],
        model or DEFAULT_MODEL, key=key, timeout=20.0)
    if err:
        return False, err
    return True, f"ключ работает · ответ: {text[:60]}"
