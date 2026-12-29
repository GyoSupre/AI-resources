import hashlib
import html
import json
import os
import re
import sys
import time
from datetime import datetime, timezone, timedelta
import feedparser
import requests
from google import genai
from google.genai import errors, types

# ===== 基础配置区 =====
MAX_ITEMS_PER_TAB = 25          # 每个情报板块最多滚动保留条数
LEADERBOARD_TTL_HOURS = 24      # 公开榜单同步间隔（小时）；新闻仍随 cron 每 6 小时跑
NEWS_FILE = "news.json"

# 按优先级排队：主模型堵车 (503) / 限流 / 异常 JSON 就自动切下一个
MODEL_CANDIDATES = [
    "gemini-3.8-flash",
    "gemini-3.5-flash-lite",
    "gemini-4-hydrogen",
]

HEADERS = {"User-Agent": "AI-Big-Three-Radar/2.0 (Personal Dashboard)"}

# 公开免鉴权数据源
ARENA_RAW_BASE = "https://raw.githubusercontent.com/oolong-tea-2026/arena-ai-leaderboards/main/data"
ARENA_API_FALLBACK = "https://api.wulong.dev/arena-ai-leaderboards/v1/leaderboard?name=text"
OPENROUTER_MODELS_URL = "https://openrouter.ai/api/v1/models"

# RSS / Atom 情报源：(来源名, 订阅地址, 每次最多抓取条数)
RSS_FEEDS = [
    ("OpenAI Blog", "https://openai.com/news/rss.xml", 5),
    ("Google AI Blog", "https://blog.google/technology/ai/rss/", 5),
    ("Anthropic News", "https://news.google.com/rss/search?q=Anthropic+OR+Claude+AI&hl=en-US&gl=US&ceid=US:en", 5),
    ("Anthropic Models", "https://news.google.com/rss/search?q=Anthropic+(Claude+5+OR+Opus+OR+Sonnet+release)&hl=en-US&gl=US&ceid=US:en", 4),
    ("Simon Willison (LLM)", "https://simonwillison.net/tags/llms.atom", 4),
    ("Lobsters AI", "https://lobste.rs/t/ai.rss", 4),
    ("TechCrunch AI", "https://techcrunch.com/category/artificial-intelligence/feed/", 4),
    ("The Verge AI", "https://www.theverge.com/rss/ai-artificial-intelligence/index.xml", 4),
    ("Ars Technica AI", "https://arstechnica.com/ai/feed/", 4),
    ("AI Deals & Pricing", "https://news.google.com/rss/search?q=(OpenAI+OR+Anthropic+OR+Gemini)+(discount+OR+free+OR+price+drop+OR+credit)&hl=en-US&gl=US&ceid=US:en", 4),
]

# Hacker News 热门讨论关键词（Algolia 官方开放 API，不封 GitHub Actions IP）
HN_QUERIES = [
    ("Hacker News (OpenAI)", "OpenAI"),
    ("Hacker News (Claude)", "Claude"),
    ("Hacker News (Gemini)", "Gemini"),
]

# 官方 API 状态页接口
STATUS_ENDPOINTS = {
    "openai": "https://status.openai.com/api/v2/status.json",
    "anthropic": "https://status.anthropic.com/api/v2/status.json",
}

# 单一数据源：12 个核心模型档案卡（按每家「旗舰 -> 轻量」顺序排列）
# - 盲测 Elo / API 价格 / 上下文长度：每 24 小时尝试由 Arena 每日 JSON 与 OpenRouter 公开 API 自动刷新
# - AA 综合分 / Terminal-Bench 4.1 / 输出速度 / 擅长特点：核实基线（2026-12 底），公开源未收录时静默回退
MODEL_CATALOG = [
    # --- OpenAI ---
    {
        "id": "gpt-6.3-astra",
        "provider": "openai",
        "name": "GPT-6.3 Astra",
        "tier": "旗舰",
        "lineup_note": "全模态旗舰·24h 长推理",
        "strengths": "原生音视频理解与检查、超长周期推理，WebDev 与科研终端表现顶尖；提示词超 272K 价格翻倍",
        "arena_elo": 1551,
        "arena_variant": "Max",
        "arena_ci": None,
        "aa_index": 61,
        "tb_41": 66.2,
        "speed_tps": 55,
        "price_in": 8.0,
        "price_out": 40.0,
        "context_tokens": 1050000,
        "openrouter_ids": ["openai/gpt-6.3-astra"],
        "arena_base_regex": r"^gpt[- ]6\.3[- ]astra",
    },
    {
        "id": "gpt-6.2-sol",
        "provider": "openai",
        "name": "GPT-6.2 Sol",
        "tier": "主力",
        "lineup_note": "编码与规模化代理主力",
        "strengths": "日常开发、多步代理与技术/非技术写作均衡稳健，低档位单任务成本明显低于旗舰",
        "arena_elo": 1466,
        "arena_variant": "Max",
        "arena_ci": 6,
        "aa_index": 54,
        "tb_41": 60.1,
        "speed_tps": 83,
        "price_in": 2.0,
        "price_out": 10.0,
        "context_tokens": 1050000,
        "openrouter_ids": ["openai/gpt-6.2-sol"],
        "arena_base_regex": r"^gpt[- ]6\.2[- ]sol",
    },
    {
        "id": "gpt-6.1-terra",
        "provider": "openai",
        "name": "GPT-6.1 Terra",
        "tier": "均衡",
        "lineup_note": "视觉推理·电脑操作",
        "strengths": "视觉理解、精准电脑操作与自然写作性价比高，支持关闭思考以压低首字延迟",
        "arena_elo": 1475,
        "arena_variant": "Max",
        "arena_ci": 7,
        "aa_index": 47,
        "tb_41": 56.6,
        "speed_tps": 75,
        "price_in": 1.0,
        "price_out": 5.0,
        "context_tokens": 1050000,
        "openrouter_ids": ["openai/gpt-6.1-terra"],
        "arena_base_regex": r"^gpt[- ]6\.1[- ]terra",
    },
    {
        "id": "gpt-6-luna",
        "provider": "openai",
        "name": "GPT-6 Luna",
        "tier": "轻量",
        "lineup_note": "极低价海量吞吐",
        "strengths": "长文档摘要、批量分类与轻量工具调用，单任务成本极低",
        "arena_elo": None,
        "arena_variant": "",
        "arena_ci": None,
        "aa_index": 24,
        "tb_41": None,
        "speed_tps": 134,
        "price_in": 0.10,
        "price_out": 0.50,
        "context_tokens": 1050000,
        "openrouter_ids": ["openai/gpt-6-luna"],
        "arena_base_regex": r"^gpt[- ]6(?:[- ]0)?[- ]luna",
    },
    # --- Anthropic ---
    {
        "id": "claude-opus-5.6",
        "provider": "anthropic",
        "name": "Claude Opus 5.6",
        "tier": "旗舰",
        "lineup_note": "AA 综合第 1·12/21 最新",
        "strengths": "长周期自主编程、终端任务、办公自动化与多工具协同最强，比 Fable 便宜一半",
        "arena_elo": 1494,
        "arena_variant": "Medium",
        "arena_ci": 12,
        "aa_index": 65,
        "tb_41": 73.7,
        "speed_tps": 124,
        "price_in": 4.0,
        "price_out": 20.0,
        "context_tokens": 1000000,
        "openrouter_ids": ["anthropic/claude-opus-5.6"],
        "arena_base_regex": r"^claude[- ]opus[- ]5\.6",
    },
    {
        "id": "claude-fable-5.2",
        "provider": "anthropic",
        "name": "Claude Fable 5.2",
        "tier": "重型",
        "lineup_note": "超难研究·多代理编排",
        "strengths": "擅长数日级开放式工程难题、调度大量子代理、量化金融、科学证明与 HLE-Diamond 极限推理",
        "arena_elo": 1504,
        "arena_variant": "Max",
        "arena_ci": None,
        "aa_index": 62,
        "tb_41": 62.1,
        "speed_tps": 108,
        "price_in": 8.0,
        "price_out": 40.0,
        "context_tokens": 1000000,
        "openrouter_ids": ["anthropic/claude-fable-5.2"],
        "arena_base_regex": r"^claude[- ]fable[- ]5\.2",
    },
    {
        "id": "claude-sonnet-5.6",
        "provider": "anthropic",
        "name": "Claude Sonnet 5.6",
        "tier": "主力",
        "lineup_note": "日常 IDE 写码与审阅",
        "strengths": "速度与智能黄金平衡，擅长日常开发、文档引用核查与常规工具调用",
        "arena_elo": None,
        "arena_variant": "",
        "arena_ci": None,
        "aa_index": 59,
        "tb_41": 67.9,
        "speed_tps": 161,
        "price_in": 2.0,
        "price_out": 10.0,
        "context_tokens": 1000000,
        "openrouter_ids": ["anthropic/claude-sonnet-5.6"],
        "arena_base_regex": r"^claude[- ]sonnet[- ]5\.6",
    },
    {
        "id": "claude-haiku-5.5",
        "provider": "anthropic",
        "name": "Claude Haiku 5.5",
        "tier": "轻量",
        "lineup_note": "极速路由与子代理",
        "strengths": "分类、提取、日志过滤与浏览器操作性价比极高；提示词超 100K 单价涨至 $0.50/$2.50",
        "arena_elo": 1423,
        "arena_variant": "High",
        "arena_ci": None,
        "aa_index": 34,
        "tb_41": None,
        "speed_tps": 254,
        "price_in": 0.10,
        "price_out": 0.50,
        "context_tokens": 1000000,
        "openrouter_ids": ["anthropic/claude-haiku-5.5"],
        "arena_base_regex": r"^claude[- ]haiku[- ]5\.5",
    },
    # --- Google ---
    {
        "id": "gemini-4-carbon",
        "provider": "google",
        "name": "Gemini 4 Carbon",
        "tier": "旗舰",
        "lineup_note": "深度核验·低幻觉科研",
        "strengths": "擅长跨仓库排错、数学证明、法律检索与安全审计；默认 medium 档幻觉率极低",
        "arena_elo": 1531,
        "arena_variant": "High",
        "arena_ci": None,
        "aa_index": 55,
        "tb_41": 66.7,
        "speed_tps": 76,
        "price_in": 4.0,
        "price_out": 20.0,
        "context_tokens": 1000000,
        "openrouter_ids": ["google/gemini-4-carbon"],
        "arena_base_regex": r"^gemini[- ]4[- ]carbon",
    },
    {
        "id": "gemini-4-neon",
        "provider": "google",
        "name": "Gemini 4 Neon",
        "tier": "进阶",
        "lineup_note": "Google AA 最高分·工程",
        "strengths": "多文件重构、交互式调试及财税法代理表现突出，反幻觉率高但高档位偏慢热",
        "arena_elo": 1519,
        "arena_variant": "xHigh",
        "arena_ci": None,
        "aa_index": 59,
        "tb_41": 65.2,
        "speed_tps": 123,
        "price_in": 3.0,
        "price_out": 15.0,
        "context_tokens": 1000000,
        "openrouter_ids": ["google/gemini-4-neon"],
        "arena_base_regex": r"^gemini[- ]4[- ]neon",
    },
    {
        "id": "gemini-helium",
        "provider": "google",
        "name": "Gemini Helium",
        "tier": "日常",
        "lineup_note": "12/18 最新高效主力",
        "strengths": "带免费 API 层与极简思考档，适合并行子代理、视频/文档管线与高频日常任务",
        "arena_elo": 1496,
        "arena_variant": "xHigh",
        "arena_ci": None,
        "aa_index": 55,
        "tb_41": 61.6,
        "speed_tps": 235,
        "price_in": 1.50,
        "price_out": 7.50,
        "context_tokens": 1048576,
        "openrouter_ids": ["google/gemini-helium"],
        "arena_base_regex": r"^gemini[- ](?:4[- ])?helium",
    },
    {
        "id": "gemini-3.5-flash-lite",
        "provider": "google",
        "name": "Gemini 3.5 Flash-Lite",
        "tier": "极速",
        "lineup_note": "全场最快出字·最低价",
        "strengths": "亚秒级延迟、大规模翻译、摘要与结构化 JSON 提取，适合免费层与高吞吐子任务",
        "arena_elo": 1267,
        "arena_variant": "",
        "arena_ci": 7,
        "aa_index": None,
        "tb_41": None,
        "speed_tps": 326,
        "price_in": 0.30,
        "price_out": 2.50,
        "context_tokens": 1000000,
        "openrouter_ids": ["google/gemini-3.5-flash-lite"],
        "arena_base_regex": r"^gemini[- ]3\.5[- ]flash[- ]lite",
    },
]

# 允许出现在 Arena 模型名后面的档位/日期修饰（防止误匹配到 -mini / -cyber 等其他变体）
ARENA_SUFFIX_PATTERN = re.compile(
    r"^(?:[\s\(\-/_]+(?:max|xhigh|high|medium|low|none|minimal|thinking|standard|default|preview|latest|fast|api|experimental|exp|20\d{6}|\d{4})[\)\s]*)*$"
)


def make_id(seed_text):
    return hashlib.sha1(seed_text.encode("utf-8", errors="ignore")).hexdigest()[:10]


def normalize_url(url):
    u = str(url or "").strip()
    if not u.startswith(("http://", "https://")):
        return ""
    return u.rstrip("/") if len(u) > 8 else u


def clean_html(raw_text, max_len=800):
    """剥离 HTML 标签并压缩空白，保留更完整的正文片段"""
    if not raw_text:
        return ""
    text = html.unescape(str(raw_text))
    text = re.sub(r"<script[^>]*>.*?</script>", " ", text, flags=re.IGNORECASE | re.DOTALL)
    text = re.sub(r"<style[^>]*>.*?</style>", " ", text, flags=re.IGNORECASE | re.DOTALL)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:max_len]


def safe_float(val):
    try:
        num = float(val)
        return num if num == num else None  # 过滤 NaN
    except (TypeError, ValueError):
        return None


def safe_int(val):
    try:
        return int(round(float(val)))
    except (TypeError, ValueError):
        return None


def load_existing_data():
    """读取旧的 news.json，兼容老版本格式"""
    if not os.path.exists(NEWS_FILE):
        return {}
    try:
        with open(NEWS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception as e:
        print(f"[WARN] 读取旧 {NEWS_FILE} 失败，将新建: {e}")
        return {}


def normalize_legacy_item(raw):
    """确保历史条目均包含 id、sources[]、key_points[]"""
    if not isinstance(raw, dict):
        return None
    sources = []
    seen_u = set()

    if isinstance(raw.get("sources"), list):
        for s in raw["sources"]:
            if not isinstance(s, dict):
                continue
            u = normalize_url(s.get("url"))
            n = str(s.get("name") or s.get("source") or "来源").strip()
            if u and u not in seen_u:
                seen_u.add(u)
                sources.append({"name": n, "url": u})

    if not sources:
        u = normalize_url(raw.get("url"))
        n = str(raw.get("source") or "来源").strip()
        if u:
            sources.append({"name": n, "url": u})

    if not sources and not raw.get("title"):
        return None

    item = dict(raw)
    item["id"] = str(raw.get("id") or make_id(sources[0]["url"] if sources else str(raw.get("title", ""))))
    item["sources"] = sources
    if sources:
        item["url"] = sources[0]["url"]
        item["source"] = sources[0]["name"]
    item["key_points"] = [str(p).strip() for p in (raw.get("key_points") or []) if str(p).strip()]
    item["is_new"] = False
    return item


def fetch_api_status():
    """读取官方 API 实时状态"""
    statuses = {"openai": "operational", "anthropic": "operational", "google": "operational"}
    for provider, url in STATUS_ENDPOINTS.items():
        try:
            resp = requests.get(url, headers=HEADERS, timeout=10)
            if resp.status_code == 200:
                indicator = resp.json().get("status", {}).get("indicator", "none")
                statuses[provider] = "operational" if indicator == "none" else "degraded"
        except Exception as e:
            print(f"[WARN] 无法获取 {provider} 状态: {e}")
    return statuses


def fetch_raw_rss():
    """抓取 RSS/Atom 源并提取更完整的正文片段"""
    items = []
    for source_name, url, limit in RSS_FEEDS:
        try:
            resp = requests.get(url, headers=HEADERS, timeout=12)
            feed = feedparser.parse(resp.content)
            for entry in feed.entries[:limit]:
                raw_body = ""
                if entry.get("content") and isinstance(entry.content, list):
                    raw_body = entry.content[0].get("value", "")
                if not raw_body:
                    raw_body = entry.get("summary", "") or entry.get("description", "")

                pub_date = entry.get("published") or entry.get("updated") or ""
                link = normalize_url(entry.get("link", ""))
                title = entry.get("title", "").strip()
                if not link or not title:
                    continue

                items.append({
                    "source": source_name,
                    "title": title,
                    "link": link,
                    "published": str(pub_date)[:25],
                    "snippet": clean_html(raw_body, max_len=800),
                })
        except Exception as e:
            print(f"[WARN] RSS 抓取失败 ({source_name}): {e}")
    return items


def fetch_hacker_news():
    """通过 Algolia 官方 API 抓取 Hacker News 高热度讨论"""
    items = []
    for source_name, keyword in HN_QUERIES:
        try:
            resp = requests.get(
                "https://hn.algolia.com/api/v1/search_by_date",
                params={
                    "query": keyword,
                    "tags": "story",
                    "numericFilters": "points>30",
                    "hitsPerPage": 4,
                },
                headers=HEADERS,
                timeout=10,
            )
            if resp.status_code != 200:
                continue
            hits = resp.json().get("hits", [])
            for h in hits:
                title = (h.get("title") or "").strip()
                if not title:
                    continue
                hn_discuss_url = normalize_url(f"https://news.ycombinator.com/item?id={h.get('objectID')}")
                story_url = normalize_url(h.get("url") or "") or hn_discuss_url
                points = h.get("points", 0)
                comments = h.get("num_comments", 0)
                story_text = clean_html(h.get("story_text", ""), max_len=500)
                snippet = f"Hacker News 社区热议（{points} 赞 / {comments} 评论）。讨论页：{hn_discuss_url}。"
                if story_text:
                    snippet += f" 原帖内容：{story_text}"

                items.append({
                    "source": source_name,
                    "title": title,
                    "link": story_url,
                    "hn_url": hn_discuss_url,
                    "published": (h.get("created_at") or "")[:10],
                    "snippet": snippet,
                })
        except Exception as e:
            print(f"[WARN] Hacker News 抓取失败 ({keyword}): {e}")
    return items


# ===== 24 小时公开榜单同步（Arena 每日 JSON + OpenRouter 公开 API） =====

def should_refresh_leaderboard(old_data, force=False):
    if force:
        return True
    last_iso = old_data.get("leaderboard_updated_at")
    if not last_iso or not isinstance(old_data.get("leaderboard"), list) or not old_data.get("leaderboard"):
        return True
    try:
        last_dt = datetime.fromisoformat(str(last_iso).replace("Z", "+00:00"))
        if last_dt.tzinfo is None:
            last_dt = last_dt.replace(tzinfo=timezone.utc)
        elapsed = datetime.now(timezone.utc) - last_dt
        return elapsed >= timedelta(hours=LEADERBOARD_TTL_HOURS)
    except Exception:
        return True


def fetch_arena_daily_json():
    """从 oolong-tea-2026/arena-ai-leaderboards 每日 JSON 拉取 Text Arena 盲测 Elo"""
    data = None
    snapshot_date = ""

    # 主通道：GitHub Raw (data/latest.json -> data/{snapshot}/text.json)
    try:
        latest_resp = requests.get(f"{ARENA_RAW_BASE}/latest.json", headers=HEADERS, timeout=12)
        if latest_resp.status_code == 200:
            latest = latest_resp.json()
            raw_ref = str(latest.get("path") or latest.get("date") or "").strip().strip("/")
            if raw_ref.startswith("data/"):
                raw_ref = raw_ref[len("data/"):]
            if raw_ref.endswith("/text.json"):
                text_url = f"{ARENA_RAW_BASE}/{raw_ref}"
                snapshot_date = raw_ref.split("/")[0]
            elif raw_ref:
                text_url = f"{ARENA_RAW_BASE}/{raw_ref}/text.json"
                snapshot_date = raw_ref
            else:
                text_url = ""

            if text_url:
                text_resp = requests.get(text_url, headers=HEADERS, timeout=15)
                if text_resp.status_code == 200:
                    data = text_resp.json()
    except Exception as e:
        print(f"[WARN] Arena Raw JSON 拉取失败，尝试备用接口: {e}")

    # 备用通道：api.wulong.dev 免鉴权 REST API
    if not data:
        try:
            resp = requests.get(ARENA_API_FALLBACK, headers=HEADERS, timeout=15)
            if resp.status_code == 200:
                data = resp.json()
        except Exception as e:
            print(f"[WARN] Arena 备用 API 拉取失败，沿用基线/历史值: {e}")
            return None, ""

    models = data.get("models") if isinstance(data, dict) else None
    if not isinstance(models, list):
        return None, ""

    meta = data.get("meta") if isinstance(data.get("meta"), dict) else {}
    fetched_at = str(meta.get("fetched_at") or snapshot_date or "")[:10]
    return models, fetched_at


def extract_arena_variant_label(raw_model_name, base_regex):
    """严格匹配 Arena 模型名并提取档位后缀（Max/xHigh/High/Medium/Low）"""
    cleaned = str(raw_model_name or "").strip().lower().replace("_", "-")
    if "/" in cleaned:
        cleaned = cleaned.split("/", 1)[1]
    cleaned = re.sub(r"\s+", " ", cleaned)

    m = re.match(base_regex, cleaned)
    if not m:
        return False, ""

    remainder = cleaned[m.end():].strip()
    if not ARENA_SUFFIX_PATTERN.match(remainder):
        return False, ""

    variant_map = [
        ("xhigh", "xHigh"),
        ("max", "Max"),
        ("high", "High"),
        ("medium", "Medium"),
        ("low", "Low"),
        ("thinking", "Thinking"),
    ]
    for token, label in variant_map:
        if token in remainder:
            return True, label
    return True, ""


def fetch_openrouter_models():
    """从 OpenRouter 公开 API 拉取价格与上下文长度（无需 API Key）"""
    try:
        resp = requests.get(OPENROUTER_MODELS_URL, headers=HEADERS, timeout=18)
        if resp.status_code != 200:
            print(f"[WARN] OpenRouter API 返回 HTTP {resp.status_code}")
            return None
        payload = resp.json().get("data", [])
        if not isinstance(payload, list):
            return None
        index = {}
        for m in payload:
            mid = str(m.get("id") or "").strip()
            if mid:
                index[mid] = m
        return index
    except Exception as e:
        print(f"[WARN] OpenRouter API 拉取失败，沿用基线/历史值: {e}")
        return None


def build_leaderboard(old_data, force_refresh=False):
    """组合基线档案与可选的 24h 公开数据同步"""
    old_board = {}
    for row in old_data.get("leaderboard", []) if isinstance(old_data.get("leaderboard"), list) else []:
        if isinstance(row, dict) and row.get("id"):
            old_board[row["id"]] = row

    old_sources = old_data.get("leaderboard_sources") if isinstance(old_data.get("leaderboard_sources"), dict) else {}
    do_sync = should_refresh_leaderboard(old_data, force=force_refresh)

    arena_models = None
    arena_date = old_sources.get("arena_date", "")
    openrouter_map = None
    openrouter_date = old_sources.get("openrouter_date", "")

    if do_sync:
        print("🏆 距上次榜单同步已满 24 小时（或首次同步），开始拉取公开数据源...")
        arena_models, new_arena_date = fetch_arena_daily_json()
        if arena_models:
            arena_date = new_arena_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
            print(f"   ✓ Arena 每日 JSON 拉取成功（{len(arena_models)} 条记录，日期 {arena_date}）")
        openrouter_map = fetch_openrouter_models()
        if openrouter_map:
            openrouter_date = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d")
            print(f"   ✓ OpenRouter 公开 API 拉取成功（{len(openrouter_map)} 个模型）")
    else:
        print("🏆 榜单距上次同步未满 24 小时，沿用缓存结果。")

    board = []
    arena_matched_count = 0
    or_matched_count = 0

    for spec in MODEL_CATALOG:
        mid = spec["id"]
        prev = old_board.get(mid, {})

        # 1) 继承上一次同步过的动态字段（若无则用核实基线）
        arena_elo = prev.get("arena_elo", spec["arena_elo"])
        arena_variant = prev.get("arena_variant", spec["arena_variant"])
        arena_ci = prev.get("arena_ci", spec["arena_ci"])
        price_in = prev.get("price_in", spec["price_in"])
        price_out = prev.get("price_out", spec["price_out"])
        context_tokens = prev.get("context_tokens", spec["context_tokens"])

        # 2) 用本轮拉到的 Arena 每日 JSON 局部覆盖（取同一模型最高分档位）
        if arena_models:
            best = None
            for row in arena_models:
                matched, variant_label = extract_arena_variant_label(row.get("model"), spec["arena_base_regex"])
                if not matched:
                    continue
                score = safe_int(row.get("score"))
                if score is None or score <= 0:
                    continue
                if best is None or score > best[0]:
                    best = (score, variant_label, safe_int(row.get("ci")))
            if best:
                arena_elo, arena_variant, arena_ci = best
                arena_matched_count += 1

        # 3) 用本轮拉到的 OpenRouter API 局部覆盖价格与上下文
        if openrouter_map:
            for or_id in spec.get("openrouter_ids", []):
                or_item = openrouter_map.get(or_id)
                if not or_item:
                    continue
                pricing = or_item.get("pricing") or {}
                p_in = safe_float(pricing.get("prompt"))
                p_out = safe_float(pricing.get("completion"))
                if p_in is not None and p_out is not None and p_in >= 0 and p_out >= 0:
                    price_in = round(p_in * 1_000_000, 3)
                    price_out = round(p_out * 1_000_000, 3)
                ctx = safe_int(or_item.get("context_length"))
                if ctx is not None and ctx > 0:
                    context_tokens = ctx
                or_matched_count += 1
                break

        board.append({
            "id": mid,
            "provider": spec["provider"],
            "name": spec["name"],
            "tier": spec["tier"],
            "lineup_note": spec["lineup_note"],
            "strengths": spec["strengths"],
            "arena_elo": arena_elo,
            "arena_variant": arena_variant,
            "arena_ci": arena_ci,
            "aa_index": spec["aa_index"],
            "tb_41": spec["tb_41"],
            "speed_tps": spec["speed_tps"],
            "price_in": price_in,
            "price_out": price_out,
            "context_tokens": context_tokens,
        })

    if do_sync:
        print(f"   ✓ 模型榜匹配完成：Arena {arena_matched_count}/{len(MODEL_CATALOG)}，OpenRouter {or_matched_count}/{len(MODEL_CATALOG)}")
        # 只要至少有一个源成功，或者之前从无记录，就推进同步时间戳（避免单次全断死循环）
        tz_utc8 = timezone(timedelta(hours=8))
        if arena_models or openrouter_map or not old_data.get("leaderboard_updated_at"):
            lb_updated_at = datetime.now(timezone.utc).isoformat()
            lb_updated_display = datetime.now(tz_utc8).strftime("%Y-%m-%d %H:%M UTC+8")
        else:
            lb_updated_at = old_data.get("leaderboard_updated_at")
            lb_updated_display = old_sources.get("updated_display", "")
    else:
        lb_updated_at = old_data.get("leaderboard_updated_at")
        lb_updated_display = old_sources.get("updated_display", "")

    lb_sources = {
        "updated_display": lb_updated_display,
        "arena_date": arena_date,
        "openrouter_date": openrouter_date,
    }
    return board, lb_updated_at, lb_sources


def build_providers(api_statuses, deg_levels, leaderboard):
    """由单一模型目录生成三厂状态与「旗舰 -> 轻量」有序梯队"""
    by_provider = {"openai": [], "anthropic": [], "google": []}
    for row in leaderboard:
        p = row["provider"]
        if p in by_provider:
            by_provider[p].append({
                "name": row["name"],
                "tier": row["tier"],
                "note": row["lineup_note"],
                "price_in": row["price_in"],
                "price_out": row["price_out"],
            })

    providers = {}
    for p in ("openai", "anthropic", "google"):
        deg = str(deg_levels.get(p, "low")).lower()
        if deg not in ("low", "medium", "high"):
            deg = "low"
        lineup = by_provider[p]
        providers[p] = {
            "latest_model": lineup[0]["name"] if lineup else "",
            "model_lineup": lineup,
            "api_status": api_statuses.get(p, "operational"),
            "degradation_level": deg,
        }
    return providers


# ===== 新闻分析、同事件聚簇与 URL 硬校验 =====

def build_valid_url_map(raw_items):
    """建立本轮真实抓取 URL 白名单（彻底杜绝模型编造链接）"""
    url_map = {}
    for it in raw_items:
        src = it.get("source", "来源")
        link = normalize_url(it.get("link", ""))
        if link:
            url_map[link] = src
        hn_url = normalize_url(it.get("hn_url", ""))
        if hn_url:
            url_map[hn_url] = src
    return url_map


def filter_valid_sources(raw_sources, valid_url_map):
    cleaned = []
    seen = set()
    if not isinstance(raw_sources, list):
        return cleaned
    for s in raw_sources:
        if not isinstance(s, dict):
            continue
        u = normalize_url(s.get("url"))
        if not u or u not in valid_url_map or u in seen:
            continue
        seen.add(u)
        name = str(s.get("name") or valid_url_map[u]).strip()
        cleaned.append({"name": name, "url": u})
    return cleaned


def analyze_with_gemini(raw_items, existing_brief, api_statuses):
    """单次调用 Gemini：聚簇同事件、跨轮关联旧事件、提炼答案先行速览与中文重点译文"""
    client = genai.Client()

    prompt = f"""
你是一个专门追踪 AI 御三家（OpenAI、Anthropic/Claude、Google/Gemini）的情报编辑。
请阅读下面的「近期已收录事件简表」与「本轮原始资讯」，完成筛选、**同事件聚簇（多来源报同一件事合并成一条）**、答案先行一句话速览与关键片段中文翻译。

输出严格符合以下 JSON 结构（所有标题、速览和重点片段请用自然流畅的中文，不要输出评分、热度或推荐理由）：
{{
  "degradation_levels": {{
    "openai": "low|medium|high",
    "anthropic": "low|medium|high",
    "google": "low|medium|high"
  }},
  "tabs": {{
    "models": [
      {{
        "merge_into_id": "若与已有事件简表中的某条是同一事件，填它的 id；否则留空字符串",
        "provider": "openai|anthropic|google",
        "title": "中文标题",
        "ai_summary": "答案先行的一句话速览（40字内，直接给核心结论）",
        "key_points": ["从原文摘取并翻译的关键细节/参数/结论1（30-75字）", "关键细节2"],
        "sources": [
          {{"name": "来源名", "url": "必须逐字复制本轮原始资讯里的真实 link 或讨论页链接"}}
        ],
        "date": "日期",
        "tag": "新模型|更新|实测|传闻"
      }}
    ],
    "company": [
      {{
        "merge_into_id": "",
        "provider": "openai|anthropic|google",
        "title": "中文标题",
        "ai_summary": "答案先行的一句话速览（40字内）",
        "key_points": ["原文关键背景或发言翻译1", "原文影响或进展翻译2"],
        "sources": [{{"name": "来源名", "url": "真实链接"}}],
        "date": "日期",
        "tag": "高管|政策|争议|社区热议"
      }}
    ],
    "degradation": [
      {{
        "merge_into_id": "",
        "provider": "openai|anthropic|google",
        "title": "中文标题",
        "ai_summary": "一句话吐槽或波动速览",
        "key_points": ["具体翻车/限流/降智表现细节1", "社区反馈或官方回应细节2"],
        "sources": [{{"name": "来源名", "url": "真实链接"}}],
        "date": "日期",
        "severity": "low|medium|high"
      }}
    ],
    "deals": [
      {{
        "merge_into_id": "",
        "provider": "openai|anthropic|google",
        "title": "中文标题",
        "ai_summary": "一句话说明怎么薅羊毛或降价幅度",
        "key_points": ["适用人群/优惠条件/截止时间翻译1", "补充细节2"],
        "sources": [{{"name": "来源名", "url": "真实链接"}}],
        "date": "日期",
        "tag": "降价|免费额度|优惠"
      }}
    ]
  }}
}}

严格要求：
1. **同事件聚簇**：如果本轮多个来源（例如官方博客 + TechCrunch + Hacker News）报道的是同一件事，请务必合并成 **1 条**，并在 `sources` 数组里列出全部来源对象；如果某条就是「近期已收录事件简表」里某件事的同题或后续报道，填上对应的 `merge_into_id`。
2. **禁止编造**：`sources[].url` 必须逐字来自下方「本轮原始资讯」里的 `link` 或 `hn_url`；严禁把原文没提到的公司塞进标题。
3. **数量克制**：每个板块最多输出最值得看的 6 条事件，宁缺毋滥；`key_points` 尽量给 2～3 条有信息量的中文翻译片段，原文信息少则客观写 1～2 条。
4. `degradation_levels` 根据本轮社区反馈与官方状态（{json.dumps(api_statuses)}）综合判断。

近期已收录事件简表（用于跨轮去重与聚簇）：
{json.dumps(existing_brief, ensure_ascii=False)}

本轮原始资讯：
{json.dumps(raw_items, ensure_ascii=False)}
"""

    last_err = None
    for model_name in MODEL_CANDIDATES:
        for attempt in range(2):
            try:
                print(f"🤖 尝试调用 {model_name} (第 {attempt + 1} 次)...")
                response = client.models.generate_content(
                    model=model_name,
                    contents=prompt,
                    config=types.GenerateContentConfig(
                        response_mime_type="application/json",
                        temperature=0.2,
                    ),
                )
                return json.loads(response.text)
            except errors.ServerError as e:
                last_err = e
                print(f"[WARN] {model_name} 暂时拥堵 (5xx)，5 秒后重试...")
                time.sleep(5)
            except errors.APIError as e:
                code = getattr(e, "code", None)
                if code in (429, 500, 502, 503, 504):
                    last_err = e
                    print(f"[WARN] {model_name} 返回 {code}，5 秒后重试/切换...")
                    time.sleep(5)
                else:
                    raise
            except json.JSONDecodeError as e:
                last_err = e
                print(f"[WARN] {model_name} 返回非标准 JSON，切换重试...")
                time.sleep(2)

    raise last_err


def merge_clustered_tab(new_events, old_events, valid_url_map, max_items=MAX_ITEMS_PER_TAB):
    """合并聚簇事件：硬校验 URL、跨轮归并旧事件、仅本轮首次出现的事件标 is_new=True"""
    old_by_id = {}
    old_by_url = {}
    normalized_old = []

    for raw in old_events or []:
        item = normalize_legacy_item(raw)
        if not item:
            continue
        item["is_new"] = False
        normalized_old.append(item)
        old_by_id[item["id"]] = item
        for s in item["sources"]:
            old_by_url[s["url"]] = item

    fresh_items = []
    seen_new_urls = set()

    for raw in new_events or []:
        if not isinstance(raw, dict):
            continue
        # 支持 Gemini 返回单条 url/source 或 sources[]
        cand_sources = raw.get("sources")
        if not isinstance(cand_sources, list) or not cand_sources:
            cand_sources = [{"name": raw.get("source", ""), "url": raw.get("url", "")}]

        valid_sources = filter_valid_sources(cand_sources, valid_url_map)
        if not valid_sources:
            # 没有任何可验证的真实链接，直接丢弃防止幻觉
            continue

        # 判断是否归并进旧事件（显式 merge_into_id 或命中任意旧 URL）
        target = None
        merge_id = str(raw.get("merge_into_id") or "").strip()
        if merge_id and merge_id in old_by_id:
            target = old_by_id[merge_id]
        else:
            for s in valid_sources:
                if s["url"] in old_by_url:
                    target = old_by_url[s["url"]]
                    break

        new_points = [str(p).strip() for p in (raw.get("key_points") or []) if str(p).strip()]

        if target is not None:
            existing_urls = {s["url"] for s in target["sources"]}
            for s in valid_sources:
                if s["url"] not in existing_urls:
                    target["sources"].append(s)
                    existing_urls.add(s["url"])
                    old_by_url[s["url"]] = target
            existing_pts = set(target.get("key_points", []))
            for pt in new_points:
                if pt not in existing_pts and len(target["key_points"]) < 5:
                    target["key_points"].append(pt)
                    existing_pts.add(pt)
            continue

        # 避免同轮两条新事件仍包含重复链接
        if any(s["url"] in seen_new_urls for s in valid_sources):
            continue
        for s in valid_sources:
            seen_new_urls.add(s["url"])

        provider = str(raw.get("provider") or "openai").lower()
        if provider not in ("openai", "anthropic", "google"):
            provider = "openai"

        item = {
            "id": make_id(valid_sources[0]["url"]),
            "provider": provider,
            "title": str(raw.get("title") or "无标题").strip(),
            "ai_summary": str(raw.get("ai_summary") or "").strip(),
            "key_points": new_points[:4],
            "sources": valid_sources,
            "source": valid_sources[0]["name"],
            "url": valid_sources[0]["url"],
            "date": str(raw.get("date") or "").strip(),
            "is_new": True,
        }
        if raw.get("tag"):
            item["tag"] = str(raw["tag"]).strip()
        if raw.get("severity"):
            sev = str(raw["severity"]).lower()
            item["severity"] = sev if sev in ("low", "medium", "high") else "low"

        fresh_items.append(item)

    merged = (fresh_items + normalized_old)[:max_items]
    return merged


def main():
    force_lb = "--force-leaderboard" in sys.argv
    print("🚀 开始抓取御三家情报与同步榜单...")

    old_data = load_existing_data()
    old_tabs = old_data.get("tabs", {}) if isinstance(old_data.get("tabs"), dict) else {}

    # 1) 同步 24h 模型榜（独立容错，不阻塞新闻更新）
    leaderboard, lb_updated_at, lb_sources = build_leaderboard(old_data, force_refresh=force_lb)

    # 2) 抓取 API 状态与各情报源
    api_statuses = fetch_api_status()
    rss_items = fetch_raw_rss()
    hn_items = fetch_hacker_news()
    raw_items = rss_items + hn_items
    print(f"📦 共抓到 {len(rss_items)} 条 RSS/Atom + {len(hn_items)} 条 Hacker News")

    if not raw_items:
        print("[WARN] 本轮未抓到任何原始资讯，保留历史新闻仅更新榜单与时间戳。")
        deg_levels = {
            p: (old_data.get("providers", {}).get(p, {}) or {}).get("degradation_level", "low")
            for p in ("openai", "anthropic", "google")
        }
        merged_tabs = {
            key: [x for x in (normalize_legacy_item(i) for i in old_tabs.get(key, [])) if x][:MAX_ITEMS_PER_TAB]
            for key in ("models", "company", "degradation", "deals")
        }
    else:
        valid_url_map = build_valid_url_map(raw_items)
        existing_brief = []
        for tab_key in ("models", "company", "degradation", "deals"):
            for raw in old_tabs.get(tab_key, [])[:10]:
                norm = normalize_legacy_item(raw)
                if norm:
                    existing_brief.append({
                        "id": norm["id"],
                        "tab": tab_key,
                        "provider": norm.get("provider", ""),
                        "title": norm.get("title", ""),
                    })

        print("🧠 正在呼叫 Gemini 聚簇事件、总结与翻译关键片段...")
        new_result = analyze_with_gemini(raw_items, existing_brief, api_statuses)
        new_tabs = new_result.get("tabs", {}) if isinstance(new_result, dict) else {}
        deg_levels = new_result.get("degradation_levels", {}) if isinstance(new_result, dict) else {}

        merged_tabs = {
            key: merge_clustered_tab(new_tabs.get(key, []), old_tabs.get(key, []), valid_url_map, MAX_ITEMS_PER_TAB)
            for key in ("models", "company", "degradation", "deals")
        }

    tz_utc8 = timezone(timedelta(hours=8))
    final_result = {
        "providers": build_providers(api_statuses, deg_levels, leaderboard),
        "tabs": merged_tabs,
        "leaderboard": leaderboard,
        "leaderboard_updated_at": lb_updated_at,
        "leaderboard_sources": lb_sources,
        "updated_at": datetime.now(tz_utc8).strftime("%Y-%m-%d %H:%M UTC+8"),
    }

    with open(NEWS_FILE, "w", encoding="utf-8") as f:
        json.dump(final_result, f, ensure_ascii=False, indent=2)

    counts = {k: len(v) for k, v in merged_tabs.items()}
    new_counts = {k: sum(1 for x in v if x.get("is_new")) for k, v in merged_tabs.items()}
    print(f"✅ {NEWS_FILE} 更新完成！各板块条数: {counts} | 本轮新增: {new_counts}")


if __name__ == "__main__":
    main()
