import hashlib
import html
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
from html.parser import HTMLParser
from urllib.parse import urlparse

import feedparser
import requests
from google import genai
from google.genai import errors, types

# ===== 基础配置区 =====
MAX_ITEMS_PER_TAB = 25          # 每个情报板块最多滚动保留条数
NEWS_FILE = "news.json"
ARTICLE_TIMEOUT = 7             # 单篇正文抓取超时（秒）
MAX_ARTICLE_BYTES = 400_000     # 单页最多读取 400KB，防止异常大文件拖慢任务
MAX_ARTICLE_CHARS = 3200        # 传给 Gemini 的单篇正文上限（字符）
MAX_FETCH_WORKERS = 6           # 并发抓取线程数
MAX_NEW_PAGES_TO_FETCH = 28     # 单轮最多并发抓多少篇新文章正文

# 按优先级排队：主模型堵车 (503) / 限流 / 异常 JSON 就自动切下一个
MODEL_CANDIDATES = [
    "gemini-3.8-flash",
    "gemini-3.5-flash-lite",
    "gemini-4-hydrogen",
]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (compatible; AI-Big-Three-Radar/3.0; "
        "Personal Dashboard)"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9,zh-CN;q=0.8",
}

# 跳过跳转页、登录墙或非正文域名
SKIP_FETCH_DOMAINS = (
    "news.google.com",
    "x.com",
    "twitter.com",
    "youtube.com",
    "youtu.be",
    "reddit.com",
    "news.ycombinator.com",
    "facebook.com",
    "instagram.com",
    "t.co",
)
SKIP_EXTENSIONS = (
    ".pdf", ".zip", ".tar", ".gz", ".png", ".jpg", ".jpeg", ".gif",
    ".webp", ".svg", ".mp4", ".mov", ".mp3", ".wav", ".csv", ".json",
)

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

# 手动维护：12 个核心模型档案卡（按每家「旗舰 -> 轻量」顺序排列，核实基线 2026-12 底）
# 以后有新模型或数据变化，直接改这里即可
LEADERBOARD_BASELINE_DATE = "2026-12 底"

MODEL_CATALOG = [
    # --- OpenAI ---
    {
        "id": "gpt-6.3-astra",
        "provider": "openai",
        "name": "GPT-6.3 Astra",
        "tier": "旗舰",
        "lineup_note": "全模态旗舰·24h 长推理",
        "strengths": "原生音视频理解与检查、超长周期推理，WebDev 与科研终端表现顶尖；提示词超 272K 价格翻倍",
        "aa_index": 61,
        "tb_41": 66.2,
        "arena_elo": 1551,
        "arena_variant": "Max",
        "arena_ci": None,
        "speed_tps": 55,
        "price_in": 8.0,
        "price_out": 40.0,
        "context_tokens": 1050000,
    },
    {
        "id": "gpt-6.2-sol",
        "provider": "openai",
        "name": "GPT-6.2 Sol",
        "tier": "主力",
        "lineup_note": "编码与规模化代理主力",
        "strengths": "日常开发、多步代理与技术/非技术写作均衡稳健，低档位单任务成本明显低于旗舰",
        "aa_index": 54,
        "tb_41": 60.1,
        "arena_elo": 1466,
        "arena_variant": "Max",
        "arena_ci": 6,
        "speed_tps": 83,
        "price_in": 2.0,
        "price_out": 10.0,
        "context_tokens": 1050000,
    },
    {
        "id": "gpt-6.1-terra",
        "provider": "openai",
        "name": "GPT-6.1 Terra",
        "tier": "均衡",
        "lineup_note": "视觉推理·电脑操作",
        "strengths": "视觉理解、精准电脑操作与自然写作性价比高，支持关闭思考以压低首字延迟",
        "aa_index": 47,
        "tb_41": 56.6,
        "arena_elo": 1475,
        "arena_variant": "Max",
        "arena_ci": 7,
        "speed_tps": 75,
        "price_in": 1.0,
        "price_out": 5.0,
        "context_tokens": 1050000,
    },
    {
        "id": "gpt-6-luna",
        "provider": "openai",
        "name": "GPT-6 Luna",
        "tier": "轻量",
        "lineup_note": "极低价海量吞吐",
        "strengths": "长文档摘要、批量分类与轻量工具调用，单任务成本极低",
        "aa_index": 24,
        "tb_41": None,
        "arena_elo": None,
        "arena_variant": "",
        "arena_ci": None,
        "speed_tps": 134,
        "price_in": 0.10,
        "price_out": 0.50,
        "context_tokens": 1050000,
    },
    # --- Anthropic ---
    {
        "id": "claude-opus-5.6",
        "provider": "anthropic",
        "name": "Claude Opus 5.6",
        "tier": "旗舰",
        "lineup_note": "AA 综合第 1·12/21 最新",
        "strengths": "长周期自主编程、终端任务、办公自动化与多工具协同最强，比 Fable 便宜一半",
        "aa_index": 65,
        "tb_41": 73.7,
        "arena_elo": 1494,
        "arena_variant": "Medium",
        "arena_ci": 12,
        "speed_tps": 124,
        "price_in": 4.0,
        "price_out": 20.0,
        "context_tokens": 1000000,
    },
    {
        "id": "claude-fable-5.2",
        "provider": "anthropic",
        "name": "Claude Fable 5.2",
        "tier": "重型",
        "lineup_note": "超难研究·多代理编排",
        "strengths": "擅长数日级开放式工程难题、调度大量子代理、量化金融、科学证明与 HLE-Diamond 极限推理",
        "aa_index": 62,
        "tb_41": 62.1,
        "arena_elo": 1504,
        "arena_variant": "Max",
        "arena_ci": None,
        "speed_tps": 108,
        "price_in": 8.0,
        "price_out": 40.0,
        "context_tokens": 1000000,
    },
    {
        "id": "claude-sonnet-5.6",
        "provider": "anthropic",
        "name": "Claude Sonnet 5.6",
        "tier": "主力",
        "lineup_note": "日常 IDE 写码与审阅",
        "strengths": "速度与智能黄金平衡，擅长日常开发、文档引用核查与常规工具调用",
        "aa_index": 59,
        "tb_41": 67.9,
        "arena_elo": None,
        "arena_variant": "",
        "arena_ci": None,
        "speed_tps": 161,
        "price_in": 2.0,
        "price_out": 10.0,
        "context_tokens": 1000000,
    },
    {
        "id": "claude-haiku-5.5",
        "provider": "anthropic",
        "name": "Claude Haiku 5.5",
        "tier": "轻量",
        "lineup_note": "极速路由与子代理",
        "strengths": "分类、提取、日志过滤与浏览器操作性价比极高；提示词超 100K 单价涨至 $0.50/$2.50",
        "aa_index": 34,
        "tb_41": None,
        "arena_elo": 1423,
        "arena_variant": "High",
        "arena_ci": None,
        "speed_tps": 254,
        "price_in": 0.10,
        "price_out": 0.50,
        "context_tokens": 1000000,
    },
    # --- Google ---
    {
        "id": "gemini-4-carbon",
        "provider": "google",
        "name": "Gemini 4 Carbon",
        "tier": "旗舰",
        "lineup_note": "深度核验·低幻觉科研",
        "strengths": "擅长跨仓库排错、数学证明、法律检索与安全审计；默认 medium 档幻觉率极低",
        "aa_index": 55,
        "tb_41": 66.7,
        "arena_elo": 1531,
        "arena_variant": "High",
        "arena_ci": None,
        "speed_tps": 76,
        "price_in": 4.0,
        "price_out": 20.0,
        "context_tokens": 1000000,
    },
    {
        "id": "gemini-4-neon",
        "provider": "google",
        "name": "Gemini 4 Neon",
        "tier": "进阶",
        "lineup_note": "Google AA 最高分·工程",
        "strengths": "多文件重构、交互式调试及财税法代理表现突出，反幻觉率高但高档位偏慢热",
        "aa_index": 59,
        "tb_41": 65.2,
        "arena_elo": 1519,
        "arena_variant": "xHigh",
        "arena_ci": None,
        "speed_tps": 123,
        "price_in": 3.0,
        "price_out": 15.0,
        "context_tokens": 1000000,
    },
    {
        "id": "gemini-helium",
        "provider": "google",
        "name": "Gemini Helium",
        "tier": "日常",
        "lineup_note": "12/18 最新高效主力",
        "strengths": "带免费 API 层与极简思考档，适合并行子代理、视频/文档管线与高频日常任务",
        "aa_index": 55,
        "tb_41": 61.6,
        "arena_elo": 1496,
        "arena_variant": "xHigh",
        "arena_ci": None,
        "speed_tps": 235,
        "price_in": 1.50,
        "price_out": 7.50,
        "context_tokens": 1048576,
    },
    {
        "id": "gemini-3.5-flash-lite",
        "provider": "google",
        "name": "Gemini 3.5 Flash-Lite",
        "tier": "极速",
        "lineup_note": "全场最快出字·最低价",
        "strengths": "亚秒级延迟、大规模翻译、摘要与结构化 JSON 提取，适合免费层与高吞吐子任务",
        "aa_index": None,
        "tb_41": None,
        "arena_elo": 1267,
        "arena_variant": "",
        "arena_ci": 7,
        "speed_tps": 326,
        "price_in": 0.30,
        "price_out": 2.50,
        "context_tokens": 1000000,
    },
]


# ===== 正文抽取（纯标准库，零额外依赖） =====

class ArticleExtractor(HTMLParser):
    """提取网页主体段落：优先 <article>/<main>，过滤导航/脚本/页脚"""

    IGNORE_TAGS = {
        "script", "style", "nav", "header", "footer", "aside",
        "noscript", "svg", "form", "button", "iframe", "select", "textarea",
    }
    MAIN_TAGS = {"article", "main"}
    BLOCK_TAGS = {
        "p", "h1", "h2", "h3", "h4", "li", "blockquote",
        "div", "section", "br", "tr", "pre",
    }

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.ignore_depth = 0
        self.main_depth = 0
        self._buf = []
        self.main_blocks = []
        self.fallback_blocks = []

    def _flush(self):
        if not self._buf:
            return
        text = re.sub(r"\s+", " ", "".join(self._buf)).strip()
        self._buf = []
        # 过滤过短的按钮/菜单残片
        has_cjk = bool(re.search(r"[\u4e00-\u9fff]", text))
        min_len = 12 if has_cjk else 28
        if len(text) < min_len:
            return
        if self.main_depth > 0:
            self.main_blocks.append(text)
        else:
            self.fallback_blocks.append(text)

    def handle_starttag(self, tag, attrs):
        t = tag.lower()
        if t in self.IGNORE_TAGS:
            self._flush()
            self.ignore_depth += 1
            return
        if t in self.MAIN_TAGS:
            self._flush()
            self.main_depth += 1
            return
        if t in self.BLOCK_TAGS:
            self._flush()

    def handle_endtag(self, tag):
        t = tag.lower()
        if t in self.IGNORE_TAGS:
            self.ignore_depth = max(0, self.ignore_depth - 1)
            return
        if t in self.MAIN_TAGS:
            self._flush()
            self.main_depth = max(0, self.main_depth - 1)
            return
        if t in self.BLOCK_TAGS:
            self._flush()

    def handle_data(self, data):
        if self.ignore_depth == 0:
            self._buf.append(data)

    def get_text(self, max_chars=MAX_ARTICLE_CHARS):
        self._flush()
        main_joined = "\n".join(self.main_blocks)
        if len(main_joined) >= 240:
            chosen = main_joined
        else:
            chosen = "\n".join(self.main_blocks + self.fallback_blocks)
        return chosen[:max_chars].strip()


def make_id(seed_text):
    return hashlib.sha1(seed_text.encode("utf-8", errors="ignore")).hexdigest()[:10]


def normalize_url(url):
    u = str(url or "").strip()
    if not u.startswith(("http://", "https://")):
        return ""
    return u.rstrip("/") if len(u) > 8 else u


def clean_html(raw_text, max_len=1000):
    """剥离 HTML 标签并压缩空白，用于清洗 RSS/HN 摘要"""
    if not raw_text:
        return ""
    text = html.unescape(str(raw_text))
    text = re.sub(r"<script[^>]*>.*?</script>", " ", text, flags=re.IGNORECASE | re.DOTALL)
    text = re.sub(r"<style[^>]*>.*?</style>", " ", text, flags=re.IGNORECASE | re.DOTALL)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:max_len]


def is_fetchable_article_url(url):
    if not url:
        return False
    parsed = urlparse(url)
    host = (parsed.netloc or "").lower()
    path = (parsed.path or "").lower()
    if any(host == d or host.endswith("." + d) for d in SKIP_FETCH_DOMAINS):
        return False
    if any(path.endswith(ext) for ext in SKIP_EXTENSIONS):
        return False
    return True


def fetch_article_text(url):
    """尝试抓取单个网页正文，失败静默返回空串（由调用方回退 RSS 摘要）"""
    if not is_fetchable_article_url(url):
        return ""
    try:
        with requests.get(url, headers=HEADERS, timeout=ARTICLE_TIMEOUT, stream=True, allow_redirects=True) as resp:
            if resp.status_code != 200:
                return ""
            ctype = (resp.headers.get("Content-Type") or "").lower()
            if "html" not in ctype:
                return ""

            raw_chunks = []
            read_len = 0
            for chunk in resp.iter_content(chunk_size=16384):
                if not chunk:
                    break
                raw_chunks.append(chunk)
                read_len += len(chunk)
                if read_len >= MAX_ARTICLE_BYTES:
                    break
            raw_bytes = b"".join(raw_chunks)

            # 尽量正确解码 UTF-8 / 站点编码，避免中文乱码
            enc = resp.encoding or "utf-8"
            if enc.lower() in ("iso-8859-1", "latin-1"):
                enc = "utf-8"
            page_html = raw_bytes.decode(enc, errors="replace")

        parser = ArticleExtractor()
        parser.feed(page_html)
        parser.close()
        text = parser.get_text(MAX_ARTICLE_CHARS)
        return text if len(text) >= 180 else ""
    except Exception:
        return ""


def enrich_new_items_with_articles(raw_items, existing_urls):
    """仅对尚未入库的新直链网页并发抓取正文，省时又省请求"""
    candidates = []
    seen = set()
    for idx, item in enumerate(raw_items):
        url = normalize_url(item.get("link", ""))
        if not url or url in existing_urls or url in seen:
            continue
        if not is_fetchable_article_url(url):
            continue
        seen.add(url)
        candidates.append((idx, url))
        if len(candidates) >= MAX_NEW_PAGES_TO_FETCH:
            break

    fetched_count = 0
    if candidates:
        print(f"📰 正在并发抓取 {len(candidates)} 篇新文章正文...")
        with ThreadPoolExecutor(max_workers=MAX_FETCH_WORKERS) as pool:
            future_map = {pool.submit(fetch_article_text, url): idx for idx, url in candidates}
            for fut in as_completed(future_map):
                idx = future_map[fut]
                try:
                    body = fut.result()
                except Exception:
                    body = ""
                if body:
                    raw_items[idx]["article_text"] = body
                    raw_items[idx]["content_source"] = "正文"
                    fetched_count += 1

    # 未抓到正文的条目保留原有摘要，明确标注来源层级以防模型瞎编
    for item in raw_items:
        if "article_text" not in item:
            item["article_text"] = item.get("snippet", "")
            item["content_source"] = "摘要"

    print(f"   ✓ 成功提取 {fetched_count}/{len(candidates)} 篇网页正文（其余回退摘要）")


# ===== 读取历史与迁移旧 degradation =====

def load_existing_data():
    if not os.path.exists(NEWS_FILE):
        return {}
    try:
        with open(NEWS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception as e:
        print(f"[WARN] 读取旧 {NEWS_FILE} 失败，将新建: {e}")
        return {}


def normalize_legacy_item(raw, default_tag=None):
    """兼容旧版条目：统一生成 id、sources[]，保留 detail_article 或 key_points"""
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
    item.pop("severity", None)
    item["id"] = str(raw.get("id") or make_id(sources[0]["url"] if sources else str(raw.get("title", ""))))
    item["sources"] = sources
    if sources:
        item["url"] = sources[0]["url"]
        item["source"] = sources[0]["name"]
    if not item.get("tag") and default_tag:
        item["tag"] = default_tag
    if raw.get("detail_article"):
        item["detail_article"] = str(raw["detail_article"]).strip()
    if isinstance(raw.get("key_points"), list):
        item["key_points"] = [str(p).strip() for p in raw["key_points"] if str(p).strip()]
    item["is_new"] = False
    return item


def build_clean_old_tabs(old_data):
    """将旧的 degradation 历史消息无缝迁入 company，保留原有记录"""
    old_tabs = old_data.get("tabs", {}) if isinstance(old_data.get("tabs"), dict) else {}
    company_raw = list(old_tabs.get("company") or [])
    deg_raw = list(old_tabs.get("degradation") or [])
    if deg_raw:
        print(f"📦 检测到旧降智雷达记录 {len(deg_raw)} 条，将去重迁入「公司动态与吃瓜」。")

    migrated_company = []
    for raw in company_raw:
        norm = normalize_legacy_item(raw)
        if norm:
            migrated_company.append(norm)
    for raw in deg_raw:
        norm = normalize_legacy_item(raw, default_tag="波动反馈")
        if norm:
            migrated_company.append(norm)

    return {
        "models": [x for x in (normalize_legacy_item(r) for r in (old_tabs.get("models") or [])) if x],
        "company": migrated_company,
        "deals": [x for x in (normalize_legacy_item(r) for r in (old_tabs.get("deals") or [])) if x],
    }


# ===== 数据源抓取 =====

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
    """抓取 RSS/Atom 源并提取基础摘要"""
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
                    "snippet": clean_html(raw_body, max_len=1000),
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
                story_text = clean_html(h.get("story_text", ""), max_len=600)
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


def build_providers(api_statuses):
    """由手动维护的模型档案生成三厂状态与「旗舰 -> 轻量」有序梯队"""
    by_provider = {"openai": [], "anthropic": [], "google": []}
    for row in MODEL_CATALOG:
        by_provider[row["provider"]].append({
            "name": row["name"],
            "tier": row["tier"],
            "note": row["lineup_note"],
            "price_in": row["price_in"],
            "price_out": row["price_out"],
        })

    return {
        p: {
            "latest_model": by_provider[p][0]["name"] if by_provider[p] else "",
            "model_lineup": by_provider[p],
            "api_status": api_statuses.get(p, "operational"),
        }
        for p in ("openai", "anthropic", "google")
    }


# ===== 新闻分析、同事件聚簇与 URL 硬校验 =====

def build_valid_url_map(raw_items):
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


def analyze_with_gemini(raw_items, existing_brief):
    """单次调用 Gemini：聚簇同事件、写一句速览并输出 150-250 字中文精简短文"""
    client = genai.Client()

    # 裁剪传入字段，把上下文留给正文内容
    payload_items = [
        {
            "source": it.get("source", ""),
            "title": it.get("title", ""),
            "link": it.get("link", ""),
            "hn_url": it.get("hn_url", ""),
            "published": it.get("published", ""),
            "content_source": it.get("content_source", "摘要"),
            "text": it.get("article_text") or it.get("snippet", ""),
        }
        for it in raw_items
    ]

    prompt = f"""
你是一个专门追踪 AI 御三家（OpenAI、Anthropic/Claude、Google/Gemini）的情报编辑。
请阅读「近期已收录事件简表」与「本轮原始资讯」（含网页正文或 RSS 摘要），完成筛选、**同事件聚簇（多来源报同一件事合并成一条）**，并为每条事件写出「答案先行一句话速览」与「150～250 字中文精简短文」。

输出严格符合以下 JSON 结构（所有标题、速览和短文使用自然流畅的中文，不要输出评分、热度、推荐理由或降智板块）：
{{
  "tabs": {{
    "models": [
      {{
        "merge_into_id": "若与已有事件简表中的某条是同一事件，填它的 id；否则留空字符串",
        "provider": "openai|anthropic|google",
        "title": "中文标题",
        "ai_summary": "答案先行的一句话速览（40字内，直接给结论）",
        "detail_article": "150～250 字的中文精简短文（可分 1～2 段，段间用 \\n\\n 分隔）。交代清楚前因后果、关键参数/价格/功能细节、以及实际影响或社区主要反应。",
        "sources": [
          {{"name": "来源名", "url": "必须逐字复制本轮原始资讯里的 link 或 hn_url"}}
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
        "detail_article": "150～250 字中文精简短文（事件背景、人物发言或争议经过、相关方回应与后续影响；包含模型波动/限流/争议反馈也统一归入本板块）",
        "sources": [{{"name": "来源名", "url": "真实链接"}}],
        "date": "日期",
        "tag": "高管|政策|争议|波动反馈|社区热议"
      }}
    ],
    "deals": [
      {{
        "merge_into_id": "",
        "provider": "openai|anthropic|google",
        "title": "中文标题",
        "ai_summary": "一句话说明怎么薅羊毛或降价幅度",
        "detail_article": "150～250 字中文精简短文（交代活动/调价原因、适用对象、具体额度/价格变化、使用条件或截止时间）",
        "sources": [{{"name": "来源名", "url": "真实链接"}}],
        "date": "日期",
        "tag": "降价|免费额度|优惠"
      }}
    ]
  }}
}}

严格要求：
1. **分类简化**：只分 `models`、`company`、`deals` 三个板块；原本涉及模型退化/限流/报错争议的消息统一归入 `company` 并标注 `波动反馈`。每个板块最多输出最值得看的 6 条事件，宁缺毋滥。
2. **同事件聚簇**：本轮多个来源（如官方博客 + TechCrunch + Hacker News）报道同一件事时，务必合并为 **1 条**，并在 `sources` 中列出全部真实链接；若属于「近期已收录事件简表」里的同题/后续报道，填上对应 `merge_into_id`。
3. **精简短文写作约束**：
   - 当 `content_source` 为 `正文` 时，将原文浓缩翻译成 150～250 字读起来连贯顺畅的中文短文，保留具体数字、人名、版本与因果关系。
   - 当 `content_source` 为 `摘要` 且信息较少时，务必如实根据现有内容撰写较短的客观说明（约 80～150 字即可），**严禁为了凑字数脑补原文未提及的数据、引号原话或时间节点**。
4. **禁止编造链接**：`sources[].url` 必须逐字来自下方「本轮原始资讯」的 `link` 或 `hn_url`。

近期已收录事件简表（用于跨轮去重与聚簇）：
{json.dumps(existing_brief, ensure_ascii=False)}

本轮原始资讯：
{json.dumps(payload_items, ensure_ascii=False)}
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
    """合并聚簇事件：硬校验 URL、去重旧列表、跨轮归并、仅全新事件标 is_new=True"""
    old_by_id = {}
    old_by_url = {}
    normalized_old = []

    for raw in old_events or []:
        item = normalize_legacy_item(raw)
        if not item:
            continue
        if item["id"] in old_by_id or any(s["url"] in old_by_url for s in item["sources"]):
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
        cand_sources = raw.get("sources")
        if not isinstance(cand_sources, list) or not cand_sources:
            cand_sources = [{"name": raw.get("source", ""), "url": raw.get("url", "")}]

        valid_sources = filter_valid_sources(cand_sources, valid_url_map)
        if not valid_sources:
            continue

        target = None
        merge_id = str(raw.get("merge_into_id") or "").strip()
        if merge_id and merge_id in old_by_id:
            target = old_by_id[merge_id]
        else:
            for s in valid_sources:
                if s["url"] in old_by_url:
                    target = old_by_url[s["url"]]
                    break

        detail_article = str(raw.get("detail_article") or "").strip()

        if target is not None:
            existing_urls = {s["url"] for s in target["sources"]}
            for s in valid_sources:
                if s["url"] not in existing_urls:
                    target["sources"].append(s)
                    existing_urls.add(s["url"])
                    old_by_url[s["url"]] = target
            # 如果旧记录还没有新版短文，而本轮有新短文，顺手升级补充
            if detail_article and not target.get("detail_article"):
                target["detail_article"] = detail_article
            continue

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
            "detail_article": detail_article,
            "sources": valid_sources,
            "source": valid_sources[0]["name"],
            "url": valid_sources[0]["url"],
            "date": str(raw.get("date") or "").strip(),
            "is_new": True,
        }
        if raw.get("tag"):
            item["tag"] = str(raw["tag"]).strip()

        fresh_items.append(item)

    return (fresh_items + normalized_old)[:max_items]


def main():
    print("🚀 开始抓取御三家情报（v3.0 精简稳定版）...")
    old_data = load_existing_data()
    old_tabs = build_clean_old_tabs(old_data)

    # 汇总已入库 URL，避免重复抓取旧文章正文
    existing_urls = set()
    for tab_key in ("models", "company", "deals"):
        for it in old_tabs[tab_key]:
            for s in it.get("sources", []):
                u = normalize_url(s.get("url"))
                if u:
                    existing_urls.add(u)

    api_statuses = fetch_api_status()
    rss_items = fetch_raw_rss()
    hn_items = fetch_hacker_news()
    raw_items = rss_items + hn_items
    print(f"📦 共抓到 {len(rss_items)} 条 RSS/Atom + {len(hn_items)} 条 Hacker News")

    if not raw_items:
        print("[WARN] 本轮未抓到任何原始资讯，保留历史新闻仅更新状态与模型档案。")
        merged_tabs = {key: old_tabs[key][:MAX_ITEMS_PER_TAB] for key in ("models", "company", "deals")}
    else:
        enrich_new_items_with_articles(raw_items, existing_urls)
        valid_url_map = build_valid_url_map(raw_items)
        existing_brief = []
        for tab_key in ("models", "company", "deals"):
            for it in old_tabs[tab_key][:10]:
                existing_brief.append({
                    "id": it["id"],
                    "tab": tab_key,
                    "provider": it.get("provider", ""),
                    "title": it.get("title", ""),
                })

        print("🧠 正在呼叫 Gemini 聚簇事件并译写中文精简短文...")
        new_result = analyze_with_gemini(raw_items, existing_brief)
        new_tabs = new_result.get("tabs", {}) if isinstance(new_result, dict) else {}

        merged_tabs = {
            key: merge_clustered_tab(new_tabs.get(key, []), old_tabs[key], valid_url_map, MAX_ITEMS_PER_TAB)
            for key in ("models", "company", "deals")
        }

    tz_utc8 = timezone(timedelta(hours=8))
    final_result = {
        "providers": build_providers(api_statuses),
        "tabs": merged_tabs,
        "leaderboard": MODEL_CATALOG,
        "leaderboard_note": f"手动维护核实基线（{LEADERBOARD_BASELINE_DATE}）",
        "updated_at": datetime.now(tz_utc8).strftime("%Y-%m-%d %H:%M UTC+8"),
    }

    with open(NEWS_FILE, "w", encoding="utf-8") as f:
        json.dump(final_result, f, ensure_ascii=False, indent=2)

    counts = {k: len(v) for k, v in merged_tabs.items()}
    new_counts = {k: sum(1 for x in v if x.get("is_new")) for k, v in merged_tabs.items()}
    print(f"✅ {NEWS_FILE} 更新完成！各板块条数: {counts} | 本轮新增: {new_counts}")


if __name__ == "__main__":
    main()
