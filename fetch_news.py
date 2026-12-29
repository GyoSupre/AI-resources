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

try:
    from googlenewsdecoder import gnewsdecoder
except ImportError:
    gnewsdecoder = None

# ===== 基础配置区 =====
MAX_ITEMS_PER_TAB = 50           # 每个情报板块滚动保留上限
NEWS_FILE = "news.json"
ARTICLE_TIMEOUT = 8              # 单篇正文抓取超时（秒）
MAX_ARTICLE_BYTES = 700_000      # 单页最多读取 700KB，防止异常大文件拖慢任务
MAX_ARTICLE_CHARS = 7000         # 传给第 2 步的单篇正文上限（字符）
LONG_ARTICLE_THRESHOLD = 1200    # 抓到正文 >= 1200 字符才解锁 500-600 字长文档
MAX_FETCH_WORKERS = 5            # 并发抓取线程数
MAX_GNEWS_DECODE = 18            # 单轮最多尝试解码多少条新 Google News 链接
DETAIL_BATCH_SIZE = 4            # 第 2 步每批生成几条详情
DETAIL_BATCH_DELAY = 13          # 第 2 步批次间停顿（秒），缓冲免费层 RPM 限流

# 按优先级排队：主模型堵车 (5xx/429) 或输出异常 JSON 时自动切换
MODEL_CANDIDATES = [
    "gemini-3.8-flash",
    "gemini-3.5-flash-lite",
    "gemini-4-hydrogen",
]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (compatible; Known-AI-Radar/4.0; "
        "Personal Dashboard)"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9,zh-CN;q=0.8",
}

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

# 9 家关注厂商有序列表
PROVIDER_KEYS = (
    "openai",
    "anthropic",
    "google",
    "meta",
    "kimi",
    "deepseek",
    "qwen",
    "glm",
    "xai",
)

# RSS / Atom 情报源：(来源名, 订阅地址, 每次最多抓取条数)
RSS_FEEDS = [
    ("OpenAI Blog", "https://openai.com/news/rss.xml", 5),
    ("Google AI Blog", "https://blog.google/technology/ai/rss/", 5),
    ("Anthropic News", "https://news.google.com/rss/search?q=Anthropic+OR+Claude+AI&hl=en-US&gl=US&ceid=US:en", 5),
    ("Anthropic Models", "https://news.google.com/rss/search?q=Anthropic+(Claude+5+OR+Opus+OR+Sonnet+release)&hl=en-US&gl=US&ceid=US:en", 4),
    ("Other AI News (EN)", "https://news.google.com/rss/search?q=(DeepSeek+OR+Kimi+OR+Moonshot+OR+Qwen+OR+Zhipu+OR+%22GLM-5%22+OR+xAI+OR+Grok+OR+%22Meta+Muse%22)+AI&hl=en-US&gl=US&ceid=US:en", 6),
    ("Other AI News (ZH)", "https://news.google.com/rss/search?q=(DeepSeek+OR+Kimi+OR+%E6%9C%88%E4%B9%8B%E6%9A%97%E9%9D%A2+OR+%E9%80%9A%E4%B9%89%E5%8D%83%E9%97%AE+OR+Qwen+OR+%E6%99%BA%E8%B0%B1+OR+GLM+OR+Grok+OR+%22Meta+Muse%22)&hl=zh-CN&gl=CN&ceid=CN:zh-Hans", 5),
    ("Simon Willison (LLM)", "https://simonwillison.net/tags/llms.atom", 4),
    ("Lobsters AI", "https://lobste.rs/t/ai.rss", 4),
    ("TechCrunch AI", "https://techcrunch.com/category/artificial-intelligence/feed/", 4),
    ("The Verge AI", "https://www.theverge.com/rss/ai-artificial-intelligence/index.xml", 4),
    ("Ars Technica AI", "https://arstechnica.com/ai/feed/", 4),
    ("AI Subscription Deals", "https://news.google.com/rss/search?q=(ChatGPT+OR+Claude+OR+%22Google+AI%22+OR+Grok+OR+SuperGrok+OR+Kimi)+(Plus+OR+Pro+OR+Ultra+OR+subscription+OR+student+OR+%22free+trial%22+OR+membership)+(discount+OR+free+OR+deal+OR+promo+OR+offer)&hl=en-US&gl=US&ceid=US:en", 5),
]

# Hacker News 热门讨论关键词（Algolia 官方开放 API）
HN_QUERIES = [
    ("Hacker News (OpenAI)", "OpenAI", 4),
    ("Hacker News (Claude)", "Claude", 4),
    ("Hacker News (Gemini)", "Gemini", 4),
    ("Hacker News (DeepSeek)", "DeepSeek", 3),
    ("Hacker News (Grok)", "Grok", 3),
    ("Hacker News (Qwen)", "Qwen", 3),
    ("Hacker News (Kimi)", "Kimi", 3),
]

# 仅保留真实免鉴权官方状态接口（其他厂不造假绿灯）
STATUS_ENDPOINTS = {
    "openai": "https://status.openai.com/api/v2/status.json",
    "anthropic": "https://status.anthropic.com/api/v2/status.json",
}

# 手动维护：9 家知名 AI 共 20 个主力模型档案卡（核实基线 2026-12 底）
LEADERBOARD_BASELINE_DATE = "2026-12 底"

MODEL_CATALOG = [
    # --- OpenAI (4) ---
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
    # --- Anthropic (4) ---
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
    # --- Google (4) ---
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
    # --- Meta / Muse (2) ---
    {
        "id": "muse-wonder-full",
        "provider": "meta",
        "name": "Muse Wonder Full",
        "tier": "旗舰",
        "lineup_note": "订阅专属·全模态长代理",
        "strengths": "接替 Llama 的 Meta 最强旗舰；支持文/图/音/视频输入，主打长周期代理、科研与多代理编排（Muse Code 订阅制专属）",
        "aa_index": 46,
        "tb_41": None,
        "arena_elo": None,
        "arena_variant": "",
        "arena_ci": None,
        "speed_tps": None,
        "price_in": None,
        "price_out": None,
        "price_note": "订阅专属",
        "context_tokens": 1000000,
    },
    {
        "id": "muse-wonder",
        "provider": "meta",
        "name": "Muse Wonder",
        "tier": "API 主力",
        "lineup_note": "开放 API·全模态长任务",
        "strengths": "开放 API 版全模态长任务模型，支持子代理调度且百万上下文无长文本加价",
        "aa_index": 40,
        "tb_41": None,
        "arena_elo": 1504,
        "arena_variant": "Max",
        "arena_ci": 6,
        "speed_tps": None,
        "price_in": 4.0,
        "price_out": 20.0,
        "context_tokens": 1050000,
    },
    # --- Kimi (2) ---
    {
        "id": "kimi-k3.2-flash",
        "provider": "kimi",
        "name": "Kimi K3.2 Flash",
        "tier": "极速主力",
        "lineup_note": "12/25 最新·办公高性价比",
        "strengths": "AA v5.1 反超 K3.1 Pro；办公自动化与视觉理解性价比极高，缓存读取仅 $0.006/M",
        "aa_index": 44,
        "tb_41": 58.6,
        "arena_elo": None,
        "arena_variant": "",
        "arena_ci": None,
        "speed_tps": 108,
        "price_in": 0.30,
        "price_out": 1.20,
        "context_tokens": 1000000,
    },
    {
        "id": "kimi-k3.1-pro",
        "provider": "kimi",
        "name": "Kimi K3.1 Pro",
        "tier": "旗舰",
        "lineup_note": "2.8T 大参数·终端研究强",
        "strengths": "终端编程与长链路网页研究极强，开源权重系领跑者，但出字偏慢（TB 4.1 另见 68.2%/59.7% 口径）",
        "aa_index": 43,
        "tb_41": 69.2,
        "arena_elo": 1461,
        "arena_variant": "Max",
        "arena_ci": None,
        "speed_tps": 35,
        "price_in": 2.0,
        "price_out": 10.0,
        "context_tokens": 1000000,
    },
    # --- DeepSeek (1) ---
    {
        "id": "deepseek-v4.1-flash-1214",
        "provider": "deepseek",
        "name": "DeepSeek V4.1 Flash 1214",
        "tier": "主力",
        "lineup_note": "12/14 更新·错峰极低价",
        "strengths": "支持视觉与编码代理，极速出字；错峰价 $0.15/$0.60 全场最能打（TB 4.1 为 Vals 口径，自报 61.1%）",
        "aa_index": 40,
        "tb_41": 44.9,
        "arena_elo": None,
        "arena_variant": "",
        "arena_ci": None,
        "speed_tps": 216,
        "price_in": 0.30,
        "price_out": 1.20,
        "price_note": "错峰 $0.15/$0.60",
        "context_tokens": 1000000,
    },
    # --- Qwen (1) ---
    {
        "id": "qwen4-max",
        "provider": "qwen",
        "name": "Qwen4 Max",
        "tier": "旗舰",
        "lineup_note": "阿里闭源旗舰·低价均衡",
        "strengths": "推理与通用代理均衡，价格比海外旗舰低一大截（TB 4.1 约 ±3.5% 误差区间）",
        "aa_index": 39,
        "tb_41": 45.2,
        "arena_elo": None,
        "arena_variant": "",
        "arena_ci": None,
        "speed_tps": 85,
        "price_in": 1.50,
        "price_out": 4.50,
        "context_tokens": 984000,
    },
    # --- GLM (1) ---
    {
        "id": "glm-5.4",
        "provider": "glm",
        "name": "GLM-5.4",
        "tier": "旗舰",
        "lineup_note": "Loop 架构·原生视觉前端",
        "strengths": "Loop Transformer 架构 + 原生视觉；物理推理、3D/WebDev（1,691 Elo）与低幻觉提升明显",
        "aa_index": 37,
        "tb_41": 46.5,
        "arena_elo": None,
        "arena_variant": "",
        "arena_ci": None,
        "speed_tps": 109,
        "price_in": 1.40,
        "price_out": 4.40,
        "context_tokens": 1000000,
    },
    # --- xAI / Grok (1) ---
    {
        "id": "grok-4.7",
        "provider": "xai",
        "name": "Grok 4.7",
        "tier": "旗舰",
        "lineup_note": "长时编码与自校验",
        "strengths": "主打长时编码与知识工作自校验，但输出偏啰嗦且超 256K 按长上下文计费",
        "aa_index": 34,
        "tb_41": 25.8,
        "arena_elo": 1398,
        "arena_variant": "xHigh",
        "arena_ci": 5,
        "speed_tps": 67,
        "price_in": 2.0,
        "price_out": 6.0,
        "context_tokens": 500000,
    },
]


# ===== 正文抽取（纯标准库） =====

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


def is_google_news_url(url):
    if not url:
        return False
    host = (urlparse(url).netloc or "").lower()
    return host == "news.google.com" or host.endswith(".news.google.com")


def clean_html(raw_text, max_len=1000):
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


def _extract_decoded_url(entry):
    if isinstance(entry, str):
        u = normalize_url(entry)
        return u if u and not is_google_news_url(u) else ""
    if isinstance(entry, dict) and entry.get("status"):
        u = normalize_url(entry.get("decoded_url"))
        return u if u and not is_google_news_url(u) else ""
    return ""


def decode_google_news_urls(gnews_urls):
    """使用 googlenewsdecoder 批量还原真实原链接；失败静默回退为空映射"""
    targets = []
    seen = set()
    for u in gnews_urls:
        nu = normalize_url(u)
        if nu and is_google_news_url(nu) and nu not in seen:
            seen.add(nu)
            targets.append(nu)
        if len(targets) >= MAX_GNEWS_DECODE:
            break

    if not targets:
        return {}
    if gnewsdecoder is None:
        print("[WARN] 未安装 googlenewsdecoder，跳过 Google News 跳转解码。")
        return {}

    decoded_map = {}
    batch_ok = False

    # 优先尝试批量调用（googlenewsdecoder 0.2.x 支持一次 POST 批量解码）
    if len(targets) > 1:
        try:
            res = gnewsdecoder(targets, interval=1)
            if isinstance(res, list) and len(res) == len(targets):
                for orig, entry in zip(targets, res):
                    du = _extract_decoded_url(entry)
                    if du:
                        decoded_map[orig] = du
                batch_ok = True
            elif isinstance(res, dict):
                # 兼容返回 {orig_url: result} 的结构
                matched_any = False
                for orig in targets:
                    if orig in res:
                        matched_any = True
                        du = _extract_decoded_url(res[orig])
                        if du:
                            decoded_map[orig] = du
                batch_ok = matched_any
        except Exception as e:
            print(f"[WARN] Google News 批量解码未命中，回退逐条尝试: {e}")

    # 若未走通批量路径，稳妥逐条解码并加间隔
    if not batch_ok:
        for i, orig in enumerate(targets):
            try:
                if i > 0:
                    time.sleep(1.2)
                entry = gnewsdecoder(orig, interval=1)
                du = _extract_decoded_url(entry)
                if du:
                    decoded_map[orig] = du
            except Exception as e:
                print(f"[WARN] Google News 单条解码跳过: {e}")

    print(f"   ✓ Google News 跳转解码成功 {len(decoded_map)}/{len(targets)} 条")
    return decoded_map


def fetch_article_text(url):
    """尝试抓取单个网页正文，失败静默返回空串"""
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
    """兼容旧版条目：统一生成 id、sources[]（含可选 orig_url 去重键）"""
    if not isinstance(raw, dict):
        return None
    sources = []
    seen_u = set()

    if isinstance(raw.get("sources"), list):
        for s in raw["sources"]:
            if not isinstance(s, dict):
                continue
            u = normalize_url(s.get("url"))
            orig_u = normalize_url(s.get("orig_url"))
            n = str(s.get("name") or s.get("source") or "来源").strip()
            key = u or orig_u
            if key and key not in seen_u:
                seen_u.add(key)
                rec = {"name": n, "url": u or orig_u}
                if orig_u and orig_u != rec["url"]:
                    rec["orig_url"] = orig_u
                sources.append(rec)

    if not sources:
        u = normalize_url(raw.get("url"))
        n = str(raw.get("source") or "来源").strip()
        if u:
            sources.append({"name": n, "url": u})

    if not sources and not raw.get("title"):
        return None

    item = dict(raw)
    item.pop("severity", None)
    seed = sources[0].get("orig_url") or sources[0]["url"] if sources else str(raw.get("title", ""))
    item["id"] = str(raw.get("id") or make_id(seed))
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


def get_source_url_keys(source_obj):
    keys = []
    u = normalize_url(source_obj.get("url"))
    orig_u = normalize_url(source_obj.get("orig_url"))
    if u:
        keys.append(u)
    if orig_u and orig_u != u:
        keys.append(orig_u)
    return keys


# ===== 数据源抓取 =====

def fetch_api_status():
    """仅请求有免登录官方状态页接口的厂商"""
    statuses = {}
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
    items = []
    for source_name, keyword, limit in HN_QUERIES:
        try:
            resp = requests.get(
                "https://hn.algolia.com/api/v1/search_by_date",
                params={
                    "query": keyword,
                    "tags": "story",
                    "numericFilters": "points>30",
                    "hitsPerPage": limit,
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
    by_provider = {p: [] for p in PROVIDER_KEYS}
    for row in MODEL_CATALOG:
        by_provider[row["provider"]].append({
            "name": row["name"],
            "tier": row["tier"],
            "note": row["lineup_note"],
            "price_in": row["price_in"],
            "price_out": row["price_out"],
            "price_note": row.get("price_note", ""),
        })

    result = {}
    for p in PROVIDER_KEYS:
        info = {
            "latest_model": by_provider[p][0]["name"] if by_provider[p] else "",
            "model_lineup": by_provider[p],
        }
        if p in api_statuses:
            info["api_status"] = api_statuses[p]
        result[p] = info
    return result


# ===== Gemini 通用调用（含重试与多模型切换） =====

def _strip_code_fence(text):
    t = str(text or "").strip()
    if t.startswith("```"):
        t = re.sub(r"^```[a-zA-Z]*\s*", "", t)
        t = re.sub(r"\s*```$", "", t)
    return t.strip()


def call_gemini_json(client, prompt, step_label="Gemini", temperature=0.2):
    last_err = None
    for model_name in MODEL_CANDIDATES:
        for attempt in range(2):
            try:
                print(f"🤖 [{step_label}] 调用 {model_name} (第 {attempt + 1} 次)...")
                response = client.models.generate_content(
                    model=model_name,
                    contents=prompt,
                    config=types.GenerateContentConfig(
                        response_mime_type="application/json",
                        temperature=temperature,
                    ),
                )
                return json.loads(_strip_code_fence(response.text))
            except errors.ServerError as e:
                last_err = e
                print(f"[WARN] {model_name} 暂时拥堵 (5xx)，5 秒后重试...")
                time.sleep(5)
            except errors.APIError as e:
                code = getattr(e, "code", None)
                if code in (429, 500, 502, 503, 504):
                    last_err = e
                    print(f"[WARN] {model_name} 返回 {code}，8 秒后重试/切换...")
                    time.sleep(8)
                else:
                    raise
            except json.JSONDecodeError as e:
                last_err = e
                print(f"[WARN] {model_name} 返回非标准 JSON，切换重试...")
                time.sleep(2)
    raise last_err


# ===== 第 1 步：轻量筛选、同事件聚簇与 URL 白名单校验 =====

def build_raw_url_lookup(raw_items):
    """建立真实 URL -> (来源名, raw_item) 映射，既校验幻觉链接又方便回查摘要"""
    url_map = {}
    for it in raw_items:
        src = it.get("source", "来源")
        link = normalize_url(it.get("link", ""))
        if link and link not in url_map:
            url_map[link] = (src, it)
        hn_url = normalize_url(it.get("hn_url", ""))
        if hn_url and hn_url not in url_map:
            url_map[hn_url] = (src, it)
    return url_map


def filter_valid_sources(raw_sources, url_lookup):
    cleaned = []
    seen = set()
    if not isinstance(raw_sources, list):
        return cleaned
    for s in raw_sources:
        if not isinstance(s, dict):
            continue
        u = normalize_url(s.get("url"))
        if not u or u not in url_lookup or u in seen:
            continue
        seen.add(u)
        default_src = url_lookup[u][0]
        name = str(s.get("name") or default_src).strip()
        cleaned.append({"name": name, "url": u})
    return cleaned


def analyze_step1_cluster(client, raw_items, existing_brief):
    light_items = [
        {
            "source": it.get("source", ""),
            "title": it.get("title", ""),
            "link": it.get("link", ""),
            "hn_url": it.get("hn_url", ""),
            "published": it.get("published", ""),
            "snippet": (it.get("snippet") or "")[:450],
        }
        for it in raw_items
    ]

    prompt = f"""
你是一个追踪全球主流知名 AI 厂商与模型的情报编辑。
关注的 9 家厂商白名单及其 `provider` 标识（**不控制厂商比例，只要有真实分量的消息均可入选**）：
- `openai`：OpenAI / ChatGPT / GPT 系列
- `anthropic`：Anthropic / Claude
- `google`：Google / Gemini / Gemma
- `meta`：Meta / Muse / Llama
- `kimi`：月之暗面 / Moonshot / Kimi
- `deepseek`：DeepSeek / 深度求索
- `qwen`：阿里 / 通义千问 / Qwen
- `glm`：智谱 / Z.ai / GLM
- `xai`：xAI / SpaceXAI / Grok / SuperGrok

请阅读「近期已收录事件简表」与「本轮原始资讯」，完成筛选、**同事件聚簇（多来源报同一件事合并成一条）**，并只输出中文标题、40 字内答案先行速览与来源列表（本步**不要**写长文详情，也不要输出评分或推荐理由）：

{{
  "tabs": {{
    "models": [
      {{
        "merge_into_id": "若与已有事件简表中的某条是同一事件，填它的 id；否则留空字符串",
        "provider": "openai|anthropic|google|meta|kimi|deepseek|qwen|glm|xai",
        "title": "中文标题",
        "ai_summary": "答案先行的一句话速览（40字内，直接给核心结论）",
        "sources": [
          {{"name": "来源名", "url": "必须逐字复制本轮原始资讯里的 link 或 hn_url"}}
        ],
        "date": "日期",
        "tag": "新模型|更新|实测|开源|传闻"
      }}
    ],
    "company": [
      {{
        "merge_into_id": "",
        "provider": "openai|anthropic|google|meta|kimi|deepseek|qwen|glm|xai",
        "title": "中文标题",
        "ai_summary": "答案先行的一句话速览（40字内）",
        "sources": [{{"name": "来源名", "url": "真实链接"}}],
        "date": "日期",
        "tag": "高管|政策|争议|波动反馈|社区热议"
      }}
    ],
    "deals": [
      {{
        "merge_into_id": "",
        "provider": "openai|anthropic|google|meta|kimi|deepseek|qwen|glm|xai",
        "title": "中文标题",
        "ai_summary": "一句话说明订阅优惠力度与对象（40字内）",
        "sources": [{{"name": "来源名", "url": "真实链接"}}],
        "date": "日期",
        "tag": "订阅优惠|学生免费|限时试用|联名赠送"
      }}
    ]
  }}
}}

严格规则：
1. **明确归属**：每条事件必须准确标注具体是哪一家厂商（不得把 xAI/DeepSeek/Kimi 等误标成 `openai`）；不在上述 9 家白名单内的杂讯一律丢弃。
2. **「deals（优惠与羊毛）」只收订阅相关优惠**：如 ChatGPT Plus/Pro、Claude Pro/Max、Google AI Plus/Pro/Ultra、Grok Plus/Premium（含旧称 SuperGrok）、Kimi/DeepSeek/GLM/Qwen 会员订阅折扣、年付优惠、学生免费/打折、高校/运营商联名赠送与限时试用。
3. **直接不收录的内容**：**纯 API 每百万 Token 降价/调价、企业云券、以及来路不明的第三方兑换码推广**，在三个板块里全部直接丢弃，不要收录！
4. **同事件聚簇**：本轮多个来源报道同一件事时务必合并为 **1 条**，并在 `sources` 列出全部真实链接；若属于「近期已收录事件简表」的同题或后续报道，填上对应 `merge_into_id`。
5. **数量克制**：`models` 和 `company` 每板块最多挑 8 条最有价值的事件，`deals` 符合条件才收（没有就返回 `[]`），宁缺毋滥。
6. **禁止编造链接**：`sources[].url` 必须逐字来自下方「本轮原始资讯」的 `link` 或 `hn_url`。

近期已收录事件简表（用于跨轮去重与聚簇）：
{json.dumps(existing_brief, ensure_ascii=False)}

本轮原始资讯：
{json.dumps(light_items, ensure_ascii=False)}
"""
    return call_gemini_json(client, prompt, step_label="Step1-筛选聚簇", temperature=0.15)


def merge_clustered_tabs(new_tabs, old_tabs, url_lookup, max_items=MAX_ITEMS_PER_TAB):
    """跨轮归并 + 全局防重复，分离出本轮真正全新的条目供第 2 步补写详情"""
    old_by_id = {}
    old_by_url = {}
    normalized_old = {k: [] for k in ("models", "company", "deals")}

    for tab_key in ("models", "company", "deals"):
        for raw in old_tabs.get(tab_key, []):
            item = normalize_legacy_item(raw)
            if not item:
                continue
            item_keys = []
            for s in item["sources"]:
                item_keys.extend(get_source_url_keys(s))
            if item["id"] in old_by_id or any(k in old_by_url for k in item_keys):
                continue
            item["is_new"] = False
            normalized_old[tab_key].append(item)
            old_by_id[item["id"]] = item
            for k in item_keys:
                old_by_url[k] = item

    fresh_by_tab = {k: [] for k in ("models", "company", "deals")}
    all_fresh = []
    global_seen_new_urls = set()

    for tab_key in ("models", "company", "deals"):
        cap = 8 if tab_key in ("models", "company") else 6
        candidates = (new_tabs.get(tab_key) or [])[:cap] if isinstance(new_tabs, dict) else []
        for raw in candidates:
            if not isinstance(raw, dict):
                continue
            provider = str(raw.get("provider") or "").strip().lower()
            if provider not in PROVIDER_KEYS:
                continue

            cand_sources = raw.get("sources")
            if not isinstance(cand_sources, list) or not cand_sources:
                cand_sources = [{"name": raw.get("source", ""), "url": raw.get("url", "")}]

            valid_sources = filter_valid_sources(cand_sources, url_lookup)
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

            if target is not None:
                existing_keys = set()
                for es in target["sources"]:
                    existing_keys.update(get_source_url_keys(es))
                for s in valid_sources:
                    if s["url"] not in existing_keys:
                        target["sources"].append(s)
                        existing_keys.add(s["url"])
                        old_by_url[s["url"]] = target
                continue

            if any(s["url"] in global_seen_new_urls for s in valid_sources):
                continue
            for s in valid_sources:
                global_seen_new_urls.add(s["url"])

            item = {
                "id": make_id(valid_sources[0]["url"]),
                "provider": provider,
                "title": str(raw.get("title") or "无标题").strip(),
                "ai_summary": str(raw.get("ai_summary") or "").strip(),
                "detail_article": "",
                "detail_mode": "short",
                "sources": valid_sources,
                "source": valid_sources[0]["name"],
                "url": valid_sources[0]["url"],
                "date": str(raw.get("date") or "").strip(),
                "is_new": True,
            }
            if raw.get("tag"):
                item["tag"] = str(raw["tag"]).strip()

            fresh_by_tab[tab_key].append(item)
            all_fresh.append(item)

    return fresh_by_tab, normalized_old, all_fresh


# ===== 中间层：解码新 Google News 链接 + 并发抓正文 =====

def enrich_fresh_events(all_fresh, url_lookup):
    if not all_fresh:
        return

    # 1) 仅对尚未拥有直链的新事件尝试解码 Google News 链接
    gnews_to_decode = []
    for item in all_fresh:
        has_direct = any(is_fetchable_article_url(s["url"]) for s in item["sources"])
        if has_direct:
            continue
        for s in item["sources"]:
            if is_google_news_url(s["url"]):
                gnews_to_decode.append(s["url"])
                break

    decoded_map = decode_google_news_urls(gnews_to_decode) if gnews_to_decode else {}
    if decoded_map:
        for item in all_fresh:
            for s in item["sources"]:
                if s["url"] in decoded_map:
                    s["orig_url"] = s["url"]
                    s["url"] = decoded_map[s["url"]]
            item["url"] = item["sources"][0]["url"]

    # 2) 为每条新事件挑选最多 2 个直链并发抓正文
    fetch_jobs = []
    seen_fetch = set()
    for item in all_fresh:
        picked = 0
        for s in item["sources"]:
            u = s["url"]
            if not is_fetchable_article_url(u) or u in seen_fetch:
                continue
            seen_fetch.add(u)
            fetch_jobs.append(u)
            picked += 1
            if picked >= 2:
                break

    fetched_bodies = {}
    if fetch_jobs:
        print(f"📰 正在并发抓取 {len(fetch_jobs)} 篇新入选文章正文...")
        with ThreadPoolExecutor(max_workers=MAX_FETCH_WORKERS) as pool:
            fmap = {pool.submit(fetch_article_text, url): url for url in fetch_jobs}
            for fut in as_completed(fmap):
                u = fmap[fut]
                try:
                    body = fut.result()
                except Exception:
                    body = ""
                if body:
                    fetched_bodies[u] = body
        print(f"   ✓ 成功提取 {len(fetched_bodies)}/{len(fetch_jobs)} 篇网页正文（其余回退摘要）")

    # 3) 硬卡分档：正文 >= 1200 字符 -> long (500-600字带小标题)；否则 -> short (100-220字不注水)
    long_cnt = 0
    for item in all_fresh:
        bodies = [fetched_bodies[s["url"]] for s in item["sources"] if s["url"] in fetched_bodies]
        bodies.sort(key=len, reverse=True)
        if bodies:
            best_body = bodies[0][:MAX_ARTICLE_CHARS]
            item["_input_text"] = best_body
            item["_content_source"] = "正文"
            if len(best_body) >= LONG_ARTICLE_THRESHOLD:
                item["detail_mode"] = "long"
                long_cnt += 1
            else:
                item["detail_mode"] = "short"
        else:
            snippets = []
            seen_snips = set()
            for s in item["sources"]:
                lookup_key = s.get("orig_url") or s["url"]
                pair = url_lookup.get(lookup_key)
                if not pair:
                    continue
                snip = (pair[1].get("snippet") or "").strip()
                if snip and snip not in seen_snips:
                    seen_snips.add(snip)
                    snippets.append(f"[{s['name']}] {snip}")
            item["_input_text"] = "\n".join(snippets)[:2500]
            item["_content_source"] = "摘要"
            item["detail_mode"] = "short"

    print(f"   ✓ 详情档位划分：长文 {long_cnt} 条 / 短讯 {len(all_fresh) - long_cnt} 条")


# ===== 第 2 步：小批量生成防注水详情 =====

def generate_details_step2(client, all_fresh):
    if not all_fresh:
        return

    batches = [
        all_fresh[i:i + DETAIL_BATCH_SIZE]
        for i in range(0, len(all_fresh), DETAIL_BATCH_SIZE)
    ]
    print(f"✍️ 第 2 步开始生成详情：共 {len(all_fresh)} 条新事件，分 {len(batches)} 批处理...")

    for b_idx, batch in enumerate(batches):
        if b_idx > 0:
            print(f"   ⏳ 等待 {DETAIL_BATCH_DELAY} 秒防限流...")
            time.sleep(DETAIL_BATCH_DELAY)

        batch_payload = [
            {
                "id": it["id"],
                "provider": it["provider"],
                "title": it["title"],
                "ai_summary": it["ai_summary"],
                "detail_mode": it["detail_mode"],
                "content_source": it.get("_content_source", "摘要"),
                "text": it.get("_input_text", ""),
            }
            for it in batch
        ]

        prompt = f"""
请为下面这批 AI 资讯分别撰写中文「展开详情」短文（严格依据输入材料翻译和整理，严禁脑补未出现的数据、报价、人名或原话）。

按每条数据的 `detail_mode` 严格区分篇幅与结构：
1. **`detail_mode == "long"`（长文档）**：
   - 篇幅控制在 **500～600 中文字**，信息充实但不拖沓。
   - **必须**使用下面三个小标题分块（换行用 \\n\\n）：
     ### 起因与背景
     交代这件事为什么发生、之前的上下文或版本定位。

     ### 核心细节与数据
     准确翻译并整理原文里的关键参数、功能亮点、价格/条件、测试表现或主要发言。

     ### 影响与看点
     说明对开发者/普通用户的实际意义、限制条件、以及原文提到的反应或后续动向。
2. **`detail_mode == "short"`（短讯 / 摘要档）**：
   - 篇幅锁死在 **100～220 中文字**（素材很少时写 80～120 字即可，**严禁注水凑字数**）。
   - **不要**强行加三个小标题，写成 1～2 段顺畅紧凑的中文说明即可。

输出严格符合以下 JSON 结构：
{{
  "details": [
    {{"id": "原样抄写输入 id", "detail_article": "生成的中文详情文本"}}
  ]
}}

输入条目：
{json.dumps(batch_payload, ensure_ascii=False)}
"""
        try:
            res = call_gemini_json(
                client,
                prompt,
                step_label=f"Step2-详情 {b_idx + 1}/{len(batches)}",
                temperature=0.2,
            )
            detail_map = {}
            for row in (res.get("details") if isinstance(res, dict) else []) or []:
                if isinstance(row, dict) and row.get("id") and row.get("detail_article"):
                    detail_map[str(row["id"]).strip()] = str(row["detail_article"]).strip()

            for it in batch:
                if it["id"] in detail_map:
                    it["detail_article"] = detail_map[it["id"]]
        except Exception as e:
            print(f"[WARN] 第 {b_idx + 1} 批详情生成失败，该批条目将仅保留速览摘要: {e}")

    # 清理内部临时字段，不写入 news.json
    for it in all_fresh:
        it.pop("_input_text", None)
        it.pop("_content_source", None)


def main():
    print("🚀 开始抓取知名 AI 情报（v4.0 · 9 家全覆盖 + 两步走防注水详情）...")
    old_data = load_existing_data()
    old_tabs = build_clean_old_tabs(old_data)

    api_statuses = fetch_api_status()
    rss_items = fetch_raw_rss()
    hn_items = fetch_hacker_news()
    raw_items = rss_items + hn_items
    print(f"📦 共抓到 {len(rss_items)} 条 RSS/Atom + {len(hn_items)} 条 Hacker News")

    if not raw_items:
        print("[WARN] 本轮未抓到任何原始资讯，保留历史新闻仅更新状态与模型档案。")
        merged_tabs = {key: old_tabs[key][:MAX_ITEMS_PER_TAB] for key in ("models", "company", "deals")}
    else:
        url_lookup = build_raw_url_lookup(raw_items)
        existing_brief = []
        for tab_key in ("models", "company", "deals"):
            for it in old_tabs[tab_key][:10]:
                existing_brief.append({
                    "id": it["id"],
                    "tab": tab_key,
                    "provider": it.get("provider", ""),
                    "title": it.get("title", ""),
                })

        client = genai.Client()
        step1_res = analyze_step1_cluster(client, raw_items, existing_brief)
        step1_tabs = step1_res.get("tabs", {}) if isinstance(step1_res, dict) else {}

        fresh_by_tab, normalized_old, all_fresh = merge_clustered_tabs(
            step1_tabs, old_tabs, url_lookup, MAX_ITEMS_PER_TAB
        )
        print(f"🧩 第 1 步聚簇完成：本轮全新事件 {len(all_fresh)} 条")

        if all_fresh:
            enrich_fresh_events(all_fresh, url_lookup)
            generate_details_step2(client, all_fresh)

        merged_tabs = {
            key: (fresh_by_tab[key] + normalized_old[key])[:MAX_ITEMS_PER_TAB]
            for key in ("models", "company", "deals")
        }

    tz_utc8 = timezone(timedelta(hours=8))
    final_result = {
        "providers": build_providers(api_statuses),
        "tabs": merged_tabs,
        "leaderboard": MODEL_CATALOG,
        "leaderboard_note": f"手动维护核实基线（{LEADERBOARD_BASELINE_DATE} · 9 家 20 模型）",
        "updated_at": datetime.now(tz_utc8).strftime("%Y-%m-%d %H:%M UTC+8"),
    }

    with open(NEWS_FILE, "w", encoding="utf-8") as f:
        json.dump(final_result, f, ensure_ascii=False, indent=2)

    counts = {k: len(v) for k, v in merged_tabs.items()}
    new_counts = {k: sum(1 for x in v if x.get("is_new")) for k, v in merged_tabs.items()}
    print(f"✅ {NEWS_FILE} 更新完成！各板块条数: {counts} | 本轮新增: {new_counts}")


if __name__ == "__main__":
    main()
