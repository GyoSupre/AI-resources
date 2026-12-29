import html
import json
import os
import re
import time
from datetime import datetime, timezone, timedelta
import feedparser
import requests
from google import genai
from google.genai import errors, types

# ===== 配置区 =====
MAX_ITEMS_PER_TAB = 25  # 每个板块最多滚动保留多少条历史情报
NEWS_FILE = "news.json"

# 按优先级排队：主模型堵车 (503) 就自动切下一个
MODEL_CANDIDATES = [
    "gemini-3.8-flash",
    "gemini-3.5-flash-lite",
    "gemini-4-hydrogen",
]

# 最新主力模型参考基线（防止 RSS 没提到时模型凭旧记忆乱填）
CURRENT_MODEL_FALLBACKS = {
    "openai": "GPT-6.3 Astra",
    "anthropic": "Claude Opus 5.6 / Sonnet 5.6",
    "google": "Gemini Neon / Gemma 4",
}

HEADERS = {"User-Agent": "AI-Big-Three-Radar/1.3 (Personal Dashboard)"}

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

# Hacker News 热门讨论关键词（使用 Algolia 官方开放 API，不封 GitHub Actions IP）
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

# 权威评测榜兜底基线
DEFAULT_BENCHMARKS = [
    {"name": "LMArena (综合盲测)", "openai": 1365, "anthropic": 1358, "google": 1372, "unit": "Elo"},
    {"name": "SWE-bench Verified (代码)", "openai": 68.5, "anthropic": 72.4, "google": 66.2, "unit": "%"},
    {"name": "Artificial Analysis (性价比速度)", "openai": 92, "anthropic": 84, "google": 148, "unit": "tok/s"},
]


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


def load_existing_data():
    """读取旧的 news.json，用于增量合并保留历史"""
    if not os.path.exists(NEWS_FILE):
        return {}
    try:
        with open(NEWS_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        print(f"[WARN] 读取旧 {NEWS_FILE} 失败，将新建: {e}")
        return {}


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
                # 优先取完整 content，没有再退回 summary/description
                raw_body = ""
                if entry.get("content") and isinstance(entry.content, list):
                    raw_body = entry.content[0].get("value", "")
                if not raw_body:
                    raw_body = entry.get("summary", "") or entry.get("description", "")

                pub_date = entry.get("published") or entry.get("updated") or ""

                items.append({
                    "source": source_name,
                    "title": entry.get("title", "").strip(),
                    "link": entry.get("link", "").strip(),
                    "published": str(pub_date)[:25],
                    "snippet": clean_html(raw_body, max_len=800),
                })
        except Exception as e:
            print(f"[WARN] RSS 抓取失败 ({source_name}): {e}")
    return items


def fetch_hacker_news():
    """通过 Algolia 官方 API 抓取 Hacker News 上高热度的御三家讨论"""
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
                hn_discuss_url = f"https://news.ycombinator.com/item?id={h.get('objectID')}"
                story_url = (h.get("url") or "").strip() or hn_discuss_url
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
                    "published": (h.get("created_at") or "")[:10],
                    "snippet": snippet,
                })
        except Exception as e:
            print(f"[WARN] Hacker News 抓取失败 ({keyword}): {e}")
    return items


def sanitize_providers(providers, api_statuses):
    """兜底校准模型名，避免出现过时版本"""
    outdated_patterns = {
        "anthropic": r"claude\s*(2|3(\.\d)?)\b",
        "openai": r"gpt-(3|4o?|4\.5)\b",
        "google": r"gemini\s*(1(\.\d)?|2\.0)\b",
    }
    fixed = {}
    for p in ("openai", "anthropic", "google"):
        info = providers.get(p, {}) if isinstance(providers, dict) else {}
        model_name = str(info.get("latest_model", "")).strip()
        if not model_name or re.search(outdated_patterns[p], model_name, re.IGNORECASE):
            model_name = CURRENT_MODEL_FALLBACKS[p]

        deg = str(info.get("degradation_level", "low")).lower()
        if deg not in ("low", "medium", "high"):
            deg = "low"

        fixed[p] = {
            "latest_model": model_name,
            "api_status": api_statuses.get(p, "operational"),
            "degradation_level": deg,
        }
    return fixed


def merge_tab_items(new_list, old_list, max_items=MAX_ITEMS_PER_TAB):
    """新消息插前面，按 url/title 去重，超过上限则裁掉最旧的"""
    merged = []
    seen = set()

    for item in (new_list or []) + (old_list or []):
        if not isinstance(item, dict):
            continue
        url = str(item.get("url", "")).strip()
        title = str(item.get("title", "")).strip()
        key = url if url else title
        if not key or key in seen:
            continue
        seen.add(key)
        merged.append(item)
        if len(merged) >= max_items:
            break

    return merged


def analyze_with_gemini(raw_items, api_statuses):
    """一次性调用 Gemini 完成分类、去重、降智评估、一句话总结与重点片段翻译"""
    client = genai.Client()  # 自动读取环境变量 GEMINI_API_KEY

    prompt = f"""
你是一个专门追踪 AI 御三家（OpenAI、Anthropic/Claude、Google/Gemini）的情报分析员。
请阅读下面抓取到的原始资讯列表（包含官方博客、Simon Willison 实测、Lobsters AI、Hacker News 社区热议与科技媒体），过滤掉无意义的水贴、与御三家无关的科技新闻和重复条目，输出严格符合以下 JSON 结构的数据（所有标题、总结和重点片段请用自然流畅的中文）：

参考当前最新主力模型基线（如果本次资讯里没有明确提到更新的版本，请直接使用以下参考值，切勿退回旧版本）：
- openai: {CURRENT_MODEL_FALLBACKS['openai']}
- anthropic: {CURRENT_MODEL_FALLBACKS['anthropic']}
- google: {CURRENT_MODEL_FALLBACKS['google']}

{{
  "providers": {{
    "openai": {{"latest_model": "当前最新主力模型名", "api_status": "{api_statuses['openai']}", "degradation_level": "low|medium|high"}},
    "anthropic": {{"latest_model": "当前最新主力模型名", "api_status": "{api_statuses['anthropic']}", "degradation_level": "low|medium|high"}},
    "google": {{"latest_model": "当前最新主力模型名", "api_status": "{api_statuses['google']}", "degradation_level": "low|medium|high"}}
  }},
  "tabs": {{
    "models": [
      {{
        "provider": "openai|anthropic|google",
        "title": "中文标题",
        "ai_summary": "一句话核心速览（40字内）",
        "key_points": ["从原文摘取并翻译的关键细节/参数/结论1（30-70字）", "关键细节2（30-70字）"],
        "source": "来源名",
        "url": "原链接",
        "date": "日期",
        "tag": "新模型|更新|实测|传闻"
      }}
    ],
    "company": [
      {{
        "provider": "openai|anthropic|google",
        "title": "中文标题",
        "ai_summary": "一句话核心速览（40字内）",
        "key_points": ["原文关键背景/人物发言翻译1", "原文关键背景/影响翻译2"],
        "source": "来源名",
        "url": "原链接",
        "date": "日期",
        "tag": "高管|政策|争议|社区热议"
      }}
    ],
    "degradation": [
      {{
        "provider": "openai|anthropic|google",
        "title": "中文标题",
        "ai_summary": "一句话吐槽或波动速览",
        "key_points": ["具体翻车/限流/降智表现细节1", "社区反馈或官方回应细节2"],
        "source": "来源名",
        "url": "原链接",
        "date": "日期",
        "severity": "low|medium|high"
      }}
    ],
    "deals": [
      {{
        "provider": "openai|anthropic|google",
        "title": "中文标题",
        "ai_summary": "一句话说明怎么薅羊毛/降价幅度",
        "key_points": ["具体优惠条件/适用人群/截止时间翻译1", "补充细节2"],
        "source": "来源名",
        "url": "原链接",
        "date": "日期",
        "tag": "降价|免费额度|优惠"
      }}
    ]
  }}
}}

要求：
1. 每个板块最多保留最值得看的 6 条，宁缺毋滥；严禁编造假链接或虚构原文里没有的数据。
2. 每条新闻的 `key_points` 尽量给出 2～3 条有信息量的中文翻译片段，让读者不点开原文也能看懂核心内容；如果原文只有标题没有正文，则结合来源与热度客观说明 1～2 点，切勿胡编。
3. 尽量兼顾官方消息与 Simon Willison / Lobsters / Hacker News 的一线实测和社区声音。

原始资讯：
{json.dumps(raw_items, ensure_ascii=False)}
"""

    response = None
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
                break
            except errors.ServerError as e:
                last_err = e
                print(f"[WARN] {model_name} 暂时拥堵 (503)，5 秒后重试...")
                time.sleep(5)
        if response is not None:
            break

    if response is None:
        raise last_err

    return json.loads(response.text)


def main():
    print("🚀 开始抓取御三家情报...")
    old_data = load_existing_data()
    old_tabs = old_data.get("tabs", {}) if isinstance(old_data, dict) else {}

    api_statuses = fetch_api_status()
    rss_items = fetch_raw_rss()
    hn_items = fetch_hacker_news()
    raw_items = rss_items + hn_items
    print(f"📦 共抓到 {len(rss_items)} 条 RSS/Atom + {len(hn_items)} 条 Hacker News，正在呼叫 Gemini 整理与翻译...")

    new_result = analyze_with_gemini(raw_items, api_statuses)
    new_tabs = new_result.get("tabs", {}) if isinstance(new_result, dict) else {}

    merged_tabs = {
        key: merge_tab_items(new_tabs.get(key, []), old_tabs.get(key, []), MAX_ITEMS_PER_TAB)
        for key in ("models", "company", "degradation", "deals")
    }

    tz_utc8 = timezone(timedelta(hours=8))
    final_result = {
        "providers": sanitize_providers(new_result.get("providers", {}), api_statuses),
        "tabs": merged_tabs,
        "updated_at": datetime.now(tz_utc8).strftime("%Y-%m-%d %H:%M UTC+8"),
        "benchmarks": old_data.get("benchmarks") or DEFAULT_BENCHMARKS,
    }

    with open(NEWS_FILE, "w", encoding="utf-8") as f:
        json.dump(final_result, f, ensure_ascii=False, indent=2)

    counts = {k: len(v) for k, v in merged_tabs.items()}
    print(f"✅ {NEWS_FILE} 增量更新完成！当前各板块条数: {counts}")


if __name__ == "__main__":
    main()
