import json
import os
import time
from datetime import datetime, timezone, timedelta
import feedparser
import requests
from google import genai
from google.genai import errors, types

# ===== 配置区 =====
# 按优先级排队：主模型堵车 (503) 就自动切下一个
MODEL_CANDIDATES = [
    "gemini-3.8-flash",
    "gemini-3.5-flash-lite",
    "gemini-4-hydrogen",
]
HEADERS = {"User-Agent": "AI-Big-Three-Radar/1.0 (Personal Dashboard)"}

# RSS 情报源（官方博客 + 新闻聚合 + Reddit 社区）
RSS_FEEDS = [
    ("OpenAI Blog", "https://openai.com/news/rss.xml"),
    ("Google AI Blog", "https://blog.google/technology/ai/rss/"),
    ("Anthropic News", "https://news.google.com/rss/search?q=Anthropic+OR+Claude+AI&hl=en-US&gl=US&ceid=US:en"),
    ("AI Deals & Pricing", "https://news.google.com/rss/search?q=(OpenAI+OR+Anthropic+OR+Gemini)+(discount+OR+free+OR+price+drop+OR+credit)&hl=en-US&gl=US&ceid=US:en"),
    ("Reddit OpenAI", "https://www.reddit.com/r/OpenAI/hot/.rss?limit=8"),
    ("Reddit ClaudeAI", "https://www.reddit.com/r/ClaudeAI/hot/.rss?limit=8"),
    ("Reddit Gemini", "https://www.reddit.com/r/GoogleGeminiAI/hot/.rss?limit=8"),
]

# 官方 API 状态页接口
STATUS_ENDPOINTS = {
    "openai": "https://status.openai.com/api/v2/status.json",
    "anthropic": "https://status.anthropic.com/api/v2/status.json",
}

# 权威评测榜兜底基线（后续可接入 HuggingFace CSV 自动更新）
DEFAULT_BENCHMARKS = [
    {"name": "LMArena (综合盲测)", "openai": 1365, "anthropic": 1358, "google": 1372, "unit": "Elo"},
    {"name": "SWE-bench Verified (代码)", "openai": 68.5, "anthropic": 72.4, "google": 66.2, "unit": "%"},
    {"name": "Artificial Analysis (性价比速度)", "openai": 92, "anthropic": 84, "google": 148, "unit": "tok/s"},
]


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
    """抓取所有 RSS 源并提取标题、链接、摘要"""
    items = []
    for source_name, url in RSS_FEEDS:
        try:
            resp = requests.get(url, headers=HEADERS, timeout=12)
            feed = feedparser.parse(resp.content)
            for entry in feed.entries[:6]:
                items.append({
                    "source": source_name,
                    "title": entry.get("title", "").strip(),
                    "link": entry.get("link", "").strip(),
                    "published": entry.get("published", "")[:25],
                    "snippet": entry.get("summary", "")[:240],
                })
        except Exception as e:
            print(f"[WARN] RSS 抓取失败 ({source_name}): {e}")
    return items


def analyze_with_gemini(raw_items, api_statuses):
    """一次性调用 Gemini 完成分类、去重、降智评估与一句话中文总结（带重试与备用模型切换）"""
    client = genai.Client()  # 自动读取环境变量 GEMINI_API_KEY

    prompt = f"""
你是一个专门追踪 AI 御三家（OpenAI、Anthropic/Claude、Google/Gemini）的情报分析员。
请阅读下面抓取到的原始资讯列表，过滤掉无意义的水贴、重复新闻和纯广告，输出严格符合以下 JSON 结构的数据（所有标题和总结请用简洁自然的中文）：

{{
  "providers": {{
    "openai": {{"latest_model": "当前最新主力模型名", "api_status": "{api_statuses['openai']}", "degradation_level": "low|medium|high"}},
    "anthropic": {{"latest_model": "当前最新主力模型名", "api_status": "{api_statuses['anthropic']}", "degradation_level": "low|medium|high"}},
    "google": {{"latest_model": "当前最新主力模型名", "api_status": "{api_statuses['google']}", "degradation_level": "low|medium|high"}}
  }},
  "tabs": {{
    "models": [
      {{"provider": "openai|anthropic|google", "title": "中文标题", "ai_summary": "一句话核心总结（40字内）", "source": "来源名", "url": "原链接", "date": "日期", "tag": "新模型|更新|传闻"}}
    ],
    "company": [
      {{"provider": "openai|anthropic|google", "title": "中文标题", "ai_summary": "一句话核心总结（40字内）", "source": "来源名", "url": "原链接", "date": "日期", "tag": "高管|政策|争议"}}
    ],
    "degradation": [
      {{"provider": "openai|anthropic|google", "title": "中文标题", "ai_summary": "一句话吐槽或波动总结", "source": "来源名", "url": "原链接", "date": "日期", "severity": "low|medium|high"}}
    ],
    "deals": [
      {{"provider": "openai|anthropic|google", "title": "中文标题", "ai_summary": "一句话说明怎么薅羊毛/降价幅度", "source": "来源名", "url": "原链接", "date": "日期", "tag": "降价|免费额度|优惠"}}
    ]
  }}
}}

要求：
1. 每个板块最多保留最值得看的 6 条，宁缺毋滥；如果某个板块实在没有真实情报，返回空数组 []，严禁编造假链接。
2. degradation_level 根据社区吐槽“变蠢/降智/限流/报错”的密集程度判断。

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
    api_statuses = fetch_api_status()
    raw_items = fetch_raw_rss()
    print(f"📦 共抓到 {len(raw_items)} 条原始条目，正在呼叫 Gemini 整理...")

    result = analyze_with_gemini(raw_items, api_statuses)

    # 补充更新时间（UTC+8 马来西亚/北京时间）与评测榜数据
    tz_utc8 = timezone(timedelta(hours=8))
    result["updated_at"] = datetime.now(tz_utc8).strftime("%Y-%m-%d %H:%M UTC+8")
    result["benchmarks"] = DEFAULT_BENCHMARKS

    with open("news.json", "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)

    print("✅ news.json 更新完成！")


if __name__ == "__main__":
    main()
