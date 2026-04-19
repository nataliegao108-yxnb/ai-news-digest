import Anthropic from "@anthropic-ai/sdk";
import { XMLParser } from "fast-xml-parser";
import { writeFileSync, mkdirSync } from "fs";
import { join } from "path";
import cron from "node-cron";

const anthropic = new Anthropic();
const CONCURRENCY = 5;

interface Article {
  title: string;
  link: string;
  pubDate: Date;
  source: string;
  summary: string;
}

interface FeedSource {
  name: string;
  url: string;
}

const FEEDS: FeedSource[] = [
  {
    name: "TechCrunch AI",
    url: "https://techcrunch.com/category/artificial-intelligence/feed/",
  },
  {
    name: "The Verge AI",
    url: "https://www.theverge.com/rss/ai-artificial-intelligence/index.xml",
  },
  {
    name: "Hacker News",
    url: "https://hnrss.org/newest?q=AI&count=30",
  },
];

const TWENTY_FOUR_HOURS = 24 * 60 * 60 * 1000;

function stripHtml(html: string): string {
  return html.replace(/<[^>]*>/g, "").replace(/&[a-z]+;/gi, " ").trim();
}

function extractRawText(description: unknown): string {
  if (!description || typeof description !== "string") return "";
  return stripHtml(description).slice(0, 1000);
}

async function aiSummarize(title: string, rawText: string): Promise<string> {
  if (!rawText) return "";
  const response = await anthropic.messages.create({
    model: "claude-haiku-4-5",
    max_tokens: 120,
    system: [
      {
        type: "text",
        text: "You summarize news articles into exactly one concise Chinese sentence (≤50 characters). Output only the sentence, no punctuation at the end except 。",
        cache_control: { type: "ephemeral" },
      },
    ],
    messages: [
      {
        role: "user",
        content: `Title: ${title}\n\n${rawText}`,
      },
    ],
  });
  const block = response.content[0];
  return block.type === "text" ? block.text.trim() : "";
}

async function runConcurrent<T, R>(
  items: T[],
  limit: number,
  fn: (item: T) => Promise<R>
): Promise<R[]> {
  const results: R[] = new Array(items.length);
  let idx = 0;
  async function worker() {
    while (idx < items.length) {
      const i = idx++;
      results[i] = await fn(items[i]);
    }
  }
  await Promise.all(Array.from({ length: limit }, worker));
  return results;
}

async function fetchFeed(source: FeedSource): Promise<Article[]> {
  const response = await fetch(source.url, {
    headers: { "User-Agent": "ai-news-digest/1.0" },
    signal: AbortSignal.timeout(10_000),
  });

  if (!response.ok) {
    console.error(`[${source.name}] HTTP ${response.status}`);
    return [];
  }

  const xml = await response.text();
  const parser = new XMLParser({ ignoreAttributes: false });
  const parsed = parser.parse(xml);

  const channel = parsed?.rss?.channel ?? parsed?.feed;
  if (!channel) return [];

  const rawItems: unknown[] = Array.isArray(channel.item)
    ? channel.item
    : channel.item
    ? [channel.item]
    : Array.isArray(channel.entry)
    ? channel.entry
    : channel.entry
    ? [channel.entry]
    : [];

  const cutoff = Date.now() - TWENTY_FOUR_HOURS;
  const articles: Article[] = [];

  for (const item of rawItems) {
    if (typeof item !== "object" || item === null) continue;
    const record = item as Record<string, unknown>;

    const title = String(record.title ?? "").trim();
    const link = String(record.link ?? record.guid ?? "").trim();
    const dateStr = String(record.pubDate ?? record.published ?? record.updated ?? "");
    const pubDate = new Date(dateStr);

    if (!title || !link || isNaN(pubDate.getTime())) continue;
    if (pubDate.getTime() < cutoff) continue;

    const description = record.description ?? record.summary ?? record.content ?? "";
    const rawText = extractRawText(description);

    articles.push({ title, link, pubDate, source: source.name, summary: rawText });
  }

  return articles;
}

function formatTime(date: Date): string {
  return date.toISOString().slice(11, 16); // HH:MM UTC
}

function formatDate(date: Date): string {
  return date.toISOString().slice(0, 10);
}

function renderMarkdown(articles: Article[], date: Date): string {
  const bySource = new Map<string, Article[]>();
  for (const article of articles) {
    const list = bySource.get(article.source) ?? [];
    list.push(article);
    bySource.set(article.source, list);
  }

  const lines: string[] = [
    `# AI News Digest — ${formatDate(date)}`,
    "",
    `> 共收录 **${articles.length}** 篇，来自 **${bySource.size}** 个源`,
    "",
  ];

  for (const [sourceName, items] of bySource) {
    lines.push(`## ${sourceName} (${items.length})`);
    lines.push("");
    for (const article of items) {
      lines.push(`### [${article.title}](${article.link})`);
      lines.push(`*${formatTime(article.pubDate)} UTC*`);
      if (article.summary) lines.push(`${article.summary}`);
      lines.push("");
    }
  }

  return lines.join("\n");
}

async function main() {
  console.log("Fetching feeds...");

  const results = await Promise.allSettled(FEEDS.map(fetchFeed));

  const articles: Article[] = [];
  for (let i = 0; i < results.length; i++) {
    const result = results[i];
    if (result.status === "fulfilled") {
      console.log(`[${FEEDS[i].name}] ${result.value.length} articles`);
      articles.push(...result.value);
    } else {
      console.error(`[${FEEDS[i].name}] Failed: ${result.reason}`);
    }
  }

  const seen = new Set<string>();
  const unique = articles.filter((a) => {
    if (seen.has(a.link)) return false;
    seen.add(a.link);
    return true;
  });
  const dedupedCount = articles.length - unique.length;
  if (dedupedCount > 0) console.log(`Deduped ${dedupedCount} duplicate(s)`);
  articles.length = 0;
  articles.push(...unique);

  articles.sort((a, b) => b.pubDate.getTime() - a.pubDate.getTime());

  console.log(`\nGenerating AI summaries for ${articles.length} articles...`);
  let done = 0;
  const summaries = await runConcurrent(articles, CONCURRENCY, async (article) => {
    const s = await aiSummarize(article.title, article.summary);
    process.stdout.write(`\r  ${++done}/${articles.length}`);
    return s;
  });
  for (let i = 0; i < articles.length; i++) {
    articles[i].summary = summaries[i];
  }
  process.stdout.write("\n");

  const now = new Date();
  const markdown = renderMarkdown(articles, now);

  mkdirSync("output", { recursive: true });
  const filename = join("output", `${formatDate(now)}.md`);
  writeFileSync(filename, markdown, "utf8");

  console.log(`\nSaved to ${filename}`);
  console.log(`Total: ${articles.length} articles from ${new Set(articles.map((a) => a.source)).size} sources`);
}

const args = process.argv.slice(2);

if (args.includes("--cron")) {
  console.log("Cron mode: will run every day at 08:00");
  // Run once immediately on startup
  main().catch(console.error);
  // Then schedule daily at 08:00
  cron.schedule("0 8 * * *", () => {
    console.log(`\n[${new Date().toISOString()}] Running scheduled digest...`);
    main().catch(console.error);
  });
} else {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
