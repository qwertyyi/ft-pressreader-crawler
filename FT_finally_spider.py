"""
FT PressReader 高稳定版爬虫（最终修复版 + TXT输出）
=========================================================
特性：
- DOM稳定提取文章ID（滚动累积，不再依赖API listener）
- API获取正文
- 图片URL从页面DOM提取（解决懒加载）
- 图片下载按索引对齐（保证图文顺序）
- 并发下载但保持顺序
- checkpoint断点续爬
- 自动跳过已完成文章
- 多日期批量爬取
- 输出JSON和TXT文件（与整合版目录一致）
"""

import argparse
import json
import logging
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field, asdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Set

import httpx
from playwright.sync_api import sync_playwright, Page


# =========================================================
# 日志
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("ft_pressreader.log", encoding="utf-8", mode="w"),
    ],
)

logger = logging.getLogger(__name__)


# =========================================================
# 数据结构
# =========================================================

@dataclass
class ImageInfo:
    caption: str = ""
    file_path: str = ""
    image_url: str = ""


@dataclass
class ArticleMetadata:
    id: str
    title: str
    content: str = ""
    content_length: int = 0
    timestamp: str = ""
    local_images_info: List[ImageInfo] = field(default_factory=list)
    raw_data: Optional[dict] = None

    def to_dict(self, include_raw=False):
        d = asdict(self)
        if not include_raw:
            d.pop("raw_data", None)
        return d


# =========================================================
# 主爬虫
# =========================================================

class FTPressReaderSpider:

    def __init__(self, date_str: str):
        self.date_str = date_str
        self.output_dir = Path("ft_crawl_output")
        self.output_dir.mkdir(exist_ok=True)

        self.month_str = f"{date_str[:4]}-{date_str[4:6]}"
        self.month_dir = self.output_dir / self.month_str
        self.month_dir.mkdir(parents=True, exist_ok=True)

        self.target_url = f"https://ft.pressreader.com/v99c{date_str}00000000001001/textview"
        self.proxy = "http://127.0.0.1:7897"
        self.chrome_copy_dir = (
            "/Users/Zhuanz/Library/Application Support/Google/Chrome_副本"
        )

        self.current_token: Optional[str] = None
        self.page: Optional[Page] = None
        self.playwright = None
        self.context = None

        self.articles: Dict[str, ArticleMetadata] = {}
        self.processed_ids: Set[str] = set()
        self.all_ids: Set[str] = set()          # 累积文章ID集合

        self.checkpoint_file = self.month_dir / f"checkpoint_{date_str}.txt"

        logger.info(f"Spider 初始化完成: {date_str}")

    # =====================================================
    # 工具
    # =====================================================

    @staticmethod
    def clean_text(text: str):
        if not text:
            return ""
        text = text.replace("\u00ad", "")
        text = text.replace("&shy;", "")
        text = text.replace("&nbsp;", " ")
        return text.strip()

    # =====================================================
    # checkpoint
    # =====================================================
    def _load_checkpoint(self):
        """从 checkpoint 文件读取已处理的文章 ID（存储格式：日期+ID）"""
        if not self.checkpoint_file.exists():
            return
        with open(self.checkpoint_file, "r", encoding="utf-8") as f:
            for line in f:
                full = line.strip()
                if not full:
                    continue
                # 去掉前8位日期，保留纯文章ID
                if len(full) > 8:
                    aid = full[8:]  # 例如 "200912072820..." -> "2820..."
                    self.processed_ids.add(aid)
        logger.info(f"从 checkpoint 加载了 {len(self.processed_ids)} 个已处理文章 ID")

    def _save_checkpoint(self, article_id: str):
        """保存文章 ID 到 checkpoint 文件（带日期前缀）"""
        with open(self.checkpoint_file, "a", encoding="utf-8") as f:
            f.write(f"{self.date_str}{article_id}\n")

    # =====================================================
    # 浏览器
    # =====================================================

    def setup_browser(self):
        playwright = sync_playwright().start()
        context = playwright.chromium.launch_persistent_context(
            user_data_dir=self.chrome_copy_dir,
            headless=False,
            channel="chrome",
            viewport={"width": 1600, "height": 1000},
            args=["--disable-blink-features=AutomationControlled"]
        )
        page = context.new_page()
        self.playwright = playwright
        self.context = context
        self.page = page

    # =====================================================
    # token监听
    # =====================================================

    def install_token_listener(self):
        def handle_request(request):
            if "/services/v1/articles/" not in request.url:
                return
            auth = request.headers.get("authorization")
            if auth and auth.startswith("Bearer "):
                self.current_token = auth.replace("Bearer ", "")
                logger.info("✓ 获取Token成功")
        self.page.on("request", handle_request)

    # =====================================================
    # 打开页面
    # =====================================================

    def login(self):
        logger.info("打开 textview 页面...")
        self.page.goto(self.target_url, wait_until="domcontentloaded", timeout=60000)
        self.page.wait_for_timeout(5000)
        logger.info("页面加载完成")

    # =====================================================
    # 收集文章ID（修复版：滚动累积，直到稳定）
    # =====================================================

    def collect_article_ids(self) -> List[str]:
        """
        稳定版文章ID收集
        解决：
        1. FT 虚拟列表导致 article DOM 被回收
        2. 滚动后文章数量减少
        3. API listener 不稳定
        """
        self.all_ids.clear()
        logger.info("开始滚动页面收集文章ID")

        stable_rounds = 0
        last_total = 0

        for i in range(80):
            # 当前DOM中的 article
            ids = self.page.evaluate("""
            () => {
                const articles = [...document.querySelectorAll('article[data-articleid]')];
                return articles
                    .map(a => a.getAttribute('data-articleid'))
                    .filter(Boolean);
            }
            """)

            # 累积（关键）
            for aid in ids:
                self.all_ids.add(str(aid))

            after = len(self.all_ids)
            logger.info(f"第{i+1}次滚动 | 当前DOM:{len(ids)} | 累积:{after}")

            # 判断稳定
            if after == last_total:
                stable_rounds += 1
            else:
                stable_rounds = 0

            last_total = after

            # 连续6轮不增长
            if stable_rounds >= 6:
                logger.info("文章ID已稳定")
                break

            # 缓慢滚动
            self.page.mouse.wheel(0, 2500)
            # 等待虚拟列表渲染
            self.page.wait_for_timeout(1800)

        logger.info(f"最终收集到 {len(self.all_ids)} 个文章ID")
        return list(self.all_ids)

    # =====================================================
    # 获取正文（API）
    # =====================================================

    def fetch_single_article(self, article_id: str):
        if not self.current_token:
            logger.error("Token为空")
            return None

        url = (f"https://ingress.pressreader.com/services/v1/articles/{article_id}/"
               f"?articleFields=4095&confirm=true&isHyphenated=true")

        cookies = {}
        for c in self.context.cookies():
            cookies[c["name"]] = c["value"]

        try:
            with httpx.Client(proxy=self.proxy, timeout=30, verify=False, follow_redirects=True) as client:
                resp = client.get(
                    url,
                    headers={
                        "authorization": f"Bearer {self.current_token}",
                        "referer": "https://ft.pressreader.com/",
                        "origin": "https://ft.pressreader.com",
                        "user-agent": self.page.evaluate("() => navigator.userAgent"),
                    },
                    cookies=cookies,
                )
                logger.info(f"HTTP {resp.status_code} | {article_id}")
                if resp.status_code != 200:
                    return None
                return resp.json()
        except Exception as e:
            logger.warning(f"获取正文失败: {e}")
            return None

    # =====================================================
    # 正文提取（纯文本）
    # =====================================================

    def extract_content(self, data: dict):
        parts = []
        for p in data.get("paragraphs", []):
            if p.get("type") == "text":
                text = self.clean_text(p.get("text", ""))
                if text:
                    parts.append(text)
        return "\n\n".join(parts)

    # =====================================================
    # 从页面提取图片URL（解决懒加载）
    # =====================================================

    def extract_image_urls_from_page(self) -> List[str]:
        """
        提取当前文章页面所有图片URL
        解决：
        1. lazy load
        2. 图片未渲染
        3. DOM未完全加载
        """
        # 强制滚到底部触发 lazy load
        self.page.evaluate("""
        () => {
            window.scrollTo(0, document.body.scrollHeight);
        }
        """)
        self.page.wait_for_timeout(2000)

        imgs = self.page.evaluate("""
        () => {
            const urls = [...document.querySelectorAll("img[src*='t.prcdn.co/img']")]
                .map(img => img.src)
                .filter(Boolean);
            return [...new Set(urls)];
        }
        """)
        logger.info(f"从页面提取到 {len(imgs)} 张图片URL")
        return imgs

    # =====================================================
    # 下载图片（按索引对齐，保证顺序）
    # =====================================================

    def download_images_from_page(
        self,
        article_id: str,
        data: dict,
        page_img_urls: List[str]
    ) -> List[ImageInfo]:
        paragraphs = data.get("paragraphs", [])
        image_entries = [p for p in paragraphs if p.get("type") == "image"]

        logger.info(f"正文 image paragraph 数量: {len(image_entries)}")
        logger.info(f"页面图片 URL 数量: {len(page_img_urls)}")

        if not image_entries or not page_img_urls:
            return []

        image_dir = self.output_dir / "images" / article_id
        image_dir.mkdir(parents=True, exist_ok=True)

        cookies = {}
        for c in self.page.context.cookies():
            cookies[c["name"]] = c["value"]
        cookie_str = "; ".join([f"{k}={v}" for k, v in cookies.items()])

        headers_template = {
            "referer": f"https://ft.pressreader.com/v99c/{self.date_str}/{article_id}",
            "user-agent": self.page.evaluate("() => navigator.userAgent"),
            "cookie": cookie_str,
            "accept": "image/webp,image/*,*/*;q=0.8",
        }

        # 固定长度数组，保证顺序
        result_images = [None] * len(image_entries)

        def download_one(idx, entry, img_url):
            try:
                with httpx.Client(proxy=self.proxy, timeout=30, verify=False) as client:
                    resp = client.get(img_url, headers=headers_template)
                    if resp.status_code != 200:
                        logger.warning(f"图片下载失败: {resp.status_code}")
                        return idx, None

                    ext = "webp"
                    ct = resp.headers.get("content-type", "")
                    if "jpeg" in ct or "jpg" in ct:
                        ext = "jpg"
                    elif "png" in ct:
                        ext = "png"

                    filepath = image_dir / f"{idx+1}.{ext}"
                    with open(filepath, "wb") as f:
                        f.write(resp.content)

                    caption = self.clean_text(entry.get("caption", ""))
                    logger.info(f"✓ 图片下载成功: {filepath.name}")
                    return idx, ImageInfo(
                        caption=caption,
                        file_path=str(filepath),
                        image_url=img_url
                    )
            except Exception as e:
                logger.warning(f"图片下载异常: {e}")
            return idx, None

        max_count = min(len(image_entries), len(page_img_urls))

        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = []
            for idx in range(max_count):
                img_url = page_img_urls[idx]
                if img_url.startswith("//"):
                    img_url = "https:" + img_url
                futures.append(executor.submit(download_one, idx, image_entries[idx], img_url))

            for future in as_completed(futures):
                idx, img_info = future.result()
                if img_info:
                    result_images[idx] = img_info

        # 保持正文顺序，过滤None
        result_images = [x for x in result_images if x is not None]
        logger.info(f"✓ 最终成功下载 {len(result_images)} 张图片")
        return result_images

    # =====================================================
    # 处理文章（保存元数据）
    # =====================================================

    def process_article(self, data: dict, images: List[ImageInfo]):
        aid = str(data.get("id"))
        if aid in self.processed_ids:
            return

        title = self.clean_text(data.get("title", "N/A"))
        content = self.extract_content(data)

        metadata = ArticleMetadata(
            id=aid,
            title=title,
            content=content,
            content_length=len(content),
            timestamp=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            local_images_info=images,
            raw_data=data,
        )
        self.articles[aid] = metadata
        self.processed_ids.add(aid)
        self._save_checkpoint(aid)
        logger.info(f"✓ 已处理: {title[:60]}")

    # =====================================================
    # 保存最终JSON和TXT（保留图文顺序 + TXT纯文本）
    # =====================================================

    def save(self):
        logger.info("保存JSON和TXT")

        # ---------- 加载已有 JSON（如果存在）----------
        output_file = self.month_dir / f"ft_{self.date_str}_articles.json"
        existing_articles = []
        existing_ids = set()
        if output_file.exists():
            try:
                with open(output_file, "r", encoding="utf-8") as f:
                    existing_articles = json.load(f)
                for art in existing_articles:
                    # 从 url 中提取文章 ID（最后一段）
                    url = art.get("url", "")
                    aid = url.split("/")[-1] if url else ""
                    if aid:
                        existing_ids.add(aid)
                logger.info(f"加载已有 JSON，共 {len(existing_articles)} 篇")
            except Exception as e:
                logger.warning(f"读取已有 JSON 失败: {e}")

        # ---------- 构建本次新增文章 ----------
        new_articles = []
        for aid, meta in self.articles.items():
            if aid in existing_ids:
                continue  # 跳过已存在的
            raw = meta.raw_data

            # 作者处理（保留 None）
            author = raw.get("author")
            if author is None or author == "":
                authors_list = raw.get("authors")
                if authors_list:
                    author_names = [a.get("name", "") for a in authors_list if a.get("name")]
                    author = ", ".join(author_names) if author_names else None
                else:
                    author = None

            article_type = raw.get("articleType", "")
            if not article_type:
                article_type = raw.get("issue", {}).get("sectionName", "")

            paragraphs = raw.get("paragraphs", [])
            contents = []
            image_idx = 0
            inside_index = 1
            for p in paragraphs:
                ptype = p.get("type")
                if ptype == "text":
                    text = self.clean_text(p.get("text", ""))
                    if text:
                        contents.append({
                            "content": text,
                            "content_type": "text",
                            "inside_index": str(inside_index),
                            "file_path": ""
                        })
                        inside_index += 1
                elif ptype == "image":
                    img_info = None
                    if image_idx < len(meta.local_images_info):
                        img_info = meta.local_images_info[image_idx]
                    contents.append({
                        "content": self.clean_text(p.get("caption", "")),
                        "content_type": "image",
                        "inside_index": str(inside_index),
                        "file_path": img_info.file_path if img_info else "",
                        "image_url": img_info.image_url if img_info else ""
                    })
                    image_idx += 1
                    inside_index += 1

            new_articles.append({
                "url": f"https://ft.pressreader.com/v99c/{self.date_str}/{aid}",
                "title": meta.title,
                "author": author,
                "article_type": article_type,
                "report_time": raw.get("date", ""),
                "contents": contents
            })

        # ---------- 合并并保存 ----------
        if existing_articles or new_articles:
            merged = existing_articles + new_articles
            with open(output_file, "w", encoding="utf-8") as f:
                json.dump(merged, f, ensure_ascii=False, indent=2)
            logger.info(f"✓ JSON已保存: {output_file} (原有 {len(existing_articles)} 篇 + 新增 {len(new_articles)} 篇)")
        else:
            logger.warning("没有可保存的文章，JSON 文件未更新")

        # ---------- 保存 TXT（不变）----------
        txt_dir = self.month_dir / f"txt_{self.date_str}"
        txt_dir.mkdir(parents=True, exist_ok=True)
        for aid, meta in self.articles.items():
            safe_title = meta.title.replace("/", "_").replace("\\", "_")[:80]
            txt_file = txt_dir / f"{aid}_{safe_title}.txt"
            with open(txt_file, "w", encoding="utf-8") as f:
                f.write(meta.title + "\n")
                f.write("=" * 80 + "\n\n")
                f.write(meta.content)
        logger.info(f"✓ TXT已保存至: {txt_dir}")

    # =====================================================
    # 主运行流程
    # =====================================================

    def run(self):
        try:
            self._load_checkpoint()
            self.setup_browser()
            self.install_token_listener()
            self.login()

            # 1. 收集所有文章ID
            all_ids = self.collect_article_ids()
            if not all_ids:
                logger.error("没有收集到文章ID")
                return

            # 2. 过滤已完成的
            remain_ids = [aid for aid in all_ids if aid not in self.processed_ids]
            logger.info(f"待处理文章: {len(remain_ids)}")

            success = 0
            for idx, aid in enumerate(remain_ids, 1):
                logger.info(f"[{idx}/{len(remain_ids)}] {aid}")

                # 获取正文API数据
                data = self.fetch_single_article(aid)
                if not data:
                    continue

                # 打开文章详情页
                article_url = f"https://ft.pressreader.com/v99c/{self.date_str}/{aid}"
                logger.info(f"跳转到文章页: {article_url}")
                self.page.goto(article_url, wait_until="domcontentloaded", timeout=30000)
                self.page.wait_for_timeout(3000)

                # 提取页面中的图片URL（懒加载后的真实URL）
                img_urls = self.extract_image_urls_from_page()
                # 下载图片（保持顺序）
                images = self.download_images_from_page(aid, data, img_urls)

                # 处理文章元数据
                self.process_article(data, images)
                success += 1
                time.sleep(0.3)

            logger.info(f"完成: {success}/{len(remain_ids)}")
            # 仅当有新文章时才保存（避免空覆盖）
            if success > 0:
                self.save()
            else:
                logger.info("没有新文章，跳过保存")

        finally:
            if self.context:
                self.context.close()
            if self.playwright:
                self.playwright.stop()
            logger.info("浏览器已关闭")


# =========================================================
# 多日期批量运行
# =========================================================

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args()

    start_dt = datetime.strptime(args.start, "%Y%m%d")
    end_dt = datetime.strptime(args.end, "%Y%m%d")
    current = start_dt

    while current <= end_dt:
        date_str = current.strftime("%Y%m%d")
        logger.info("=" * 80)
        logger.info(f"开始处理: {date_str}")
        logger.info("=" * 80)

        spider = FTPressReaderSpider(date_str)
        try:
            spider.run()
        except Exception as e:
            logger.exception(f"日期失败: {date_str} | {e}")

        current += timedelta(days=1)
        time.sleep(3)


if __name__ == "__main__":
    main()