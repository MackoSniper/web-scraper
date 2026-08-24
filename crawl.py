import aiohttp  # pyright: ignore[reportMissingImports, reportMissingModuleSource]
import asyncio
from urllib.parse import urlsplit, urljoin
from bs4 import BeautifulSoup, Tag # type: ignore
from typing import TypedDict

class PageData(TypedDict):
    url: str
    heading: str
    first_paragraph: str
    outgoing_links: list[str]
    image_urls: list[str]


class AsyncCrawler:
    def __init__(self, base_url: str, max_concurrency: int = 3, max_pages: int = 10) -> None:
        self.base_url = base_url
        self.base_domain = urlsplit(base_url).netloc
        self.page_data: dict[str, PageData] = {}
        self.lock = asyncio.Lock()
        self.max_concurrency = max_concurrency
        self.semaphore = asyncio.Semaphore(self.max_concurrency)
        self.session: aiohttp.ClientSession | None = None
        self.max_pages = max_pages
        self.should_stop = False
        self.all_tasks = set()


    async def __aenter__(self):
        self.session = aiohttp.ClientSession()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.session.close()

    async def add_page_visit(self, normalized_url):
        async with self.lock:
            if self.should_stop:
                return False

            if len(self.page_data) >= self.max_pages:
                self.should_stop = True
                print("Reached maximum number of pages to crawl.")
                for task in self.all_tasks:
                    task.cancel()
                return False

            if normalized_url not in self.page_data:
                return True
            return False

    async def get_html(self, url):
        async with self.session.get(url, headers={"User-Agent": "Brave Browser"}) as response:
            if response.status > 399:
                raise Exception(f"Failed to fetch {url}: {response.status}")
            content_type = response.headers.get("Content-Type", "")
            if "text/html" not in content_type:
                raise Exception(f"Failed to fetch {url}: {content_type}")
            html = await response.text()
            if html == "":
                raise Exception(f"Failed to fetch {url}: empty response")
            return html

    async def crawl_page(self, current_url):
        try:
            if self.should_stop:
                return

            if urlsplit(self.base_url).netloc != urlsplit(current_url).netloc:
                return

            normalized_url = normalize_url(current_url)
            is_new_page = await self.add_page_visit(normalized_url)
            if not is_new_page:
                return

            async with self.semaphore:
                try:
                    html = await self.get_html(current_url)
                except Exception as e:
                    print(f"error crawling {current_url}: {e}")
                    return

            print(f"crawling: {current_url}")
            extracted_data = extract_page_data(html, current_url)

            async with self.lock:
                self.page_data[normalized_url] = extracted_data

            next_urls = extracted_data["outgoing_links"]

            tasks = []
            for next_url in next_urls:
                task = asyncio.create_task(self.crawl_page(next_url))
                tasks.append(task)
                self.all_tasks.add(task)
                task.add_done_callback(self.all_tasks.discard)
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            return

    async def crawl(self) -> dict[str, PageData]:
        await self.crawl_page(self.base_url)
        return self.page_data


async def crawl_site_async(base_url: str, max_concurrency: int = 3, max_pages: int = 10) -> dict[str, PageData]:
    async with AsyncCrawler(base_url, max_concurrency=max_concurrency, max_pages=max_pages) as crawler:
        return await crawler.crawl()


def normalize_url(url: str) -> str:
    parsed_url = urlsplit(url)
    full_path = f"{parsed_url.netloc}{parsed_url.path}"
    full_path = full_path.rstrip("/")
    return full_path.lower()


def get_heading_from_html(html: str) -> str:
    soup = BeautifulSoup(html, "html.parser")
    h_tag = soup.find("h1") or soup.find("h2")
    return h_tag.get_text(strip=True) if isinstance(h_tag, Tag) else ""


def get_first_paragraph_from_html(html: str) -> str:
    soup = BeautifulSoup(html, "html.parser")

    main_section = soup.find("main")
    if isinstance(main_section, Tag):
        first_p = main_section.find("p")
    else:
        first_p = soup.find("p")

    return first_p.get_text(strip=True) if isinstance(first_p, Tag) else ""


def get_urls_from_html(html, base_url):
    soup = BeautifulSoup(html, "html.parser")
    list_of_urls = []
    for a_tag in soup.find_all("a", href=True):
        resolved = urljoin(base_url, a_tag["href"])
        if urlsplit(resolved).scheme in ("http", "https"):
            list_of_urls.append(resolved)
    return list_of_urls


def get_images_from_html(html, base_url):
    soup = BeautifulSoup(html, "html.parser")
    list_of_images = []
    for img_tag in soup.find_all("img", src=True):
        resolved = urljoin(base_url, img_tag["src"])
        if urlsplit(resolved).scheme in ("http", "https"):
            list_of_images.append(resolved)
    return list_of_images


def extract_page_data(html: str, page_url: str):
    return PageData(
        url=page_url,
        heading=get_heading_from_html(html),
        first_paragraph=get_first_paragraph_from_html(html),
        outgoing_links=get_urls_from_html(html, page_url),
        image_urls=get_images_from_html(html, page_url)
    )
