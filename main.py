import argparse
import asyncio
import sys
from crawl import crawl_site_async
from json_report import write_json_report

async def main():
    parser = argparse.ArgumentParser(description="Crawl a website and extract page data.")
    parser.add_argument("base_url", help="the URL to start crawling from")
    parser.add_argument("max_concurrency", type=int, nargs="?", default=3, help="max number of concurrent requests (default: 3)")
    parser.add_argument("max_pages", type=int, nargs="?", default=10, help="max number of pages to crawl (default: 10)")
    args = parser.parse_args()

    print(f"starting crawl: {args.base_url}")

    try:
        page_data = await crawl_site_async(
            args.base_url,
            max_concurrency=args.max_concurrency,
            max_pages=args.max_pages,
        )
    except Exception as e:
        print(f"crawl failed: {e}")
        sys.exit(1)

    print("Crawl complete.")
    write_json_report(page_data)


if __name__ == "__main__":
    asyncio.run(main())
