import traceback
from typing import Optional

import httpx
from scrapy import signals
from scrapy.exceptions import IgnoreRequest
from scrapy.http import HtmlResponse
from scrapy.http.headers import Headers
from scrapy.utils.python import to_bytes
from twisted.internet.threads import deferToThread

try:
    from curl_cffi import requests as curl_requests
except ImportError:  # pragma: no cover - optional dependency
    curl_requests = None

from core.services import CrawlHelpers, BasePubSupService


class PlaywrightMiddleware:
    def __init__(
        self,
        helpers: CrawlHelpers,
        pubsub_service: BasePubSupService,
        playwright_server: str,
        playwright_api_key: str = None,
    ):
        self.helpers = helpers
        self.pubsub_service = pubsub_service
        self.playwright_server = playwright_server
        self.playwright_api_key = playwright_api_key
        self.is_active = bool(self.helpers.wait_time > 0)

    @classmethod
    def from_crawler(cls, crawler):
        # Initialize the middleware
        playwright_server = crawler.settings.get("PLAYWRIGHT_SERVER")
        playwright_api_key = crawler.settings.get("PLAYWRIGHT_API_KEY")
        return cls(
            helpers=crawler.spider.helpers,
            pubsub_service=crawler.spider.pubsub_service,
            playwright_server=playwright_server,
            playwright_api_key=playwright_api_key,
        )

    async def process_request(self, request, spider):
        if not self.is_active:
            self.pubsub_service.send_feed(
                "Playwright middleware is not active", feed_type="warning"
            )
            return

        # Check if the URL is a JavaScript file
        if not self.playwright_server:
            spider.logger.info("Playwright server is not configured")
            self.pubsub_service.send_feed(
                "Playwright server is not configured", feed_type="error"
            )
            return

        if "skip_playwright" in request.meta and request.meta["skip_playwright"]:
            spider.logger.info("Skipping Playwright for request: %s", request.url)
            return

        payload = {
            "url": request.url,
            "block_media": False,
            "wait_after_load": self.helpers.wait_time,
            "timeout": self.helpers.timeout,
            "user_agent": request.headers.get("User-Agent", b"").decode("utf-8"),
            "accept_cookies_selector": self.helpers.accept_cookies_selector,
            "locale": self.helpers.locale,
            "extra_headers": self.helpers.extra_headers,
            "actions": self.helpers.actions,
        }
        proxy = request.meta.get("proxy_object", None)
        if proxy:
            payload["proxy"] = proxy
        headers = {
            "X-Api-Key": self.playwright_api_key,
            "Content-Type": "application/json",
        }

        async with httpx.AsyncClient() as client:
            try:
                response = await client.post(
                    self.playwright_server + "/html",
                    headers=headers,
                    json=payload,
                    timeout=self.helpers.timeout
                    / 1000,  # Convert ms to seconds if needed
                )
                if response.status_code == 500:
                    error_data = response.json()
                    raise Exception(error_data.get("error", error_data))

                response.raise_for_status()

                data = response.json()

                if data["status_code"] > 299:
                    self.pubsub_service.send_feed(
                        f"Playwright request failed for {request.url}: {data.get('error', 'Unknown error')}",
                        feed_type="error",
                    )
                    raise None

                request.meta["playwright"] = True
                request.meta["attachments"] = [
                    {
                        "content": attachment["content"],
                        "type": attachment["type"],
                        "filename": "Screenshot.{}".format(
                            "png" if attachment["type"] == "screenshot" else "pdf"
                        ),
                    }
                    for attachment in data.get("attachments", [])
                ]
                return HtmlResponse(
                    url=request.url,
                    body=data["html"],
                    status=data["status_code"],
                    request=request,
                    encoding="utf-8",
                )
            except httpx.RequestError as e:
                spider.logger.error(f"Error processing request: {e}")
                # print traceback
                traceback.print_exc()

                self.pubsub_service.send_feed(
                    f"Failed to process request {request.url}. "
                    "This may be due to a network issue or the server being unavailable.",
                    feed_type="error",
                )

                return None


class LimitRequestsMiddleware:
    def __init__(self, max_requests):
        self.max_requests = max_requests

    @classmethod
    def from_crawler(cls, crawler):
        # you can set in settings.py: MAX_REQUESTS = 20
        max_requests = crawler.settings.getint("MAX_REQUESTS", 20)
        mw = cls(max_requests=max_requests)

        # connect to spider_opened so we can reset counter per spider
        crawler.signals.connect(mw.spider_opened, signal=signals.spider_opened)
        return mw

    def spider_opened(self, spider):
        self.dispatched = 0

    def process_request(self, request, spider):
        if "robots.txt" in request.url:
            return None
        if "robot.txt" in request.url:
            return None
        if self.dispatched >= self.max_requests:
            raise IgnoreRequest("Maximum requests reached")

        self.dispatched += 1
        return None  # let it continue

    def process_response(self, request, response, spider):
        return response

    def process_exception(self, request, exception, spider):
        return None


class CurlCFFIDownloaderMiddleware:
    """Downloader middleware that leverages curl-cffi for impersonated requests."""

    def __init__(
        self,
        crawler,
        enabled: bool,
        default_impersonate: Optional[str],
        default_timeout: Optional[float],
        default_allow_redirects: bool,
        default_verify: bool,
    ):
        self.crawler = crawler
        self.global_enabled = enabled
        self.default_impersonate = default_impersonate
        self.default_timeout = default_timeout
        self.default_allow_redirects = default_allow_redirects
        self.default_verify = default_verify
        self._missing_dependency_reported = False

    @classmethod
    def from_crawler(cls, crawler):
        settings = crawler.settings
        return cls(
            crawler=crawler,
            enabled=settings.getbool("CURL_CFFI_ENABLED"),
            default_impersonate=settings.get("CURL_CFFI_IMPERSONATE"),
            default_timeout=settings.get("CURL_CFFI_TIMEOUT"),
            default_allow_redirects=settings.getbool("CURL_CFFI_ALLOW_REDIRECTS", True),
            default_verify=settings.getbool("CURL_CFFI_VERIFY", True),
        )

    def process_request(self, request, spider):
        should_use = request.meta.get("use_curl_cffi")
        if should_use is None:
            should_use = self.global_enabled

        if not should_use:
            return None

        if curl_requests is None:
            if not self._missing_dependency_reported:
                spider.logger.warning(
                    "curl_cffi is not installed; falling back to Scrapy downloader."
                )
                self._missing_dependency_reported = True
            return None

        return deferToThread(self._download, request, spider)

    def _download(self, request, spider):
        impersonate = request.meta.get("curl_cffi_impersonate") or self.default_impersonate
        timeout = request.meta.get("curl_cffi_timeout")
        if timeout is None:
            timeout = request.meta.get("download_timeout") or self.default_timeout

        allow_redirects = request.meta.get("curl_cffi_allow_redirects")
        if allow_redirects is None:
            allow_redirects = self.default_allow_redirects

        verify = request.meta.get("curl_cffi_verify")
        if verify is None:
            verify = self.default_verify

        headers = request.headers.to_unicode_dict()
        data = request.body if request.method not in {"GET", "HEAD"} else None
        cookies = request.cookies if request.cookies else None
        proxies = self._build_proxies(request)

        request_kwargs = {
            "method": request.method,
            "url": request.url,
            "headers": headers,
            "cookies": cookies,
            "data": data,
            "allow_redirects": allow_redirects,
            "verify": verify,
        }

        if timeout is not None:
            request_kwargs["timeout"] = timeout

        if proxies:
            request_kwargs["proxies"] = proxies

        if impersonate:
            request_kwargs["impersonate"] = impersonate

        try:
            response = curl_requests.request(**request_kwargs)
        except Exception as exc:  # pragma: no cover - network errors are runtime specific
            spider.logger.error(
                "curl-cffi request failed for %s: %s", request.url, exc, exc_info=True
            )
            raise

        scrapy_headers = Headers()
        for key, value in response.headers.items():
            if isinstance(value, (list, tuple)):
                for item in value:
                    scrapy_headers.appendlist(to_bytes(key), to_bytes(item))
            else:
                scrapy_headers.appendlist(to_bytes(key), to_bytes(value))

        request.meta["curl_cffi"] = True
        self.crawler.stats.inc_value("curl_cffi/response_count")

        return HtmlResponse(
            url=response.url,
            status=response.status_code,
            headers=scrapy_headers,
            body=response.content,
            encoding=response.encoding or "utf-8",
            request=request,
        )

    @staticmethod
    def _build_proxies(request):
        proxy = request.meta.get("proxy_object")
        if not proxy:
            return None

        auth = ""
        username = proxy.get("username")
        password = proxy.get("password")
        if username:
            auth = username
            if password:
                auth += f":{password}"
        elif password:
            auth = password

        if auth:
            auth += "@"

        host = proxy.get("host")
        port = proxy.get("port")
        proxy_type = proxy.get("type", "http")
        if not host or not port:
            return None

        proxy_url = f"{proxy_type}://{auth}{host}:{port}"
        return {"http": proxy_url, "https": proxy_url}
