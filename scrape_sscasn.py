"""
Headless Playwright scraper & diagnostic runner for SSCASN Daftar Formasi.
Runs the React Fiber extractor inside headless Chromium and writes a full
debug_log.txt + debug_screenshot.png so GitHub Actions runs are easy to inspect.
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from playwright.sync_api import sync_playwright

TARGET_URL = "https://sscasn.bkn.go.id/daftar-formasi/"
OUTPUT_JSON = Path("sscasn_formasi_latest.json")
DEBUG_LOG = Path("debug_log.txt")
DEBUG_SCREENSHOT = Path("debug_screenshot.png")

MAX_WAIT_SECONDS = 60
POLL_INTERVAL_SECONDS = 3

# Exact React Fiber extractor that works in browser DevTools
FIBER_EXTRACTOR_JS = r"""
() => {
  const visited = new WeakSet();
  const candidates = [];

  const checkVal = (val, comp) => {
    if (!val || typeof val !== "object" || val.nodeType) return;
    const arrays = Array.isArray(val)
      ? [val]
      : Object.values(val).filter(v => Array.isArray(v));
    for (const arr of arrays) {
      if (arr.length > 50 && arr[0] && typeof arr[0] === "object") {
        candidates.push({
          component: comp,
          length: arr.length,
          keys: Object.keys(arr[0]),
          data: arr,
        });
      }
    }
  };

  const scanFiber = (fiber) => {
    if (!fiber || visited.has(fiber)) return;
    visited.add(fiber);
    const comp = fiber.type?.name || "Anonymous";
    let hook = fiber.memoizedState, i = 0;
    while (hook && i++ < 50) {
      checkVal(hook.memoizedState, comp);
      hook = hook.next;
    }
    if (fiber.child) scanFiber(fiber.child);
    if (fiber.sibling) scanFiber(fiber.sibling);
  };

  const roots = new Set();
  for (const el of document.querySelectorAll("*")) {
    const key = Object.keys(el).find(k => k.startsWith("__reactFiber$"));
    if (key) {
      let r = el[key];
      while (r.return) r = r.return;
      roots.add(r);
    }
  }
  roots.forEach(scanFiber);

  const unique = [];
  const seen = new Set();
  for (const c of candidates) {
    if (!seen.has(c.data)) {
      seen.add(c.data);
      unique.push(c);
    }
  }
  unique.sort((a, b) => b.length - a.length);

  return {
    reactRootsFound: roots.size,
    candidateSummary: unique.map((u, i) => ({
      index: i,
      component: u.component,
      count: u.length,
      keys: u.keys,
    })),
    topData: unique.length ? unique[0].data : null,
  };
}
"""


class DebugLogger:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.lines: list[str] = []

    def log(self, msg: str) -> None:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        line = f"[{ts}] {msg}"
        self.lines.append(line)
        print(line, flush=True)

    def save(self) -> None:
        self.path.write_text("\n".join(self.lines) + "\n", encoding="utf-8")


def check_runner_geo(logger: DebugLogger) -> None:
    """Log runner outbound IP/country to diagnose Indonesian WAF geo-blocking."""
    try:
        req = urllib.request.Request(
            "https://ipinfo.io/json",
            headers={"User-Agent": "curl/8.0"},
        )
        with urllib.request.urlopen(req, timeout=8) as resp:
            info = json.loads(resp.read().decode("utf-8"))
            logger.log(
                "Runner IP info: "
                f"ip={info.get('ip')}, country={info.get('country')}, "
                f"region={info.get('region')}, org={info.get('org')}"
            )
    except Exception as exc:
        logger.log(f"Runner IP check skipped ({exc})")


def main() -> int:
    logger = DebugLogger(DEBUG_LOG)
    start_ts = time.time()

    logger.log("=== SSCASN Headless Playwright Diagnostic Run ===")
    logger.log(f"Target URL: {TARGET_URL}")
    logger.log(f"GitHub Actions: {os.getenv('GITHUB_ACTIONS', 'false')}")
    check_runner_geo(logger)

    large_responses: list[dict] = []
    console_errors: list[str] = []
    page_errors: list[str] = []
    failed_requests: list[str] = []

    extracted_data = None
    last_summary: list[dict] = []
    react_roots = 0

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(
                headless=True,
                args=[
                    "--disable-blink-features=AutomationControlled",
                    "--no-sandbox",
                    "--disable-dev-shm-usage",
                ],
            )
            context = browser.new_context(
                viewport={"width": 1440, "height": 900},
                locale="id-ID",
                timezone_id="Asia/Jakarta",
                user_agent=(
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/131.0.0.0 Safari/537.36"
                ),
            )
            page = context.new_page()

            # Hide navigator.webdriver flag
            page.add_init_script(
                "Object.defineProperty(navigator, 'webdriver', { get: () => undefined });"
            )

            def on_response(resp) -> None:
                try:
                    ct = resp.headers.get("content-type", "")
                    cl_hdr = resp.headers.get("content-length")
                    size = int(cl_hdr) if cl_hdr and cl_hdr.isdigit() else -1
                    url = resp.url
                    # Record large payloads or JSON/data endpoints (helps spot wreq-python candidates!)
                    is_interesting = (
                        size >= 30_000
                        or "json" in ct.lower()
                        or "formasi" in url.lower()
                        or "api" in url.lower()
                        or "_next/data" in url.lower()
                    )
                    if is_interesting:
                        if size == -1:
                            try:
                                size = len(resp.body())
                            except Exception:
                                size = -1
                        large_responses.append(
                            {
                                "status": resp.status,
                                "size_kb": round(size / 1024, 1) if size >= 0 else -1,
                                "content_type": ct.split(";")[0],
                                "url": url,
                            }
                        )
                except Exception:
                    pass

            page.on("response", on_response)
            page.on(
                "console",
                lambda m: console_errors.append(f"[{m.type}] {m.text}")
                if m.type in ("error", "warning")
                else None,
            )
            page.on("pageerror", lambda err: page_errors.append(str(err)))
            page.on(
                "requestfailed",
                lambda req: failed_requests.append(
                    f"{req.method} {req.url} -> {req.failure}"
                ),
            )

            logger.log("Navigating to target page (timeout=60s)...")
            nav_resp = page.goto(TARGET_URL, wait_until="domcontentloaded", timeout=60_000)
            nav_status = nav_resp.status if nav_resp else None
            logger.log(f"Initial response: status={nav_status}, final_url={page.url}")

            # Wait briefly for network activity to settle (non-fatal if streaming)
            try:
                page.wait_for_load_state("networkidle", timeout=20_000)
                logger.log("Network reached idle state.")
            except Exception:
                logger.log("Network did not reach idle within 20s; continuing to poll React Fiber.")

            title = page.title()
            body_text_sample = (page.inner_text("body") or "")[:400].replace("\n", " ")
            logger.log(f"Page title: {title!r}")
            logger.log(f"Body text snippet: {body_text_sample!r}")

            # Check for common WAF / Cloudflare / Geo-block signals
            waf_markers = [
                "just a moment",
                "attention required",
                "access denied",
                "checking your browser",
                "cf-browser-verification",
                "forbidden",
                "maintenance",
            ]
            lower_blob = (title + " " + body_text_sample).lower()
            hit_markers = [m for m in waf_markers if m in lower_blob]
            if hit_markers:
                logger.log(f"WARNING — Possible WAF/Block detected: {hit_markers}")

            # Poll React Fiber tree until the formation dataset hydrates
            deadline = time.time() + MAX_WAIT_SECONDS
            attempt = 0
            while time.time() < deadline:
                attempt += 1
                result = page.evaluate(FIBER_EXTRACTOR_JS)
                react_roots = result.get("reactRootsFound", 0)
                last_summary = result.get("candidateSummary", [])
                top_data = result.get("topData")

                logger.log(
                    f"Poll #{attempt}: reactRoots={react_roots}, "
                    f"candidates={len(last_summary)}, "
                    f"topCount={len(top_data) if top_data else 0}"
                )

                if top_data and len(top_data) >= 100:
                    extracted_data = top_data
                    break

                time.sleep(POLL_INTERVAL_SECONDS)

            # Always capture a diagnostic screenshot
            page.screenshot(path=str(DEBUG_SCREENSHOT), full_page=False)
            logger.log(f"Saved diagnostic screenshot: {DEBUG_SCREENSHOT}")

            browser.close()

    except Exception as exc:
        logger.log(f"FATAL EXCEPTION: {type(exc).__name__}: {exc}")

    # Log notable network responses (sorted largest first — reveals wreq-python candidates!)
    logger.log(f"--- Notable Network Responses ({len(large_responses)} total, top 20 by size) ---")
    large_responses.sort(key=lambda r: r["size_kb"], reverse=True)
    for r in large_responses[:20]:
        logger.log(
            f"  [{r['status']}] {r['size_kb']:>8} KB | {r['content_type']:<28} | {r['url']}"
        )

    if failed_requests:
        logger.log(f"--- Failed Requests ({len(failed_requests)}, showing up to 15) ---")
        for fr in failed_requests[:15]:
            logger.log(f"  {fr}")

    if console_errors:
        logger.log(f"--- Console Warnings/Errors ({len(console_errors)}, showing up to 15) ---")
        for ce in console_errors[:15]:
            logger.log(f"  {ce}")

    if page_errors:
        logger.log(f"--- Uncaught Page Errors ({len(page_errors)}) ---")
        for pe in page_errors[:10]:
            logger.log(f"  {pe}")

    if last_summary:
        logger.log("--- React Fiber Candidates ---")
        for c in last_summary[:10]:
            logger.log(
                f"  #{c['index']} component={c['component']} count={c['count']} "
                f"keys={', '.join(c['keys'][:10])}"
            )

    elapsed = round(time.time() - start_ts, 2)

    if extracted_data:
        OUTPUT_JSON.write_text(
            json.dumps(extracted_data, ensure_ascii=False),
            encoding="utf-8",
        )
        size_mb = OUTPUT_JSON.stat().st_size / (1024 * 1024)
        total_quota = sum(int(r.get("jumlah") or 0) for r in extracted_data if isinstance(r, dict))
        instansi_count = len({r.get("instansi") for r in extracted_data if isinstance(r, dict)})
        logger.log(
            f"SUCCESS: Extracted {len(extracted_data)} rows "
            f"(quota={total_quota}, instansi={instansi_count}, size={size_mb:.2f} MB) "
            f"in {elapsed}s -> {OUTPUT_JSON}"
        )
        sample = {
            k: (str(v)[:100] + "..." if isinstance(v, str) and len(v) > 100 else v)
            for k, v in extracted_data[0].items()
        }
        logger.log(f"Sample row[0]: {json.dumps(sample, ensure_ascii=False)}")
        logger.save()
        return 0

    logger.log(
        f"FAILED: No formation array (>= 100 rows) found in React Fiber after {elapsed}s "
        f"(reactRoots={react_roots})."
    )
    logger.save()
    return 1


if __name__ == "__main__":
    sys.exit(main())
