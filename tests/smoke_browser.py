"""Browser smoke test for the Compose demo using Playwright's synchronous API."""

import os

from playwright.sync_api import expect, sync_playwright


def exercise_retry_and_isolation(browser, url):
    with browser.new_context(viewport={"width": 390, "height": 844}) as context:
        page = context.new_page()
        page.goto(url)
        expect(page.get_by_text("Sandbox", exact=True)).to_be_visible()
        keys = []

        def lost_reply(route):
            keys.append(route.request.headers["idempotency-key"])
            response = route.fetch()
            assert response.status == 201
            route.abort()

        page.route("**/deposits", lost_reply)
        page.get_by_label("Amount in EUR").fill("20,01")
        page.get_by_role("button", name="Create deposit").click()
        expect(page.get_by_role("status")).to_have_class("feedback error")
        page.unroute("**/deposits", lost_reply)
        page.reload()
        expect(page.get_by_text("Sandbox", exact=True)).to_be_visible()
        page.get_by_label("Amount in EUR").fill("20.01")
        with page.expect_response(lambda response: response.url.endswith("/deposits")) as retry:
            page.get_by_role("button", name="Create deposit").click()
        assert retry.value.status == 200
        assert retry.value.request.headers["idempotency-key"] == keys[0]
        page.get_by_role("button", name="Simulate Provider").click()
        expect(page.locator("#real-balance")).to_have_text("€20.01")
        expect(page.locator("#bonus-balance")).to_have_text("€20.01")

        page.get_by_label("Stake in EUR").fill("5.01")
        page.get_by_role("button", name="Play round").click()
        expect(page.get_by_role("status")).to_contain_text("Maximum stake")
        expect(page.locator("#real-balance")).to_have_text("€20.01")

        with browser.new_context() as other_context:
            other = other_context.new_page()
            other.goto(url)
            expect(other.locator("#real-balance")).to_have_text("€0.00")
            expect(other.get_by_text("No transactions on this page.")).to_be_visible()
        page.reload()
        expect(page.locator("#real-balance")).to_have_text("€20.01")


def main():
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        url = os.getenv("WALLET_URL", "http://127.0.0.1:8080")
        page.goto(url)
        expect(page.get_by_text("Sandbox", exact=True)).to_be_visible()

        page.get_by_label("Amount in EUR").fill("20.00")
        page.get_by_role("button", name="Create deposit").click()
        page.get_by_role("button", name="Simulate Provider").click()
        expect(page.locator("#real-balance")).to_have_text("€20.00")
        expect(page.locator("#bonus-balance")).to_have_text("€20.00")

        page.get_by_label("Stake in EUR").fill("5.00")
        page.get_by_role("button", name="Play round").click()
        page.get_by_label("Win in EUR").fill("2.50")
        page.get_by_role("button", name="Settle", exact=True).click()
        expect(page.locator("#real-balance")).to_have_text("€17.50")
        expect(page.locator("#wagered")).to_have_text("€5.00 of €400.00 wagered")
        expect(page.locator("#ggr")).to_have_text("€2.50", timeout=30_000)

        for _ in range(3):
            page.get_by_role("button", name="Play round").click()
            expect(page.get_by_role("status")).to_have_text("Round opened.")
            page.get_by_role("button", name="Cancel round").click()
            expect(page.get_by_role("status")).to_have_text("Round cancelled.")
        expect(page.locator("#real-balance")).to_have_text("€17.50")
        expect(page.locator("#ggr")).to_have_text("€2.50", timeout=30_000)

        page.get_by_role("button", name="Older").click()
        expect(page.get_by_text("Page 2", exact=True)).to_be_visible()
        expect(page.get_by_role("cell", name="Bonus award", exact=True)).to_be_visible()
        page.get_by_role("button", name="Newer").click()
        expect(page.get_by_text("Page 1", exact=True)).to_be_visible()
        exercise_retry_and_isolation(browser, url)
        browser.close()


if __name__ == "__main__":
    main()
