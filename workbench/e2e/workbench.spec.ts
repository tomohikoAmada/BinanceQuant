import { test, expect } from "@playwright/test";

test.describe("M-WB0..M-WB5 End-to-End Behavioral & Layout Suite", () => {
  test("T1-T6 core workflow, persistent chart without dispose, WD6 download, ⌘K, 3-state theme & zero overflow", async ({ page }) => {
    const errors: string[] = [];
    page.on("pageerror", (e) => errors.push(String(e)));

    await page.goto("/");
    await expect(page.getByTestId("market-page")).toBeVisible();
    await expect(page.getByTestId("ctx-data-root")).toBeVisible();

    // Verify chart mounted and is NOT recreated on replay step, scrub, or toast!
    // (In React.StrictMode dev server initial mount runs effect twice -> 2; prod -> 1;
    // the critical invariant is 0 additional creations across all interactions.)
    const initialCreations = await page.evaluate(() => window.__WB_CHART_CREATIONS__ ?? 0);
    expect(initialCreations).toBeGreaterThanOrEqual(1);
    const chartBox = await page.getByTestId("persistent-main-chart").boundingBox();
    expect(chartBox?.height ?? 0).toBeGreaterThanOrEqual(400);

    const shotDir = process.env.WB_SCREENSHOT_DIR;
    if (shotDir) {
      await page.screenshot({ path: `${shotDir}/mwb_market_light_1440x920.png` });
    }

    // T2: Switch to Replay mode -> receive clock 14:24:00.000 => 0 bars / 0 trades -> step forward => 1 bar / 1 trade
    await page.getByTestId("mode-replay").click();
    await expect(page.getByTestId("replay-bar")).toBeVisible();
    await expect(page.getByTestId("market-kline-summary")).toContainText("K 线 0 根 · 成交 0 笔");

    const t0 = Date.now();
    await page.getByTestId("btn-replay-next").click();
    await expect(page.getByTestId("market-kline-summary")).toContainText("K 线 1 根 · 成交 1 笔");
    const stepMs = Date.now() - t0;
    expect(stepMs).toBeLessThan(500);

    // Slider stays mounted while scrubbing
    const slider = page.getByTestId("replay-slider");
    await slider.fill("3");
    await expect(slider).toBeVisible();

    // Chart instance MUST still be the exact same mounted instance (0 extra creations)!
    const afterReplayCreations = await page.evaluate(() => window.__WB_CHART_CREATIONS__ ?? 0);
    expect(afterReplayCreations).toBe(initialCreations);

    // ⌘K Command Palette switches symbol
    await page.getByTestId("ctx-symbol-btn").click();
    await expect(page.getByTestId("command-palette")).toBeVisible();
    await page.getByTestId("command-palette-input").fill("ETHUSDT");
    await page.getByTestId("command-palette-input").press("Enter");
    await expect(page.getByTestId("ctx-symbol-btn")).toContainText("ETHUSDT");

    // T3: WD6 One-Shot Online Authorization from offline mode
    await page.getByTestId("btn-open-download").click();
    await expect(page.getByTestId("download-wizard")).toBeVisible();
    await page.getByTestId("btn-dl-preview").click();
    await expect(page.getByTestId("dl-preview-summary")).toContainText("rev-locked-1");
    await page.getByTestId("btn-wd6-oneshot").click();
    await page.getByTestId("btn-wd6-confirm-submit").click();
    await expect(page.getByTestId("task-drawer")).toBeVisible();
    await page.getByTestId("btn-collapse-tasks").click();

    // T4 & T5: Research 3-column + Runs & Compare
    await page.getByTestId("nav-research").click();
    await expect(page.getByTestId("research-page")).toBeVisible();
    await page.getByTestId("nav-runs").click();
    await expect(page.getByTestId("runs-page")).toBeVisible();

    // M-WB5: Settings page (Benchmark moved here, 3-state theme, Glossary) + 124-endpoint Advanced Query
    await page.getByTestId("nav-settings").click();
    await expect(page.getByTestId("settings-benchmark")).toBeVisible();
    await expect(page.getByTestId("settings-glossary")).toBeVisible();
    await page.getByTestId("theme-dark").click();
    expect(await page.evaluate(() => document.documentElement.dataset.theme)).toBe("dark");

    // T6: Reload persists page ("settings"), symbol ("ETHUSDT"), and dark theme!
    await page.reload();
    await expect(page.getByTestId("settings-page")).toBeVisible();
    await expect(page.getByTestId("ctx-symbol-btn")).toContainText("ETHUSDT");
    expect(await page.evaluate(() => document.documentElement.dataset.theme)).toBe("dark");

    // M-WB5 5.1: Advanced 124-endpoint query panel
    await page.getByTestId("nav-market").click();
    await expect(page.getByTestId("market-page")).toBeVisible();
    if (shotDir) {
      await page.screenshot({ path: `${shotDir}/mwb_market_dark_1440x920.png` });
    }
    await page.getByTestId("btn-open-advanced-query").click();
    await expect(page.getByTestId("advanced-query-panel")).toBeVisible();
    await expect(page.getByTestId("advanced-query-panel")).toContainText("124");
    await page.keyboard.press("Escape");

    // Zero horizontal overflow at 1440x920 and 1024x768
    for (const vp of [
      { width: 1440, height: 920 },
      { width: 1024, height: 768 },
    ]) {
      await page.setViewportSize(vp);
      const overflow = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
      expect(overflow).toBeLessThanOrEqual(1);
    }

    expect(errors).toEqual([]);
  });
});
