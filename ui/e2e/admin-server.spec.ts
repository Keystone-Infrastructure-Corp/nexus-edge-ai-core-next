// Admin Server — read-only view + Phase 0 callout panels.

import { expect, test } from "@playwright/test";

import { loginAsAdmin } from "./helpers";

test.describe("admin: server", () => {
  test.beforeEach(async ({ page }) => {
    await loginAsAdmin(page);
  });

  test("page renders with Phase 0 callouts", async ({ page }) => {
    await page.goto("/admin/server");
    // Page heading is "Server settings", not "Server".
    await expect(
      page.getByRole("heading", { name: /server settings/i }),
    ).toBeVisible();

    // Live editors landed in Phase 0 closeout — bind address +
    // storage watermarks now have inline forms.
    await expect(page.getByLabel(/primary bind address/i)).toBeVisible();
    await expect(page.getByText(/storage watermarks/i).first()).toBeVisible();
    await expect(page.getByLabel(/low watermark/i)).toBeVisible();
    await expect(page.getByLabel(/panic watermark/i)).toBeVisible();
  });

  // SPEC-288: the field against the real engine, then saves against a mocked
  // reply, because the test engine has no small model to accept.
  test("the detector model size is read from the engine", async ({ page }) => {
    await page.goto("/admin/server");
    await expect(page.getByTestId("model-kind-input")).toHaveValue("mock");
    await expect(page.getByLabel("Model size")).toHaveCount(0);
    await page.getByTestId("model-kind-input").selectOption("yolo");
    await expect(page.getByLabel("Model size")).toHaveValue("n");
  });

  test("a changed size is saved, and another field's save leaves it out", async ({
    page,
  }) => {
    const current = {
      kind: "yolo",
      preset: "512x288",
      input_width: 512,
      input_height: 288,
      score_threshold: 0.3,
      size: "n",
    };
    let pending: Record<string, unknown> | null = null;
    const puts: Record<string, unknown>[] = [];
    let refusal = "";
    await page.route("**/admin/server/inference", async (route) => {
      if (route.request().method() === "PUT") {
        const body = route.request().postDataJSON() as Record<string, unknown>;
        puts.push(body);
        if (refusal) {
          return route.fulfill({ status: 400, json: { error: refusal } });
        }
        pending = { ...current, ...pending, ...body };
        return route.fulfill({
          json: { current, pending, restart_required: true },
        });
      }
      return route.fulfill({
        json: { current, pending, available_kinds: ["yolo", "yoloe"] },
      });
    });
    await page.goto("/admin/server");
    const size = page.getByLabel("Model size");
    await expect(
      page.getByText("Active model size").locator("xpath=.."),
    ).toContainText("Nano (YOLO26n)");
    await expect(size).toHaveAccessibleDescription(/^Small needs more processing/);
    await size.selectOption("s");
    await page.getByTestId("model-save").click();
    await expect(page.getByTestId("model-pending")).toContainText(
      "Small (YOLO26s)",
    );
    await expect(page.getByTestId("model-pending")).toContainText(
      "If this stays after a restart, the core could not start Small.",
    );
    expect(puts[0]).toMatchObject({ kind: "yolo", size: "s" });

    await page.getByTestId("model-score-input").fill("0.45");
    await page.getByTestId("model-save").click();
    await expect.poll(() => puts.length).toBe(2);
    expect(puts[1]).toMatchObject({ score_threshold: 0.45 });
    expect(puts[1]).not.toHaveProperty("size");

    // Someone else saves Nano; this page's next saves must not undo it.
    pending = { ...current, size: "n" };
    for (const [n, score] of ["0.5", "0.55"].entries()) {
      await page.getByTestId("model-score-input").fill(score);
      await page.getByTestId("model-save").click();
      await expect.poll(() => puts.length).toBe(3 + n);
      await expect(size).toHaveValue("n");
      await expect(size).toBeEnabled();
    }
    expect(puts[2]).not.toHaveProperty("size");
    expect(puts[3]).not.toHaveProperty("size");

    // Picked, then put back: nothing was chosen.
    await size.selectOption("s");
    await size.selectOption("n");
    await page.getByTestId("model-save").click();
    await expect.poll(() => puts.length).toBe(5);
    expect(puts[4]).not.toHaveProperty("size");

    refusal = "Small cannot run on this core";
    await expect(size).toBeEnabled();
    await size.selectOption("s");
    await page.getByTestId("model-save").click();
    await expect(page.getByText(refusal)).toBeVisible();

    await page.getByTestId("model-kind-input").selectOption("yoloe");
    await expect(size).toHaveCount(0);
  });
});
