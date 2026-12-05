// Camera write controls by role (BUG-355 follow-up, owner decision
// 2026-12-04). The engine answers 403 to a viewer session's camera writes, so
// the console offers a viewer none: no Add camera or Discover, no per-row
// Delete, no editor Save or visual-prompt Attach / Detach, and no Clear
// anchors on the live viewer. A viewer still reads the list and a camera's
// settings. An operator keeps every control and can save an edit.

import { expect, test, type Page } from "@playwright/test";

import { loginAs, loginAsAdmin, readSidecar } from "./helpers";

const PASSWORD = "Camera-Roles-Passw0rd";
const CAMERA = "e2e role camera";

let adminToken = "";
let cameraId = 0;
let ruleId = "";
const users = { viewer: "", operator: "" };

async function asAdmin(
  method: string,
  path: string,
  body?: unknown,
): Promise<Response> {
  return fetch(`${readSidecar().baseUrl}/api/v1${path}`, {
    method,
    headers: {
      authorization: `Bearer ${adminToken}`,
      "content-type": "application/json",
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
}

// The E2E engine has no visual-prompt encoder to create a prompt with, so the
// two reads answer with one attached and one available prompt, in the
// engine's shapes (visual_prompts_admin.rs).
async function stubVisualPrompts(page: Page): Promise<void> {
  const prompt = (id: number, name: string) => ({
    id,
    name,
    description: null,
    image_path: `/e2e/vp-${id}.jpg`,
    image_sha256: "0".repeat(64),
    embedding_dim: 512,
    encoder_model_id: "e2e",
    created_at: "2026-12-04T00:00:00Z",
    updated_at: "2026-12-04T00:00:00Z",
  });
  await page.route("**/api/v1/admin/visual-prompts", (route) =>
    route.fulfill({
      json: [
        { ...prompt(1, "e2e attached prompt"), attached_camera_count: 1 },
        { ...prompt(2, "e2e available prompt"), attached_camera_count: 0 },
      ],
    }),
  );
  await page.route(
    `**/api/v1/admin/cameras/${cameraId}/visual-prompts`,
    (route) => {
      const {
        id,
        name,
        description,
        embedding_dim,
        encoder_model_id,
        image_path,
      } = prompt(1, "e2e attached prompt");
      return route.fulfill({
        json: [
          {
            id,
            name,
            description,
            embedding_dim,
            encoder_model_id,
            image_path,
          },
        ],
      });
    },
  );
}

// Open the camera's settings and wait until both visual-prompt reads landed,
// so an absent control is absent, not yet to render.
async function openSettings(page: Page): Promise<void> {
  await page.goto(`/cameras/${cameraId}`);
  await expect(
    page.getByRole("heading", { name: `Edit ${CAMERA}` }),
  ).toBeVisible();
  await expect(page.locator("#cam-name")).toHaveValue(CAMERA);
  await expect(page.getByText("e2e available prompt").first()).toBeVisible();
  await expect(page.getByText("None attached.")).toHaveCount(0);
}

async function openLiveView(page: Page): Promise<void> {
  await page.goto("/viewer");
  await page.getByText(CAMERA).click();
  await expect(
    page.getByRole("dialog").getByRole("heading", { name: CAMERA }),
  ).toBeVisible();
}

const deleteButton = (page: Page) =>
  page
    .locator("tbody tr", { hasText: CAMERA })
    .getByRole("button", { name: "Delete camera" });

test.describe("camera write controls by role", () => {
  test.beforeAll(async () => {
    const { baseUrl, adminOtp } = readSidecar();
    const login = await fetch(`${baseUrl}/api/v1/auth/login`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ username: "admin", password: adminOtp }),
    });
    expect(login.ok).toBe(true);
    adminToken = ((await login.json()) as { access_token: string })
      .access_token;

    const stamp = Date.now().toString(36);
    for (const role of ["viewer", "operator"] as const) {
      users[role] = `${role.slice(0, 2)}${stamp}`;
      const r = await asAdmin("POST", "/admin/users", {
        username: users[role],
        role,
        password: PASSWORD,
      });
      expect(r.status, await r.text()).toBe(201);
    }

    const r = await asAdmin("POST", "/cameras", {
      id: 0,
      name: CAMERA,
      url: "rtsp://127.0.0.1:9/e2e",
      codec: "h264",
      enabled: false,
    });
    const body = await r.text();
    expect(r.ok, body).toBe(true);
    cameraId = (JSON.parse(body) as { id: number }).id;

    const rr = await asAdmin("POST", "/rules", {
      id: "",
      name: "e2e role rule",
      when: "object.label == 'person'",
      severity: "warning",
      camera_filter: null,
      zones: null,
      min_track_age_ms: 500,
      consecutive_frames: 2,
      cooldown_ms: 30_000,
      enabled: true,
    });
    const rbody = await rr.text();
    expect(rr.ok, rbody).toBe(true);
    ruleId = (JSON.parse(rbody) as { id: string }).id;
  });

  // cameras.spec.ts expects a fresh engine's empty camera list.
  test.afterAll(async () => {
    if (cameraId) await asAdmin("DELETE", `/cameras/${cameraId}`);
    if (ruleId) await asAdmin("DELETE", `/rules/${ruleId}`);
  });

  test.describe("viewer", () => {
    test.beforeEach(async ({ page }) => {
      await loginAs(page, users.viewer, PASSWORD);
      await stubVisualPrompts(page);
    });

    test("the cameras page offers no Add camera, Discover or Delete", async ({
      page,
    }) => {
      await page.goto("/cameras");
      await expect(
        page.getByRole("heading", { name: /^cameras$/i }),
      ).toBeVisible();
      await expect(page.locator("tbody tr", { hasText: CAMERA })).toBeVisible();

      await expect(
        page.getByRole("button", { name: /add camera/i }),
      ).toHaveCount(0);
      await expect(page.getByRole("button", { name: /discover/i })).toHaveCount(
        0,
      );
      await expect(deleteButton(page)).toHaveCount(0);
    });

    test("a camera's settings read but offer no Save, Attach or Detach", async ({
      page,
    }) => {
      await openSettings(page);

      await expect(page.getByRole("button", { name: /^save$/i })).toHaveCount(
        0,
      );
      await expect(page.getByRole("button", { name: /^attach$/i })).toHaveCount(
        0,
      );
      await expect(page.getByRole("button", { name: /^detach$/i })).toHaveCount(
        0,
      );
    });

    test("the live view offers no Clear anchors", async ({ page }) => {
      await openLiveView(page);

      await expect(
        page.getByRole("button", { name: /clear anchors/i }),
      ).toHaveCount(0);
    });
  });

  test.describe("operator", () => {
    test.beforeEach(async ({ page }) => {
      await loginAs(page, users.operator, PASSWORD);
      await stubVisualPrompts(page);
    });

    test("the cameras page offers Add camera, Discover and Delete", async ({
      page,
    }) => {
      await page.goto("/cameras");

      await expect(
        page.getByRole("button", { name: /add camera/i }),
      ).toBeVisible();
      await expect(
        page.getByRole("button", { name: /discover/i }),
      ).toBeVisible();
      await expect(deleteButton(page)).toBeVisible();
    });

    test("the live view offers Clear anchors", async ({ page }) => {
      await openLiveView(page);

      await expect(
        page.getByRole("button", { name: /clear anchors/i }),
      ).toBeVisible();
    });

    test("an attached prompt shows its name, Detach removes that one, Attach leaves the camera alone", async ({
      page,
    }) => {
      await openSettings(page);
      await expect(page.getByText("e2e attached prompt").first()).toBeVisible();

      const cameraWrites: string[] = [];
      page.on("request", (r) => {
        const u = new URL(r.url());
        if (
          ["PUT", "POST"].includes(r.method()) &&
          u.pathname === `/api/v1/cameras/${cameraId}`
        )
          cameraWrites.push(`${r.method()} ${u.pathname}`);
      });
      const attach = page.waitForRequest(
        (r) => r.method() === "POST" && r.url().endsWith(`/visual-prompts/2`),
      );
      await page.route(
        `**/api/v1/admin/cameras/${cameraId}/visual-prompts/*`,
        (route) => route.fulfill({ status: 204, body: "" }),
      );
      await page
        .getByRole("button", { name: /^attach$/i })
        .first()
        .click();
      await attach;
      expect(cameraWrites).toEqual([]);

      const detach = page.waitForRequest(
        (r) => r.method() === "DELETE" && r.url().endsWith(`/visual-prompts/1`),
      );
      await page.getByRole("button", { name: /^detach$/i }).click();
      await detach;
    });

    test("a camera's settings offer Attach and Detach, and Save writes the edit", async ({
      page,
    }) => {
      await openSettings(page);
      await expect(
        page.getByRole("button", { name: /^attach$/i }).first(),
      ).toBeVisible();
      await expect(
        page.getByRole("button", { name: /^detach$/i }),
      ).toBeVisible();

      await page.locator("#cam-name").fill(`${CAMERA} renamed`);
      const put = page.waitForResponse(
        (r) =>
          r.request().method() === "PUT" &&
          new URL(r.url()).pathname === `/api/v1/cameras/${cameraId}`,
      );
      await page.getByRole("button", { name: /^save$/i }).click();
      expect((await put).status()).toBe(200);
      await expect(page.getByText("Camera saved")).toBeVisible();
    });
  });

  // The engine requires admin for rules, storage and alert-delivery writes.
  const writeControls = [
    { path: "/rules", button: /^new rule$/i },
    { path: "/storage", button: /^add backend$/i },
    { path: "/storage", button: /^apply$/i },
    { path: "/delivery", button: /^save$/i },
    { path: "/delivery", button: /^add email sink$/i },
  ];
  for (const role of ["viewer", "operator"] as const) {
    test(`a ${role} is offered no rules, storage or delivery write control`, async ({
      page,
    }) => {
      await loginAs(page, users[role], PASSWORD);
      for (const { path, button } of writeControls) {
        await page.goto(path);
        await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
        await expect(page.getByText("Loading")).toHaveCount(0);
        await expect(page.getByRole("button", { name: button })).toHaveCount(0);
      }
    });
  }

  for (const role of ["viewer", "operator"] as const) {
    test(`a ${role} cannot change the cold backend`, async ({ page }) => {
      await loginAs(page, users[role], PASSWORD);
      await page.goto("/storage");
      await expect(page.getByText("Loading")).toHaveCount(0);
      await expect(
        page
          .locator("label", { hasText: "Active backend" })
          .locator("xpath=following-sibling::select"),
      ).toBeDisabled();
    });

    test(`a ${role} is offered no Save on a deep-linked rule`, async ({
      page,
    }) => {
      await loginAs(page, users[role], PASSWORD);
      await page.goto(`/rules/${ruleId}`);
      await expect(page.getByRole("dialog")).toBeVisible();
      await expect(page.getByRole("button", { name: /^save/i })).toHaveCount(0);
    });
  }

  test("an admin is offered the rules, storage and delivery write controls", async ({
    page,
  }) => {
    await loginAsAdmin(page);
    for (const { path, button } of writeControls.filter(
      (c) => !/apply/.test(String(c.button)),
    )) {
      await page.goto(path);
      await expect(
        page.getByRole("button", { name: button }).first(),
      ).toBeVisible();
    }
  });
});
