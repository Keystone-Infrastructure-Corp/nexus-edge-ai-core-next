---
title: SPEC-152 Camera IO Tab Shows A Failed Digital Input Read
date: 2026-12-20
type: spec
status: Implemented
area: cloud-ui
factory: small
repo: cloud
tags:
  - record/spec
  - cloud-ui
  - factory
---

## Goal

On the camera I/O tab, the Digital inputs panel says nothing while its read is loading and
nothing when the read fails. A camera that does not answer `GetDigitalInputs` leaves a panel
with a title and no rows, which looks like a camera with no inputs. The Relay outputs panel
beside it already shows a loading line and the read's error. The Digital inputs panel should
do the same, so the operator can tell a failed read from an empty one.

This is also the change for guarded factory run `p2-guarded-p213`, which needs a real,
non-disposable change for criterion P2-13 of
[[SPEC-099 Factory Execution State And Independent Evidence Acceptance]].

## Scope

- `cloud-ui/src/components/camera/IoTab.tsx`: the Digital inputs panel gains a loading line
  and an error line, with the same markup the Relay outputs panel uses.
- `cloud-ui/e2e/camera-device-control.spec.ts`: one Playwright test that fails before the
  change and passes after it.
- No API, wire or permission change. The mock (`cloud-ui/mock-html/app/org/camera-detail.html`,
  I/O pane) draws only the loaded state of both panels, so it is unchanged.

## Acceptance Criteria

- [x] IO-01: When the digital input read fails, the Digital inputs panel shows the read's error and does not say that no inputs were reported.

## Implementation record

Landed with evidence: the Digital inputs panel shows its loading line and its read's error, and the Playwright test passes.
