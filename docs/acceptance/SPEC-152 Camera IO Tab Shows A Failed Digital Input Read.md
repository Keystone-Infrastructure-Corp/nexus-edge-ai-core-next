---
title: SPEC-152 Camera IO Tab Shows A Failed Digital Input Read
date: 2026-12-21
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

This is also the change for guarded factory run `p2-guarded-p213b`, which needs a real,
non-disposable change for criterion P2-13 of
[[SPEC-099 Factory Execution State And Independent Evidence Acceptance]].

## Scope

- `cloud-ui/src/components/camera/IoTab.tsx`: the Digital inputs panel gains a loading line
  and an error line, with the same markup the Relay outputs panel uses, and its empty line
  shows only when the read has not failed.
- `cloud-ui/e2e/camera-device-control.spec.ts`: three Playwright tests that fail before the
  change and pass after it: a first read that fails, a failed refetch after an empty read,
  and a read still in flight.
- `cloud-ui/mock-html/app/org/camera-detail.html` and `camera-detail.page.js`: the I/O pane's
  Digital inputs card previews the two new states with `?io=loading` and `?io=error`; with
  no parameter it is unchanged.
- No API, wire or permission change.

## Acceptance Criteria

- [x] IO-01: When the digital input read fails, the Digital inputs panel shows the read's error and does not say that no inputs were reported.

## Implementation record

Landed with evidence: the Digital inputs panel shows its loading line and its read's error, never together with the empty line, the three Playwright tests pass, and the mock's I/O pane previews both states (?io=loading, ?io=error).
