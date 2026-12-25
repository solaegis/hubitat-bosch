# Bosch Home Connect Dishwasher Driver

A Hubitat device driver for Bosch (and Siemens/Neff/other Home Connect brand) dishwashers, talking to the
[Home Connect](https://www.home-connect.com) cloud API. Not affiliated with BSH Hausgeräte or Bosch.

This driver is the dishwasher companion to [`bosch.groovy`](bosch.groovy). It reuses the same Device Flow,
SSE-primary design, and daily request budget. Register a **separate** Device Flow application for this driver.
Pairing a second Hubitat device against the fridge Client ID can rotate or revoke the fridge refresh token.

Live door, operation, and program state comes from Home Connect's server-sent-events stream. Opening the
stream costs one API request; keep-alives and events after that are free. Home Connect enforces a hard
**1000 requests/day** quota per client application and account.

This first release is monitor-first. It can set power state and child lock. It does not start or stop a
program.

Hubitat is the Home Connect source of truth. Home Assistant mirrors a curated set of Hubitat attributes
through Maker API. Do not pair this dishwasher on the fridge Device Flow Client ID, and do not add the
Home Assistant Home Connect integration.

---

## Before you install: register a Home Connect application

1. Go to the [Home Connect Developer Portal](https://developer.home-connect.com) and sign in with your Home
   Connect account (the same one the dishwasher is paired to in the Home Connect app).
2. Register a new application with **OAuth Flow = Device Flow**. Do not reuse the fridge application.
3. Copy the **Client ID**. Copy the **Client Secret** too, if the portal shows one.
4. No redirect URI is needed.

## Installation

1. In Hubitat, go to **Drivers Code** → **New Driver**, paste in `bosch-dishwasher.groovy`, and Save.
   (Or install via Hubitat Package Manager using this repository's `packageManifest.json`.)
2. **Devices** → **Add Device** → **Virtual** → set Type to **Bosch Home Connect Dishwasher**.
3. On the device page, set the **Client ID** preference (and **Client Secret** if you have one), then **Save
   Preferences**.
4. Click **Start Pairing**. Approve the code with the Home Connect account.
5. Within about 30 seconds the driver detects approval, finishes pairing, and runs discovery.

If you have more than one dishwasher on the account, set the **Appliance haId** preference (`listAppliances`
shows the table).

## Attributes

| Attribute | Meaning |
|---|---|
| `contact` / `doorState` | Door open or closed. |
| `operationState` | Inactive, Ready, DelayedStart, Run, Pause, ActionRequired, Finished, Error, Aborting. |
| `selectedProgram` / `activeProgram` | Program name when Home Connect reports one. |
| `remainingProgramTime` / `programProgress` | Seconds remaining and percent complete during a cycle. |
| `remoteControlStartAllowed` | Whether the appliance currently allows a remote start. |
| `commStatus` | Hub to Home Connect cloud connectivity. |
| `applianceConnected` | Whether the dishwasher itself is online with Home Connect. |

## Commands

**Pairing:** `startPairing`, `checkPairing`, `cancelPairing`, `clearCredentials`, `refreshAccessToken`
**Discovery:** `listAppliances`, `configure`, `refreshConstraints`, `dumpState`
**Stream:** `connectStream`, `disconnectStream`
**Control:** `setPowerState`, `setChildLock`, `setSetting`

Remote program start is intentionally omitted.
