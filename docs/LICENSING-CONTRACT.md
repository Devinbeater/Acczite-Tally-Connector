# Licence API contract

Status: **engine side implemented** on `work/licensing` (sections 2 to 5). The backend side (sections 1 and 2, issuing) is not built yet and depends on decisions listed in section 6.
Owner: licensing stream (`work/licensing`).

## Roles

| Part | Trust | Responsibility |
|---|---|---|
| Backend (`api.acczite.in`) | Trusted | Knows packages, payments and expiry. Issues signed licence statements. |
| Engine (C#, on the customer's PC) | Enforces | Verifies the statement's signature and time limits. Decides whether a sync may start. |
| Electron UI | Displays only | Shows what the engine reports. Never decides whether syncing is allowed. |

The customer's PC is not trusted: its clock, files and UI can all be altered. So the only thing the engine accepts as proof of a licence is a statement signed by the backend that names the organisation and the device and carries its own time limit.

## 1. Backend → engine

### `GET /api/tally-connector/license`

Headers:

| Header | Value |
|---|---|
| `Authorization` | `Bearer <user JWT from sign-in>` |
| `X-Acczite-Device-Id` | Stable identifier of this installation (see section 4) |
| `X-Acczite-Device-Name` | Computer name, for the customer's device list (optional) |

The organisation is taken from the JWT, never from the request.

`200` response:

```json
{
  "licence": {
    "status": "active",
    "planName": "…",
    "expiresAt": "2027-03-31T18:29:59Z",
    "reason": null,
    "deviceLimit": 2,
    "devicesUsed": 1,
    "renewalWindowDays": 15
  },
  "authorization": "<signed statement, section 2>",
  "packages": [
    {
      "code": "…", "name": "…", "description": "…",
      "price": 0, "currency": "INR", "durationMonths": 12,
      "deviceLimit": 2, "features": ["…"],
      "payUrl": "https://…"
    }
  ],
  "renewUrl": "https://…"
}
```

Package item, the same shape in both the backend answer and the engine's answer to the UI:

| Field | Type | Notes |
|---|---|---|
| `code` | string | Stable identifier |
| `name` | string | |
| `description` | string or null | |
| `price` | number or null | In `currency`. When null, no figure is shown |
| `currency` | string | `INR` |
| `durationMonths` | integer | Length of the package in whole months |
| `deviceLimit` | integer or null | |
| `features` | string[] | May be empty |
| `payUrl` | string or null | `https` only. When null, no pay button for that package |

Rules:

- `renewUrl` is null when the server has none; the engine never substitutes a default address.
- `renewalWindowDays` is how many days before expiry the licence counts as "expiring". When absent or null there is no "expiring" state. The apps hold no copy of this number.

- `licence.status` is one of `active`, `expired`, `revoked`, `none` (no licence ever bought), `device_limit` (licence is valid but this device is over the limit).
- `authorization` is present only when `status` is `active`. For every other status it is `null`.
- `packages` lists only packages an administrator has marked active. **An empty list is a valid answer** and means "none configured"; the backend never fills in defaults.
- `payUrl` and `renewUrl` are `https` only.
- `reason` is a sentence for the customer when `status` is `revoked` or `device_limit`.

Errors: `401` when the JWT is missing or invalid; `403` when the user's organisation cannot be determined; `5xx` on failure. The engine treats anything that is not a well-formed `200` as "could not verify".

### Device management

| Call | Purpose |
|---|---|
| `GET /api/tally-connector/devices` | List the organisation's activated devices |
| `DELETE /api/tally-connector/devices/:deviceId` | Release a device slot (admin role) |

A device is activated implicitly by the first successful licence call that finds a free slot.

## 2. The signed statement

A compact JWS signed with **ES256** (ECDSA P-256, SHA-256). The private key lives only on the backend. The engine ships with the public key(s), selected by `kid`, so keys can be rotated by shipping a new public key before switching.

Header: `{ "alg": "ES256", "typ": "JWT", "kid": "<key id>" }`

Payload:

| Claim | Meaning |
|---|---|
| `iss` | `acczite-licensing` |
| `aud` | `acczite-tally-connector` |
| `sub` | Organisation id: the backend database id of the organisation (the same id the sign-in answer gives as `user.organization.id`) |
| `dev` | Device id this statement was issued to |
| `plan` | Package name, for display |
| `lic_exp` | When the licence itself ends (seconds since epoch) |
| `iat` | When the statement was issued |
| `exp` | When the statement stops being usable offline: `min(lic_exp, iat + grace)` |
| `jti` | Unique id of the statement |

`grace` is set on the backend (`LICENSE_OFFLINE_GRACE_HOURS`, initially 24). The engine cannot lengthen it, because the limit is inside the signed payload.

Revocation takes effect when the engine next reaches the backend and receives `revoked`; at the latest when the last statement's `exp` passes.

## 3. Engine behaviour

The engine asks the backend at start-up after sign-in, before each manual sync if the last answer is older than 15 minutes, and every 30 minutes while background sync is on.

| Situation | With enforcement on | With enforcement off (rollout) |
|---|---|---|
| Backend says `active`, signature and claims valid | Sync allowed; statement cached | Sync allowed |
| Backend says `expired`, `revoked`, `none` or `device_limit` | Sync blocked; cached statement deleted | Sync blocked (as today for expired) |
| Backend unreachable or times out, cached statement still inside its `exp` | Sync allowed until `exp` | Sync allowed |
| Backend unreachable, no cached statement or `exp` passed | **Sync blocked** | Sync allowed, logged as "would block" |
| Response malformed, or signature / `sub` / `dev` / `aud` / `iss` wrong | **Sync blocked**; cached statement not replaced | Sync allowed, logged as "would block" |
| System clock earlier than the latest time the engine has seen | Treated as unverified: **sync blocked** until the backend answers | Logged |

"Sync blocked" covers every entry point: manual start from any screen, the Sync Monitor start, enabling background sync, and each cycle of the background loop.

The rollout switch is **fixed when the engine is built**, not read from a setting on the customer's computer (a setting there could simply be turned off):

| Build | Enforcement |
|---|---|
| `dotnet publish -c Release` | Off (rollout) |
| `dotnet publish -c Release -p:LicenseEnforcementEnabled=true` | On (final production) |
| Debug (development only) | Off unless the environment variable `LICENSE_ENFORCEMENT_ENABLED=true` |

With enforcement off the engine still runs every check and logs "would be blocked", so staging can confirm the behaviour before it is switched on. Enforcement off only relaxes the case where no trustworthy answer is available (`unverified`); a definite `expired`, `revoked`, `none` or `device_limit` from the server blocks in both modes.

The offline grace length (`LICENSE_OFFLINE_GRACE_HOURS`, initially 24) is a **backend** setting, carried inside each signed statement as `exp`. It deliberately does not exist on the customer's computer.

Other rules as built:

- The account's "trial expired" flag from sign-in is treated as a definite "expired" until the server has answered since that sign-in. It can block, never permit.
- Clock tolerance is 10 minutes. While the engine runs it measures time with a monotonic clock, so setting the computer's clock back has no effect; across restarts it compares against the latest time it has stored.
- Known limit: a user who sets the clock back **and** edits the encrypted cache on their own account can stretch the last offline period. Bounded by the grace length of the last statement they received; closing it fully needs online checks.

Where the check sits in the engine:

- Manual starts (any screen, the Sync Monitor, enabling background sync) are refused in the engine host with `402`.
- The sync core exposes a permission gate (`ISyncPermissionGate`, from the sync-engine stream) asked at the start of every sync cycle (manual, background, continuous, dead-letter replay) and again during a run at least every 5 minutes. The licence service is registered as that gate when the sync-engine change is integrated. Until then a watcher switches background sync off within 15 seconds when syncing is not allowed.

Development builds only: the variable `LICENSE_TEST_PUBLIC_KEY_FILE` (and optional `LICENSE_TEST_KEY_ID`) makes the engine trust a test key. Release builds ignore it.

Cache: the last valid statement and the latest time seen are stored in `%APPDATA%\Acczite\licence.dat`, encrypted with Windows DPAPI for the current user (the same protection as the session and database settings). The cache is a convenience, not the proof: a copied or edited file fails the signature check or the device check.

## 4. Device id

`dev = base64url(SHA-256(random128 ‖ 0x00 ‖ MachineGuid ‖ 0x00 ‖ Windows user SID))`

- `random128` is generated on first run and stored in `%APPDATA%\Acczite\device.dat`, encrypted with DPAPI for the Windows user, so a copied folder does not carry the identity to another user or computer.
- `MachineGuid` (`HKLM\SOFTWARE\Microsoft\Cryptography`) separates computers; the user SID separates users on a shared hosted or remote-desktop server.
- Reinstalling Windows changes `MachineGuid` and so gives a new device id (one more device slot used until released).
- MAC addresses and disk serials are not used: they change on cloud and remote-desktop servers.
- It is an identifier, not a secret.

## 5. Engine → UI

### `GET /license` and `POST /license/refresh` (local engine endpoints; replace the current shape)

`GET /license` returns the engine's current decision without contacting the server (instant, safe to call often).
`POST /license/refresh` makes the engine ask the server now and returns the same body; the Subscription screen's "I have paid: check again" uses it. `lastCheckAt` and `lastCheckSucceeded` tell a fresh answer from a cached one.

The engine also publishes a `license` event on `/events`, with the same body, whenever any field of the decision changes, including when offline grace runs out. The UI needs no timer of its own.

```json
{
  "status": "active",
  "syncAllowed": true,
  "enforcementEnabled": false,
  "planName": "…",
  "expiresAt": "2027-03-31T18:29:59Z",
  "daysLeft": 121,
  "lastVerifiedAt": "2026-11-30T08:10:00Z",
  "lastCheckAt": "2026-11-30T08:10:00Z",
  "lastCheckSucceeded": true,
  "graceEndsAt": null,
  "reason": null,
  "deviceLimit": 2,
  "devicesUsed": 1,
  "packages": [],
  "renewUrl": "https://…"
}
```

- `status`: `active`, `expiring` (inside the server's `renewalWindowDays`), `expired`, `revoked`, `none`, `device_limit`, `unverified`.
- `syncAllowed` is the engine's decision. The UI shows it and never works it out. The UI words its banner from it: blocked wording only when it is false, otherwise a "needs attention" warning for any status other than `active`.
- While `enforcementEnabled` is false, `syncAllowed` is still **false** for `expired`, `revoked`, `none` and `device_limit`, because the server has given a definite answer. The flag only relaxes the cases where the engine could not get or could not trust an answer (`unverified`).
- Null rules: for `none`, `planName`, `expiresAt` and `daysLeft` are null. For `unverified` with no cached statement, `lastVerifiedAt` and `graceEndsAt` are null. Before the first check, `lastCheckAt` is null and `status` is `unverified`.
- `renewUrl` may be null; the UI then hides pay and renew buttons.
- For `unverified`: `graceEndsAt` is when the cached statement stops working, or `null` when there is none left; `lastVerifiedAt` is the last successful check.
- `reason` is the customer-facing sentence for `revoked` and `device_limit`.
- `packages` may be empty; the UI then shows its "packages unavailable" notice.
- The current field `source` goes away. `isTrialExpired` stays in `GET /session` for now (the WPF app and older builds read it) but the UI stops using it once this endpoint exists; it will be removed in a later, announced change.

Sync start endpoints keep returning `402` with `{ "error": "…", "licenceExpired": true }` when blocked; the body gains `"licenceStatus": "<status>"` so the UI can word the message. `licenceExpired` means "blocked by the licence" for any status; it is not renamed.

## 6. What is not decided yet

1. Which record in the existing platform represents the Tally connector product (see the findings note sent to the project owner). This decides whether packages come from the existing product pricing or need a new package list.
2. Real package names, prices, durations and device limits.
3. Whether one licence covers every Tally company of an organisation, or is per company.
