# Acczite desktop (Electron UI)

This folder is the Electron user interface. It contains no sync or database logic.
All of that stays in C# and runs as a separate headless process built from `../engine`,
which compiles the same `Services/`, `Data/`, `Models/` and `Infrastructure/` source files as the WPF app.

```
Electron main process ──spawns──▶ Acczite.Engine (.NET, loopback HTTP, random port, per-launch token)
        ▲                                   │
        │ IPC (preload bridge)              ├─▶ Tally (XML over HTTP, ODBC)
        ▼                                   ├─▶ your database (MySQL / SQL Server / MongoDB)
React UI (sandboxed renderer)               └─▶ api.acczite.in
```

The renderer never opens a network connection. It calls `window.acczite.request(...)`,
the main process forwards the call to the engine with the token, and returns the JSON.

## Run it

Requirements: Node 20+, the .NET 8 SDK.

```
npm install
npm run engine:build     # builds ../engine (Debug)
npm run dev              # Electron with hot reload
```

`npm run build` type-checks and produces `out/`. `npm run dist:win` (on Windows) publishes a
self-contained engine and builds the installer; `electron-builder.yml` copies the engine into
the app's `resources/engine` folder.

Environment overrides for development:

| Variable | Purpose |
|---|---|
| `ACCZITE_ENGINE_PATH` | Path to an engine `.exe` or `.dll` to run instead of the default build |
| `ACCZITE_DOTNET` | `dotnet` executable used to run a `.dll` engine |
| `ApiBaseUrl` | Passed through to the engine; points login at a different backend |

Per-user data (Tally settings, engine crash log) is in Electron's `userData/engine` folder.
Database settings are stored by the engine, encrypted with Windows DPAPI, in `%APPDATA%\Acczite`.

## Layout

```
src/shared/bridge.ts        IPC contract shared by main, preload and renderer
src/main/                   window, IPC handlers, engine process manager
src/preload/                exposes window.acczite
src/renderer/src/
  routes.tsx                every screen: path, title, allowed roles, sidebar entry
  components/Shell.tsx      sidebar, header, role-based routing
  components/ui.tsx         Button, Card, Stat, Field, Tabs, Modal, Notice, dialogs
  lib/api.ts                api.get/post/put and rpc()
  lib/useAsync.ts           load-on-mount hook with loading / error / reload
  lib/session.tsx           signed-in user, role, login/logout
  lib/sync.tsx              live sync state and log lines (pushed by the engine)
  lib/format.ts             Indian number, currency and date formatting, CSV
  styles.css                design tokens and all shared classes
  pages/                    one file per screen
```

## Writing a screen

A screen is a default-exported React component in `src/renderer/src/pages/`, registered in `routes.tsx`.

**Getting data.** Two ways, both through `lib/api.ts`:

1. `rpc<T>(service, method, args)` calls a public method on a C# service that is on the engine's
   allow-list (`engine/EngineServices.cs`, `BuildRpcRegistry`). Argument names are the C# parameter
   names. `GET /rpc` on a running engine lists every service, method and parameter.
   An `orgId` / `organizationId` parameter is always filled in by the engine from the signed-in
   session; do not pass it.
2. `api.get/post/put(path)` calls a hand-written endpoint in `engine/Endpoints/*.cs`. Add one
   (a class implementing `IEndpointModule`; it is discovered automatically) when the WPF screen did
   its own database work in code-behind rather than through a service.

**JSON shapes.** Property names are camelCase versions of the C# names. Enums arrive as their names
(strings). `DateTime` / `DateTimeOffset` are ISO strings; send dates the same way. A C# tuple
`(List<X>, long)` arrives as `{ "item1": [...], "item2": 123 }`. `decimal` is a JSON number.
`Guid` is a string. Mongo `ObjectId` is a string.

**Loading, errors, empty.** Use `useAsync` and render all three states: `<Loading />`,
`<LoadError message onRetry />`, and `<Empty title>` when there is nothing to show. Never show a
blank area.

**Messages and confirmations.** `useDialogs()` gives `alert(title, message, tone)` and
`confirm(title, message)`; they replace `MessageBox` / `CustomDialog`.

**Look.** Use the classes in `styles.css` (`page`, `card`, `grid cols-N`, `table`, `num`, `badge`,
`row`, `stack`, `muted`) and the components in `ui.tsx` before writing new CSS. Numbers in tables are
right-aligned with the `num` class. Money uses `fmt.money` / `fmt.drCr`. Icons come from
`lucide-react`; charts from `recharts`.

**Roles.** The `roles` list in `routes.tsx` is enforced by the shell; a screen does not need its own check.
