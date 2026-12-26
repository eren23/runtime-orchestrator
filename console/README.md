# Minimal TypeScript console

From this directory run `npm ci --ignore-scripts --no-audit --no-fund --cache ../.work/npm-cache`, then `npm test` and `npm run typecheck`. TypeScript is pinned to 5.9.3 with a lockfile. `npm run build` writes ignored `dist/` JavaScript and static assets.

The API has no console route. These sources stay because the build, the preflight and the Linux suite still use them. The client sends API requests to the same origin. There is no remote script dependency. Tokens remain in JavaScript memory, are cleared from the input at login, and are never stored in browser storage, URLs or console logs. Logout clears private views/forms, invalidates in-flight results and revokes artifact blob URLs. Roles come only from authenticated `/v1/me`. The server remains authoritative.

Control acceptance, processing receipts, authoritative policy revision, observed agent revision and physical runtime state are distinct. New mutation submissions are disabled while a retained identity exists. Mutation 5xx responses remain uncertain and keep the exact command identity. After an uncertain response, look up the retained receipt or explicitly replay exact bytes; release an identity only after a known outcome. A 409 refreshes authoritative policy before a new command can be created. Browser refresh loses the in-memory identity; use the operation ID from external records to reconcile, never assume a failed page refresh canceled work.

The console displays unsafe integer JSON tokens as their exact decimal strings and rejects unsafe integer mutation revisions/limit values. Artifact SHA256/length is checked before offering a download. Regardless of supplied media type, the blob is `application/octet-stream`, uses a `.bin` download filename, and only a bounded plain text preview is rendered. No artifact HTML/SVG becomes same-origin executable content.

Deterministic Node tests cover response bounds, numeric preservation, unsafe mutation rejection, exact unknown-outcome replay, aborts, selection epochs/logout, safe errors and inert artifact export. Actual rendered UI/keyboard/error inspection is a separate browser witness.
