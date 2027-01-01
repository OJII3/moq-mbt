# cmd/browser_probe

JavaScript probe for the browser sample and E2E checks, built on `browser_transport.BrowserClient`. It reads `globalThis.__moqE2EConfig`, reports status through `globalThis.__moqE2EResult`, and registers the leak-runner entry point used by `scripts/check-browser-leaks.sh`.

The page imports the probe as `mbt:OJII3/moq-mbt/cmd/browser_probe`; the release build output is `_build/js/release/build/cmd/browser_probe/browser_probe.js`. `globalThis.__moqE2EConfig.mode` selects `publish` or `subscribe`, and `leak-runner` registers `globalThis.__moqRunLeakScenario`.

Target: `js` only. Depends on `driver`, `interop_fixture`, `protocol`, `session`, and `browser_transport`.
