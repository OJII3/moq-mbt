# Browser publish / subscribe sample

This page runs the `src/cmd/web_interop_probe` JavaScript build in a browser. It uses
the JS adapter to connect over WebTransport and exchange two Groups with two
Objects each.

Start the local interop relay from the repository root in one terminal:

```sh
nix develop -c scripts/serve-interop-relay.sh
```

Keep it running. The script prints the relay URL and its base64 SHA-256
certificate hash.

Start the Vite development server from this directory in another terminal:

```sh
npm install
npm run dev
```

The MoonBit Vite plugin builds the JavaScript target and watches for changes.
To create a production bundle, run `npm run build`.

Open the URL printed by Vite in two tabs with the same namespace and track.
`localhost` is a secure context for browser WebTransport. Enter the relay URL
and certificate hash printed by the relay script; the WebTransport URL is
`https://127.0.0.1:4443/`. The adapter passes the hash through the browser's
certificate pinning option. Leave the hash empty for a certificate trusted by
the browser.

Choose Publish in one tab and Subscribe in the other, then select Connect in
each. When the publisher shows `published` and the subscriber shows `ready`,
select Start transfer in both tabs. The subscriber finishes with `passed`;
select Close publisher after the publisher shows `publishing-done`. Press
Ctrl+C in the relay terminal to stop and remove it.

See
[`src/webtransport_adapter/README.md`](../../src/webtransport_adapter/README.md) for the adapter API.
