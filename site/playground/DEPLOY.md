# The playground at www.varpulis-cep.com/playground/

A static page. The engine is compiled to WebAssembly and runs in the visitor's
browser; there is no API behind it and nothing typed in it is sent anywhere.
It replaces the old playground, whose server was retired with the platform
(ADR-008).

## Build

```bash
make playground          # = scripts/build-playground.sh, output in site/playground/dist/
make playground-test     # build, then the headless browser test over every example
```

`dist/` holds `index.html`, `playground.css`, `playground.js`, `examples.js`
(examples/playground bundled at build time) and `pkg/` (the engine:
`varpulis_engine_wasm_bg.wasm` and its JavaScript glue). The build needs
`wasm-pack` and the `wasm32-unknown-unknown` target.

## Serve

On the demo host, next to the landing (see `site/DEPLOY.md`):

```bash
# from a checkout where `make playground` ran
rsync -a --delete site/playground/dist/ host:/home/cpo/varpulis-site/playground/
```

The `varpulis-site` container serves that directory as it is. Its Caddy
already knows `.wasm` as `application/wasm` (the Go MIME table has it), which
`WebAssembly.instantiateStreaming` requires; the block below states it anyway
and adds the cache and security headers. In `site/deploy/Caddyfile`, inside
the `:80` block, before `file_server`:

```caddy
	@playground path /playground /playground/*
	redir /playground /playground/ 308
	header @playground {
		# Every file is revalidated (ETag / Last-Modified, so a 304 is cheap):
		# the wasm is loaded by a fixed name, and a stale engine next to a new
		# page is the one mismatch to avoid.
		Cache-Control "no-cache"
		X-Content-Type-Options "nosniff"
		Referrer-Policy "no-referrer"
		Content-Security-Policy "default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; connect-src 'self'; style-src 'self' https://fonts.googleapis.com; font-src https://fonts.gstatic.com; img-src 'self' data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
	}
	@wasm path *.wasm
	header @wasm Content-Type application/wasm
```

`'wasm-unsafe-eval'` is what lets the page compile WebAssembly without
allowing `eval` for JavaScript. The page carries the same policy in a
`<meta>` (all but `frame-ancestors`, which only a header can set), so it holds
on any server. Fonts come from Google Fonts, as on the landing.

The front door (`demo-caddy`, `/home/cpo/varpulis-demo/repo/deploy/demo/Caddyfile`
on the host) must stop redirecting the path and send it to the site container:

```caddy
# remove `/playground /playground/*` from the @retired matcher, then add:
@playground path /playground /playground/*
reverse_proxy @playground varpulis-site:80
```

Validate before reloading, as `site/DEPLOY.md` says; that Caddy carries other
sites. Cloudflare caches 404s for static-looking paths for a few minutes, so
route the path before announcing it; the `?v=` on each asset changes with
every build.
