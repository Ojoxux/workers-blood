# Blood alpha issues found while building workers-blood

Reported while implementing this SDK against Blood 0.0.23.

## 1. No wasm-only linker flags in the manifest

`Ffi { common: Link { ld_flags: ["--allow-undefined"] } }` is passed to native `clang` too, so
`blood test` of any package declaring it fails to link (`clang: error: unknown argument:
'--allow-undefined'`). There is no `wasm` section on `Link` / `Ffi` to scope wasm linker flags.
Workaround: `scripts/wasm-ld` wrapper via `BLOOD_WASM_LD` that adds `--allow-undefined`.

## 2. `@export` functions in dependency packages are not rooted in a cdylib build

Building `blood build hello.main --cdylib --target wasm32-unknown-unknown` only exports the
`@export` functions of the built package; `@export`s in a dependency (`pkg/workers`) are dropped.
Workaround: the user package re-exports the ABI entry points (`worker_open`, `worker_out`, ...).

## 3. A `@export` cannot `provide { std.Unsafe }` when it has `needs { ... }`

`provide { std.Unsafe } { ... }` inside an `@export` with `needs { Host }` is refused
("only ... an @export or @c_fn function without needs can open std.Unsafe on its own"). So host
results cannot be read through a raw pointer from a handler that needs an extern service. The
SDK passes caller-owned `mut out` buffers instead.

## 4. Closure types cannot forward a concrete failure row

`handler: (A, B) -> C fails { workers.Error }` is rejected ("a closure type forwards `fails E`");
only the marker `fails E` is accepted and the enclosing function must forward it too. The SDK
uses `(A, B) -> Result<C, Error>` closures instead.

## 5. Wrapping a synchronous host import in `WebAssembly.Suspending` corrupts concurrent calls

With JSPI, if a host import that never awaits is wrapped in `WebAssembly.Suspending` (as an
`async` function), two concurrent promising invocations of the same instance can trap with
`double_free` (trap code 19) or read garbage in the reply. Only imports that actually await a
promise should be wrapped. (The host now keeps a `SUSPENDING` set and uses plain sync functions
for everything else.)

## 6. Inlining a function that mixes Stream ops and a suspending call breaks concurrent calls

When a helper that calls both `Env.stream` / `Stream.*` and a suspending host call (e.g.
`fetch_url`) is inlined into the handler, two concurrent JSPI invocations of the same instance
trap with `double_free` / `unreachable` (the second one fails). Marking that helper
`@inline(never)` avoids it. See `examples/hello/hello.blood` (`handle_stream`).
