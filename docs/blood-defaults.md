# Runtime and standard library defaults

> [!WARNING]
> **Blood's cryptography (`std.crypto` and BLAKE3 in `std.hash`) and TLS are early pre-alpha and unaudited. Do not use them in production.** Their APIs will change.

What Blood picks when you don't say, what each choice costs, and how to change it.

| Area | Default | What it costs | Change it |
|---|---|---|---|
| [Maps](#maps) | A fast hash with no random seed | Someone who chooses the keys can make lookups slow | `std.SecureMap` |
| [Memory](#memory) | Each thread keeps some freed memory | The process stays bigger after a burst | `BLOOD_RT_NOCACHE=1`, for debugging |
| [CPU](#cpu) | AVX2 on x86-64, Apple M1 on a Mac | The program won't start on older CPUs | `BLOOD_CPU=generic` |
| [macOS version](#macos-version) | 15.0 or newer | The program won't start on older systems | `MACOSX_DEPLOYMENT_TARGET=14.0` |
| [Budgets](#budgets) | Compile-time code stops at 50 million steps or 1 million allocations | A long computation is refused | `@budget` |
| [What a package may do](#what-a-package-may-do) | A package you fetch gets no access and can't call C | You grant access by hand | `Dep { caps, allow_ffi }`, `Grant` |
| [TLS](#tls) | TLS 1.3 only | No check for revoked certificates | Don't use it in production |
| [Standard library](#the-prebuilt-standard-library) | A compiled copy ships with `blood` | None: it saves building `std` in each project | `BLOOD_STD_STORE` |

## Maps

`std.Map`, `std.Set` and `std.OrderedMap` hash with no random seed. That makes them fast, gives the same
order on every run, and lets them work at compile time. It also means someone who can choose the keys
can choose ones that collide, and make every lookup scan the map.

**Don't put keys from users or the network in them.** Use `std.SecureMap<K, V>`, or
`std.SecureMap<T, ()>` for a set. Each map hashes with SipHash-1-3 and its own random key, so
`std.SecureMap.new()` needs `std.sys.Random`. `with_key(key)` takes a fixed key, for tests and
compile-time code.

`pkg/http` never puts request headers in a map. It scans them in order and limits how many it accepts: 32
for HTTP/1.1, unless you raise `ConnLimits.max_headers`.

## Memory

Blood has no garbage collector and no hidden reference counts. Only types made for sharing, such as
`Shared`, `Channel` and `Sink`, count references. A `str` of up to 23 bytes needs no allocation.

A thread keeps small blocks it frees and reuses them:

- **Blocks up to 4 KiB** go on free lists that hold at most about 202 KiB per thread.
- **32- and 64-byte blocks** come from 16 KiB slabs. After a burst, an ordinary thread keeps up to a
  quarter of its peak, within 4 to 64 MiB. A pool worker keeps 512 KiB between batches and 128 KiB when
  idle.
- **Larger blocks** go straight to the system allocator, and a thread gives everything back when it exits.

Three switches help find memory bugs. The `BLOOD_RT_` prefix is part of the name.

| Set | Effect |
|---|---|
| `BLOOD_RT_SCRUB=1` | Fills freed memory with `0xDD` and checks it before reuse |
| `BLOOD_RT_NOCACHE=1` | Sends every allocation to the system allocator, for `leaks` and Instruments; `--asan` implies it on Linux and macOS |
| `BLOOD_RT_GUARD=1` | Puts allocations next to guard pages |

## CPU

| Target | Builds for |
|---|---|
| x86-64 | `x86-64-v3`: AVX2, so Intel Haswell, AMD Zen or newer |
| Linux arm64 | `armv8.2-a` with dot product and LSE atomics |
| Windows arm64 | `armv8-a` with LSE atomics and crypto |
| Macs with Apple silicon, and Apple simulators | `apple-m1` |
| iPhone and other Apple devices | Clang's default for the device |
| WebAssembly | 128-bit SIMD, bulk memory, mutable globals, sign extension and saturating conversions |

Set `BLOOD_CPU` to change it for a build:

- `BLOOD_CPU=generic` omits the optional CPU flag on every target, including `-msimd128` on WebAssembly
  (keeping the four other base WebAssembly features above and lowering SIMD without `simd128`). Use
  `BLOOD_CPU=no-simd128` to also pass `-mno-simd128` explicitly to LLVM.
- `BLOOD_CPU=x86-64-v4` names another CPU; this one turns on AVX-512.
- A value that starts with `-`, such as `-march=armv8-a+crypto`, goes to Clang as it is.

A build for a different architecture ignores `BLOOD_CPU`, except for `generic` and, on WebAssembly,
features such as `no-simd128`.

Some hashing and encryption code, such as SHA-256, AES-GCM and CRC-32, looks for the CPU's own instructions
while the program runs and uses them if they're there.

On x86-64, `BLOOD_CPU=-mno-sha`, `-mno-aes` or `-mno-pclmul` (and `BLOOD_CPU=native` without SHA) drops
the matching hardware helpers and runtime checks. Because `-mno-*` replaces `-march=x86-64-v3`, `-mno-sha`
picks scalar SHA-256, whereas `native` on an AVX2 CPU without SHA uses direct AVX2.

`blood test` builds without optimization, and `blood test --release` with it. Both use the same CPU
target, and neither reuses the other's results.

## macOS version

Programs built for macOS need 15.0 or newer. `MACOSX_DEPLOYMENT_TARGET` accepts `14`, `14.0` or `14.2.1`;
a value it can't read leaves the default. On Apple silicon the oldest possible version is 11.0. Builds for
iOS and the other Apple systems ignore this variable.

## Budgets

`@budget(max_steps: .., max_heap_allocs: .., max_buffer_copies: ..)` limits a `fn` or a `const` (`test` declarations do not take `@budget`).

- **At compile time,** the defaults above apply without it. You can raise them to 500 million steps and
  10 million allocations.
- **At run time,** going over stops the program with `step_budget_exceeded`, `heap_budget_exceeded` or
  `buffer_copy_budget_exceeded`. Only the paths that run are checked. Memory from
  `provide { std.mem.Arena }` doesn't count.

A budget can keep a function from being inlined, so put it on a small private test wrapper `fn` that calls your hot function,
not on the hot function itself.

## What a package may do

Your own package may do what its `needs {}` say. `caps` in `package.blood` narrows that (`caps: []`
allows nothing), and `test_caps` adds access for tests. Other packages in your workspace work the same way.

A package you fetch gets nothing until you grant it:

- **Direct dependency:** `Dep { caps: [...] }` is all it gets. Its own manifest can only ask for less.
- **Dependency of a dependency:** if it asks for access, the root manifest needs a `Grant` that names the
  chain, such as `Grant { via: ["http", "tls"], caps: [.Fs] }`. Only the root's grants count. A new chain or a wider
  request needs a new grant.
- **C code:** `allow_ffi: true` on the `Dep` or `Grant`. This runs **trusted native code** with all of
  your program's rights. It isn't a sandbox. `ffi.symbols` lists what the package links, so read it first.
- **C callbacks:** a fetched package may define `@export` or `@c_fn` functions only if you list each
  exact name in `allow_callbacks`.

`package.lock` pins the contents of every fetched package. Blood refuses a copy in `.blood/pkgs/`
if any pinned file changes or disappears. If the only difference is extra files, such as
`.DS_Store`, Blood can replace the whole copy from the verified cache on macOS and Linux.
Keep your own files outside these directories.

### Using a dependency's C service

Your root package can `provide` a C service without an `ffi` block of its own when a direct dependency
owns the service and you gave that dependency `allow_ffi: true`. For example, `provide { ui.WindowHost }`
for a desktop app.

The `provide` must be written in the body of the root `main` or a test. It doesn't work in a helper, a
closure or a forked task. It also doesn't cover:

- `std.os.Libc`, `std.Unsafe` or C functions the root declares itself
- a service marked `@indirect`
- `test_deps`, dependencies of dependencies, even with a `Grant`, or packages other than the root

Those need an `ffi` block.

## TLS

`pkg/tls` and `pkg/tls/io` implement TLS 1.3 and X.509 validation in Blood, with no outside TLS library.
They have no TLS 1.2 and don't check whether a certificate was revoked. They are unaudited: see
[`pkg/tls/README.md`](../pkg/tls/README.md) and the [security policy](../.github/SECURITY.md).

## The prebuilt standard library

`blood` ships with `std` already compiled and checked, in a `std-store` directory. Inside a checkout
of Blood itself, it builds from the checkout's `std/`. `BLOOD_STD_STORE=DIR` uses another copy, and fails if
it can't read it. `BLOOD_STD_STORE=0` uses none.
