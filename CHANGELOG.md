# Changelog

<!-- version list -->

## v0.3.0 (2026-12-25)

### Bug Fixes

- free payloads as soon as a step or a failed run is done with them ([`4455672`](https://github.com/olmesm/py-interceptors/commit/4455672f78fb7beb38514f7b693a3ed3b27bce48))
- run a blocking call from a pool stage on the worker it already has ([`9d85683`](https://github.com/olmesm/py-interceptors/commit/9d85683718cf7c29c9f7bcb2448d1a153df6c205))
- keep the __cause__ of a failed fan-out item ([`9ed1abf`](https://github.com/olmesm/py-interceptors/commit/9ed1abf5a32b17cc8f7859ea1455920be633d2cc))
- resolve and inject the dependencies of stream interceptors ([`6d66ce1`](https://github.com/olmesm/py-interceptors/commit/6d66ce121f8eabd7f7ddaba08705fc3a76a0d01a))
- catch wrong payloads in type checkers and accept more types at compile ([`8ebc3a9`](https://github.com/olmesm/py-interceptors/commit/8ebc3a9764b7c4b144a1a2707c28eb36678c8806))

### Documentation

- license the project under MIT ([`c0167c1`](https://github.com/olmesm/py-interceptors/commit/c0167c1d426a191fab57d26f850cbaecb0a9aee5))
- show how to fan out over large items without holding them all ([`eeeda1c`](https://github.com/olmesm/py-interceptors/commit/eeeda1c339a02a3942f1c8af3e48f3683f5e4675))
- list the guarantees and document cleanup, nesting and cancellation ([`dc589cd`](https://github.com/olmesm/py-interceptors/commit/dc589cd708fe5713bae8df43d9f8fab993a556a7))

### Features

- check values against declared types with Runtime(check_types=True) ([`c9c61d2`](https://github.com/olmesm/py-interceptors/commit/c9c61d232a43c139c05012c5090a5e4a9a0f7d18))
- add a cleanup stage and run any nesting of policies without deadlocks ([`c6e4729`](https://github.com/olmesm/py-interceptors/commit/c6e4729e337748f799a6bf18fa54dcbd5d27e705))

## v0.2.1 (2026-10-06)

### Bug Fixes

- reject a StreamChain passed directly to the runtime with a clear error ([`9e5625a`](https://github.com/olmesm/py-interceptors/commit/9e5625a526cb3391bcc1542a9bf3b93157ec07ae))

### Documentation

- match the docs to the code and document what was missing ([`c007d70`](https://github.com/olmesm/py-interceptors/commit/c007d70a4b63cf84e41029b99f6a69cd212861ce))
- one FastAPI example, no polars, examples imported as a package ([`5cf0628`](https://github.com/olmesm/py-interceptors/commit/5cf06284ffb3d4d098f1fc099bb4dcf0d1a34e35))

## v0.2.0 (2026-10-06)

### Refactoring

- collapse builders, dedupe the runtime, drop unused public names ([`1cdf643`](https://github.com/olmesm/py-interceptors/commit/1cdf643f2c26c42d577a87a474f6eb78dca8499e))

### Breaking Changes

- Portal, ExecutionPolicy, Context, CompilationError, Runtime.startup() and Runtime.validate() are removed. Policies take plain string names. Policy (the union) is exported in their place. Use `async with Runtime()` instead of startup(). BoundInterceptor is no longer exported.

## v0.1.1 (2026-10-06)

### Bug Fixes

- resolve dependencies per execution scope and harden the runtime ([`492cbb3`](https://github.com/olmesm/py-interceptors/commit/492cbb3c9b51fff6ea8371624ccdd550fdf1d216))

## v0.1.0 (2026-05-14)

### Features

- Add interceptor dependencies via `.use(Cls, **kwargs)` and `.provide()` ([`4761969`](https://github.com/olmesm/py-interceptors/commit/47619697db842a8c37d694b83da16cb0b099e7f2))
- Add `Runtime.run_blocking` for sync callers driving async chains ([`31702b1`](https://github.com/olmesm/py-interceptors/commit/31702b157a50efdaffcec92151fb20bd071c7902))
- Initial release: typed interceptor chains, stream stages, and a Runtime with thread, pool and async policies ([`40ccb6e`](https://github.com/olmesm/py-interceptors/commit/40ccb6e59d4a375d8a99b0d7fdbc6a738c7892d1))
