# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

- *deps(deps)*: bump tokio from 1.55.0 to 1.55.1 ([#144](https://github.com/apalis-dev/apalis-redis/pull/144))
## [1.6.0](https://github.com/apalis-dev/apalis-redis/releases/tag/v1.6.0)

- *deps(deps)*: bump tokio from 1.54.2 to 1.55.0 ([#141](https://github.com/apalis-dev/apalis-redis/pull/141))
## [1.5.0](https://github.com/apalis-dev/apalis-redis/releases/tag/v1.5.0)

- *deps(deps)*: bump tracing from 0.1.44 to 0.1.45 ([#137](https://github.com/apalis-dev/apalis-redis/pull/137))
- *deps(deps)*: bump tracing-subscriber from 0.3.23 to 0.3.24 ([#138](https://github.com/apalis-dev/apalis-redis/pull/138))
## [1.4.0](https://github.com/apalis-dev/apalis-redis/releases/tag/v1.4.0)

- *deps(deps)*: bump serde_json from 1.0.154 to 1.0.157 ([#132](https://github.com/apalis-dev/apalis-redis/pull/132))
- *deps(deps)*: bump serde from 1.0.229 to 1.0.230 ([#133](https://github.com/apalis-dev/apalis-redis/pull/133))

## [1.3.0](https://github.com/apalis-dev/apalis-redis/releases/tag/v1.3.0)

- *deps(deps)*: bump apalis-workflow from 1.2.0 to 1.3.0 ([#130](https://github.com/apalis-dev/apalis-redis/pull/130))
- *deps(deps)*: bump apalis from 1.2.0 to 1.3.0 ([#129](https://github.com/apalis-dev/apalis-redis/pull/129))
- *deps(deps)*: bump redis from 1.8.2 to 1.8.3 ([#125](https://github.com/apalis-dev/apalis-redis/pull/125))
- *deps(deps)*: bump apalis-codec from 1.2.0 to 1.3.0 ([#124](https://github.com/apalis-dev/apalis-redis/pull/124))

## [1.2.0](https://github.com/apalis-dev/apalis-redis/releases/tag/v1.2.0)

- *deps(deps)*: bump apalis-core from 1.1.1 to 1.2.0 ([#123](https://github.com/apalis-dev/apalis-redis/pull/123))
## [1.1.1](https://github.com/apalis-dev/apalis-redis/releases/tag/v1.1.1)

- _fix_: ensure ack handles max_attempts and RetryAfterError ([#121](https://github.com/apalis-dev/apalis-redis/pull/121))

## [1.1.0](https://github.com/apalis-dev/apalis-redis/releases/tag/v1.1.0)

- chore: add auto-release and auto-changelog scripts ([#119](https://github.com/apalis-dev/apalis-redis/pull/119))
- _fix_: repair Redis introspection queries used by `apalis-board` (queues, workers, metrics and tasks), keeping compatibility with set-backed job states ([#116](https://github.com/apalis-dev/apalis-redis/pull/116))

## [1.0.0] - 2026-10-12

- _bump_: Bump to v1.0.0

## [1.0.0-rc.11] - 2026-10-08

- _bump_: Bump to v1.0.0-rc.11 compatible with apalis-core@1.0.0-rc.12

## [1.0.0-rc.10] - 2026-09-29

- deps(deps): bump redis from 1.7.0 to 1.7.1 ([#107](https://github.com/apalis-dev/apalis-redis/pull/107))
- deps(deps): bump thiserror from 2.0.20 to 2.0.21 ([#106](https://github.com/apalis-dev/apalis-redis/pull/106))
- ci(deps): bump actions/checkout from 4 to 7 ([#105](https://github.com/apalis-dev/apalis-redis/pull/105))
- _fix_: handle inconsistent inflight keys and events ([#104](https://github.com/apalis-dev/apalis-redis/pull/104))

## [1.0.0-rc.9] - 2026-09-23

- deps(deps): bump event-listener from 5.4.1 to 5.4.2 ([#97](https://github.com/apalis-dev/apalis-redis/pull/97))
- deps(deps): bump redis from 1.2.4 to 1.3.0 ([#88](https://github.com/apalis-dev/apalis-redis/pull/88))
- ci(deps): bump actions/cache from 5 to 6 ([#87](https://github.com/apalis-dev/apalis-redis/pull/87))
- deps(deps): bump log from 0.4.32 to 0.4.33 ([#86](https://github.com/apalis-dev/apalis-redis/pull/86))
- ci(deps): bump actions/checkout from 6 to 7 ([#85](https://github.com/apalis-dev/apalis-redis/pull/85))
- ci(deps) : bump pozil/auto-assign-issue from 3 to 4 ([#80](https://github.com/apalis-dev/apalis-redis/pull/80))
- ci(deps): bump codecov/codecov-action from 6 to 7 ([#78](https://github.com/apalis-dev/apalis-redis/pull/78))
- deps(deps): bump tokio from 1.52.2 to 1.52.3 ([#71](https://github.com/apalis-dev/apalis-redis/pull/71))
- _chore_: improve the changelog generation process on prs ([#84](https://github.com/apalis-dev/apalis-redis/pull/84))
- _fix_: update change log to add CHANGELOG commits

## [1.0.0-rc.8] - 2026-05-08

- _chore_: add sentinel example
- _feat_: idempotency for tasks (#67)
- _chore_: streamline vacuuming and examples (#68)
- _feat_: add support for cluster mode (#69)

## [1.0.0-rc.7] - 2026-04-09

- _bump_: Bump to v1.0.0-rc.7 (#58)

## [1.0.0-rc.6] - 2026-03-18

- _bump_: Bump to v1.0.0-rc.6 (#48)

## [1.0.0-rc.4] - 2026-02-21

- _deps(deps)_: bump redis from 0.32 to 1.0 (#39)

## [1.0.0-rc.3] - 2026-02-03

- _bump_: Bump to v1.0.0-rc.3 (#35)

## [1.0.0-rc.2] - 2026-01-10

- _bump_: Bump to v1.0.0-rc.1 (#24)
- _ci(deps)_: Bump actions/upload-artifact from 4 to 5 (#3)
- _deps(deps)_: bump serde_json from 1.0.147 to 1.0.148 (#26)

## [0.7.4] - 2025-11-18

### 💼 Other

- To v0.7.4 (#632)

## [0.7.3] - 2025-08-14

### 🐛 Bug Fixes

- _(deps)_ Update rust crate redis to 0.32 (#584)

### 💼 Other

- Apalis to v0.7.3 (#595)

## [0.7.2] - 2025-05-27

### 🐛 Bug Fixes

- _(apalis-redis)_ Enable "allow-undeclared-keys" for dragonflydb in `stats.lua` (#567)
- _(deps)_ Update rust crate redis to 0.31 (#555)

### 💼 Other

- Apalis to v0.7.2 (#580)

## [0.7.1] - 2025-04-24

### 💼 Other

- To v0.7.1 (#559)

## [0.7.0] - 2025-03-24

### 🐛 Bug Fixes

- _(deps)_ Update rust crate redis to 0.28 (#495)
- Reenqueue oprphaned before starting streaming (#507)
- RedisStorage incorrect running_count stat (#506)
- _(deps)_ Update rust crate redis to 0.29 and deadpool-redis to 0.20 (#527)

### 💼 Other

- Generic retry persist check (#498)
- Add associated types to the `Backend` trait (#516)
- To 0.7.0 (#536)

### 🧪 Testing

- Integration tests for aborting jobs and panicking workers (#508)

## [0.6.4] - 2025-01-15

### 🐛 Bug Fixes

- Handle vacuuming correctly for backends (#491)

### 💼 Other

- To v0.6.4 (#500)

## [0.6.3] - 2025-01-05

### 💼 Other

- To v0.6.3 (#490)

### ⚙️ Miscellaneous Tasks

- Improve examples (#484)

## [0.6.2] - 2024-12-15

### 💼 Other

- To v0.6.2 (#482)

## [0.6.1] - 2024-12-10

### 🐛 Bug Fixes

- Re-export redis ConnectionManager & RedisError (#465)
- Reenque_orphaned for RedisStorage (#468)
- Allow polling only when worker is ready (#472)

### 💼 Other

- To v0.6.1 (#479)

### ⚙️ Miscellaneous Tasks

- Remove unused dependencies (#469)

## [0.6.0] - 2024-11-28

### 🐛 Bug Fixes

- Target done jobs with vacuuming instead of dead jobs (#446)
- _(deps)_ Update rust crate tower to 0.5 (#461)
- Minor ack bug on redis (#463)

## [0.5.5] - 2024-09-05

### 🐛 Bug Fixes

- Tower changes (#407)

### 💼 Other

- To 0.5.5 (#408)

## [0.5.4] - 2024-09-05

### 💼 Other

- 0.5.4 (#405)

### ⚙️ Miscellaneous Tasks

- Add repository to metadata (#345)

## [0.5.3] - 2024-05-27

### 💼 Other

- Be sure to keep track the job context (#289)
- To version 0.5.3 (#328)

## [0.5.2] - 2024-05-20

### 🐛 Bug Fixes

- _(deps)_ Update rust crate async-trait to 0.1.79 (#274)
- _(deps)_ Update rust crate async-trait to 0.1.80 (#293)
- _(deps)_ Update rust crate redis to 0.25.3 (#310)
- _(deps)_ Update rust crate chrono to 0.4.38 (#305)
- _(deps)_ Update rust crate futures to 0.3.30 (#307)
- _(deps)_ Update rust crate async-stream to 0.3.5 (#304)
- _(deps)_ Update rust crate log to 0.4.21 (#308)

### 💼 Other

- To version 0.5.2 (#322)

## [0.5.1] - 2024-03-13

### 🐛 Bug Fixes

- _(deps)_ Update rust crate redis to 0.25 (#260)

### 💼 Other

- To version 0.5.1 (#265)

## [0.4.9] - 2024-01-10

### 💼 Other

- To v0.4.9 (#232)

## [0.4.8] - 2024-01-05

### 🚀 Features

- Configurable worker set as dead (#220)
- [**breaking**] Configurable concurrency per worker (#222)

### 🐛 Bug Fixes

- _(deps)_ Update rust crate redis to 0.24 (#216)
- _(deps)_ Update rust crate async-trait to 0.1.77 (#225)

### 💼 Other

- To v0.4.8 (#229)

## [0.4.7] - 2023-11-18

### 🐛 Bug Fixes

- Allow cargo build --all-features (#204)

## [0.4.6] - 2023-11-09

### 🐛 Bug Fixes

- _(deps)_ Update rust crate async-trait to 0.1.74

## [0.4.5] - 2023-10-11

### 🐛 Bug Fixes

- _(deps)_ Update rust crate async-trait to 0.1.73

### 💼 Other

- V0.4.5

## [0.4.4] - 2023-07-31

### 💼 Other

- To version v0.4.4

## [0.3.0] - 2022-06-05
