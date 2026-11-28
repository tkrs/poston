# Changelog

## [2.0.0](https://github.com/tkrs/poston/compare/v1.3.0...v2.0.0) (2026-11-28)


### ⚠ BREAKING CHANGES

* Settings::does_recover is removed (use recovery_settings). send returns ClientError::Terminated after terminate instead of Ok. ClientError::Buffer holds a boxed error, and SendChannel / ReceiveChannel hold no payload. With with_max_queued_entries set, send can return ClientError::QueueFull, and the limit now covers records waiting in the channel as well as the worker's queue.

### Features

* add queue limit (max_queued_entries) and clean up codebase ([#243](https://github.com/tkrs/poston/issues/243)) ([2b5ec20](https://github.com/tkrs/poston/commit/2b5ec203b519b4a04bfa2147d6bbfbce762d9d0a))
* apply the queue limit to the client channel too, and export ClientError ([#246](https://github.com/tkrs/poston/issues/246)) ([efd72ec](https://github.com/tkrs/poston/commit/efd72ec9daea67baa682099103a58af87dc9443c))
* back off retries while fluentd is unreachable, and add max retries ([#245](https://github.com/tkrs/poston/issues/245)) ([f58634f](https://github.com/tkrs/poston/commit/f58634f2d4bc0e1efc0c30fc03c76b1dd34353f8))


### Bug Fixes

* retry failed emitters without new messages and avoid panics ([#241](https://github.com/tkrs/poston/issues/241)) ([cd21b06](https://github.com/tkrs/poston/commit/cd21b061fb10abe4ebaf8160c321973112e7958f))

## [1.3.0](https://github.com/tkrs/poston/compare/v1.2.0...v1.3.0) (2025-06-03)


### Features

* ignore does_recover ([#222](https://github.com/tkrs/poston/issues/222)) ([df9a16d](https://github.com/tkrs/poston/commit/df9a16d2ee93180cdbbf8a99b213995f61dd4960))

## [1.2.0](https://github.com/tkrs/poston/compare/v1.1.0...v1.2.0) (2025-06-02)


### Features

* add recovery configuration ([#220](https://github.com/tkrs/poston/issues/220)) ([fec6205](https://github.com/tkrs/poston/commit/fec6205349b9042624f8ef38777a2ca6f816669c))

## [1.1.0](https://github.com/tkrs/poston/compare/v1.0.0...v1.1.0) (2025-05-28)


### Features

* enable recovery of failed messages ([a4e8353](https://github.com/tkrs/poston/commit/a4e835302ff6762ea60a4d4e21650575e8e75103))
* enable recovery of failed messages ([5dcfc3f](https://github.com/tkrs/poston/commit/5dcfc3f1a24e7d5f91f0968d42ad490476b4fcb5))

## [1.0.0](https://github.com/tkrs/poston/compare/v0.7.8...v1.0.0) (2024-12-17)


### ⚠ BREAKING CHANGES

* enhance error structures

### Features

* enhance error structures ([34b4776](https://github.com/tkrs/poston/commit/34b4776a262bb914b81810f74f3fa7cef00f6809))
