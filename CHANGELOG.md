# Changelog

## 0.2.2 (2026-12-06)

- Dependency updates:
  - Bump the actions group with 3 updates (#20)
  - Bump the go group with 3 updates (#21)

## 0.2.1 (2026-12-01)

- Prometheus v0.315.1 → v0.316.0. Duration expressions and the anchored/smoothed range
  selectors are now always on upstream, so the removed parser options are dropped (no behaviour
  change). Go 1.26.7 minimum (required by Prometheus v0.316).

## 0.1.2 (2026-11-16)

- Bump vgi-go to 0.42.2.
- CI tooling (haybarn-unittest, lint helpers) runs on Python 3.14.

## 0.1.1

First complete release (v0.1.0 shipped macOS and Windows binaries only: the Linux builds
failed a release-workflow glibc check that wrongly rejected statically linked Go binaries).

- Catalog and schema descriptions rewritten for vgi-lint 2.8 (no object lists; distinct comments).

## 0.1.0

Initial worker generated from the VGI starter template.

Targets: vgi-go 0.42 · VGI protocol 3.3 · Haybarn 2.0.0rc11 · vgi-lint-check 2.x (unpinned)
