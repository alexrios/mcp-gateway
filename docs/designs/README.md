# Design Specifications

This directory holds canonical technical design specifications and empirical proof reports for `mcpgw` following the Elephant-Goldfish Model (EGM) workflow.

## Workflow

1. **Ideate (`/egm-brainstorm`)**: Stress-test early architectural concepts and tradeoffs before writing a formal spec.
2. **Draft (`/egm-draft`)**: Author a structured design specification in this directory (`docs/designs/<topic>.md`) with explicit interfaces, invariants, side effects, and verification plans.
3. **Review (`/egm-review`)**: Run multi-lens adversarial review against the drafted spec and resolve open findings before implementation.
4. **Drift Check (`/egm-drift-report`)**: Compare checked-in specs against live package contracts and implementation.

## Index

See [SITEMAP.md](./SITEMAP.md) for the canonical status/date/scope catalog and [docs/diagrams/](../diagrams/) for the editable Excalidraw architecture diagrams (`.excalidraw`, `.svg`, `.png`).

| Document | Author | Primary Component |
| :------- | :----- | :---------------- |
| [Empirical Performance & Roofline Efficiency Proof](./performance-roofline-proof.md) | `perf-profiler` | [Core Gateway Packages](../../internal/README.md) (`blobs`, `cache`, `daemon`, `index`, `policy`, `sandbox`, `server`, `telemetry`, `upstream`) |
| [Composing `mcpgw` + `mujo`: Dual-Plane Agent Isolation](./mujo-integration.md) | `docs-integrator` | [Core Gateway Packages](../../internal/README.md) (`daemon`, `server`, `policy`, `cache`, `telemetry`, `metrics`) & [CLI Entrypoint](../../cmd/mcpgw/README.md) |
