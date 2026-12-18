# AdPulse — Agent Instructions

## Project Overview
AdPulse is an AI-native advertising intelligence and campaign optimization platform focused on Digital Out-of-Home (DOOH) advertising.

The project demonstrates production-oriented backend engineering, data engineering, distributed systems and applied AI.

## Project Context
Consult the following documents as relevant to the assigned task:

- `docs/PROJECT_CONTEXT.md` — Business objectives and requirements.
- `docs/ARCHITECTURE.md` — System architecture.
- `docs/ROADMAP.md` — Implementation priorities.
- `docs/DATASET.md` — Dataset schema and limitations.
- `docs/DECISIONS.md` — Technical decisions and trade-offs.
- `docs/PROGRESS.md` — Current implementation status.

## Development Guidelines
- Follow modular, maintainable and testable engineering practices.
- Prefer simple solutions before introducing distributed infrastructure.
- Explain significant architectural decisions and their trade-offs.
- Do not introduce unnecessary dependencies or frameworks.
- Implement appropriate error handling, logging and tests.
- Preserve backward compatibility where applicable.
- Use the project's `.venv` Python environment.

## Data Engineering Guidelines
- Preserve raw datasets without modification.
- Maintain clear separation between raw, cleaned and analytical data.
- Ensure ingestion is idempotent and reproducible.
- Clearly distinguish real-world data from synthetic advertising events.
- Never fabricate dataset fields or performance metrics.

## Security
- Never commit credentials, API keys or raw datasets.
- Request approval before destructive operations, installing new dependencies or making significant infrastructure changes.
- Do not access proprietary Elaview code or internal company data.

## Workflow
- Inspect relevant existing code before making changes.
- For substantial changes, propose an implementation plan first.
- Run relevant tests after implementation.
- Update PROGRESS.md after completing significant tasks.
- Record important architectural decisions in DECISIONS.md.
- Do not implement future roadmap phases unless explicitly requested.