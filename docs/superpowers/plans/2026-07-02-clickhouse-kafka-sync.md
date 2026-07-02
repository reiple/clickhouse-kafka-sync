# ClickHouse Kafka Sync Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a React/Vite/MUI web app with a Node API that lists Kafka topics, previews ClickHouse DDL, executes table creation, and records execution history in SQLite.

**Architecture:** The frontend is a Vite React app using MUI for UI and Zustand for client state. The backend is an Express server that loads `config/app.config.json`, uses KafkaJS to list topics, generates DDL from the existing design in `DDL.md`, executes SQL through ClickHouse, and stores execution history in SQLite.

**Tech Stack:** React, Vite, TypeScript, MUI, Zustand, Express, KafkaJS, ClickHouse client, better-sqlite3, Vitest.

---

## File Structure

- `package.json`: scripts and dependencies for frontend, backend, and tests.
- `vite.config.ts`: Vite and dev proxy config.
- `tsconfig.json`, `tsconfig.node.json`: TypeScript configs.
- `index.html`: frontend entry point.
- `config/app.config.example.json`: editable sample connection config.
- `config/app.config.json`: local default config for development.
- `server/index.ts`: Express server and API routes.
- `server/config.ts`: config file loading and public config shaping.
- `server/ddl.ts`: deterministic ClickHouse DDL generator.
- `server/db.ts`: SQLite setup and execution history persistence.
- `server/kafka.ts`: Kafka topic metadata lookup.
- `server/clickhouse.ts`: ClickHouse DDL execution.
- `src/App.tsx`: main app shell.
- `src/api/client.ts`: frontend API client.
- `src/store/useAppStore.ts`: Zustand state and async actions.
- `src/components/*.tsx`: dashboard UI sections.
- `src/styles.css`: global app styling and MUI-friendly layout polish.
- `tests/ddl.test.ts`: DDL generator unit tests.

## Tasks

### Task 1: Project Scaffold

- [ ] Create package and TypeScript/Vite config files.
- [ ] Add React entry files.
- [ ] Add dependency scripts: `dev`, `server`, `build`, `test`.
- [ ] Verify `npm install` can resolve dependencies.

### Task 2: DDL Generator

- [ ] Write `tests/ddl.test.ts` first with cases for name sanitization, statement count, and statement ordering.
- [ ] Implement `server/ddl.ts` with `generateDdl(input, config)`.
- [ ] Run `npm test -- ddl`.

Expected statement order:

1. local `ReplicatedMergeTree` table
2. distributed table
3. Kafka Engine table
4. materialized view

### Task 3: Backend API

- [ ] Implement config loading in `server/config.ts`.
- [ ] Implement SQLite initialization in `server/db.ts`.
- [ ] Implement Kafka topic listing in `server/kafka.ts`.
- [ ] Implement ClickHouse execution in `server/clickhouse.ts`.
- [ ] Implement Express routes in `server/index.ts`.
- [ ] Verify server starts with `npm run server`.

### Task 4: Frontend Store And API Client

- [ ] Implement typed API calls in `src/api/client.ts`.
- [ ] Implement Zustand state and async actions in `src/store/useAppStore.ts`.
- [ ] Ensure selecting a cluster clears selected topic and previous DDL.

### Task 5: MUI UI

- [ ] Implement `ClusterSidebar`.
- [ ] Implement `TopicTable`.
- [ ] Implement `DdlPreview`.
- [ ] Implement `ActionBar`.
- [ ] Compose the dashboard in `src/App.tsx`.
- [ ] Match the approved mockup: left cluster list, center topic table, right DDL preview, bottom status area.

### Task 6: Verification

- [ ] Run `npm test`.
- [ ] Run `npm run build`.
- [ ] Start the dev server.
- [ ] Verify the page loads and the core workflow updates UI state.

## Notes

- `git` is not available in the current environment, so commit steps cannot be performed here.
- The default config should be safe for local development and easy to edit for real Kafka/ClickHouse targets.
- Secrets should not be returned from `GET /api/config`.

