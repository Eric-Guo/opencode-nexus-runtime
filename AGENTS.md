# Repository Guidelines

## Project Structure

Develop this package in the `packages/nexus-runtime` submodule of OpenCode’s `eric_dev` branch. The managed OpenCode service hosts the Nexus Agent and Local Runner. Start at `src/runtime.ts` for the main entry point and check `package.json` for public subpath exports.

Runtime modules and bundled adaptation data live in `src/`. The development CLI and extension live in `dev/`. Build, packaging, and conformance scripts live in `script/`. The pinned Nexus SDK archive lives in `vendor/`.

## Build and Local Development

From the OpenCode workspace root, run `git submodule update --init -- packages/nexus-runtime`, then `bun install` to resolve workspace dependencies. Run the following commands from the submodule directory.

- `bun dev/cli.ts help` lists development commands. To exercise a running service, enable the development extension as described in `README.md`.
- `bun run typecheck` checks types during development. Use `bun run typecheck:tsc` to reproduce the compiler check used for publishing.
- `bun run build` regenerates Node ESM output and TypeScript declarations in `dist/`.

## Coding Style and Naming

Use TypeScript ES modules, two-space indentation, double quotes, and no trailing semicolons. Follow the OpenCode workspace’s Prettier configuration and oxlint rules. Use kebab-case for module filenames and camelCase for functions, as in `claimProgress` in `src/claim-progress.ts`.

## Testing

Use `bun:test` and name tests after the behavior or module they cover. For example, run `bun test test/claim-progress.test.ts` while editing progress delivery. Put shared test setup in `test/fixture/`. Run `bun run test` for the package suite. For browser and WebRTC conformance, set `OPENCODE_NEXUS_CHROMIUM` to an isolated Chromium executable and run `bun run test:conformance`.

## Commits and Pull Requests

Use an imperative summary with a conventional prefix, such as `fix(nexus-runtime): retire archived ACP sessions`. Keep each PR focused on one change. Describe the affected behavior, link the relevant issue, and list the checks you ran. For a companion PR in the OpenCode workspace, use its PR template and identify the updated submodule revision.
