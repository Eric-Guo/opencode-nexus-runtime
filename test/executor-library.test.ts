import { expect, test } from "bun:test"
import { createHash } from "node:crypto"
import { mkdir, readdir } from "node:fs/promises"
import { join } from "node:path"
import { NexusExecutor, RunnerAdmission } from "../src/executor"
import { definition } from "../src/extensions"
import { executorFixture } from "./fixture/executor"

test("reusable executor dispatches pool providers with fixed placement and executor-only requests", async () => {
  const fixture = await executorFixture()
  const seen: string[] = []
  const executor = new NexusExecutor({
    executor: fixture.client,
    id: "executor",
    storage: fixture.directory,
    root: fixture.directory,
    placement: "fixed",
    roles: ["tool_provider"],
    builtin: false,
    admission: new RunnerAdmission(),
    extensions: () => [
      {
        role: "tool_provider",
        definition: definition("echo", "Echo", {}, []),
        async execute(_, context) {
          seen.push(context.directory)
          expect(context.orchestration).toBeDefined()
          return { content: "pool result" }
        },
      },
    ],
  })
  fixture.add("run", "pool", "echo", {
    addressed_to: { role: "tool_provider", executor_public_id: null, presence: null, last_seen_at: null },
    executor_context: {},
  })
  fixture.add("run", "foreign", "echo", {
    addressed_to: { role: "runner", executor_public_id: "other", presence: null, last_seen_at: null },
  })
  try {
    await executor.sweep()
    await executor.drain()
    expect(seen).toEqual([fixture.directory])
    expect(fixture.commits.map((entry) => entry.task)).toEqual(["pool"])
    expect(fixture.calls.every((call) => call.path.startsWith("/agent_api/v1/executor/"))).toBe(true)
    expect(executor.snapshot().claimed).toBe(1)
  } finally {
    await executor.close()
    await fixture.close()
  }
})

test("reusable executor follows HTTP recovery and closes without a realtime client", async () => {
  const fixture = await executorFixture()
  const committed = Promise.withResolvers<void>()
  fixture.add("run", "task", "echo")
  fixture.control.committed = () => committed.resolve()
  const executor = new NexusExecutor({
    executor: fixture.client,
    id: "executor",
    storage: fixture.directory,
    root: fixture.directory,
    placement: "fixed",
    extensions: () => [
      {
        definition: definition("echo", "Echo", {}, []),
        async execute() {
          return { content: "followed" }
        },
      },
    ],
  })
  try {
    const following = executor.start()
    await committed.promise
    await executor.close()
    await following
    expect(executor.snapshot().running).toBe(false)
  } finally {
    await executor.close()
    await fixture.close()
  }
})

test.each([
  { startupLimit: 1, parents: 1 },
  { startupLimit: 4, parents: 4 },
  { startupLimit: 4, parents: 20 },
])("nested claims complete with $parents parents and $startupLimit startup slots", async ({ startupLimit, parents }) => {
  const fixture = await executorFixture()
  const replies = new Map<string, (answer: number) => void>()
  const seen: string[] = []
  const submit = (run: string, task: string) => {
    const reply = Promise.withResolvers<number>()
    replies.set(run + "/" + task, reply.resolve)
    fixture.add(run, task, "nested")
    return reply.promise
  }
  fixture.control.committed = (run, task, body) => replies.get(run + "/" + task)?.(Number(body.content))
  const executor = new NexusExecutor({
    executor: fixture.client,
    id: "executor",
    storage: fixture.directory,
    root: fixture.directory,
    startupLimit,
    extensions: () => [
      {
        definition: definition("nested", "Nested work", {}, []),
        async execute(_, context) {
          seen.push(context.run + "/" + context.task)
          if (context.task === "leaf") return { content: "2" }

          const child = context.task === "parent" ? "child" : "leaf"
          const answer = submit(context.run, child)
          executor.notify({
            event: {
              type: "work_available",
              kind: "tool_call",
              run_public_id: context.run,
              task_key: child,
              tool_name: "nested",
              role: "runner",
            },
          })
          return { content: String(20 + (await answer)) }
        },
      },
    ],
  })
  try {
    const roots = Array.from({ length: parents }, (_, index) => submit(String(index), "parent"))
    const following = executor.start()
    expect(await Promise.all(roots)).toEqual(Array(parents).fill(42))
    await executor.drain()
    expect(seen.sort()).toEqual([...replies.keys()].sort())
    expect(fixture.commits).toHaveLength(parents * 3)
    expect(executor.snapshot()).toMatchObject({ starting: 0, in_flight: 0, claimed: parents * 3, issue: null })
    await executor.close()
    await following
  } finally {
    await executor.close()
    await fixture.close()
  }
})

test("graceful executor close settles an active claim without replaying its handler", async () => {
  const fixture = await executorFixture()
  const started = Promise.withResolvers<void>()
  const interrupted = Promise.withResolvers<void>()
  let calls = 0
  const options = {
    executor: fixture.client,
    id: "executor",
    storage: fixture.directory,
    root: fixture.directory,
    extensions: () => [
      {
        definition: definition("held", "Held", {}, []),
        async execute(_: unknown, context: { signal: AbortSignal }) {
          calls++
          started.resolve()
          await new Promise<void>((resolve) =>
            context.signal.addEventListener("abort", () => resolve(), { once: true }),
          )
          interrupted.resolve()
          return { content: "late success" }
        },
      },
    ],
  }
  fixture.add("run", "active", "held")
  const executor = new NexusExecutor(options)
  const restarted = new NexusExecutor(options)
  try {
    await executor.sweep()
    await started.promise
    await executor.close()
    await interrupted.promise
    expect(fixture.commits).toEqual([
      {
        run: "run",
        task: "active",
        body: expect.objectContaining({ outcome: "failed", content: "The runner stopped." }),
      },
    ])
    expect(await fixture.pending()).toEqual([])
    await restarted.sweep()
    await restarted.drain()
    expect(calls).toBe(1)
    expect(fixture.commits).toHaveLength(1)
  } finally {
    await executor.close()
    await restarted.close()
    await fixture.close()
  }
})

test("worker extensions receive live claim orchestration without credentials", async () => {
  const { ExtensionManager } = await import("../src/extension-manager")
  const { Configuration } = await import("../src/configuration")
  const { workerRegistration } = await import("../src/worker-extension")
  const fixture = await executorFixture()
  const entry = fixture.directory + "/extension.ts"
  await Bun.write(
    entry,
    `export function register(api) {
    api.registerTool({ environmentRequired: false, definition: ${JSON.stringify(definition("worker", "Worker", { tag: { type: "string", pattern: "^allowed$" } }, []))},
      async execute(input, context) {
        if (context.task === "program") return context.orchestration.run({code:"21 * 2"});
        const handle = await context.orchestration.start("worker_op", {kind:"ask",input:{prompt:"Continue?"}});
        return {structured_content: await context.orchestration.wait(handle)};
      }
    });
  }`,
  )
  const manager = new ExtensionManager(
    new Configuration(fixture.directory + "/configuration.json"),
    [
      {
        descriptor: {
          id: "fixture.orchestration",
          name: "Orchestration",
          description: "Fixture",
          default_enabled: true,
          configuration_version: 1,
          configuration_schema: { type: "object" },
          defaults: {},
        },
        register: workerRegistration(entry),
      },
    ],
    fixture.directory,
    new AbortController().signal,
    async () => {},
  )
  const executor = new NexusExecutor({
    executor: fixture.client,
    id: "executor",
    storage: fixture.directory,
    root: fixture.directory,
    placement: "captured",
    extensions: () => manager.tools(),
    hooks: () => manager.captureTools(),
  })
  const observed = { key: "" }
  fixture.control.route = async (request) => {
    const path = new URL(request.url).pathname
    if (path.endsWith("/operations")) {
      if (request.method === "GET")
        return Response.json({
          operations: {
            context: {
              tools: [{ name: "code", input_schema: { $id: "urn:opencode:nexus:codemode:1" } }],
              model_defaults: {},
              environment: null,
            },
            trace: [],
            position: 0,
            next_after: null,
          },
        })
      const body = (await request.json()) as { claim_token: string; operation: { key: string; request: object } }
      expect(fixture.claims.get(JSON.stringify(["run", "question"]))).toBe(body.claim_token)
      observed.key = body.operation.key
      return Response.json({
        operation: {
          type: "operation",
          key: observed.key,
          position: 1,
          request: body.operation.request,
          receipt: {},
          refusal: null,
          outcome: null,
        },
      })
    }
    if (path.endsWith("/observation"))
      return Response.json({
        position: 2,
        observation: {
          type: "observation",
          key: observed.key,
          position: 2,
          request: null,
          receipt: null,
          refusal: null,
          outcome: { status: "completed", content: [{ type: "text", text: "Yes" }] },
        },
      })
  }
  fixture.add("run", "question", "worker", { executor_context: {} })
  fixture.add("run", "program", "worker", { executor_context: {} })
  try {
    await manager.start()
    await executor.sweep()
    await executor.drain()
    expect(fixture.commits.find((entry) => entry.task === "question")?.body.structured_content).toMatchObject({
      status: "completed",
      content: [{ type: "text", text: "Yes" }],
    })
    expect(fixture.commits.find((entry) => entry.task === "program")?.body.structured_content).toBe(42)
  } finally {
    await executor.close()
    await manager.close()
    await fixture.close()
  }
})

test.each([false, true])(
  "file_import publishes complete artifacts under storage or an explicit location (override=%s)",
  async (override) => {
    const fixture = await executorFixture()
    const root = join(fixture.directory, "project")
    const storage = join(fixture.directory, "storage")
    await mkdir(root)
    const artifacts = override ? join(fixture.directory, "custom") : undefined
    const executor = new NexusExecutor({
      executor: fixture.client,
      id: "executor",
      root,
      storage,
      artifacts,
      extensions: () => [],
      placement: "fixed",
    })
    const id = crypto.randomUUID()
    let size = 8
    let response = () => new Response("complete")
    // Bun's HTTP client wraps a zero-length 200 in an empty stream. Also
    // exercise fetch implementations that expose the same response with a null body.
    fixture.control.fetchResponse = async (received) => {
      const emptyBody = received.headers.get("X-Empty-Body")
      if (emptyBody === null) return received
      await received.body?.cancel()
      if (emptyBody === "cancel")
        executor.notify({ event: { type: "work_canceled", run_public_id: "run", task_key: "canceled" } })
      return new Response(null, received)
    }
    fixture.control.route = async (request) => {
      const path = new URL(request.url).pathname
      if (path.endsWith("/attachments/" + id))
        return Response.json({
          upload: {
            public_id: id,
            filename: "file.txt",
            content_type: "text/plain",
            byte_size: size,
            created_at: new Date().toISOString(),
          },
        })
      if (path.endsWith("/attachments/" + id + "/bytes")) return response()
    }
    const download = async (task: string) => {
      fixture.add("run", task, "file_import", { tool_input: { upload: "nexus://uploads/" + id } })
      await executor.sweep()
      await executor.drain()
      return fixture.commits.at(-1)?.body
    }
    try {
      const directory = join(
        artifacts ?? join(storage, "artifacts"),
        createHash("sha256").update(root).digest("hex").slice(0, 16),
      )
      expect(await download("first")).toMatchObject({ structured_content: { path: join(directory, id + "-file.txt") } })
      const path = join(directory, id + "-file.txt")
      size = 0
      for (const downloadResponse of [
        () => new Response(new ReadableStream({ start: (stream) => stream.close() })),
        () => new Response(null, { headers: { "Content-Length": "0", "X-Empty-Body": "null" } }),
      ]) {
        await Bun.write(path, "previous content")
        response = downloadResponse
        expect(await download(crypto.randomUUID())).toMatchObject({ structured_content: { path, byte_size: 0 } })
        expect(await Bun.file(path).text()).toBe("")
        expect(await readdir(directory)).toEqual([id + "-file.txt"])
      }
      await Bun.write(path, "complete")
      for (const [byteSize, downloadResponse] of [
        [8, () => new Response("short")],
        [8, () => new Response(null, { headers: { "Content-Length": "0" } })],
        [0, () => new Response("unexpected")],
        [0, () => new Response(null, { status: 304 })],
        [0, () => new Response(null, { status: 206 })],
        [0, () => Response.json({ error: { code: "not_found" } }, { status: 404 })],
      ] as const) {
        size = byteSize
        response = downloadResponse
        expect(await download(crypto.randomUUID())).toMatchObject({ is_error: true })
        expect(await readdir(directory)).toEqual([id + "-file.txt"])
        expect(await Bun.file(path).text()).toBe("complete")
      }
      size = 0
      response = () => new Response(null, { headers: { "Content-Length": "0", "X-Empty-Body": "cancel" } })
      expect(await download("canceled")).toMatchObject({
        outcome: "failed",
        content: expect.stringContaining("interrupted"),
      })
      await executor.close()
      expect(await readdir(directory)).toEqual([id + "-file.txt"])
      expect(await Bun.file(path).text()).toBe("complete")
      expect(await readdir(root)).toEqual([])
    } finally {
      await executor.close()
      await fixture.close()
    }
  },
)
