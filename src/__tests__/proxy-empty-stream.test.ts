/**
 * Tests for the silent-empty-stream regression.
 *
 * Symptom: when the Claude subprocess returned without yielding any
 * `stream_event` messages, meridian's streaming handler closed the response
 * with zero bytes. Clients (gptel, etc.) saw HTTP 200 + empty
 * text/event-stream, with no signal that anything had gone wrong and no way
 * to detect that a retry was needed.
 *
 * The fix: when the SDK generator returns without emitting a `message_start`,
 * synthesize a complete SSE envelope ending in an `event: error` carrying
 * any captured subprocess stderr. Clients can detect the error event and
 * either surface it or retry transparently.
 *
 * Repro (without fix):
 *   1. Mock @anthropic-ai/claude-agent-sdk so query() yields zero events.
 *   2. POST a streaming request to /v1/messages.
 *   3. Observe: response body is empty, no SSE events parseable.
 */

import { describe, it, expect, mock, beforeEach, afterEach } from "bun:test"
import { parseSSE } from "./helpers"

let mockMessages: any[] = []
let mockStderrLine: string | undefined

mock.module("@anthropic-ai/claude-agent-sdk", () => ({
  query: (opts: any) => {
    return (async function* () {
      // Optional: drop a stderr line through the SDK's onStderr callback to
      // mimic the Claude subprocess writing diagnostic output before exiting.
      if (mockStderrLine && typeof opts.options?.stderr === "function") {
        opts.options.stderr(mockStderrLine)
      }
      for (const msg of mockMessages) yield msg
    })()
  },
  createSdkMcpServer: () => ({
    type: "sdk",
    name: "test",
    instance: { registerTool: () => {} },
  }),
  tool: () => ({}),
}))

mock.module("../logger", () => ({
  claudeLog: () => {},
  withClaudeLogContext: (_ctx: any, fn: any) => fn(),
}))

mock.module("../mcpTools", () => ({
  createOpencodeMcpServer: () => ({ type: "sdk", name: "opencode", instance: {} }),
}))

const { createProxyServer, clearSessionCache } = await import("../proxy/server")

function createTestApp() {
  const { app } = createProxyServer({ port: 0, host: "127.0.0.1" })
  return app
}

async function postStream(app: any): Promise<{
  status: number
  events: Array<{ event: string; data: Record<string, unknown> }>
  rawBytes: number
}> {
  const req = new Request("http://localhost/v1/messages", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      model: "claude-sonnet-4-5",
      max_tokens: 1024,
      stream: true,
      messages: [{ role: "user", content: "hi" }],
    }),
  })
  const response = await app.fetch(req)
  const reader = response.body!.getReader()
  const decoder = new TextDecoder()
  let result = ""
  while (true) {
    const { done, value } = await reader.read()
    if (done) break
    result += decoder.decode(value, { stream: true })
  }
  return {
    status: response.status,
    events: parseSSE(result),
    rawBytes: result.length,
  }
}

describe("Streaming: SDK yields zero events", () => {
  let savedPassthrough: string | undefined

  beforeEach(() => {
    mockMessages = []
    mockStderrLine = undefined
    clearSessionCache()
    savedPassthrough = process.env.MERIDIAN_PASSTHROUGH
    process.env.MERIDIAN_PASSTHROUGH = "1"
  })

  afterEach(() => {
    if (savedPassthrough !== undefined) process.env.MERIDIAN_PASSTHROUGH = savedPassthrough
    else delete process.env.MERIDIAN_PASSTHROUGH
  })

  it("returns a non-empty SSE envelope so the client sees the failure", async () => {
    mockMessages = []

    const app = createTestApp()
    const result = await postStream(app)

    expect(result.status).toBe(200)
    expect(result.rawBytes).toBeGreaterThan(0)
    expect(result.events.length).toBeGreaterThan(0)
  })

  it("emits an error event with type api_error so clients can detect/retry", async () => {
    mockMessages = []

    const app = createTestApp()
    const result = await postStream(app)

    const errorEvents = result.events.filter((e) => e.event === "error")
    expect(errorEvents.length).toBe(1)

    const errData = errorEvents[0]!.data as { type?: string; error?: { type?: string; message?: string } }
    expect(errData.error?.type).toBe("api_error")
    expect(errData.error?.message).toMatch(/upstream/i)
  })

  it("includes captured subprocess stderr in the error message when present", async () => {
    mockMessages = []
    mockStderrLine = "ECONNRESET while reading from upstream"

    const app = createTestApp()
    const result = await postStream(app)

    const errorEvents = result.events.filter((e) => e.event === "error")
    const errData = errorEvents[0]!.data as { error?: { message?: string } }
    expect(errData.error?.message).toContain("ECONNRESET while reading from upstream")
  })

  it("emits a complete message lifecycle (start + delta + stop) around the error", async () => {
    mockMessages = []

    const app = createTestApp()
    const result = await postStream(app)

    const types = result.events.map((e) => e.event)
    expect(types).toContain("message_start")
    expect(types).toContain("message_delta")
    expect(types).toContain("message_stop")
    // Order: message_start must precede error and message_stop.
    expect(types.indexOf("message_start")).toBeLessThan(types.indexOf("error"))
    expect(types.indexOf("error")).toBeLessThan(types.indexOf("message_stop"))
  })
})
