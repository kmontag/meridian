/**
 * Tests for the mixed-tool message_delta regression.
 *
 * When a single SDK turn emitted BOTH an internal MCP tool_use (skipped
 * by the proxy via `skipBlockIndices`) AND a client-visible passthrough
 * tool_use (forwarded), the message_delta(stop_reason=tool_use) was
 * incorrectly skipped — the proxy's "all tool_use blocks were MCP" check
 * fired on `skipBlockIndices.size > 0` regardless of whether anything
 * was actually streamed to the client.
 *
 * Without the message_delta the client receives the tool_use content
 * blocks but no terminating stop_reason signal, so it doesn't know to
 * execute the tool.
 *
 * Repro (without fix):
 *   1. Mock the SDK to emit one internal MCP tool_use (mcp__opencode__*)
 *      and one passthrough tool_use (mcp__oc__*) in the same turn,
 *      followed by message_delta(tool_use).
 *   2. POST a streaming request with at least one passthrough tool defined.
 *   3. Observe: SSE events do NOT include message_delta with
 *      stop_reason="tool_use".
 */

import { describe, it, expect, mock, beforeEach, afterEach } from "bun:test"
import {
  messageStart,
  toolUseBlockStart,
  inputJsonDelta,
  blockStop,
  messageDelta,
  messageStop,
  parseSSE,
} from "./helpers"

let mockMessages: any[] = []

mock.module("@anthropic-ai/claude-agent-sdk", () => ({
  query: () => {
    return (async function* () {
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

async function postStream(app: any, body: Record<string, unknown>) {
  const req = new Request("http://localhost/v1/messages", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      model: "claude-sonnet-4-5",
      max_tokens: 1024,
      stream: true,
      messages: [{ role: "user", content: "hi" }],
      ...body,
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
  return parseSSE(result)
}

describe("Streaming: mixed internal-MCP + passthrough tools in one turn", () => {
  let savedPassthrough: string | undefined

  beforeEach(() => {
    mockMessages = []
    clearSessionCache()
    savedPassthrough = process.env.MERIDIAN_PASSTHROUGH
    process.env.MERIDIAN_PASSTHROUGH = "1"
  })

  afterEach(() => {
    if (savedPassthrough !== undefined) process.env.MERIDIAN_PASSTHROUGH = savedPassthrough
    else delete process.env.MERIDIAN_PASSTHROUGH
  })

  it("forwards message_delta(tool_use) when at least one tool_use was client-visible", async () => {
    mockMessages = [
      messageStart("msg_mixed"),
      // Internal MCP tool — proxy will skip its blocks.
      toolUseBlockStart(0, "mcp__opencode__internal", "toolu_internal"),
      inputJsonDelta(0, '{"foo":"bar"}'),
      blockStop(0),
      // Passthrough tool — forwarded to client.
      toolUseBlockStart(1, "mcp__oc__myTool", "toolu_passthrough"),
      inputJsonDelta(1, '{"x":1}'),
      blockStop(1),
      messageDelta("tool_use"),
      messageStop(),
    ]

    const events = await postStream(createTestApp(), {
      tools: [{
        name: "myTool",
        description: "test tool",
        input_schema: { type: "object", properties: { x: { type: "number" } } },
      }],
    })

    const messageDeltas = events.filter((e) => e.event === "message_delta")
    const hasToolUseStop = messageDeltas.some((e) =>
      (e.data as any)?.delta?.stop_reason === "tool_use"
    )
    expect(hasToolUseStop).toBe(true)
  })

  it("still skips message_delta(tool_use) when the turn had ONLY internal MCP tools", async () => {
    // Regression guard: the original optimisation (skip the delta when the
    // SDK called only internal MCP tools and there's nothing for the client
    // to do) must still apply.
    mockMessages = [
      messageStart("msg_internal_only"),
      toolUseBlockStart(0, "mcp__opencode__internal", "toolu_internal"),
      inputJsonDelta(0, '{"foo":"bar"}'),
      blockStop(0),
      messageDelta("tool_use"),
      messageStop(),
      // Turn 2: model summary (after SDK ran the internal tool).
      messageStart("msg_followup"),
      // No content for brevity — the suppressing-second-message_start path
      // exercised in proxy-streaming-message.test.ts handles this.
      messageDelta("end_turn"),
      messageStop(),
    ]

    const events = await postStream(createTestApp(), {})

    const messageDeltas = events.filter((e) => e.event === "message_delta")
    const hasToolUseStop = messageDeltas.some((e) =>
      (e.data as any)?.delta?.stop_reason === "tool_use"
    )
    expect(hasToolUseStop).toBe(false)
  })
})
