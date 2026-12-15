import { expect, test } from "bun:test"

import type { ResponsesPayload } from "~/lib/types/responses"
import {
  limitResponsesPayload,
  limitResponsesWebSocketPayload,
} from "~/services/copilot/responses-payload-limit"

test("removes complete historical tool groups, preserving messages and active tools", () => {
  const payload: ResponsesPayload = {
    model: "gpt-test",
    input: [
      { type: "message", role: "user", content: "old question" },
      { type: "function_call", call_id: "old", name: "tool", arguments: "{}" },
      {
        type: "function_call_output",
        call_id: "old",
        output: "x".repeat(3000),
      },
      { type: "message", role: "user", content: "current question" },
      {
        type: "function_call",
        call_id: "active",
        name: "tool",
        arguments: "{}",
      },
      { type: "function_call_output", call_id: "active", output: "keep me" },
    ],
  }
  const prepared = limitResponsesWebSocketPayload(payload, 1500, 1500)
  expect(Buffer.byteLength(JSON.stringify(prepared))).toBeLessThanOrEqual(1500)
  expect(JSON.stringify(prepared)).not.toContain('"call_id":"old"')
  expect(JSON.stringify(prepared)).toContain('"call_id":"active"')
  expect(JSON.stringify(prepared)).toContain("current question")
  expect(JSON.stringify(prepared)).toContain("Gateway removed 1")
  expect(payload.input).toHaveLength(6)
})

test("leaves small requests unchanged and refuses to discard messages or unfinished tools", () => {
  const small: ResponsesPayload = { model: "gpt-test", input: "hello" }
  expect(limitResponsesWebSocketPayload(small)).toBe(small)
  const payload: ResponsesPayload = {
    model: "gpt-test",
    input: [
      {
        type: "function_call",
        call_id: "unfinished",
        name: "tool",
        arguments: "x".repeat(3000),
        status: "in_progress",
      },
      { type: "message", role: "user", content: "preserve" },
    ],
  }
  expect(() => limitResponsesWebSocketPayload(payload, 1000, 1000)).toThrow(
    "remains too large",
  )
  expect(() =>
    limitResponsesWebSocketPayload(
      {
        model: "gpt-test",
        input: [{ type: "message", role: "user", content: "x".repeat(3000) }],
      },
      1000,
      1000,
    ),
  ).toThrow("remains too large")
})

test("removes historical orphaned tool outputs without call IDs", () => {
  const payload: ResponsesPayload = {
    model: "gemini-test",
    input: [
      {
        type: "function_call_output",
        name: "read_file",
        output: "x".repeat(3000),
      } as never,
      { type: "message", role: "user", content: "current question" },
    ],
  }

  const prepared = limitResponsesPayload(payload, 1000, 1000)

  expect(Buffer.byteLength(JSON.stringify(prepared))).toBeLessThanOrEqual(1000)
  expect(JSON.stringify(prepared)).not.toContain("read_file")
  expect(JSON.stringify(prepared)).toContain("current question")
  expect(JSON.stringify(prepared)).toContain("Gateway removed 1")
})

test("removes oldest conversation items after tool history is exhausted", () => {
  const payload: ResponsesPayload = {
    model: "gemini-test",
    input: [
      {
        type: "message",
        role: "user",
        content: `old question ${"x".repeat(2000)}`,
      },
      {
        type: "message",
        role: "assistant",
        content: `old answer ${"y".repeat(2000)}`,
      },
      {
        type: "message",
        role: "developer",
        content: "preserve instructions",
      },
      { type: "message", role: "user", content: "current question" },
    ],
  }

  const prepared = limitResponsesPayload(payload, 1000, 1000)
  const serialized = JSON.stringify(prepared)

  expect(Buffer.byteLength(serialized)).toBeLessThanOrEqual(1000)
  expect(serialized).not.toContain("old question")
  expect(serialized).not.toContain("old answer")
  expect(serialized).toContain("preserve instructions")
  expect(serialized).toContain("current question")
  expect(serialized).toContain("2 oldest historical conversation item(s)")
})

test("truncates completed current-turn tool outputs after removable history is exhausted", () => {
  const payload: ResponsesPayload = {
    model: "gpt-test",
    input: [
      { type: "message", role: "user", content: "current question" },
      {
        type: "custom_tool_call",
        call_id: "current",
        name: "tool",
        input: "{}",
      },
      {
        type: "custom_tool_call_output",
        call_id: "current",
        output: `start-${"x".repeat(200_000)}-end`,
        status: "completed",
      },
    ],
  }

  const prepared = limitResponsesPayload(payload, 100_000, 100_000)
  const serialized = JSON.stringify(prepared)

  expect(Buffer.byteLength(serialized)).toBeLessThanOrEqual(100_000)
  expect(serialized).toContain('"call_id":"current"')
  expect(serialized).toContain("current question")
  expect(serialized).toContain("Gateway truncated")
  expect(serialized).toContain("start-")
  expect(serialized).toContain("-end")
  expect(payload.input).toHaveLength(3)
  expect(JSON.stringify(payload)).not.toContain("Gateway truncated")
})

test("soft target preserves protected content when history cannot be reduced enough", () => {
  const payload: ResponsesPayload = {
    model: "gpt-test",
    input: [
      { type: "message", role: "user", content: "old history ".repeat(200) },
      { type: "message", role: "developer", content: "preserve instructions" },
      { type: "message", role: "user", content: "current ".repeat(200) },
      {
        type: "function_call",
        call_id: "active",
        name: "tool",
        arguments: "{}",
        status: "in_progress",
      },
    ],
  }
  const prepared = limitResponsesPayload(payload, 1000, 1000, {
    allowAboveTarget: true,
  })
  const serialized = JSON.stringify(prepared)

  expect(Buffer.byteLength(serialized)).toBeGreaterThan(1000)
  expect(serialized).not.toContain("old history")
  expect(serialized).toContain("preserve instructions")
  expect(serialized).toContain("current ".repeat(200))
  expect(serialized).toContain('"call_id":"active"')
  expect(() => limitResponsesPayload(payload, 1000, 1000)).toThrow(
    "remains too large",
  )
})
