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

test("counts only the exact wire bytes across escapes and multi-byte content", () => {
  const payload: ResponsesPayload = {
    model: "gpt-test",
    input: [
      ...Array.from({ length: 65 }, (_, index) => ({
        type: "message" as const,
        role: "assistant" as const,
        content: "a".repeat(1200) + index,
      })),
      { type: "message", role: "user", content: "Keep this" },
      {
        type: "reasoning",
        encrypted_content: "a0+/=".repeat(1500),
        summary: [],
      },
      {
        type: "message",
        role: "developer",
        content: "b".repeat(1300) + '中文📞\u0000\n\\"\ud800',
      },
    ],
  }
  const bytes = Buffer.byteLength(JSON.stringify(payload))
  expect(limitResponsesPayload(payload, bytes, bytes)).toBe(payload)
  const shortened = limitResponsesPayload(payload, bytes - 1, bytes - 1)
  expect(JSON.stringify(shortened)).toContain(
    "1 oldest historical conversation",
  )
  expect(shortened.input?.slice(-3)).toEqual(payload.input?.slice(-3))
})

test("stops exactly at the limit after shortening one of two equal-sized tool results", () => {
  const pair = (call_id: string) => ({
    type: "function_call_output" as const,
    call_id,
    output: "a".repeat(110000),
  })
  const before = pair("a")
  const second = pair("b")
  const payload: ResponsesPayload = {
    model: "gpt-test",
    input: [{ type: "message", role: "user", content: "keep" }, before, second],
  }
  const bytes = Buffer.byteLength(JSON.stringify(payload))
  // The two line breaks around the truncation notice are escaped in JSON.
  const boundary = bytes - (before.output.length - 64 * 1024) + 2
  const one = limitResponsesPayload(payload, boundary, boundary)
  expect(Buffer.byteLength(JSON.stringify(one))).toBe(boundary)
  expect(one.input?.[2]).toBe(second)
  const both = limitResponsesPayload(payload, boundary - 1, boundary - 1)
  expect(both.input?.[2]).not.toBe(second)
  expect(before.output.length).toBe(110000)
  expect(second.output.length).toBe(110000)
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
