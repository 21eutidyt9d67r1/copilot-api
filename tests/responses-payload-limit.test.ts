import { expect, test } from "bun:test"

import type { ResponsesPayload } from "~/lib/types/responses"
import { limitResponsesWebSocketPayload } from "~/services/copilot/responses-payload-limit"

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
