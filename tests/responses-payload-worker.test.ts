import { afterEach, beforeEach, expect, mock, test } from "bun:test"

interface WorkerScope {
  onmessage?: ((event: MessageEvent<string>) => void) | null
  postMessage?: (message: unknown) => void
}
const scope = globalThis as unknown as WorkerScope
const originalOnMessage = scope.onmessage
const originalPostMessage = scope.postMessage
await import("../src/responses-payload-worker")
const handlePayload = scope.onmessage!
scope.onmessage = originalOnMessage
const postMessage = mock((_message: unknown) => {})

beforeEach(() => {
  postMessage.mockClear()
  scope.postMessage = postMessage
})
afterEach(() => {
  scope.postMessage = originalPostMessage
})

function prepare(payload: unknown): Record<string, unknown> {
  handlePayload({ data: JSON.stringify(payload) } as MessageEvent<string>)
  return postMessage.mock.calls[0][0] as Record<string, unknown>
}

test("worker handles cancellation and invalid event types", () => {
  expect(prepare({ type: "response.cancel" })).toEqual({
    type: "response.cancel",
  })
  postMessage.mockClear()
  expect(prepare({ type: "invalid" }).error).toContain(
    "Unsupported WebSocket event type",
  )
})

test("worker returns malformed JSON errors", () => {
  handlePayload({ data: "{" } as MessageEvent<string>)
  expect(postMessage.mock.calls[0][0]).toHaveProperty("error")
})

test("worker estimates mixed plaintext without counting encrypted state", () => {
  const prepared = prepare({
    type: "response.create",
    model: "gpt-test",
    input: "hello",
    metadata: { enabled: true, value: 2, absent: null },
    encrypted_content: "a".repeat(10000),
  })
  expect(prepared.estimatedPromptTokens).toBeLessThan(100)
  expect(JSON.parse(prepared.body as string)).toMatchObject({
    model: "gpt-test",
    stream: true,
  })
})

test("reusing sampled text still scales tokens to each input's full length", () => {
  const ask = (text: string) => {
    postMessage.mockClear()
    return prepare({ type: "response.create", model: "gpt-test", input: text })
  }
  const sample = "abcd1234".repeat(1024)
  const empty = ask("").estimatedPromptTokens as number
  const once = ask(sample).estimatedPromptTokens as number
  const twice = ask(sample + sample)
  expect(twice.estimatedPromptTokens).toBe(empty + 2 * (once - empty))
  expect(JSON.parse(twice.body as string)).toMatchObject({
    input: sample + sample,
  })
  expect(ask(sample).estimatedPromptTokens).toBe(once)
})

test("worker reduces oversized historical tool tokens and retains the latest user message", () => {
  const prepared = prepare({
    type: "response.create",
    model: "gpt-test",
    input: [
      { role: "user", content: "old question" },
      { type: "function_call", call_id: "old", name: "tool", arguments: "{}" },
      {
        type: "function_call_output",
        call_id: "old",
        output: "token ".repeat(1000000),
      },
      { role: "user", content: "latest question" },
    ],
  })
  expect(prepared.estimatedPromptTokens).toBeLessThan(850000)
  expect(prepared.body).toContain("latest question")
  expect(prepared.body).not.toContain('"call_id":"old"')
})

test("worker retains an oversized current turn when there is no completed history to remove", () => {
  const prepared = prepare({
    type: "response.create",
    model: "gpt-test",
    input: [{ role: "user", content: "token ".repeat(1000000) }],
  })
  expect(prepared.error).toBeUndefined()
  expect(prepared.estimatedPromptTokens).toBeGreaterThan(850000)
  expect(JSON.parse(prepared.body as string)).toMatchObject({
    input: [{ role: "user", content: "token ".repeat(1000000) }],
  })
})
