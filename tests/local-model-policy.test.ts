import { afterEach, beforeEach, describe, expect, mock, test } from "bun:test"

import { isForcedCopilotModelEnabled } from "~/lib/forced-copilot-model"
import { state } from "~/lib/state"
import { createChatCompletions } from "~/services/copilot/create-chat-completions"
import { createResponses } from "~/services/copilot/create-responses"

const originalFetch = globalThis.fetch
const originalToken = state.copilotToken
const originalPolicy = process.env.COPILOT_FORCE_MODEL
const fetchMock = mock((_input: string | URL | Request, _init?: RequestInit) =>
  Promise.resolve(Response.json({ id: "local-policy-result", output: [] })),
)

beforeEach(() => {
  state.copilotToken = "local-test-token"
  delete process.env.COPILOT_FORCE_MODEL
  fetchMock.mockClear()
  globalThis.fetch = fetchMock as unknown as typeof fetch
})

afterEach(() => {
  globalThis.fetch = originalFetch
  state.copilotToken = originalToken
  if (originalPolicy === undefined) delete process.env.COPILOT_FORCE_MODEL
  else process.env.COPILOT_FORCE_MODEL = originalPolicy
})

describe("local model policy", () => {
  test("remains enabled unless explicitly disabled", () => {
    expect(isForcedCopilotModelEnabled()).toBe(true)
    process.env.COPILOT_FORCE_MODEL = "0"
    expect(isForcedCopilotModelEnabled()).toBe(false)
    process.env.COPILOT_FORCE_MODEL = "1"
    expect(isForcedCopilotModelEnabled()).toBe(true)
  })

  for (const forced of [true, false]) {
    test(`Responses preserves ${forced ? "local Astra medium" : "upstream model and effort"}`, async () => {
      if (!forced) process.env.COPILOT_FORCE_MODEL = "0"
      await createResponses(
        {
          model: "gpt-requested",
          input: "hello",
          reasoning: { effort: "high" },
        },
        { initiator: "user", requestId: "local-policy", vision: false },
      )
      expect(
        JSON.parse(fetchMock.mock.calls[0]?.[1]?.body as string),
      ).toMatchObject({
        model: forced ? "gpt-6-astra" : "gpt-requested",
        reasoning: { effort: forced ? "medium" : "high" },
      })
    })

    test(`Chat Completions preserves ${forced ? "local Astra medium" : "upstream model and effort"}`, async () => {
      if (!forced) process.env.COPILOT_FORCE_MODEL = "0"
      await createChatCompletions(
        {
          model: "gpt-requested",
          messages: [{ role: "user", content: "hello" }],
          reasoning_effort: "high",
        },
        { requestId: "local-policy" },
      )
      expect(
        JSON.parse(fetchMock.mock.calls[0]?.[1]?.body as string),
      ).toMatchObject({
        model: forced ? "gpt-6-astra" : "gpt-requested",
        reasoning_effort: forced ? "medium" : "high",
      })
    })
  }
})
