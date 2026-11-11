import { afterAll, beforeAll, expect, test } from "bun:test"

import type {
  ResponseCompletedEvent,
  ResponseInputItem,
  ResponseOutputItem,
  ResponsesPayload,
  ResponsesResult,
} from "../src/services/copilot/create-responses"
import {
  closeResponsesSessionStateStore,
  prepareResponsesPayloadForGeneration,
  recordRejectedResponsesEncryptedItems,
  recordResponsesGenerationResult,
  recoverStaleResponsesConnectionState,
  recoverStaleResponsesPreviousId,
} from "../src/services/copilot/responses-session-state"

const originalDbPath = process.env.COPILOT_API_RESPONSES_STATE_DB_PATH

beforeAll(() => {
  process.env.COPILOT_API_RESPONSES_STATE_DB_PATH = ":memory:"
})

afterAll(async () => {
  await closeResponsesSessionStateStore()
  if (originalDbPath === undefined) {
    delete process.env.COPILOT_API_RESPONSES_STATE_DB_PATH
  } else {
    process.env.COPILOT_API_RESPONSES_STATE_DB_PATH = originalDbPath
  }
})

test("preserves native response state within the same generation", async () => {
  const originalPayload: ResponsesPayload = {
    input: [
      {
        content: "Original request",
        role: "user",
        type: "message",
      },
    ],
    model: "gpt-test",
  }
  const continuationPayload: ResponsesPayload = {
    input: [
      {
        encrypted_content: "current-cipher",
        id: "cmp-current",
        type: "compaction",
      },
      {
        call_id: "call-native",
        output: "Result bound to the current connection",
        type: "function_call_output",
      },
    ],
    model: "gpt-test",
    previous_response_id: "resp-generation-1",
  }

  await prepareResponsesPayloadForGeneration(
    "same-generation-session",
    "generation-1",
    originalPayload,
  )
  await recordResponsesGenerationResult(
    "same-generation-session",
    "generation-1",
    originalPayload,
    createCompletedEvent(
      {
        encrypted_content: "current-cipher",
        id: "cmp-current",
        type: "compaction",
      },
      "resp-generation-1",
      [
        {
          type: "function_call",
          call_id: "call-native",
          id: "fc-native",
          name: "lookup",
          arguments: "{}",
        },
      ],
    ),
  )
  const prepared = await prepareResponsesPayloadForGeneration(
    "same-generation-session",
    "generation-1",
    continuationPayload,
  )

  expect(prepared).toEqual(continuationPayload)
})

test("rebuilds a non-latest response ID within the same generation", async () => {
  const sessionKey = "same-generation-stale-response"
  const originalPayload: ResponsesPayload = {
    input: [{ content: "Original request", role: "user", type: "message" }],
    model: "gpt-test",
  }
  await prepareResponsesPayloadForGeneration(
    sessionKey,
    "generation-1",
    originalPayload,
  )
  await recordResponsesGenerationResult(
    sessionKey,
    "generation-1",
    originalPayload,
    createCompletedEvent({
      encrypted_content: "current-cipher",
      id: "cmp-current",
      type: "compaction",
    }),
  )

  const prepared = await prepareResponsesPayloadForGeneration(
    sessionKey,
    "generation-1",
    {
      input: [{ content: "Branch request", role: "user", type: "message" }],
      model: "gpt-test",
      previous_response_id: "resp-older",
    },
  )

  expect(prepared.previous_response_id).toBeUndefined()
  expect(prepared.input).toEqual([
    { content: "Branch request", role: "user", type: "message" },
  ])
})

test("reactively rebuilds a previous response ID rejected by Copilot", async () => {
  const sessionKey = "reactive-stale-response"
  const originalPayload: ResponsesPayload = {
    input: [{ content: "Original request", role: "user", type: "message" }],
    model: "gpt-test",
  }
  await prepareResponsesPayloadForGeneration(
    sessionKey,
    "generation-1",
    originalPayload,
  )
  await recordResponsesGenerationResult(
    sessionKey,
    "generation-1",
    originalPayload,
    createCompletedEvent({
      encrypted_content: "current-cipher",
      id: "cmp-current",
      type: "compaction",
    }),
  )

  const recovered = await recoverStaleResponsesPreviousId(sessionKey, {
    input: [{ content: "Continue", role: "user", type: "message" }],
    model: "gpt-test",
    previous_response_id: "resp-generation-1",
  })

  expect(recovered?.previous_response_id).toBeUndefined()
  expect(recovered?.input).toEqual([
    { content: "Original request", role: "user", type: "message" },
    { content: "Continue", role: "user", type: "message" },
  ])
})

test("materializes a previous response snapshot across gateway connections", async () => {
  const originalPayload: ResponsesPayload = {
    input: [{ content: "Original request", role: "user", type: "message" }],
    model: "gpt-test",
  }
  await prepareResponsesPayloadForGeneration(
    "source-connection",
    "generation-1",
    originalPayload,
  )
  await recordResponsesGenerationResult(
    "source-connection",
    "generation-1",
    originalPayload,
    createCompletedEvent(
      {
        encrypted_content: "source-cipher",
        id: "source-compaction",
        type: "compaction",
      },
      "resp-cross-connection",
    ),
  )

  const prepared = await prepareResponsesPayloadForGeneration(
    "reconnected-client",
    "generation-2",
    {
      input: [{ content: "Continue", role: "user", type: "message" }],
      model: "gpt-test",
      previous_response_id: "resp-cross-connection",
    },
  )

  expect(prepared.previous_response_id).toBeUndefined()
  expect(prepared.input).toEqual([
    { content: "Original request", role: "user", type: "message" },
    { content: "Continue", role: "user", type: "message" },
  ])
})

test("removes response item IDs when replaying history across connections", async () => {
  const sessionKey = "connection-bound-item-ids"
  const originalPayload: ResponsesPayload = {
    input: [{ content: "Original request", role: "user", type: "message" }],
    model: "gpt-test",
  }
  await prepareResponsesPayloadForGeneration(
    sessionKey,
    "generation-1",
    originalPayload,
  )
  await recordResponsesGenerationResult(
    sessionKey,
    "generation-1",
    originalPayload,
    createCompletedEvent(
      {
        encrypted_content: "connection-bound-cipher",
        id: "connection-bound-compaction",
        type: "compaction",
      },
      "resp-with-connection-bound-items",
      [
        {
          call_id: "call-portable",
          id: "fc-connection-bound",
          name: "lookup",
          arguments: "{}",
          type: "function_call",
        },
        {
          content: [{ text: "Tool requested", type: "output_text" }],
          id: "msg-output-connection-bound",
          role: "assistant",
          status: "completed",
          type: "message",
        },
      ],
    ),
  )

  const continuationPayload: ResponsesPayload = {
    input: [
      {
        content: "Continue",
        id: "msg-connection-bound",
        role: "user",
        type: "message",
      } as ResponseInputItem,
    ],
    model: "gpt-test",
    previous_response_id: "resp-with-connection-bound-items",
  }
  const prepared = await prepareResponsesPayloadForGeneration(
    sessionKey,
    "generation-2",
    continuationPayload,
  )

  expect(prepared.previous_response_id).toBeUndefined()
  expect(prepared.input).toEqual([
    { content: "Original request", role: "user", type: "message" },
    {
      call_id: "call-portable",
      name: "lookup",
      arguments: "{}",
      type: "function_call",
    },
    {
      content: [{ text: "Tool requested", type: "output_text" }],
      role: "assistant",
      status: "completed",
      type: "message",
    },
    { content: "Continue", role: "user", type: "message" },
  ])
})

test("reactively removes all connection-bound state after rejection", async () => {
  const payload: ResponsesPayload = {
    input: [
      {
        encrypted_content: "stale-reasoning",
        id: "reasoning-connection-bound",
        summary: [{ text: "Portable summary", type: "summary_text" }],
        type: "reasoning",
      },
      {
        call_id: "call-portable",
        id: "output-connection-bound",
        output: "result",
        type: "function_call_output",
      } as ResponseInputItem,
      { content: "Continue", role: "user", type: "message" },
    ],
    model: "gpt-test",
    previous_response_id: "unknown-response",
  }
  const recovered = await recoverStaleResponsesConnectionState(
    "reactive-connection-bound-items",
    payload,
  )

  expect(recovered.previous_response_id).toBeUndefined()
  expect(recovered.input).toMatchObject([
    {
      content: [{ text: "Portable summary", type: "output_text" }],
      phase: "commentary",
      role: "assistant",
      type: "message",
    },
    {
      role: "user",
      type: "message",
    },
    { content: "Continue", role: "user", type: "message" },
  ])
  expect(JSON.stringify(recovered.input)).toContain("result")
})

test("preserves orphaned tool results while rebuilding connection-bound history", async () => {
  const image = {
    type: "input_image",
    image_url: "data:image/png;base64,probe",
  }
  const matchedCall = {
    arguments: "{}",
    call_id: "call-matched",
    name: "lookup",
    type: "function_call",
  }
  const matchedOutput = {
    call_id: "call-matched",
    output: "matched result",
    type: "function_call_output",
  }
  const prepared = await prepareResponsesPayloadForGeneration(
    "orphan-reconnection",
    "new-generation",
    {
      input: [
        { content: "Continue the task", role: "user", type: "message" },
        {
          call_id: "call-missing-function",
          output: "function result must survive",
          type: "function_call_output",
        },
        {
          call_id: "call-missing-custom",
          output: [
            { type: "input_text", text: "custom result must survive" },
            image,
          ],
          type: "custom_tool_call_output",
        },
        matchedCall,
        matchedOutput,
      ],
      model: "gpt-test",
      previous_response_id: "unavailable-response",
    } satisfies ResponsesPayload,
  )

  expect(prepared.previous_response_id).toBeUndefined()
  expect(prepared.input).toContainEqual(matchedCall)
  expect(prepared.input).toContainEqual(matchedOutput)
  expect(
    prepared.input.filter((item) => item.type?.endsWith("_output")),
  ).toEqual([matchedOutput])
  expect(JSON.stringify(prepared.input)).toContain(
    "function result must survive",
  )
  expect(JSON.stringify(prepared.input)).toContain("custom result must survive")
  expect(JSON.stringify(prepared.input)).toContain(JSON.stringify(image))
  expect(
    prepared.input.filter((item) => "role" in item && item.role === "user"),
  ).toHaveLength(3)
})

test("does not duplicate history already resent by the client", async () => {
  const originalMessage = {
    content: "Original request",
    role: "user" as const,
    type: "message" as const,
  }
  const originalPayload: ResponsesPayload = {
    input: [originalMessage],
    model: "gpt-test",
  }
  await prepareResponsesPayloadForGeneration(
    "deduplicated-history-source",
    "generation-1",
    originalPayload,
  )
  await recordResponsesGenerationResult(
    "deduplicated-history-source",
    "generation-1",
    originalPayload,
    createCompletedEvent(
      {
        encrypted_content: "deduplicated-cipher",
        id: "deduplicated-compaction",
        type: "compaction",
      },
      "resp-deduplicated-history",
    ),
  )

  const prepared = await prepareResponsesPayloadForGeneration(
    "deduplicated-history-client",
    "generation-2",
    {
      input: [
        originalMessage,
        { content: "Continue", role: "user", type: "message" },
      ],
      model: "gpt-test",
      previous_response_id: "resp-deduplicated-history",
    },
  )

  expect(prepared.input).toEqual([
    originalMessage,
    { content: "Continue", role: "user", type: "message" },
  ])
})

test("does not rebuild an unknown previous response without a snapshot", async () => {
  const recovered = await recoverStaleResponsesPreviousId(
    "unknown-reactive-stale-response",
    {
      input: [
        {
          call_id: "orphaned-call",
          output: "tool result",
          type: "custom_tool_call_output",
        },
      ],
      model: "gpt-test",
      previous_response_id: "unknown-response",
    },
  )

  expect(recovered).toBeNull()
})

test("retains older response snapshots while only accepting the latest ID", async () => {
  const sessionKey = "retained-response-snapshots"
  const originalPayload: ResponsesPayload = {
    input: [{ content: "Original request", role: "user", type: "message" }],
    model: "gpt-test",
  }
  await prepareResponsesPayloadForGeneration(
    sessionKey,
    "generation-1",
    originalPayload,
  )
  await recordResponsesGenerationResult(
    sessionKey,
    "generation-1",
    originalPayload,
    createCompletedEvent(
      {
        encrypted_content: "first-cipher",
        id: "first-compaction",
        type: "compaction",
      },
      "resp-first",
    ),
  )

  const continuationPayload: ResponsesPayload = {
    input: [{ content: "Continue", role: "user", type: "message" }],
    model: "gpt-test",
    previous_response_id: "resp-first",
  }
  await recordResponsesGenerationResult(
    sessionKey,
    "generation-1",
    continuationPayload,
    createCompletedEvent(
      {
        encrypted_content: "second-cipher",
        id: "second-compaction",
        type: "compaction",
      },
      "resp-second",
    ),
  )

  const prepared = await prepareResponsesPayloadForGeneration(
    sessionKey,
    "generation-1",
    {
      input: [{ content: "Branch request", role: "user", type: "message" }],
      model: "gpt-test",
      previous_response_id: "resp-first",
    },
  )

  expect(prepared.previous_response_id).toBeUndefined()
  expect(prepared.input).toEqual([
    { content: "Original request", role: "user", type: "message" },
    { content: "Branch request", role: "user", type: "message" },
  ])
})

test("removes unknown connection-bound state on first adoption", async () => {
  const payload: ResponsesPayload = {
    input: [
      {
        encrypted_content: "cipher-from-client-history",
        id: "reasoning-stale",
        summary: [{ text: "Recovered summary", type: "summary_text" }],
        type: "reasoning",
      },
      {
        content: "Continue",
        role: "user",
        type: "message",
      },
    ],
    model: "gpt-test",
    previous_response_id: "response-from-client-history",
  }
  const prepared = await prepareResponsesPayloadForGeneration(
    "adopted-session",
    "generation-1",
    payload,
  )

  expect(prepared.previous_response_id).toBeUndefined()
  expect(prepared.input).toEqual([
    {
      content: [{ text: "Recovered summary", type: "output_text" }],
      phase: "commentary",
      role: "assistant",
      type: "message",
    },
    {
      content: "Continue",
      role: "user",
      type: "message",
    },
  ])
})

test("adds recovery input when stale response state has no plaintext input", async () => {
  const payload: ResponsesPayload = {
    input: [],
    model: "gpt-test",
    previous_response_id: "unknown-response",
  }
  const prepared = await prepareResponsesPayloadForGeneration(
    "empty-adopted-session",
    "generation-1",
    payload,
  )

  expect(prepared.previous_response_id).toBeUndefined()
  expect(prepared.input).toEqual([
    {
      content:
        "Earlier compacted context is unavailable because its encrypted state belonged to a closed upstream connection. Continue from the remaining plaintext conversation and ask for missing details if needed.",
      role: "developer",
      type: "message",
    },
  ])
})

test("rebuilds stale previous response IDs from persisted plaintext", async () => {
  const sessionKey = "previous-response-session"
  const originalPayload: ResponsesPayload = {
    input: [
      {
        content: "Original request",
        role: "user",
        type: "message",
      },
    ],
    model: "gpt-test",
  }

  await prepareResponsesPayloadForGeneration(
    sessionKey,
    "generation-1",
    originalPayload,
  )
  await recordResponsesGenerationResult(
    sessionKey,
    "generation-1",
    originalPayload,
    createCompletedEvent({
      encrypted_content: "response-cipher",
      id: "response-compaction",
      type: "compaction",
    }),
  )

  const continuationPayload: ResponsesPayload = {
    input: [],
    model: "gpt-test",
    previous_response_id: "resp-generation-1",
  }
  const prepared = await prepareResponsesPayloadForGeneration(
    sessionKey,
    "generation-2",
    continuationPayload,
  )

  expect(prepared.previous_response_id).toBeUndefined()
  expect(prepared.input).toEqual(originalPayload.input)
})

test("proactively removes encrypted items previously rejected by Copilot", async () => {
  const sessionKey = "rejected-encrypted-session"
  const originalPayload: ResponsesPayload = {
    input: [{ content: "Original request", role: "user", type: "message" }],
    model: "gpt-test",
  }

  await prepareResponsesPayloadForGeneration(
    sessionKey,
    "generation-1",
    originalPayload,
  )
  await recordResponsesGenerationResult(
    sessionKey,
    "generation-1",
    originalPayload,
    createCompletedEvent({
      encrypted_content: "completed-cipher",
      id: "completed-compaction",
      type: "compaction",
    }),
  )
  await recordRejectedResponsesEncryptedItems(sessionKey, ["rejected-cipher"])

  const retryPayload: ResponsesPayload = {
    input: [
      {
        encrypted_content: "rejected-cipher",
        summary: [{ text: "Recovered summary", type: "summary_text" }],
        type: "reasoning",
      },
      { content: "Continue", role: "user", type: "message" },
    ],
    model: "gpt-test",
  }
  const prepared = await prepareResponsesPayloadForGeneration(
    sessionKey,
    "generation-1",
    retryPayload,
  )

  expect(prepared.input).toEqual([
    {
      content: [{ text: "Recovered summary", type: "output_text" }],
      phase: "commentary",
      role: "assistant",
      type: "message",
    },
    { content: "Continue", role: "user", type: "message" },
  ])
})

test("rebuilds stale compaction from persisted plaintext after generation changes", async () => {
  const sessionKey = "reconnected-session"
  const originalPayload: ResponsesPayload = {
    input: [
      {
        content: "Important conversation context",
        role: "user",
        type: "message",
      },
      { type: "compaction_trigger" },
    ],
    model: "gpt-test",
  }
  const compaction = {
    encrypted_content: "stale-compaction-cipher",
    id: "cmp-stale",
    type: "compaction" as const,
  }

  await prepareResponsesPayloadForGeneration(
    sessionKey,
    "generation-1",
    originalPayload,
  )
  await recordResponsesGenerationResult(
    sessionKey,
    "generation-1",
    originalPayload,
    createCompletedEvent(compaction),
  )

  const prepared = await prepareResponsesPayloadForGeneration(
    sessionKey,
    "generation-2",
    {
      input: [
        compaction,
        {
          content: "Continue from there",
          role: "user",
          type: "message",
        },
      ],
      model: "gpt-test",
      previous_response_id: "resp-generation-1",
    },
  )

  expect(prepared.previous_response_id).toBeUndefined()
  expect(prepared.input).toEqual([
    {
      content: "Important conversation context",
      role: "user",
      type: "message",
    },
    {
      content: "Continue from there",
      role: "user",
      type: "message",
    },
  ])
})

const createCompletedEvent = (
  compaction: {
    encrypted_content: string
    id: string
    type: "compaction"
  },
  responseId = "resp-generation-1",
  additionalOutput: Array<ResponseOutputItem> = [],
): ResponseCompletedEvent => ({
  response: {
    created_at: 0,
    error: null,
    id: responseId,
    incomplete_details: null,
    instructions: null,
    metadata: null,
    model: "gpt-test",
    object: "response",
    output: [compaction, ...additionalOutput],
    output_text: "",
    parallel_tool_calls: false,
    status: "completed",
    temperature: null,
    tool_choice: "auto",
    tools: [],
    top_p: null,
    usage: null,
  } satisfies ResponsesResult,
  sequence_number: 1,
  type: "response.completed",
})
