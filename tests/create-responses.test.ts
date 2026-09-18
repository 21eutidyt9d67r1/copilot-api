import { afterEach, beforeEach, describe, expect, mock, test } from "bun:test"

import type { ResponsesPayload, ResponsesResult } from "~/lib/types/responses"

import {
  copilotHeaders,
  copilotWebSocketHeaders,
  prepareForCompact,
  prepareInteractionHeaders,
} from "~/lib/api-config"
import { COMPACT_REQUEST } from "~/lib/compact"
import { state } from "~/lib/state"
import {
  buildResponsesWebSocketPoolKey,
  buildResponsesWebSocketPayload,
  buildResponsesWebSocketUrl,
  createResponses,
  limitResponsesWebSocketPayload,
  prepareResponsesWebSocketRequest,
  recoverInvalidEncryptedInput,
} from "../src/services/copilot/create-responses"

const originalFetch = globalThis.fetch
const originalOauthApp = process.env.COPILOT_API_OAUTH_APP
const originalState = {
  accountType: state.accountType,
  copilotToken: state.copilotToken,
  macMachineId: state.macMachineId,
  vsCodeDeviceId: state.vsCodeDeviceId,
  vsCodeSessionId: state.vsCodeSessionId,
  vsCodeVersion: state.vsCodeVersion,
}

const createResponsesResult = (model: string): ResponsesResult => ({
  created_at: 0,
  error: null,
  id: "resp-test",
  incomplete_details: null,
  instructions: null,
  metadata: null,
  model,
  object: "response",
  output: [],
  output_text: "",
  parallel_tool_calls: false,
  status: "completed",
  temperature: null,
  tool_choice: "auto",
  tools: [],
  top_p: null,
  usage: null,
})

const fetchMock = mock((_url: string | URL | Request, _init?: RequestInit) =>
  Promise.resolve(
    new Response(JSON.stringify(createResponsesResult("gpt-test")), {
      headers: {
        "content-type": "application/json",
      },
      status: 200,
    }),
  ),
)

beforeEach(() => {
  delete process.env.COPILOT_API_OAUTH_APP
  state.accountType = "individual"
  state.copilotToken = "test-token"
  state.macMachineId = "machine-1"
  state.vsCodeDeviceId = "device-1"
  state.vsCodeSessionId = "session-1"
  state.vsCodeVersion = "1.120.0"

  fetchMock.mockClear()
  ;(globalThis as unknown as { fetch: typeof fetch }).fetch =
    fetchMock as unknown as typeof fetch
})

afterEach(() => {
  if (originalOauthApp === undefined) {
    delete process.env.COPILOT_API_OAUTH_APP
  } else {
    process.env.COPILOT_API_OAUTH_APP = originalOauthApp
  }

  state.accountType = originalState.accountType
  state.copilotToken = originalState.copilotToken
  state.macMachineId = originalState.macMachineId
  state.vsCodeDeviceId = originalState.vsCodeDeviceId
  state.vsCodeSessionId = originalState.vsCodeSessionId
  state.vsCodeVersion = originalState.vsCodeVersion
  ;(globalThis as unknown as { fetch: typeof fetch }).fetch = originalFetch
})

describe("createResponses", () => {
  test("replaces only the encrypted item explicitly rejected by Copilot", () => {
    const rejected = {
      encrypted_content: "rejected-cipher",
      id: "compaction-1",
      type: "compaction",
    }
    const retained = {
      encrypted_content: "retained-cipher",
      id: "reasoning-1",
      summary: [{ text: "Retained summary", type: "summary_text" }],
      type: "reasoning",
    }
    const payload: ResponsesPayload = {
      input: [
        { content: "Keep this user request", role: "user" },
        rejected,
        retained,
      ],
      model: "gpt-test",
    }

    const recovered = recoverInvalidEncryptedInput(payload, "rejected-cipher")

    expect(recovered?.input).toEqual([
      { content: "Keep this user request", role: "user" },
      {
        content:
          "Earlier compacted context is unavailable because its encrypted state belonged to a closed upstream connection. Continue from the remaining plaintext conversation and ask for missing details if needed.",
        role: "developer",
        type: "message",
      },
      retained,
    ])
    expect(payload.input).toEqual([
      { content: "Keep this user request", role: "user" },
      rejected,
      retained,
    ])
  })

  test("refuses ambiguous encrypted recovery", () => {
    const payload: ResponsesPayload = {
      input: [
        { encrypted_content: "duplicate", type: "reasoning" },
        { encrypted_content: "duplicate", type: "compaction" },
      ],
      model: "gpt-test",
    }

    expect(recoverInvalidEncryptedInput(payload, "duplicate")).toBeNull()
  })

  test("removes all encrypted state when an upstream redaction matches none", () => {
    const payload: ResponsesPayload = {
      input: [
        { content: "Keep this user request", role: "user" },
        {
          encrypted_content: "first-provider-cipher",
          summary: [
            { text: "Recovered reasoning summary", type: "summary_text" },
          ],
          type: "reasoning",
        },
        { encrypted_content: "second-provider-cipher", type: "compaction" },
      ],
      model: "gpt-test",
    }

    expect(recoverInvalidEncryptedInput(payload, "gAAA...YNmu")?.input).toEqual(
      [
        { content: "Keep this user request", role: "user" },
        {
          content: [
            { text: "Recovered reasoning summary", type: "output_text" },
          ],
          phase: "commentary",
          role: "assistant",
          type: "message",
        },
        {
          content:
            "Earlier compacted context is unavailable because its encrypted state belonged to a closed upstream connection. Continue from the remaining plaintext conversation and ask for missing details if needed.",
          role: "developer",
          type: "message",
        },
      ],
    )
  })

  test("recovers a redacted rejection when only one encrypted item exists", () => {
    const payload: ResponsesPayload = {
      input: [
        { content: "Keep this", role: "user" },
        {
          encrypted_content: "full-cipher-hidden-by-upstream",
          id: "compaction-1",
          type: "compaction",
        },
      ],
      model: "gpt-test",
    }

    expect(
      recoverInvalidEncryptedInput(payload, "gAAA...wwM=")?.input,
    ).toHaveLength(2)
    expect(
      recoverInvalidEncryptedInput(payload, "id:compaction-1")?.input,
    ).toHaveLength(2)
  })

  test("uses redacted cipher boundaries to select one encrypted item", () => {
    const payload: ResponsesPayload = {
      input: [
        {
          encrypted_content: "gAAA-first-other",
          id: "reasoning-1",
          type: "reasoning",
        },
        {
          encrypted_content: "gAAA-target-U1UW",
          id: "reasoning-2",
          type: "reasoning",
        },
      ],
      model: "gpt-test",
    }

    const recovered = recoverInvalidEncryptedInput(payload, "gAAA...U1UW")
    expect(recovered?.input).toEqual([
      {
        encrypted_content: "gAAA-first-other",
        id: "reasoning-1",
        type: "reasoning",
      },
      {
        content:
          "Earlier compacted context is unavailable because its encrypted state belonged to a closed upstream connection. Continue from the remaining plaintext conversation and ask for missing details if needed.",
        role: "developer",
        type: "message",
      },
    ])
  })

  test("keeps HTTP responses requests using x-initiator header", async () => {
    const encryptedReasoning = {
      encrypted_content: "opaque-provider-state",
      type: "reasoning",
    }
    const payload: ResponsesPayload = {
      input: [{ content: "hello", role: "user" }, encryptedReasoning],
      model: "gpt-test",
      previous_response_id: "response-from-another-connection",
    }

    await createResponses(payload, {
      initiator: "user",
      requestId: "request-1",
      vision: false,
    })

    expect(fetchMock).toHaveBeenCalledTimes(1)
    const [, init] = fetchMock.mock.calls[0]
    const requestInit = init as RequestInit & {
      headers: Record<string, string>
    }
    expect(requestInit.headers["x-initiator"]).toBe("user")
    expect(requestInit.headers["X-Request-Id"]).toBeUndefined()

    expect(typeof requestInit.body).toBe("string")
    const body = JSON.parse(requestInit.body as string) as Record<
      string,
      unknown
    >
    expect(body.input).toEqual([
      { content: "hello", role: "user" },
      encryptedReasoning,
    ])
    expect(body.previous_response_id).toBeUndefined()
    expect(body.initiator).toBeUndefined()
    expect(body.type).toBeUndefined()
  })

  test("retries HTTP responses after replacing rejected encrypted input", async () => {
    fetchMock
      .mockImplementationOnce(() =>
        Promise.resolve(
          new Response(
            JSON.stringify({
              error: {
                code: "invalid_request_body",
                message:
                  "The encrypted content gAAA...Xjg= could not be verified. Reason: Encrypted content could not be decrypted or parsed.",
              },
            }),
            {
              headers: { "content-type": "application/json" },
              status: 400,
            },
          ),
        ),
      )
      .mockImplementationOnce(() =>
        Promise.resolve(
          new Response(JSON.stringify(createResponsesResult("gpt-test")), {
            headers: { "content-type": "application/json" },
            status: 200,
          }),
        ),
      )

    const response = await createResponses(
      {
        input: [
          { content: "Keep this", role: "user" },
          {
            encrypted_content: "gAAA-full-cipher-Xjg=",
            id: "reasoning-1",
            summary: [{ text: "Recovered summary", type: "summary_text" }],
            type: "reasoning",
          },
        ],
        model: "gpt-test",
        previous_response_id: "unsupported-response-id",
      },
      {
        initiator: "user",
        requestId: "request-1",
        vision: false,
      },
    )

    expect(response).toEqual(createResponsesResult("gpt-test"))
    expect(fetchMock).toHaveBeenCalledTimes(2)
    const firstBody = JSON.parse(
      fetchMock.mock.calls[0]?.[1]?.body as string,
    ) as ResponsesPayload
    const retryBody = JSON.parse(
      fetchMock.mock.calls[1]?.[1]?.body as string,
    ) as ResponsesPayload
    expect(firstBody.previous_response_id).toBeUndefined()
    expect(JSON.stringify(retryBody.input)).not.toContain(
      "gAAA-full-cipher-Xjg=",
    )
    expect(JSON.stringify(retryBody.input)).toContain("Recovered summary")
  })

  test("sets subagent interaction headers for HTTP responses requests", async () => {
    const payload: ResponsesPayload = {
      input: "hello",
      model: "gpt-test",
    }

    await createResponses(payload, {
      initiator: "agent",
      requestId: "request-1",
      sessionId: "interaction-1",
      subagentMarker: {
        agent_id: "agent-1",
        agent_type: "collab_spawn",
        session_id: "sub-session",
      },
      vision: false,
    })

    expect(fetchMock).toHaveBeenCalledTimes(1)
    const [, init] = fetchMock.mock.calls[0]
    const requestInit = init as RequestInit & {
      headers: Record<string, string>
    }
    expect(requestInit.headers["x-initiator"]).toBe("agent")
    expect(requestInit.headers["x-interaction-id"]).toBe("interaction-1")
    expect(requestInit.headers["x-interaction-type"]).toBe(
      "conversation-subagent",
    )
    const body = JSON.parse(requestInit.body as string) as ResponsesPayload
    expect(body.prompt_cache_key).toMatch(/^copilot-api:[a-f0-9]{32}$/)
  })

  test("preserves caller-provided prompt cache keys", async () => {
    await createResponses(
      {
        input: "hello",
        model: "gpt-test",
        prompt_cache_key: "caller-cache-key",
      },
      {
        initiator: "user",
        requestId: "request-cache-key",
        sessionId: "interaction-cache-key",
        vision: false,
      },
    )

    const body = JSON.parse(
      fetchMock.mock.calls[0]?.[1]?.body as string,
    ) as ResponsesPayload
    expect(body.prompt_cache_key).toBe("caller-cache-key")
  })

  test("removes unstable encrypted state from tool outputs", async () => {
    await createResponses(
      {
        input: [
          {
            call_id: "call-1",
            ...{ encrypted_content: "unstable-output-cipher" },
            output: [
              {
                encrypted_content: "nested-output-cipher",
                text: "tool result",
                type: "input_text",
              },
            ],
            type: "function_call_output",
          },
          {
            encrypted_content: "reasoning-cipher",
            summary: [],
            type: "reasoning",
          },
        ],
        model: "gpt-test",
      },
      {
        initiator: "user",
        requestId: "request-encrypted-tool-output",
        vision: false,
      },
    )

    const body = JSON.parse(
      fetchMock.mock.calls[0]?.[1]?.body as string,
    ) as ResponsesPayload
    expect(body.input).toEqual([
      {
        call_id: "call-1",
        output: [{ text: "tool result", type: "input_text" }],
        type: "function_call_output",
      },
      {
        encrypted_content: "reasoning-cipher",
        summary: [],
        type: "reasoning",
      },
    ])
  })

  test("uses HTTP when websocket transport is requested without stream=true", async () => {
    const payload: ResponsesPayload = {
      input: "hello",
      model: "gpt-test",
      stream: false,
    }

    const response = await createResponses(payload, {
      initiator: "user",
      requestId: "request-1",
      transport: "websocket",
      vision: false,
    })

    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(response).toEqual(createResponsesResult("gpt-test"))
  })

  test("keeps cache-relevant HTTP payloads deterministic", async () => {
    const payload: ResponsesPayload = {
      input: [
        { role: "user", content: "hello" },
        {
          encrypted_content: "encrypted-reasoning",
          id: "reasoning-1",
          summary: [],
          type: "reasoning",
        },
      ],
      instructions: "stable instructions",
      model: "gpt-test",
      prompt_cache_key: "stable-cache-key",
      stream: false,
    }

    await createResponses(structuredClone(payload), {
      initiator: "user",
      requestId: "request-1",
      vision: false,
    })
    await createResponses(structuredClone(payload), {
      initiator: "user",
      requestId: "request-1",
      vision: false,
    })

    expect(fetchMock.mock.calls[0]?.[1]?.body).toBe(
      fetchMock.mock.calls[1]?.[1]?.body,
    )
    expect(fetchMock.mock.calls[0]?.[1]?.body).toContain(
      '"prompt_cache_key":"stable-cache-key"',
    )
    expect(fetchMock.mock.calls[0]?.[1]?.body).toContain(
      '"encrypted_content":"encrypted-reasoning"',
    )
  })

  test("builds the first websocket frame as response.create", () => {
    const payload = {
      background: true,
      input: "hello",
      model: "gpt-test",
      service_tier: "auto",
      stream: true,
    } as ResponsesPayload

    const websocketPayload = buildResponsesWebSocketPayload(payload, "agent")

    expect(websocketPayload).toEqual({
      initiator: "agent",
      input: "hello",
      model: "gpt-test",
      type: "response.create",
    })
    expect("stream" in websocketPayload).toBe(false)
    expect("background" in websocketPayload).toBe(false)
    expect("service_tier" in websocketPayload).toBe(false)
  })

  test("compacts older tool output when websocket payload exceeds its byte budget", () => {
    const payload: ResponsesPayload = {
      input: [
        {
          arguments: "{}",
          call_id: "call-large",
          name: "inspect",
          type: "function_call",
        },
        {
          call_id: "call-large",
          output: "x".repeat(20_000),
          type: "function_call_output",
        },
        {
          content: "Keep the latest request",
          role: "user",
          type: "message",
        },
      ],
      model: "gpt-test",
    }

    const prepared = limitResponsesWebSocketPayload(payload, 2_000, 2_000)
    const input = prepared.input as Array<Record<string, unknown>>

    expect(input[0]?.role).toBe("developer")
    expect(input[0]?.content).toContain(
      "Gateway removed 1 oldest completed historical tool group",
    )
    expect(input[1]).toEqual({
      content: "Keep the latest request",
      role: "user",
      type: "message",
    })
    expect(JSON.stringify(prepared).length).toBeLessThanOrEqual(2_000)
  })

  test("preserves the current tool chain while compacting completed history", () => {
    const payload: ResponsesPayload = {
      input: [
        {
          arguments: "{}",
          call_id: "old-call",
          name: "inspect",
          type: "function_call",
        },
        {
          call_id: "old-call",
          output: "old".repeat(5_000),
          type: "function_call_output",
        },
        {
          content: "Current request",
          role: "user",
          type: "message",
        },
        {
          arguments: "{}",
          call_id: "current-call",
          name: "inspect",
          type: "function_call",
        },
        {
          call_id: "current-call",
          output: "current".repeat(50),
          type: "function_call_output",
        },
      ],
      model: "gpt-test",
    }

    const prepared = limitResponsesWebSocketPayload(payload, 2_000, 2_000)
    const input = prepared.input as Array<Record<string, unknown>>

    expect(input.some((item) => item.call_id === "old-call")).toBe(false)
    expect(input.some((item) => item.call_id === "current-call")).toBe(true)
    expect(
      input.find(
        (item) =>
          item.type === "function_call_output"
          && item.call_id === "current-call",
      )?.output,
    ).toBe("current".repeat(50))
  })

  test("removes only the oldest tool groups needed to reach the target", () => {
    const payload: ResponsesPayload = {
      input: [
        {
          arguments: "{}",
          call_id: "oldest-call",
          name: "inspect",
          type: "function_call",
        },
        {
          call_id: "oldest-call",
          output: "a".repeat(1_100),
          type: "function_call_output",
        },
        {
          arguments: "{}",
          call_id: "newer-call",
          name: "inspect",
          type: "function_call",
        },
        {
          call_id: "newer-call",
          output: "b".repeat(1_100),
          type: "function_call_output",
        },
        {
          arguments: "{}",
          call_id: "newest-call",
          name: "inspect",
          type: "function_call",
        },
        {
          call_id: "newest-call",
          output: "c".repeat(1_100),
          type: "function_call_output",
        },
        { content: "Current request", role: "user", type: "message" },
      ],
      model: "gpt-test",
    }

    const prepared = limitResponsesWebSocketPayload(payload, 3_000, 3_500)
    const input = prepared.input as Array<Record<string, unknown>>

    expect(input.some((item) => item.call_id === "oldest-call")).toBe(false)
    expect(input.some((item) => item.call_id === "newer-call")).toBe(true)
    expect(input.some((item) => item.call_id === "newest-call")).toBe(true)
    expect(JSON.stringify(prepared).length).toBeLessThanOrEqual(3_000)
  })

  test("does not treat an orphaned tool output as a removable complete group", () => {
    const payload: ResponsesPayload = {
      input: [
        {
          call_id: "orphaned-call",
          output: "x".repeat(5_000),
          type: "custom_tool_call_output",
        },
        { content: "Current request", role: "user", type: "message" },
      ],
      model: "gpt-test",
    }

    expect(() => limitResponsesWebSocketPayload(payload, 2_000, 2_000)).toThrow(
      "after removing all completed historical tool groups",
    )
  })

  test("builds websocket URLs from the Copilot base URL", () => {
    expect(buildResponsesWebSocketUrl("https://api.githubcopilot.com")).toBe(
      "wss://api.githubcopilot.com/responses",
    )
    expect(buildResponsesWebSocketUrl("http://localhost:3000/")).toBe(
      "ws://localhost:3000/responses",
    )
  })

  test("builds capture-style websocket headers without x-initiator", () => {
    const preparedHeaders = {
      ...copilotHeaders(state, "request-1", true),
      "x-initiator": "user",
    }
    prepareInteractionHeaders("interaction-1", false, preparedHeaders)

    const headers = copilotWebSocketHeaders(preparedHeaders)

    expect(headers).toMatchObject({
      Authorization: "Bearer test-token",
      "Copilot-Integration-Id": "vscode-chat",
      "Copilot-Vision-Request": "true",
      "Editor-Device-Id": "device-1",
      "Editor-Plugin-Version": "copilot-chat/0.58.0",
      "Editor-Version": "vscode/1.120.0",
      "OpenAI-Intent": "conversation-agent",
      "VScode-SessionId": "session-1",
      "VScode-MachineId": "machine-1",
      "X-Agent-Task-Id": "request-1",
      "X-GitHub-Api-Version": "2026-06-01",
      "X-Interaction-Id": "interaction-1",
      "X-Interaction-Type": "conversation-agent",
      "X-Request-Id": "request-1",
      "user-agent": "node",
    })
    const headerNames = Object.keys(headers)
    const agentTaskIdIndex = headerNames.indexOf("X-Agent-Task-Id")
    expect(
      headerNames.slice(agentTaskIdIndex + 1, agentTaskIdIndex + 3),
    ).toEqual(["VScode-SessionId", "VScode-MachineId"])
    expect(headerNames[headerNames.length - 1]).toBe("user-agent")
    expect(headers.accept).toBeUndefined()
    expect(headers["accept-encoding"]).toBeUndefined()
    expect(headers["accept-language"]).toBeUndefined()
    expect(headers["cache-control"]).toBeUndefined()
    expect(headers.pragma).toBeUndefined()
    expect(headers["sec-fetch-mode"]).toBeUndefined()
    expect(headers["x-initiator"]).toBeUndefined()
    expect(headers["sec-websocket-key"]).toBeUndefined()
  })

  test("websocket request uses prepared compact and interaction headers", () => {
    const preparedHeaders = {
      ...copilotHeaders(state, "request-1", false),
      "x-initiator": "user",
    }
    prepareInteractionHeaders("interaction-1", true, preparedHeaders)
    prepareForCompact(preparedHeaders, COMPACT_REQUEST)

    const request = prepareResponsesWebSocketRequest(
      {
        input: "hello",
        model: "gpt-test",
        stream: true,
      },
      preparedHeaders,
      {
        requestId: "request-1",
        subagentMarker: {
          agent_id: "agent-1",
          agent_type: "Explore",
          session_id: "sub-session",
        },
      },
    )

    expect(request.payload).toMatchObject({
      initiator: "agent",
      input: "hello",
      model: "gpt-test",
      type: "response.create",
    })
    expect(request.headers["OpenAI-Intent"]).toBe("conversation-agent")
    expect(request.headers["X-Interaction-Id"]).toBe("interaction-1")
    expect(request.headers["X-Interaction-Type"]).toBe(
      "conversation-compaction",
    )
    expect(request.headers["x-initiator"]).toBeUndefined()
  })

  test("websocket request keeps opencode headers and moves x-initiator into body", () => {
    process.env.COPILOT_API_OAUTH_APP = "opencode"

    const preparedHeaders = {
      ...copilotHeaders(state, "request-1", false),
      "x-initiator": "user",
    }
    prepareInteractionHeaders("interaction-1", true, preparedHeaders)
    prepareForCompact(preparedHeaders, COMPACT_REQUEST)

    const request = prepareResponsesWebSocketRequest(
      {
        input: "hello",
        model: "gpt-test",
        stream: true,
      },
      preparedHeaders,
      {
        requestId: "request-1",
      },
    )

    expect(request.payload.initiator).toBe("agent")
    expect(request.headers).toMatchObject({
      Authorization: "Bearer test-token",
      "Openai-Intent": "conversation-edits",
    })
    expect(request.headers["User-Agent"]).toStartWith("opencode/")
    expect(request.headers["x-initiator"]).toBeUndefined()
    expect(request.headers["X-Request-Id"]).toBeUndefined()
    expect(request.headers["x-interaction-id"]).toBeUndefined()
  })

  test("websocket pool key separates model request and subagent context", () => {
    const basePayload: ResponsesPayload = {
      input: "hello",
      model: "gpt-test",
    }
    const mainKey = buildResponsesWebSocketPoolKey(basePayload, {
      requestId: "request-1",
    })
    const subagentKey = buildResponsesWebSocketPoolKey(basePayload, {
      requestId: "request-1",
      subagentMarker: {
        agent_id: "agent-1",
        agent_type: "Explore",
        session_id: "sub-session",
      },
    })
    const otherModelKey = buildResponsesWebSocketPoolKey(
      {
        ...basePayload,
        model: "gpt-other",
      },
      {
        requestId: "request-1",
      },
    )

    expect(new Set([mainKey, subagentKey, otherModelKey]).size).toBe(3)
    expect(mainKey).toContain("gpt-test")
    expect(mainKey).toContain("request-1")
  })

  test("websocket pool key reuses a stable session across requests", () => {
    const payload: ResponsesPayload = {
      input: "hello",
      model: "gpt-test",
    }
    const firstKey = buildResponsesWebSocketPoolKey(payload, {
      requestId: "request-1",
      sessionId: "session-1",
    })
    const nextKey = buildResponsesWebSocketPoolKey(payload, {
      requestId: "request-2",
      sessionId: "session-1",
    })

    expect(nextKey).toBe(firstKey)
  })
})
