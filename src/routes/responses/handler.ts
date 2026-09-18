import type { Context } from "hono"

import { streamSSE } from "hono/streaming"

import { isResponsesApiWebSearchEnabled as isConfiguredResponsesApiWebSearchEnabled } from "~/lib/config"
import { COMPACT_REQUEST } from "~/lib/compact"
import {
  FORCED_COPILOT_MODEL,
  FORCED_COPILOT_REASONING_EFFORT,
} from "~/lib/forced-copilot-model"
import { createHandlerLogger, debugJson, debugJsonTail } from "~/lib/logger"
import { parseProviderModelAlias } from "~/lib/provider-model"
import { handleProviderResponsesForProvider } from "~/routes/provider/responses/handler"
import { state } from "~/lib/state"
import {
  createCopilotTokenUsageRecorder,
  normalizeOptionalToken,
  normalizeResponsesUsage,
  type UsageTokens,
} from "~/lib/token-usage"
import { generateRequestIdFromPayload, getUUID } from "~/lib/utils"
import type { SubagentMarker } from "~/lib/subagent"
import {
  createResponses as createCopilotResponses,
  type ResponsesPayload,
  type ResponsesResult,
  type ResponseStreamEvent,
} from "~/services/copilot/create-responses"

import { createStreamIdTracker, fixStreamIds } from "./stream-id-sync"
import {
  applyResponsesApiContextManagement,
  compactInputByLatestCompaction,
  getResponsesTransportForModel,
  getResponsesRequestOptions,
  hasTerminalCompactionTrigger,
  sanitizeOversizedInputImages,
} from "./utils"
const logger = createHandlerLogger("responses-handler")

export const responsesHandlerDependencies = {
  createResponses: createCopilotResponses,
  isResponsesApiWebSearchEnabled: isConfiguredResponsesApiWebSearchEnabled,
}

export const handleResponses = async (c: Context) => {
  const requestStartedAtMs = Date.now()
  const payloadBytes = parsePayloadBytes(c.req.header("content-length"))
  const estimatedPromptTokens = parsePayloadBytes(
    c.req.header("x-gateway-estimated-prompt-tokens"),
  )
  const payload = await c.req.json<ResponsesPayload>()
  const requestedModel = payload.model
  payload.model = FORCED_COPILOT_MODEL
  payload.reasoning = {
    ...(payload.reasoning ?? {}),
    effort: FORCED_COPILOT_REASONING_EFFORT,
  }

  const providerModelAlias = parseProviderModelAlias(payload.model)
  if (providerModelAlias) {
    payload.model = providerModelAlias.model
    return await handleProviderResponsesForProvider(c, {
      payload,
      provider: providerModelAlias.provider,
    })
  }

  debugJson(logger, "Responses request payload:", payload)

  const subagentMarker = getCodexResponsesSubagentMarker(c)
  if (subagentMarker) {
    debugJson(logger, "Detected Codex subagent headers:", subagentMarker)
  }
  if (subagentMarker?.agent_type === "memory_consolidation") {
    removeMemoryConsolidationSpawnTools(payload)
  }

  const incomingSessionId =
    getIncomingResponsesThreadId(c)
    ?? getPayloadThreadId(payload)
    ?? getPayloadSessionId(payload)
    ?? getIncomingResponsesSessionId(c)
  const sessionId = incomingSessionId ? getUUID(incomingSessionId) : undefined
  const requestId = generateRequestIdFromPayload(
    { messages: payload.input },
    sessionId,
  )
  logger.debug("Generated request ID:", requestId)

  const fallbackSessionId = sessionId ?? getUUID(requestId)
  logger.debug("Extracted session ID:", fallbackSessionId)
  const recordUsage = createCopilotTokenUsageRecorder({
    endpoint: "responses",
    fallbackSessionId,
    model: payload.model,
  })

  removeUnsupportedTools(payload)

  if (!responsesHandlerDependencies.isResponsesApiWebSearchEnabled()) {
    removeWebSearchTool(payload)
  }

  const selectedModel =
    state.models?.data.find((model) => model.id === payload.model)
    ?? state.models?.data.find((model) => model.id === requestedModel)
  const compactType =
    hasTerminalCompactionTrigger(payload) ? COMPACT_REQUEST : undefined
  const responsesTransport = getResponsesTransportForModel(selectedModel, {
    compactType,
  })

  if (!responsesTransport) {
    return c.json(
      {
        error: {
          message:
            "This model does not support the responses endpoint. Please choose a different model.",
          type: "invalid_request_error",
        },
      },
      400,
    )
  }

  const sanitizedImageCount = sanitizeOversizedInputImages(
    payload,
    selectedModel?.capabilities.limits.vision?.max_prompt_image_size,
  )
  if (sanitizedImageCount > 0) {
    logger.warn(
      `Omitted ${sanitizedImageCount} oversized input image(s) before forwarding to Copilot Responses`,
    )
  }

  // Smaller than the client compaction threshold, use server-side compaction to maintain cache hit rate
  const maxPromptTokens = selectedModel?.capabilities.limits.max_prompt_tokens
  const shouldCompactInput = applyResponsesApiContextManagement(
    payload,
    maxPromptTokens,
    {
      compactThresholdRatio: 0.8,
      source: "responses",
    },
  )
  if (shouldCompactInput) {
    compactInputByLatestCompaction(payload)
  }

  debugJson(logger, "Translated Responses payload:", payload)

  const { vision, initiator: inferredInitiator } =
    getResponsesRequestOptions(payload)
  const initiator = subagentMarker ? "agent" : inferredInitiator

  const response = await responsesHandlerDependencies.createResponses(payload, {
    vision,
    initiator,
    subagentMarker,
    requestId,
    payloadBytes,
    estimatedPromptTokens,
    connectionId: getTrimmedHeader(c, "x-gateway-connection-id"),
    signal: c.req.raw.signal,
    sessionId: fallbackSessionId,
    compactType,
    keepWebSocketAlive: Boolean(sessionId),
    transport: responsesTransport,
  })

  if (isStreamingRequested(payload) && isAsyncIterable(response)) {
    logger.debug("Forwarding native Responses stream")
    return streamSSE(c, async (stream) => {
      const idTracker = createStreamIdTracker()
      let usage: UsageTokens = {}
      let firstEventAtMs: number | undefined
      let terminalType: string | undefined

      try {
        for await (const chunk of response) {
          firstEventAtMs ??= Date.now()
          debugJson(logger, "Responses stream chunk:", chunk)
          const parsedEvent = parseResponsesStreamEvent(chunk)
          if (
            parsedEvent?.type === "response.completed"
            || parsedEvent?.type === "response.failed"
            || parsedEvent?.type === "response.incomplete"
          ) {
            terminalType = parsedEvent.type
            usage = {
              ...normalizeResponsesUsage(parsedEvent.response.usage),
              total_nano_aiu: normalizeOptionalToken(
                parsedEvent.copilot_usage?.total_nano_aiu,
              ),
            }
          } else if (parsedEvent?.type === "error") {
            terminalType = parsedEvent.type
          }

          const processedData = fixStreamIds(
            (chunk as { data?: string }).data ?? "",
            (chunk as { event?: string }).event,
            idTracker,
          )

          await stream.writeSSE({
            id: (chunk as { id?: string }).id,
            event: (chunk as { event?: string }).event,
            data: processedData,
          })
        }
      } finally {
        logResponsesPerformance({
          requestId,
          sessionId: fallbackSessionId,
          transport: responsesTransport,
          payloadBytes,
          estimatedPromptTokens,
          requestStartedAtMs,
          firstEventAtMs,
          terminalType,
          usage,
        })
      }

      recordUsage(usage)
    })
  }

  debugJsonTail(logger, "Forwarding native Responses result:", {
    value: response,
    tailLength: 400,
  })
  const result = response as ResponsesResult
  const usage = {
    ...normalizeResponsesUsage(result.usage),
    total_nano_aiu: normalizeOptionalToken(
      result.copilot_usage?.total_nano_aiu,
    ),
  }
  recordUsage(usage)
  logResponsesPerformance({
    requestId,
    sessionId: fallbackSessionId,
    transport: responsesTransport,
    payloadBytes,
    estimatedPromptTokens,
    requestStartedAtMs,
    firstEventAtMs: Date.now(),
    terminalType: result.status,
    usage,
  })
  return c.json(result)
}

const isAsyncIterable = <T>(value: unknown): value is AsyncIterable<T> =>
  Boolean(value)
  && typeof (value as AsyncIterable<T>)[Symbol.asyncIterator] === "function"

const parsePayloadBytes = (value: string | undefined): number | undefined => {
  if (!value) {
    return undefined
  }
  const parsed = Number(value)
  return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : undefined
}

const logResponsesPerformance = ({
  requestId,
  sessionId,
  transport,
  payloadBytes,
  estimatedPromptTokens,
  requestStartedAtMs,
  firstEventAtMs,
  terminalType,
  usage,
}: {
  requestId: string
  sessionId: string
  transport: string
  payloadBytes?: number
  estimatedPromptTokens?: number
  requestStartedAtMs: number
  firstEventAtMs?: number
  terminalType?: string
  usage: UsageTokens
}): void => {
  const completedAtMs = Date.now()
  const cachedTokens = usage.cache_read_input_tokens ?? 0
  const cacheWriteTokens = usage.cache_creation_input_tokens ?? 0
  const uncachedInputTokens = usage.input_tokens ?? 0
  const totalPromptTokens =
    cachedTokens + cacheWriteTokens + uncachedInputTokens
  logger.info("Responses performance", {
    cacheHitRatio:
      totalPromptTokens > 0 ?
        Number((cachedTokens / totalPromptTokens).toFixed(4))
      : 0,
    cacheWriteTokens,
    cachedTokens,
    completedMs: completedAtMs - requestStartedAtMs,
    estimatedPromptTokens: estimatedPromptTokens ?? null,
    firstEventMs:
      firstEventAtMs === undefined ? null : firstEventAtMs - requestStartedAtMs,
    payloadBytes: payloadBytes ?? null,
    requestId,
    sessionId,
    terminalType: terminalType ?? "stream_closed",
    transport,
    uncachedInputTokens,
  })
}

const isStreamingRequested = (payload: ResponsesPayload): boolean =>
  Boolean(payload.stream)

const parseResponsesStreamEvent = (
  chunk: unknown,
): ResponseStreamEvent | null => {
  const data = (chunk as { data?: string }).data
  if (!data || data === "[DONE]") {
    return null
  }

  try {
    return JSON.parse(data) as ResponseStreamEvent
  } catch {
    return null
  }
}

const removeWebSearchTool = (payload: ResponsesPayload): void => {
  if (!Array.isArray(payload.tools) || payload.tools.length === 0) return

  payload.tools = payload.tools.filter((t) => {
    return t.type !== "web_search"
  })
}

const COPILOT_UNSUPPORTED_TOOL_TYPES = new Set(["image_generation"])
const COPILOT_UNSUPPORTED_TOOL_NAMESPACES = new Set(["image_gen"])
const MEMORY_CONSOLIDATION_SPAWN_TOOLS = new Set(["spawn_agent"])

export const removeMemoryConsolidationSpawnTools = (
  payload: ResponsesPayload,
): void => {
  if (!Array.isArray(payload.tools) || payload.tools.length === 0) return

  const removed: Array<string> = []
  payload.tools = payload.tools.filter((tool) => {
    const name =
      "name" in tool && typeof tool.name === "string" ? tool.name : undefined
    if (name && MEMORY_CONSOLIDATION_SPAWN_TOOLS.has(name)) {
      removed.push(name)
      return false
    }
    return true
  })
  if (removed.length > 0) {
    logger.debug(
      "Removed unavailable memory consolidation spawn tools:",
      removed,
    )
  }
}

export const removeUnsupportedTools = (payload: ResponsesPayload): void => {
  if (!Array.isArray(payload.tools) || payload.tools.length === 0) return

  const dropped: Array<string> = []
  payload.tools = payload.tools.filter((t) => {
    const type = t.type as string
    const name = "name" in t && typeof t.name === "string" ? t.name : undefined
    const isUnsupportedNamespace =
      type === "namespace"
      && name !== undefined
      && COPILOT_UNSUPPORTED_TOOL_NAMESPACES.has(name)
    if (COPILOT_UNSUPPORTED_TOOL_TYPES.has(type) || isUnsupportedNamespace) {
      dropped.push(isUnsupportedNamespace ? `${type}:${name}` : type)
      return false
    }
    return true
  })
  if (dropped.length > 0) {
    logger.debug("Removed unsupported tools:", dropped)
  }
}

const getIncomingResponsesSessionId = (c: Context): string | undefined =>
  getTrimmedHeader(c, "session-id") ?? getTrimmedHeader(c, "x-session-id")

const getIncomingResponsesThreadId = (c: Context): string | undefined =>
  getTrimmedHeader(c, "thread-id")

const getPayloadSessionId = (payload: ResponsesPayload): string | undefined => {
  const sessionId = payload.metadata?.session_id
  return typeof sessionId === "string" && sessionId.trim() ?
      sessionId.trim()
    : undefined
}

const getPayloadThreadId = (payload: ResponsesPayload): string | undefined => {
  const threadId = payload.metadata?.thread_id
  return typeof threadId === "string" && threadId.trim() ?
      threadId.trim()
    : undefined
}

const codexSubagentHeaderValues = new Set([
  "collab_spawn",
  "compact",
  "memory_consolidation",
  "review",
])

const getCodexResponsesSubagentMarker = (c: Context): SubagentMarker | null => {
  const agentType = getTrimmedHeader(c, "x-openai-subagent")
  if (!agentType || !codexSubagentHeaderValues.has(agentType)) {
    return null
  }

  const threadId = getTrimmedHeader(c, "thread-id")
  const rootSessionId = getIncomingResponsesSessionId(c)
  const parentThreadId = getTrimmedHeader(c, "x-codex-parent-thread-id")
  if (!threadId && !rootSessionId && !parentThreadId) {
    return null
  }

  const agentId = threadId ?? parentThreadId ?? rootSessionId ?? agentType

  return {
    agent_id: agentId,
    agent_type: agentType,
    session_id: threadId ?? rootSessionId ?? agentId,
  }
}

const getTrimmedHeader = (c: Context, name: string): string | undefined => {
  const value = c.req.header(name)?.trim()
  return value || undefined
}
