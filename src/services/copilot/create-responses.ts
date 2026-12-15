import consola from "consola"
import { createHash } from "node:crypto"

import type { SubagentMarker } from "~/lib/subagent"
import type { ResponsesStreamChunk } from "~/lib/responses-stream-event"
import type {
  CreateResponsesReturn,
  ResponsesPayload,
  ResponsesResult,
  ResponsesStream,
  ResponsesTransport,
  ResponseStreamEvent,
} from "~/lib/types/responses"
import type { PooledWebSocketRequest } from "~/services/responses-websocket"

import {
  copilotBaseUrl,
  copilotHeaders,
  copilotWebSocketHeaders,
  prepareForCompact,
  prepareInteractionHeaders,
} from "~/lib/api-config"
import { COMPACT_REQUEST, type CompactType } from "~/lib/compact"
import {
  getUpstreamTransportConfig,
  isOutputEncryptedContentDisabled,
} from "~/lib/config"
import {
  logCopilotQuotaSnapshots,
  logCopilotRateLimits,
} from "~/lib/copilot-rate-limit"
import { HTTPError } from "~/lib/error"
import { createHandlerLogger } from "~/lib/logger"
import { getResponsesContinuationSession } from "~/lib/responses-continuation"
import { setPluginRequestActualModel } from "~/lib/request-context"
import { state } from "~/lib/state"
import { createWebSocketUrl } from "~/services/responses-websocket"
import { createContinuableResponsesWebSocketStream } from "~/services/responses-websocket-continuation"
import {
  createResponsesSafeStream,
  decodeResponsesWebSocketChunk,
  encodePoolKeyPart,
  getResponsesStreamTerminalDisposition,
  isStaleResponsesPreviousIdMessage,
} from "~/services/responses-websocket-helpers"
import { createResponsesHttpEventStream } from "~/services/responses-http"
import { fetchUpstreamWithLifecycle } from "~/services/upstream-http"
import { recoverOrphanedResponsesToolOutputs } from "./responses-session-state"
import { readResponsesStreamEvent } from "~/lib/responses-stream-event"

export type * from "~/lib/types/responses"
export { limitResponsesWebSocketPayload } from "./responses-payload-limit"

interface ResponsesRequestOptions {
  vision: boolean
  initiator: "agent" | "user"
  subagentMarker?: SubagentMarker | null
  requestId: string
  sessionId?: string
  compactType?: CompactType
  transport?: ResponsesTransport
  clientSignal?: AbortSignal
}

const recoveryLogger = createHandlerLogger("copilot-responses-recovery")

export const createResponses = async (
  payload: ResponsesPayload,
  {
    vision,
    initiator,
    subagentMarker,
    requestId,
    sessionId,
    compactType,
    transport = "http",
    clientSignal,
  }: ResponsesRequestOptions,
): Promise<CreateResponsesReturn> => {
  if (!state.copilotToken) throw new Error("Copilot token not found")

  const headers: Record<string, string> = {
    ...copilotHeaders(state, requestId, vision),
    "x-initiator": initiator,
  }

  prepareInteractionHeaders(sessionId, Boolean(subagentMarker), headers)

  prepareForCompact(headers, compactType)

  // service_tier is not supported by github copilot
  payload.service_tier = undefined
  const upstreamPayload = omitUnsupportedCopilotInclude(payload)

  consola.log(`<-- model: ${payload.model}`)

  const effectiveTransport =
    compactType === COMPACT_REQUEST ? "http" : transport

  setPluginRequestActualModel(payload.model)
  if (payload.stream === true && effectiveTransport === "websocket") {
    clientSignal?.throwIfAborted()
    const websocketRequest = prepareResponsesWebSocketRequest(
      upstreamPayload,
      headers,
      {
        requestId,
        subagentMarker,
      },
    )
    const stream = createPooledResponsesWebSocketStream(
      websocketRequest,
      clientSignal,
      getResponsesContinuationSession(),
    )
    return stream
  }

  return await createHttpResponses(upstreamPayload, headers, clientSignal)
}

const omitUnsupportedCopilotInclude = (
  payload: ResponsesPayload,
): ResponsesPayload => {
  if (
    !payload.include?.includes("output.encrypted_content")
    || !isOutputEncryptedContentDisabled(payload.model)
  ) {
    return payload
  }

  const include = payload.include.filter(
    (item) => item !== "output.encrypted_content",
  )
  const upstreamPayload = { ...payload }
  if (include.length === 0) {
    delete upstreamPayload.include
  } else {
    upstreamPayload.include = include
  }
  return upstreamPayload
}

const createHttpResponses = async (
  payload: ResponsesPayload,
  headers: Record<string, string>,
  clientSignal?: AbortSignal,
): Promise<CreateResponsesReturn> => {
  for (let attempt = 0; ; attempt++) {
    const transportConfig = getUpstreamTransportConfig()
    const response = await fetchUpstreamWithLifecycle(
      `${copilotBaseUrl(state)}/responses`,
      {
        method: "POST",
        headers,
        body: JSON.stringify(payload),
      },
      {
        clientSignal,
        headersTimeoutMs: transportConfig.headersTimeoutMs,
        streamInactivityTimeoutMs: transportConfig.streamInactivityTimeoutMs,
      },
    )

    logCopilotRateLimits(response.headers)

    if (!response.ok) {
      if (attempt < 2 && !clientSignal?.aborted) {
        const recovered = recoverCopilotResponsesPayload(
          payload,
          await response.clone().text(),
        )
        if (recovered !== payload) {
          payload = recovered
          continue
        }
      }
      consola.error("Failed to create responses", response)
      throw new HTTPError("Failed to create responses", response)
    }

    if (payload.stream) {
      return createResponsesSafeStream(createResponsesHttpEventStream(response))
    }

    return (await response.json()) as ResponsesResult
  }
}

export const recoverCopilotResponsesPayload = <T extends ResponsesPayload>(
  payload: T,
  message: string,
): T => {
  if (
    message.includes("Invalid value: 'output.encrypted_content'")
    && payload.include?.includes("output.encrypted_content")
  ) {
    const include = payload.include.filter(
      (item) => item !== "output.encrypted_content",
    )
    const recovered = { ...payload }
    if (include.length > 0) recovered.include = include
    else delete recovered.include
    consola.warn("Retrying Copilot Responses without rejected encrypted output")
    return recovered
  }
  if (
    message.includes("No tool call found for")
    && /(?:custom tool call|function call) output/u.test(message)
  ) {
    return recoverOrphanedResponsesToolOutputs(payload)
  }
  return payload
}

type ResponsesWebSocketPayload = ResponsesPayload & {
  type: "response.create"
  initiator: "agent" | "user"
}

type ResponsesWebSocketRequest =
  PooledWebSocketRequest<ResponsesWebSocketPayload>

export const prepareResponsesWebSocketRequest = (
  payload: ResponsesPayload,
  preparedHeaders: Record<string, string>,
  options: {
    requestId: string
    subagentMarker?: SubagentMarker | null
  },
): ResponsesWebSocketRequest => {
  const initiator = getResponsesWebSocketInitiator(preparedHeaders)

  return {
    headers: copilotWebSocketHeaders(preparedHeaders),
    poolKey: buildResponsesWebSocketPoolKey(payload, options),
    payload: buildResponsesWebSocketPayload(payload, initiator),
    url: buildResponsesWebSocketUrl(copilotBaseUrl(state)),
  }
}

export const buildResponsesWebSocketPoolKey = (
  payload: ResponsesPayload,
  {
    requestId,
    subagentMarker,
  }: {
    requestId: string
    subagentMarker?: SubagentMarker | null
  },
): string => {
  const tokenFingerprint =
    state.copilotToken ?
      createHash("sha256").update(state.copilotToken).digest("hex").slice(0, 16)
    : "missing-token"
  const subagentKey =
    subagentMarker ?
      [
        subagentMarker.session_id,
        subagentMarker.agent_id,
        subagentMarker.agent_type,
      ].join(":")
    : "main"

  return [tokenFingerprint, payload.model, requestId, subagentKey]
    .map(encodePoolKeyPart)
    .join("|")
}

export const getResponsesWebSocketInitiator = (
  preparedHeaders: Record<string, string>,
): "agent" | "user" => {
  const initiator = getHeaderValue(preparedHeaders, "x-initiator")
  return initiator?.toLowerCase() === "agent" ? "agent" : "user"
}

const createPooledResponsesWebSocketStream = (
  request: ResponsesWebSocketRequest,
  clientSignal?: AbortSignal,
  continuationSession?: string,
): ResponsesStream =>
  createResponsesSafeStream(
    createClientPreflightStream(
      createRecoverableResponsesWebSocketStream(
        request,
        clientSignal,
        continuationSession,
      ),
      clientSignal,
    ),
  )

async function* createRecoverableResponsesWebSocketStream(
  request: ResponsesWebSocketRequest,
  clientSignal?: AbortSignal,
  continuationSession?: string,
): AsyncGenerator<ResponsesStreamChunk> {
  for (let attempt = 0; attempt < 3; attempt++) {
    let responseStarted = false
    let retryPayload: ResponsesWebSocketPayload | undefined
    for await (const chunk of createContinuableResponsesWebSocketStream(
      request,
      getResponsesWebSocketOptions(),
      { sessionId: continuationSession, clientSignal },
    )) {
      const event = readResponsesStreamEvent(chunk)
      if (
        event?.type === "error"
        && !responseStarted
        && attempt < 2
        && !clientSignal?.aborted
      ) {
        const recovered = recoverCopilotResponsesPayload(
          request.payload,
          event.error?.message ?? event.message ?? "",
        )
        if (recovered !== request.payload) {
          retryPayload = recovered
          break
        }
      }
      if (event?.type === "error") {
        const details = {
          model: request.payload.model,
          code: event.error?.code ?? event.code,
          explicitPrevious:
            typeof request.payload.previous_response_id === "string",
          continuationSession: Boolean(continuationSession),
          responseStarted,
          inputItems:
            Array.isArray(request.payload.input) ?
              request.payload.input.length
            : typeof request.payload.input,
        }
        if (
          details.explicitPrevious
          && details.code === "previous_response_not_found"
        ) {
          recoveryLogger.info(
            "Requesting client full-input replay for stale previous response",
            details,
          )
        } else {
          recoveryLogger.warn(
            "Unrecovered Responses websocket rejection",
            details,
          )
        }
      }
      if (
        event?.type === "response.completed"
        && !request.payload.previous_response_id
      ) {
        recoveryLogger.info(
          "Full-input Responses websocket request completed",
          {
            model: request.payload.model,
            inputItems:
              Array.isArray(request.payload.input) ?
                request.payload.input.length
              : typeof request.payload.input,
          },
        )
      }
      if (event?.type.startsWith("response.")) responseStarted = true
      yield chunk
    }
    if (!retryPayload) return
    request = { ...request, payload: retryPayload }
  }
}

const getResponsesWebSocketOptions = () => {
  const transportConfig = getUpstreamTransportConfig()
  return {
    createChunk: createResponsesWebSocketStreamChunk,
    maxBufferedBytes: transportConfig.websocketMaxBufferedBytes,
    maxBufferedMessages: transportConfig.websocketMaxBufferedMessages,
    getTerminalDisposition: getResponsesStreamTerminalDisposition,
    openErrorMessage: "Failed to create responses websocket",
    openTimeoutMs: transportConfig.websocketOpenTimeoutMs,
    poolIdleTimeoutMs: transportConfig.websocketPoolIdleTimeoutMs,
    streamInactivityTimeoutMs: transportConfig.streamInactivityTimeoutMs,
    streamErrorMessage:
      "Upstream connection lost, Responses websocket stream error",
    terminalChunkMissingMessage:
      "Responses websocket ended without a terminal response, retry your request.",
  }
}

const createClientPreflightStream = async function* <T>(
  source: AsyncIterable<T>,
  clientSignal?: AbortSignal,
): AsyncGenerator<T, void, unknown> {
  if (clientSignal?.aborted) return
  yield* source
}

export const buildResponsesWebSocketPayload = (
  payload: ResponsesPayload,
  initiator: "agent" | "user",
): ResponsesWebSocketPayload => {
  const websocketPayload: ResponsesWebSocketPayload = {
    ...payload,
    type: "response.create",
    initiator,
  }

  delete websocketPayload.stream
  delete websocketPayload["background"]
  delete websocketPayload.service_tier

  return websocketPayload
}

export const buildResponsesWebSocketUrl = (baseUrl: string): string => {
  return createWebSocketUrl(`${baseUrl.replace(/\/+$/u, "")}/responses`)
}

const getHeaderValue = (
  headers: Record<string, string>,
  headerName: string,
): string | undefined => {
  const normalizedHeaderName = headerName.toLowerCase()
  const match = Object.entries(headers).find(
    ([key]) => key.toLowerCase() === normalizedHeaderName,
  )

  return match?.[1]
}

export const createResponsesWebSocketStreamChunk = (
  data: string,
): ResponsesStreamChunk =>
  decodeResponsesWebSocketChunk(data, normalizeCopilotWebSocketEvent)

const normalizeCopilotWebSocketEvent = (
  event: ResponseStreamEvent,
): boolean => {
  if (event.type === "response.completed") {
    logCopilotQuotaSnapshots(event.copilot_quota_snapshots)
  }
  if (event.type !== "error") return false

  const error = event.error ?? event
  const stalePrevious = isStaleResponsesPreviousIdMessage(error.message ?? "")
  if (!event.error && !stalePrevious) return false

  consola.warn("Copilot responses websocket stream error:", error)
  if (stalePrevious) {
    error.code = "previous_response_not_found"
    // Codex needs a nested error code to replay its full transcript safely.
    event.error ??= { code: error.code, message: error.message }
  }
  if (!event.error) return false
  event.code = event.error.code
  event.message = event.error.message
  return true
}
