import { events, type ServerSentEventMessage } from "fetch-event-stream"
import type { Context } from "hono"
import { streamSSE } from "hono/streaming"

import { COMPACT_REQUEST } from "~/lib/compact"
import { getUpstreamTransportConfig } from "~/lib/config"
import { HTTPError } from "~/lib/error"
import { createHandlerLogger, debugJson } from "~/lib/logger"
import { writeSSEIfConnected } from "~/lib/sse"
import type { SubagentMarker } from "~/lib/subagent"
import type { AnthropicResponse } from "~/lib/types/anthropic"
import type { ResponsesPayload } from "~/lib/types/responses"
import { handleCompletionPayload } from "~/routes/messages/handler"
import { isCodexUserAgent } from "~/routes/models/codex-models"

import {
  responsesResultToStreamEvents,
  translateMessagesStream,
} from "./messages-stream-translation"
import {
  ResponsesMessagesTranslationError,
  translateAnthropicToResponses,
  translateResponsesToMessages,
  type MessagesResponseTranslationContext,
} from "./messages-translation"
import { limitResponsesPayload } from "~/services/copilot/responses-payload-limit"

const logger = createHandlerLogger("responses-messages-handler")
const MESSAGES_PAYLOAD_LIMITS = [
  3 * 1024 * 1024,
  2 * 1024 * 1024,
  1024 * 1024,
  512 * 1024,
  256 * 1024,
] as const

export const responsesMessagesDependencies = {
  getStreamProgressTimeoutMs: () =>
    getUpstreamTransportConfig().streamInactivityTimeoutMs,
  handleCompletionPayload,
}

export async function handleResponsesViaMessages(
  c: Context,
  options: {
    payload: ResponsesPayload
    publicModel: string
    targetModel: string
    subagentMarker?: SubagentMarker | null
    requestId?: string
    sessionId?: string
  },
): Promise<Response> {
  try {
    if (
      isCodexUserAgent(c.req.header("user-agent"))
      && options.targetModel.toLowerCase().includes("mimo-v2.6")
    ) {
      throw new ResponsesMessagesTranslationError(
        "MiMo v2.6 cannot return valid Codex custom tool responses. Please switch models.",
      )
    }

    // Messages backends cannot resolve a Responses ID into conversation history.
    if (options.payload.previous_response_id) {
      return c.json(
        {
          error: {
            type: "invalid_request_error",
            code: "previous_response_not_found",
            param: "previous_response_id",
            message:
              "This model requires the complete conversation input. Replay this request without previous_response_id.",
          },
        },
        400,
      )
    }

    let translation: ReturnType<typeof translateResponsesToMessages> | undefined
    let messagesResponse: Response | undefined
    const upstreamAbort = new AbortController()
    for (const [attempt, limit] of MESSAGES_PAYLOAD_LIMITS.entries()) {
      let preparedPayload: ResponsesPayload
      try {
        preparedPayload = limitResponsesPayload(options.payload, limit, limit)
      } catch (error) {
        throw new ResponsesMessagesTranslationError(
          error instanceof Error ?
            error.message
          : "Responses request is too large for the Messages backend",
          413,
        )
      }

      translation = translateResponsesToMessages(
        { ...preparedPayload, model: options.publicModel },
        {
          model: options.targetModel,
          publicModel: options.publicModel,
          toolCallTips: isCodexUserAgent(c.req.header("user-agent")),
        },
      )

      debugJson(logger, "Translated Messages request:", {
        payload: translation.messagesPayload,
        publicModel: options.publicModel,
        targetModel: options.targetModel,
        userAgent: c.req.header("user-agent") ?? "",
      })

      try {
        messagesResponse =
          await responsesMessagesDependencies.handleCompletionPayload(
            c,
            translation.messagesPayload,
            {
              compactType: translation.compaction ? COMPACT_REQUEST : undefined,
              skipClaudeAutoModel: true,
              skipModelMapping: true,
              skipWebSearch: true,
              usageEndpoint: "responses",
              subagentMarker: options.subagentMarker,
              requestId: options.requestId,
              sessionId: options.sessionId,
              upstreamAbortSignal: upstreamAbort.signal,
            },
          )
        break
      } catch (error) {
        const hasSmallerLimit = attempt < MESSAGES_PAYLOAD_LIMITS.length - 1
        if (
          !(error instanceof HTTPError)
          || error.response.status !== 413
          || !hasSmallerLimit
        ) {
          throw error
        }
        await error.response.body?.cancel().catch(() => {})
        logger.warn(
          `Messages backend rejected the ${(limit / 1024).toFixed(0)} KiB Responses payload; retrying with a smaller history budget`,
        )
      }
    }

    if (!translation || !messagesResponse) {
      throw new ResponsesMessagesTranslationError(
        "Responses request remains too large for the Messages backend after adaptive history reduction",
        413,
      )
    }
    const context: MessagesResponseTranslationContext = translation

    if (!messagesResponse.ok) {
      return messagesResponse
    }

    const contentType = messagesResponse.headers.get("content-type") ?? ""
    if (contentType.includes("text/event-stream")) {
      if (!translation.messagesPayload.stream) {
        throw new ResponsesMessagesTranslationError(
          "Messages API returned a stream for a non-streaming Responses request",
          502,
        )
      }
      return streamTranslatedMessagesEvents(
        c,
        messagesResponse,
        context,
        upstreamAbort,
      )
    }

    const body = await messagesResponse.json()
    if (!isAnthropicResponse(body)) {
      throw new ResponsesMessagesTranslationError(
        "Messages API returned an invalid response body",
        502,
      )
    }
    const result = translateAnthropicToResponses(body, context)
    debugJson(logger, "Translated Responses result:", result)

    if (!translation.messagesPayload.stream) {
      return c.json(result)
    }
    return streamSSE(c, async (stream) => {
      for (const event of responsesResultToStreamEvents(result)) {
        await writeSSEIfConnected(stream, {
          event: event.type,
          data: JSON.stringify(event),
        })
      }
    })
  } catch (error) {
    if (error instanceof ResponsesMessagesTranslationError) {
      return c.json(
        {
          error: {
            message: error.message,
            type: "invalid_request_error",
          },
        },
        error.status as 400 | 502,
      )
    }
    throw error
  }
}

function streamTranslatedMessagesEvents(
  c: Context,
  response: Response,
  context: MessagesResponseTranslationContext,
  upstreamAbort?: AbortController,
): Response {
  const timeoutMs = responsesMessagesDependencies.getStreamProgressTimeoutMs()
  return streamSSE(c, async (stream) => {
    for await (const event of translateMessagesStream(
      messagesEventsWithProgressTimeout(response, timeoutMs, {
        onTimeout: (error) => upstreamAbort?.abort(error),
      }),
      context,
    )) {
      debugJson(logger, "Translated Responses stream event:", event)
      if (event.type === "response.failed") {
        logger.warn(
          "Messages-backed Responses stream failed:",
          event.response.error,
        )
      }
      await writeSSEIfConnected(stream, {
        event: event.type,
        data: JSON.stringify(event),
      })
    }
  })
}

export async function* messagesEventsWithProgressTimeout(
  response: Response,
  timeoutMs: number,
  options: { onTimeout?: (error: Error) => void } = {},
): AsyncGenerator<ServerSentEventMessage> {
  if (!response.body) return

  const reader =
    response.body.getReader() as ReadableStreamDefaultReader<Uint8Array>
  const body = new ReadableStream<Uint8Array>({
    async pull(controller) {
      try {
        const result = await reader.read()
        if (result.done) controller.close()
        else controller.enqueue(result.value)
      } catch (error) {
        controller.error(error)
      }
    },
    async cancel(reason) {
      await reader.cancel(reason)
    },
  })
  const iterator = events(new Response(body))[Symbol.asyncIterator]()
  let deadline = Date.now() + timeoutMs
  let timeout: ReturnType<typeof setTimeout> | undefined
  let timedOut = false

  try {
    while (true) {
      const result = await Promise.race([
        iterator.next(),
        new Promise<never>((_, reject) => {
          timeout = setTimeout(
            () => {
              timedOut = true
              const error = new Error(
                `Messages stream produced no response events for ${timeoutMs}ms`,
              )
              options.onTimeout?.(error)
              reject(error)
            },
            Math.max(0, deadline - Date.now()),
          )
        }),
      ]).finally(() => clearTimeout(timeout))
      if (result.done) break
      const event = result.value
      if (event.data && event.event !== "ping") {
        let isPing = false
        try {
          const parsed: unknown = JSON.parse(event.data)
          isPing =
            typeof parsed === "object"
            && parsed !== null
            && "type" in parsed
            && parsed.type === "ping"
        } catch {
          // Invalid events must reach the translator's validation.
        }
        if (!isPing) deadline = Date.now() + timeoutMs
      }
      yield event
    }
  } finally {
    clearTimeout(timeout)
    if (timedOut) {
      void reader
        .cancel("Messages stream timed out")
        .catch((error: unknown) => {
          logger.warn("Failed to cancel timed-out Messages stream:", error)
        })
        .finally(() => reader.releaseLock())
    } else {
      await reader.cancel().catch((error: unknown) => {
        logger.warn("Failed to cancel Messages stream:", error)
      })
      reader.releaseLock()
    }
  }
}

function isAnthropicResponse(value: unknown): value is AnthropicResponse {
  return (
    typeof value === "object"
    && value !== null
    && "type" in value
    && value.type === "message"
    && "content" in value
    && Array.isArray(value.content)
  )
}
