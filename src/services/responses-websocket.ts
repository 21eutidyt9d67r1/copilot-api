import consola from "consola"
import { getProxyForUrl } from "proxy-from-env"
import { randomUUID } from "node:crypto"
import { WebSocket } from "undici"

export interface PooledWebSocketRequest<TPayload> {
  bindingKey?: string
  headers: Record<string, string>
  payload: TPayload
  poolKey: string
  serializationKey?: string
  signal?: AbortSignal
  url: string
}

export interface PooledWebSocketContext {
  generationId: string
}

export interface PooledWebSocketStreamOptions<TPayload, TChunk> {
  createChunk: (data: string) => TChunk
  discardTerminalChunk?: (chunk: TChunk) => boolean
  idleTimeoutMs?: number | null
  maxLifetimeMs?: number | null
  isTerminalChunk: (chunk: TChunk) => boolean
  onTerminalChunk?: (
    chunk: TChunk,
    payload: TPayload,
    context: PooledWebSocketContext,
  ) => Promise<void> | void
  openErrorMessage: string
  preparePayload?: (
    payload: TPayload,
    context: PooledWebSocketContext,
  ) => Promise<TPayload> | TPayload
  streamErrorMessage: string
  terminalChunkMissingMessage: string
  unavailableErrorMessage?: string
}

type WebSocketErrorEvent = Parameters<
  NonNullable<InstanceType<typeof WebSocket>["onerror"]>
>[0]

const DEFAULT_WEBSOCKET_IDLE_TIMEOUT_MS = 60_000
const DEFAULT_WEBSOCKET_MAX_LIFETIME_MS = 55 * 60_000

const websocketPool = new Map<string, PooledWebSocketEntry>()
const websocketRequestQueues = new Map<string, Promise<void>>()
const websocketActiveRequests = new Map<string, number>()

interface PooledWebSocketEntry {
  bindingKey?: string
  closed: boolean
  createdAtMs: number
  generationId: string
  idleTimer: ReturnType<typeof setTimeout> | null
  requestCount: number
  websocketPromise: Promise<InstanceType<typeof WebSocket>>
}

const websocketBindings = new Map<string, Set<PooledWebSocketEntry>>()

interface PooledWebSocketRequestTarget {
  entry: PooledWebSocketEntry
  pooled: boolean
}

export const createWebSocketUrl = (url: string): string => {
  const websocketUrl = new URL(url)

  if (websocketUrl.protocol === "https:") {
    websocketUrl.protocol = "wss:"
  } else if (websocketUrl.protocol === "http:") {
    websocketUrl.protocol = "ws:"
  }

  return websocketUrl.toString()
}

export const createPooledWebSocketStream = <TPayload, TChunk>(
  request: PooledWebSocketRequest<TPayload>,
  options: PooledWebSocketStreamOptions<TPayload, TChunk>,
): AsyncIterable<TChunk> => runPooledWebSocketRequest(request, options)

const runPooledWebSocketRequest = async function* <TPayload, TChunk>(
  request: PooledWebSocketRequest<TPayload>,
  options: PooledWebSocketStreamOptions<TPayload, TChunk>,
): AsyncIterable<TChunk> {
  const releaseQueue = await acquireWebSocketRequestQueue(
    request.serializationKey ?? request.poolKey,
  )
  let targetEntry: PooledWebSocketEntry | null = null
  let releaseEntry: (() => void) | null = null

  try {
    const { entry, pooled } = getPooledWebSocketRequestTarget(request, options)
    targetEntry = entry
    releaseEntry = acquirePooledWebSocketEntry(
      request.poolKey,
      entry,
      pooled,
      options,
    )
    const websocket = await getReadyPooledWebSocket(
      request.poolKey,
      entry,
      pooled,
      options,
    )
    const context = { generationId: entry.generationId }
    const payload =
      options.preparePayload ?
        await options.preparePayload(request.payload, context)
      : request.payload
    websocket.send(JSON.stringify(payload))

    for await (const data of createWebSocketMessageStream(
      websocket,
      options,
      request.signal,
    )) {
      const chunk = options.createChunk(data)
      if (options.isTerminalChunk(chunk)) {
        if (options.discardTerminalChunk?.(chunk)) {
          removePooledWebSocketEntry(request.poolKey, entry)
        }
        await options.onTerminalChunk?.(chunk, payload, context)
        yield chunk
        return
      }

      yield chunk
    }

    removePooledWebSocketEntry(request.poolKey, entry)
    throw new Error(options.terminalChunkMissingMessage)
  } catch (error) {
    if (targetEntry) {
      removePooledWebSocketEntry(request.poolKey, targetEntry)
    }
    throw toError(error)
  } finally {
    releaseEntry?.()
    releaseQueue()
  }
}

const acquireWebSocketRequestQueue = async (
  key: string,
): Promise<() => void> => {
  const previous = websocketRequestQueues.get(key) ?? Promise.resolve()
  let releaseCurrent: () => void = () => {}
  const current = new Promise<void>((resolve) => {
    releaseCurrent = resolve
  })
  const tail = previous.then(() => current)
  websocketRequestQueues.set(key, tail)
  await previous

  return () => {
    releaseCurrent()
    if (websocketRequestQueues.get(key) === tail) {
      websocketRequestQueues.delete(key)
    }
  }
}

const getPooledWebSocketRequestTarget = <TPayload, TChunk>(
  request: PooledWebSocketRequest<TPayload>,
  options: PooledWebSocketStreamOptions<TPayload, TChunk>,
): PooledWebSocketRequestTarget => {
  if (getPooledWebSocketActiveRequestCount(request.poolKey) > 0) {
    return {
      entry: createPooledWebSocketEntry(request, options),
      pooled: false,
    }
  }

  const existing = websocketPool.get(request.poolKey)
  if (existing && !existing.closed) {
    if (isPooledWebSocketExpired(existing, options)) {
      consola.debug("rotating websocket before maximum upstream lifetime")
      removePooledWebSocketEntry(request.poolKey, existing)
    } else {
      consola.debug("websocket from pool")
      clearPooledWebSocketIdleTimer(existing)
      return {
        entry: existing,
        pooled: true,
      }
    }
  }

  const entry = createPooledWebSocketEntry(request, options)
  websocketPool.set(request.poolKey, entry)
  return {
    entry,
    pooled: true,
  }
}

const createPooledWebSocketEntry = <TPayload, TChunk>(
  request: PooledWebSocketRequest<TPayload>,
  options: PooledWebSocketStreamOptions<TPayload, TChunk>,
): PooledWebSocketEntry => {
  const entry: PooledWebSocketEntry = {
    bindingKey: request.bindingKey,
    closed: false,
    createdAtMs: Date.now(),
    generationId: randomUUID(),
    idleTimer: null,
    requestCount: 0,
    websocketPromise: openWebSocket({
      headers: request.headers,
      openErrorMessage: options.openErrorMessage,
      url: request.url,
    }),
  }
  if (entry.bindingKey) {
    const entries =
      websocketBindings.get(entry.bindingKey) ?? new Set<PooledWebSocketEntry>()
    entries.add(entry)
    websocketBindings.set(entry.bindingKey, entries)
  }

  entry.websocketPromise
    .then((websocket) => {
      websocket.addEventListener("close", () => {
        removePooledWebSocketEntry(request.poolKey, entry)
      })
      websocket.addEventListener("error", () => {
        removePooledWebSocketEntry(request.poolKey, entry)
      })
    })
    .catch(() => {
      removePooledWebSocketEntry(request.poolKey, entry)
    })

  return entry
}

const isPooledWebSocketExpired = <TPayload, TChunk>(
  entry: PooledWebSocketEntry,
  options: PooledWebSocketStreamOptions<TPayload, TChunk>,
): boolean => {
  if (options.maxLifetimeMs === null) {
    return false
  }

  return (
    Date.now() - entry.createdAtMs
    >= (options.maxLifetimeMs ?? DEFAULT_WEBSOCKET_MAX_LIFETIME_MS)
  )
}

const acquirePooledWebSocketEntry = <TPayload, TChunk>(
  poolKey: string,
  entry: PooledWebSocketEntry,
  pooled: boolean,
  options: PooledWebSocketStreamOptions<TPayload, TChunk>,
): (() => void) => {
  clearPooledWebSocketIdleTimer(entry)
  incrementPooledWebSocketActiveRequestCount(poolKey)
  entry.requestCount += 1

  let released = false
  return () => {
    if (released) {
      return
    }

    released = true
    entry.requestCount -= 1

    decrementPooledWebSocketActiveRequestCount(poolKey)
    if (entry.closed || entry.requestCount > 0) {
      return
    }

    if (pooled && websocketPool.get(poolKey) === entry) {
      schedulePooledWebSocketIdleClose(poolKey, entry, options)
      return
    }

    removePooledWebSocketEntry(poolKey, entry)
  }
}

const getReadyPooledWebSocket = async (
  poolKey: string,
  entry: PooledWebSocketEntry,
  pooled: boolean,
  options?: { unavailableErrorMessage?: string },
): Promise<InstanceType<typeof WebSocket>> => {
  const unavailableErrorMessage =
    options?.unavailableErrorMessage
    ?? "Websocket connection became unavailable before the request started"

  if (entry.closed) {
    throw new Error(unavailableErrorMessage)
  }

  const websocket = await entry.websocketPromise
  if (entry.closed || (pooled && websocketPool.get(poolKey) !== entry)) {
    throw new Error(unavailableErrorMessage)
  }

  if (websocket.readyState !== WebSocket.OPEN) {
    removePooledWebSocketEntry(poolKey, entry)
    throw new Error(unavailableErrorMessage)
  }

  return websocket
}

const schedulePooledWebSocketIdleClose = <TPayload, TChunk>(
  poolKey: string,
  entry: PooledWebSocketEntry,
  options: PooledWebSocketStreamOptions<TPayload, TChunk>,
): void => {
  clearPooledWebSocketIdleTimer(entry)
  if (options.idleTimeoutMs === null) {
    return
  }
  entry.idleTimer = setTimeout(() => {
    removePooledWebSocketEntry(poolKey, entry)
  }, options.idleTimeoutMs ?? DEFAULT_WEBSOCKET_IDLE_TIMEOUT_MS)
  unrefTimer(entry.idleTimer)
}

const clearPooledWebSocketIdleTimer = (entry: PooledWebSocketEntry): void => {
  if (entry.idleTimer) {
    clearTimeout(entry.idleTimer)
    entry.idleTimer = null
  }
}

const getPooledWebSocketActiveRequestCount = (poolKey: string): number =>
  websocketActiveRequests.get(poolKey) ?? 0

const incrementPooledWebSocketActiveRequestCount = (poolKey: string): void => {
  websocketActiveRequests.set(
    poolKey,
    getPooledWebSocketActiveRequestCount(poolKey) + 1,
  )
}

const decrementPooledWebSocketActiveRequestCount = (poolKey: string): void => {
  const nextCount = getPooledWebSocketActiveRequestCount(poolKey) - 1
  if (nextCount <= 0) {
    websocketActiveRequests.delete(poolKey)
    return
  }

  websocketActiveRequests.set(poolKey, nextCount)
}

const removePooledWebSocketEntry = (
  poolKey: string,
  entry: PooledWebSocketEntry,
): void => {
  if (websocketPool.get(poolKey) === entry) {
    websocketPool.delete(poolKey)
  }

  if (entry.closed) {
    return
  }

  entry.closed = true
  if (entry.bindingKey) {
    const entries = websocketBindings.get(entry.bindingKey)
    entries?.delete(entry)
    if (entries?.size === 0) {
      websocketBindings.delete(entry.bindingKey)
    }
  }
  clearPooledWebSocketIdleTimer(entry)
  entry.websocketPromise.then(closeWebSocket).catch(() => {})
}

export const closePooledWebSocketBinding = (bindingKey: string): void => {
  const entries = [...(websocketBindings.get(bindingKey) ?? [])]
  for (const entry of entries) {
    for (const [poolKey, pooledEntry] of websocketPool) {
      if (pooledEntry === entry) {
        removePooledWebSocketEntry(poolKey, entry)
        break
      }
    }
    if (!entry.closed) {
      entry.closed = true
      clearPooledWebSocketIdleTimer(entry)
      entry.websocketPromise.then(closeWebSocket).catch(() => {})
    }
  }
  websocketBindings.delete(bindingKey)
}

const unrefTimer = (timer: ReturnType<typeof setTimeout>): void => {
  if (
    typeof timer === "object"
    && "unref" in timer
    && typeof timer.unref === "function"
  ) {
    timer.unref()
  }
}

const createWebSocketError = (
  message: string,
  event?: Pick<WebSocketErrorEvent, "error" | "message">,
): Error => {
  const reason = event?.error ?? event?.message
  if (reason === undefined || reason === "") {
    return new Error(message)
  }

  const cause = toError(reason)
  return new Error(`${message}: ${cause.message}`, { cause })
}

const openWebSocket = async ({
  headers,
  openErrorMessage,
  url,
}: {
  headers: Record<string, string>
  openErrorMessage: string
  url: string
}): Promise<InstanceType<typeof WebSocket>> =>
  await new Promise((resolve, reject) => {
    const proxy = typeof Bun === "undefined" ? undefined : getProxyUrl(url)
    const init = { headers, ...(proxy ? { proxy } : {}) }
    const websocket = new WebSocket(url, init)

    const cleanup = () => {
      websocket.removeEventListener("open", onOpen)
      websocket.removeEventListener("error", onError)
    }

    const onOpen = () => {
      cleanup()
      resolve(websocket)
    }

    const onError = (event: WebSocketErrorEvent) => {
      cleanup()
      reject(createWebSocketError(openErrorMessage, event))
    }

    websocket.addEventListener("open", onOpen)
    websocket.addEventListener("error", onError)
  })

const createWebSocketMessageStream = async function* <TPayload, TChunk>(
  websocket: InstanceType<typeof WebSocket>,
  options: PooledWebSocketStreamOptions<TPayload, TChunk>,
  signal?: AbortSignal,
): AsyncIterable<string> {
  const queue: Array<Promise<string>> = []
  let closed = false
  let error: Error | null = null
  let notify: (() => void) | null = null

  const wake = () => {
    notify?.()
    notify = null
  }

  const onMessage = (event: { data: unknown }) => {
    queue.push(normalizeWebSocketMessageData(event.data))
    wake()
  }

  const onClose = () => {
    consola.debug("WebSocket closed")
    closed = true
    wake()
  }

  const onError = (event: WebSocketErrorEvent) => {
    consola.error("WebSocket error:", event, event.error)
    error = createWebSocketError(options.streamErrorMessage, event)
    wake()
  }
  const onAbort = () => {
    error = new Error("Responses request aborted")
    wake()
  }

  websocket.addEventListener("message", onMessage)
  websocket.addEventListener("close", onClose)
  websocket.addEventListener("error", onError)
  signal?.addEventListener("abort", onAbort, { once: true })

  try {
    if (signal?.aborted) {
      onAbort()
    }
    while (true) {
      const item = queue.shift()
      if (item) {
        yield await item
        continue
      }

      if (error) {
        throw toError(error)
      }

      if (closed) {
        break
      }

      await new Promise<void>((resolve) => {
        notify = resolve
      })
    }
  } finally {
    websocket.removeEventListener("message", onMessage)
    websocket.removeEventListener("close", onClose)
    websocket.removeEventListener("error", onError)
    signal?.removeEventListener("abort", onAbort)
  }
}

const normalizeWebSocketMessageData = async (
  data: unknown,
): Promise<string> => {
  if (typeof data === "string") {
    return data
  }

  if (data instanceof ArrayBuffer) {
    return new TextDecoder().decode(data)
  }

  if (ArrayBuffer.isView(data)) {
    const view = data
    return new TextDecoder().decode(
      new Uint8Array(
        view.buffer as ArrayBuffer,
        view.byteOffset,
        view.byteLength,
      ),
    )
  }

  if (isTextReadable(data)) {
    return await data.text()
  }

  return String(data)
}

const isTextReadable = (
  value: unknown,
): value is { text: () => Promise<string> } => {
  if (!value || typeof value !== "object" || !("text" in value)) {
    return false
  }

  return typeof (value as { text?: unknown }).text === "function"
}

const toError = (value: unknown): Error => {
  if (value instanceof Error) {
    return value
  }

  return new Error(String(value))
}

const closeWebSocket = (websocket: InstanceType<typeof WebSocket>): void => {
  if (
    websocket.readyState === WebSocket.CONNECTING
    || websocket.readyState === WebSocket.OPEN
  ) {
    websocket.close()
  }
}

const getProxyUrl = (url: string): string => {
  return getProxyForUrl(url.replace(/^wss:/, "https:").replace(/^ws:/, "http:"))
}
