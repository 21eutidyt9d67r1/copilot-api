import { createServer } from "node:http"
import type { Hono } from "hono"
import consola from "consola"
import type { NodeHttp1Handler } from "srvx"
import { toNodeHandler } from "srvx/node"
import { WebSocket, WebSocketServer } from "ws"

import {
  closeResponsesWebSocket,
  handleResponsesWebSocketMessage,
  type ResponsesWebSocket,
} from "./responses-websocket-server"

export function startNodeResponsesServer(
  app: Hono,
  hostname: string,
  port: number,
) {
  const server = createServer(toNodeHandler(app.fetch) as NodeHttp1Handler)
  const sockets = new WebSocketServer({
    noServer: true,
    maxPayload: 256 * 1024 * 1024,
  })

  server.on("upgrade", (request, connection, head) => {
    const path = new URL(request.url ?? "/", "http://localhost").pathname
    if (path !== "/responses" && path !== "/v1/responses") {
      connection.end("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n")
      return
    }
    const headers: Record<string, string> = {}
    for (const [key, value] of Object.entries(request.headers)) {
      if (value !== undefined)
        headers[key] = Array.isArray(value) ? value.join(", ") : value
    }
    headers["x-session-id"] ??= crypto.randomUUID()
    const connectionId = crypto.randomUUID()
    headers["x-gateway-connection-id"] = connectionId

    sockets.handleUpgrade(request, connection, head, (ws) => {
      const socket: ResponsesWebSocket = {
        data: { connectionId, headers },
        send(data) {
          if (ws.readyState !== WebSocket.OPEN) return 0
          ws.send(data)
          return 1
        },
        ping(data) {
          if (ws.readyState !== WebSocket.OPEN) return 0
          ws.ping(data)
          return 1
        },
      }
      ws.on("error", (error) =>
        consola.warn("Responses WebSocket error:", error),
      )
      ws.on("close", () => closeResponsesWebSocket(socket))
      ws.on("message", (data, isBinary) => {
        const bytes =
          Array.isArray(data) ? Buffer.concat(data)
          : data instanceof ArrayBuffer ? Buffer.from(data)
          : data
        const message = isBinary ? bytes : bytes.toString("utf8")
        void handleResponsesWebSocketMessage(app, socket, message).catch(
          (error: unknown) => {
            consola.error("Responses WebSocket request failed:", error)
            ws.close(1011, "Responses request failed")
          },
        )
      })
    })
  })
  server.listen(port, hostname)
  return {
    server,
    close() {
      for (const socket of sockets.clients) socket.terminate()
      sockets.close()
      server.close()
    },
  }
}
