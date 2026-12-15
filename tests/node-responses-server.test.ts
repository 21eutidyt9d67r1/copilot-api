import { expect, test } from "bun:test"
import { once } from "node:events"
import { Hono } from "hono"
import { WebSocket } from "ws"

import { startNodeResponsesServer } from "~/node-responses-server"
import { closeResponsesPayloadWorkers } from "~/responses-websocket-server"

test("Node WebSocket adapter forwards responses and large requests", async () => {
  const app = new Hono()
  const received: Array<{ size: number; authorization: string | undefined }> =
    []
  app.post("/v1/responses", async (c) => {
    const body = await c.req.text()
    received.push({
      size: body.length,
      authorization: c.req.header("authorization"),
    })
    return c.body('data: {"type":"response.completed"}\n\n', 200, {
      "content-type": "text/event-stream",
    })
  })
  const listener = startNodeResponsesServer(app, "127.0.0.1", 0)
  await once(listener.server, "listening")
  const address = listener.server.address()
  if (!address || typeof address === "string") throw new Error("No TCP address")
  const ws = new WebSocket(`ws://127.0.0.1:${address.port}/responses`, {
    headers: { authorization: "Bearer test-key" },
  })
  try {
    await once(ws, "open")
    for (const size of [10, 1024 * 1024 + 128]) {
      const response = new Promise<string>((resolve) => {
        ws.once("message", (data) => {
          const bytes =
            Array.isArray(data) ? Buffer.concat(data)
            : data instanceof ArrayBuffer ? Buffer.from(data)
            : data
          resolve(bytes.toString("utf8"))
        })
      })
      ws.send(
        JSON.stringify({
          type: "response.create",
          model: "test",
          input: "x".repeat(size),
        }),
      )
      const event = JSON.parse(await response) as { type: string }
      expect(event.type).toBe("response.completed")
    }
    expect(received).toHaveLength(2)
    expect(received[1].size).toBeGreaterThan(1024 * 1024)
    expect(received[0].authorization).toBe("Bearer test-key")
  } finally {
    ws.terminate()
    listener.close()
    closeResponsesPayloadWorkers()
  }
}, 30_000)
