import type { ConsolaReporter, LogObject } from "consola"

import fs from "node:fs"
import path from "node:path"
import { formatWithOptions } from "node:util"

import { PATHS } from "./paths"

const DEFAULT_MAX_LOG_BYTES = 10 * 1024 * 1024

export function createWarningFileReporter(
  logPath = PATHS.WARNING_LOG_PATH,
  maxBytes = DEFAULT_MAX_LOG_BYTES,
): ConsolaReporter {
  return {
    log(logObject) {
      if (logObject.level > 1) {
        return
      }

      fs.mkdirSync(path.dirname(logPath), { recursive: true })
      rotateLogIfNeeded(logPath, maxBytes)
      fs.appendFileSync(logPath, formatLogLine(logObject), {
        encoding: "utf8",
        mode: 0o600,
      })
    },
  }
}

function rotateLogIfNeeded(logPath: string, maxBytes: number): void {
  try {
    if (fs.statSync(logPath).size < maxBytes) {
      return
    }
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") {
      return
    }
    throw error
  }

  const rotatedPath = `${logPath}.1`
  fs.rmSync(rotatedPath, { force: true })
  fs.renameSync(logPath, rotatedPath)
}

function formatLogLine(logObject: LogObject): string {
  const additional =
    Array.isArray(logObject.additional) ? logObject.additional
    : logObject.additional ? [logObject.additional]
    : []
  const argumentsList = Array.from<unknown>(logObject.args)
  const values: Array<unknown> = [
    ...(logObject.message ? [logObject.message] : []),
    ...additional,
    ...argumentsList,
  ]
  const message =
    values.length > 0 ?
      formatWithOptions(
        { colors: false, compact: true, depth: 6, maxArrayLength: 100 },
        ...values,
      )
    : ""

  return `${logObject.date.toISOString()} ${logObject.type.toUpperCase()} ${message}\n`
}
