import { afterEach, describe, expect, test } from "bun:test"
import { createConsola } from "consola"

import fs from "node:fs"
import os from "node:os"
import path from "node:path"

import { createWarningFileReporter } from "~/lib/file-logging"

const temporaryDirectories: Array<string> = []

afterEach(() => {
  for (const directory of temporaryDirectories.splice(0)) {
    fs.rmSync(directory, { force: true, recursive: true })
  }
})

describe("warning file reporter", () => {
  test("persists warnings and errors but ignores informational logs", () => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), "copilot-api-log-"))
    temporaryDirectories.push(directory)
    const logPath = path.join(directory, "gateway.log")
    const reporter = createWarningFileReporter(logPath)
    const logger = createConsola({ reporters: [reporter] })

    logger.info("ignored")
    logger.warn("connection warning")
    logger.error("request failed", new Error("upstream closed"))

    const contents = fs.readFileSync(logPath, "utf8")
    expect(contents).not.toContain("ignored")
    expect(contents).toContain("WARN connection warning")
    expect(contents).toContain("ERROR request failed")
    expect(contents).toContain("upstream closed")
  })

  test("rotates the warning log at the configured size", () => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), "copilot-api-log-"))
    temporaryDirectories.push(directory)
    const logPath = path.join(directory, "gateway.log")
    fs.writeFileSync(logPath, "old warning")
    const reporter = createWarningFileReporter(logPath, 5)
    const logger = createConsola({ reporters: [reporter] })

    logger.warn("new warning")

    expect(fs.readFileSync(`${logPath}.1`, "utf8")).toBe("old warning")
    expect(fs.readFileSync(logPath, "utf8")).toContain("new warning")
  })
})
