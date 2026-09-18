import fs from "node:fs/promises"
import path from "node:path"

import type { CodexCredentials } from "~/lib/oauth/codex"

import { PATHS } from "./paths"

function isNodeError(error: unknown): error is NodeJS.ErrnoException {
  return error instanceof Error && "code" in error
}

async function readOptionalFile(filePath: string): Promise<string | null> {
  try {
    return await fs.readFile(filePath, "utf8")
  } catch (error) {
    if (isNodeError(error) && error.code === "ENOENT") {
      return null
    }
    throw error
  }
}

async function writeProtectedFile(
  filePath: string,
  content: string,
): Promise<void> {
  await fs.mkdir(path.dirname(filePath), { recursive: true })
  await fs.writeFile(filePath, content, "utf8")
  try {
    await fs.chmod(filePath, 0o600)
  } catch {
    return
  }
}

function normalizeCodexCredentials(
  credentials: unknown,
): CodexCredentials | null {
  if (!credentials || typeof credentials !== "object") {
    return null
  }

  const candidate = credentials as Partial<CodexCredentials>
  if (
    typeof candidate.accessToken !== "string"
    || typeof candidate.refreshToken !== "string"
    || typeof candidate.expiresAt !== "number"
    || typeof candidate.accountId !== "string"
  ) {
    return null
  }

  return {
    accessToken: candidate.accessToken,
    refreshToken: candidate.refreshToken,
    expiresAt: candidate.expiresAt,
    accountId: candidate.accountId,
  }
}

function getJwtExpiration(accessToken: string): number | null {
  const encodedPayload = accessToken.split(".")[1]
  if (!encodedPayload) {
    return null
  }

  try {
    const payload = JSON.parse(
      Buffer.from(encodedPayload, "base64url").toString("utf8"),
    ) as { exp?: unknown }
    return typeof payload.exp === "number" ? payload.exp * 1000 : null
  } catch {
    return null
  }
}

function normalizeCodexCliCredentials(
  credentials: unknown,
): CodexCredentials | null {
  if (!credentials || typeof credentials !== "object") {
    return null
  }

  const tokens = (credentials as { tokens?: unknown }).tokens
  if (!tokens || typeof tokens !== "object") {
    return null
  }

  const candidate = tokens as {
    access_token?: unknown
    account_id?: unknown
    refresh_token?: unknown
  }
  if (
    typeof candidate.access_token !== "string"
    || typeof candidate.refresh_token !== "string"
    || typeof candidate.account_id !== "string"
  ) {
    return null
  }

  const expiresAt = getJwtExpiration(candidate.access_token)
  if (!expiresAt) {
    return null
  }

  return {
    accessToken: candidate.access_token,
    refreshToken: candidate.refresh_token,
    expiresAt,
    accountId: candidate.account_id,
  }
}

export async function readGitHubToken(): Promise<string | null> {
  const token = await readOptionalFile(PATHS.GITHUB_TOKEN_PATH)
  const normalizedToken = token?.trim()
  return normalizedToken || null
}

export async function writeGitHubToken(token: string): Promise<void> {
  await writeProtectedFile(PATHS.GITHUB_TOKEN_PATH, token.trim())
}

export async function readCodexCredentials(): Promise<CodexCredentials | null> {
  const raw = await readOptionalFile(PATHS.CODEX_CREDENTIAL_PATH)
  if (!raw?.trim()) {
    return await readCodexCliCredentials()
  }

  let parsed: unknown
  try {
    parsed = JSON.parse(raw) as unknown
  } catch (error) {
    throw new Error(
      `Codex credentials file is not valid JSON: ${PATHS.CODEX_CREDENTIAL_PATH}`,
      {
        cause: error,
      },
    )
  }

  const credentials = normalizeCodexCredentials(parsed)
  if (!credentials) {
    throw new Error(
      `Codex credentials file is missing required fields: ${PATHS.CODEX_CREDENTIAL_PATH}`,
    )
  }

  return credentials
}

async function readCodexCliCredentials(): Promise<CodexCredentials | null> {
  const raw = await readOptionalFile(PATHS.CODEX_CLI_CREDENTIAL_PATH)
  if (!raw?.trim()) {
    return null
  }

  let parsed: unknown
  try {
    parsed = JSON.parse(raw) as unknown
  } catch (error) {
    throw new Error(
      `Codex CLI credentials file is not valid JSON: ${PATHS.CODEX_CLI_CREDENTIAL_PATH}`,
      { cause: error },
    )
  }

  const credentials = normalizeCodexCliCredentials(parsed)
  if (!credentials) {
    throw new Error(
      `Codex CLI credentials file is missing required fields: ${PATHS.CODEX_CLI_CREDENTIAL_PATH}`,
    )
  }

  return credentials
}

export async function writeCodexCredentials(
  credentials: CodexCredentials,
): Promise<void> {
  await writeProtectedFile(
    PATHS.CODEX_CREDENTIAL_PATH,
    `${JSON.stringify(credentials, null, 2)}\n`,
  )
}

export async function clearCodexCredentials(): Promise<void> {
  await writeProtectedFile(PATHS.CODEX_CREDENTIAL_PATH, "")
}

export async function hasCodexCredentials(): Promise<boolean> {
  return (await readCodexCredentials()) !== null
}
