export type QueryLanguage = "vartaql" | "sql";

export interface StatusResponse {
  status: string;
  version: string;
}

export interface LoginResponse {
  token: string;
  username: string;
}

export type QueryResponse =
  | { kind: "rows"; rows: Record<string, unknown>[]; total_rows: number }
  | { kind: "mutated"; affected: number }
  | { kind: "explain"; plan: string };

export interface CdcEvent {
  seq: number;
  collection: string;
  id: string;
  op: "put" | "delete";
  doc?: Record<string, unknown>;
}

export interface CdcResponse {
  events: CdcEvent[];
  latest_seq: number;
}

export interface VartaClientOptions {
  caCertPem?: string;
  database?: string;
  timeoutMs?: number;
  fetchImpl?: typeof fetch;
}

export class VartaError extends Error {
  constructor(
    public readonly code: string,
    message: string,
    public readonly requestId: string = "",
    public readonly status: number = 0,
    public readonly sqlstate: string = ""
  ) {
    super(`VartaError(${code}): ${message}`);
  }
}

interface HttpResult {
  status: number;
  ok: boolean;
  contentType: string;
  text: string;
}

export class VartaClient {
  private readonly baseUrl: string;
  private readonly caCertPem?: string;
  private readonly timeoutMs: number;
  private readonly fetchImpl?: typeof fetch;
  private token: string | null = null;
  private database: string | null;

  constructor(baseUrl: string, options: VartaClientOptions = {}) {
    this.baseUrl = baseUrl.replace(/\/+$/, "");
    this.caCertPem = options.caCertPem;
    this.database = options.database ?? null;
    this.timeoutMs = options.timeoutMs ?? 30_000;
    this.fetchImpl = options.fetchImpl;
  }

  setDatabase(database: string | null): void {
    this.database = database;
  }

  getDatabase(): string | null {
    return this.database;
  }

  private async transportRequest(
    method: string,
    urlStr: string,
    headers: Record<string, string>,
    bodyText: string | undefined,
    signal?: AbortSignal
  ): Promise<HttpResult> {
    const isNode = Boolean(
      (
        globalThis as unknown as {
          process?: { versions?: { node?: string } };
        }
      ).process?.versions?.node
    );
    if (this.caCertPem && isNode) {
      return this.nodeHttpsRequest(method, urlStr, headers, bodyText, signal);
    }

    const doFetch = this.fetchImpl ?? fetch;
    const timeoutController = new AbortController();
    const timer = setTimeout(() => timeoutController.abort(), this.timeoutMs);
    const onAbort = () => timeoutController.abort();
    if (signal) {
      if (signal.aborted) {
        timeoutController.abort();
      } else {
        signal.addEventListener("abort", onAbort, { once: true });
      }
    }

    try {
      const resp = await doFetch(urlStr, {
        method,
        headers,
        body: bodyText,
        signal: timeoutController.signal,
      });
      const text = resp.status === 204 ? "" : await resp.text();
      return {
        status: resp.status,
        ok: resp.ok,
        contentType: resp.headers.get("content-type") ?? "",
        text,
      };
    } catch (err) {
      if (err instanceof Error && err.name === "AbortError") {
        throw new VartaError(
          "DEADLINE_EXCEEDED",
          "request cancelled or timed out"
        );
      }
      throw err;
    } finally {
      clearTimeout(timer);
      if (signal) {
        signal.removeEventListener("abort", onAbort);
      }
    }
  }

  private async nodeHttpsRequest(
    method: string,
    urlStr: string,
    headers: Record<string, string>,
    bodyText: string | undefined,
    signal?: AbortSignal
  ): Promise<HttpResult> {
    type ReqLike = {
      on(ev: string, cb: (arg?: unknown) => void): void;
      write(data: string): void;
      end(): void;
      destroy(err?: Error): void;
    };
    type RespLike = {
      statusCode?: number;
      headers: Record<string, string | string[] | undefined>;
      on(ev: string, cb: (chunk?: unknown) => void): void;
    };
    type HttpsLike = {
      request?: (
        url: URL,
        opts: Record<string, unknown>,
        cb: (res: RespLike) => void
      ) => ReqLike;
      default?: HttpsLike;
    };
    const proc = (
      globalThis as unknown as {
        process?: { getBuiltinModule?: (id: string) => unknown };
      }
    ).process;
    const rawMod = (proc?.getBuiltinModule?.("node:https") ??
      (await (
        Function("return import('node:https')") as () => Promise<unknown>
      )())) as HttpsLike;
    const https = (
      typeof rawMod.request === "function" ? rawMod : rawMod.default
    ) as Required<Pick<HttpsLike, "request">>;

    const parsed = new URL(urlStr);
    if (parsed.protocol !== "https:") {
      throw new VartaError(
        "INVALID_QUERY",
        "caCertPem requires an https:// server URL"
      );
    }

    return new Promise<HttpResult>((resolve, reject) => {
      if (signal?.aborted) {
        reject(
          new VartaError("DEADLINE_EXCEEDED", "request cancelled or timed out")
        );
        return;
      }
      const reqHeaders: Record<string, string> = { ...headers };
      if (bodyText !== undefined) {
        reqHeaders["Content-Length"] = String(
          new TextEncoder().encode(bodyText).length
        );
      }

      const req = https.request(
        parsed,
        {
          method,
          headers: reqHeaders,
          ca: this.caCertPem,
          minVersion: "TLSv1.3",
          rejectUnauthorized: true,
          timeout: this.timeoutMs,
        },
        (res: RespLike) => {
          const chunks: string[] = [];
          res.on("data", (chunk: unknown) => {
            chunks.push(String(chunk));
          });
          res.on("end", () => {
            const status = res.statusCode ?? 0;
            const ctypeRaw = res.headers["content-type"];
            const contentType = Array.isArray(ctypeRaw)
              ? ctypeRaw.join(", ")
              : (ctypeRaw ?? "");
            resolve({
              status,
              ok: status >= 200 && status < 300,
              contentType,
              text: chunks.join(""),
            });
          });
        }
      );

      const onAbort = () => {
        req.destroy(new Error("AbortError"));
        reject(
          new VartaError("DEADLINE_EXCEEDED", "request cancelled or timed out")
        );
      };
      if (signal) {
        signal.addEventListener("abort", onAbort, { once: true });
      }
      req.on("timeout", () => {
        req.destroy(new Error("Timeout"));
        reject(new VartaError("DEADLINE_EXCEEDED", "request timed out"));
      });
      req.on("error", (err: unknown) => {
        if (signal) {
          signal.removeEventListener("abort", onAbort);
        }
        reject(err instanceof Error ? err : new Error(String(err)));
      });
      if (bodyText !== undefined) {
        req.write(bodyText);
      }
      req.end();
    });
  }

  private async request<T>(
    method: string,
    path: string,
    body?: unknown,
    auth: boolean = true,
    signal?: AbortSignal
  ): Promise<T> {
    const headers: Record<string, string> = { Accept: "application/json" };
    let bodyText: string | undefined;
    if (body !== undefined) {
      headers["Content-Type"] = "application/json";
      bodyText = JSON.stringify(body);
    }
    if (this.database) {
      headers["X-VartaDB-Database"] = this.database;
    }
    if (auth) {
      if (!this.token) {
        throw new VartaError("UNAUTHENTICATED", "client is not logged in");
      }
      headers["Authorization"] = `Bearer ${this.token}`;
    }

    const resp = await this.transportRequest(
      method,
      `${this.baseUrl}${path}`,
      headers,
      bodyText,
      signal
    );

    if (!resp.ok) {
      try {
        const parsed = JSON.parse(resp.text) as {
          code?: string;
          message?: string;
          request_id?: string;
          sqlstate?: string;
        };
        throw new VartaError(
          parsed.code ?? "INTERNAL",
          parsed.message ?? resp.text,
          parsed.request_id ?? "",
          resp.status,
          parsed.sqlstate ?? ""
        );
      } catch (e) {
        if (e instanceof VartaError) throw e;
        throw new VartaError("INTERNAL", resp.text, "", resp.status);
      }
    }

    if (resp.status === 204 || !resp.text) {
      return undefined as T;
    }
    if (resp.contentType.includes("application/json")) {
      return JSON.parse(resp.text) as T;
    }
    return resp.text as unknown as T;
  }

  health(): Promise<StatusResponse> {
    return this.request<StatusResponse>("GET", "/v1/health", undefined, false);
  }

  ready(): Promise<StatusResponse> {
    return this.request<StatusResponse>("GET", "/v1/ready", undefined, false);
  }

  metrics(): Promise<string> {
    return this.request<string>("GET", "/v1/metrics", undefined, false);
  }

  capabilities(): Promise<Record<string, unknown>> {
    return this.request<Record<string, unknown>>(
      "GET",
      "/v1/capabilities",
      undefined,
      false
    );
  }

  async login(username: string, password: string): Promise<LoginResponse> {
    const out = await this.request<LoginResponse>(
      "POST",
      "/v1/auth/login",
      { username, password },
      false
    );
    this.token = out.token;
    return out;
  }

  async logout(): Promise<void> {
    await this.request<void>("POST", "/v1/auth/logout");
    this.token = null;
  }

  query(
    vql: string,
    params: Record<string, unknown> = {},
    language: QueryLanguage = "vartaql",
    signal?: AbortSignal,
    languageVersion?: string
  ): Promise<QueryResponse> {
    const body: Record<string, unknown> = { vql, params, language };
    if (languageVersion !== undefined) {
      body.language_version = languageVersion;
    }
    return this.request<QueryResponse>(
      "POST",
      "/v1/query",
      body,
      true,
      signal
    );
  }

  async supportsSerializableIsolation(): Promise<boolean> {
    const caps = await this.capabilities();
    return Boolean(caps.serializable_isolation);
  }

  async beginTransaction(isolationLevel?: "snapshot_isolation" | "serializable"): Promise<string> {
    const body = isolationLevel ? { isolation_level: isolationLevel } : undefined;
    const out = await this.request<{ transaction_id: string }>(
      "POST",
      "/v1/transactions",
      body
    );
    return out.transaction_id;
  }

  static isSerializationFailure(err: unknown): boolean {
    return err instanceof VartaError && (err.sqlstate === "40001" || err.code === "CONFLICT");
  }

  async runSerializable<T>(
    fn: (txnId: string) => Promise<T>,
    maxAttempts: number = 4
  ): Promise<T> {
    let lastErr: unknown;
    const attempts = Math.max(1, maxAttempts);
    for (let i = 0; i < attempts; i++) {
      const txnId = await this.beginTransaction("serializable");
      try {
        const res = await fn(txnId);
        await this.commitTransaction(txnId);
        return res;
      } catch (err) {
        try {
          await this.rollbackTransaction(txnId);
        } catch {
          // ignore rollback errors after conflict/failure
        }
        lastErr = err;
        if (!VartaClient.isSerializationFailure(err)) {
          throw err;
        }
      }
    }
    throw lastErr;
  }

  txnQuery(
    txnId: string,
    vql: string,
    params: Record<string, unknown> = {},
    language: QueryLanguage = "vartaql",
    signal?: AbortSignal,
    languageVersion?: string
  ): Promise<QueryResponse> {
    const body: Record<string, unknown> = { vql, params, language };
    if (languageVersion !== undefined) {
      body.language_version = languageVersion;
    }
    return this.request<QueryResponse>(
      "POST",
      `/v1/transactions/${txnId}/query`,
      body,
      true,
      signal
    );
  }

  async commitTransaction(
    txnId: string,
    requestId?: string
  ): Promise<number> {
    const out = await this.request<{ commit_seq: number }>(
      "POST",
      `/v1/transactions/${txnId}/commit`,
      requestId ? { request_id: requestId } : {}
    );
    return out.commit_seq;
  }

  rollbackTransaction(txnId: string): Promise<void> {
    return this.request<void>("POST", `/v1/transactions/${txnId}/rollback`);
  }

  async lookupRequestId(requestId: string): Promise<number | null> {
    const out = await this.request<{ commit_seq: number | null }>(
      "GET",
      `/v1/idempotency/${encodeURIComponent(requestId)}`
    );
    return out.commit_seq;
  }

  cdcSince(afterSeq: number = 0, limit: number = 100): Promise<CdcResponse> {
    return this.request<CdcResponse>(
      "GET",
      `/v1/cdc?after_seq=${afterSeq}&limit=${limit}`
    );
  }
}
