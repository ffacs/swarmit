// One client belongs to a single sign-in on a single project. Only this
// module handles bearer tokens. Receipt retries reuse the exact request body.
export class ApiError extends Error {
  constructor(code, status = 0, related = []) {
    super(code);
    this.name = "ApiError";
    this.code = code;
    this.status = status;
    this.relatedTaskIds = related;
  }

  get denied() {
    return this.status === 401 || this.status === 403;
  }

  get retryable() {
    return this.code === "NETWORK_ERROR" || this.code === "INVALID_RESPONSE" ||
      this.status === 408 || this.status === 429 || this.status >= 500;
  }
}

function isRecord(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

// A successful status code without a usable receipt leaves a write's
// outcome uncertain. The caller must still be able to replay that write.
function validResult(method, result) {
  if (!isRecord(result)) return false;
  const id = value => typeof value === "string" && value.length > 0;
  switch (method) {
    case "GetProjectStatus":
      return Array.isArray(result.tasks) && Array.isArray(result.pending_decisions)
        && (result.cursor === undefined && result.delta === undefined ||
          id(result.cursor) && typeof result.delta === "boolean");
    case "GetProjectMetrics":
      return id(result.project_id) && id(result.observed_at) &&
        ["attempts", "finished_attempts", "failed_attempts", "expired_attempts", "retry_attempts",
          "queue_samples", "execution_samples"].every(key => /^\d+$/.test(result[key])) &&
        [result.mean_queue_ms, result.mean_execution_ms].every(n => n === null || Number.isFinite(n) && n >= 0) &&
        [result.failure_rate, result.retry_rate].every(n => n === null || Number.isFinite(n) && n >= 0 && n <= 1);
    case "GetProjectActivity":
      return [result.waiting_connections, result.active_leases].every(n => id(n) && /^\d+$/.test(n)) &&
        (result.slaves === undefined || Array.isArray(result.slaves) && result.slaves.every(s =>
          id(s?.holder) && /^\d+$/.test(s.waiting_connections) && (s.task_id === null || id(s.task_id)) &&
          [s.started_at, s.last_heartbeat_at, s.expires_at].every(t => t === null || id(t))));
    case "GetProjectTimeline":
      return id(result.project_id) && id(result.observed_at) && typeof result.truncated === "boolean" &&
        Array.isArray(result.entries) && result.entries.every(e =>
          isRecord(e) && id(e.task_id) && id(e.holder) &&
          Number.isInteger(e.attempt_no) && Number.isInteger(e.attempt_limit) &&
          id(e.expires_at) &&
          (e.name === undefined || typeof e.name === "string") &&
          [e.queued_at, e.started_at, e.ended_at].every(t => t === null || id(t)));
    case "GetTask":
      return id(result.task_id) && id(result.node_version) && id(result.status) &&
        Array.isArray(result.depends_on) && typeof result.payload_json === "string" &&
        Array.isArray(result.scope) && result.scope.every(g =>
          isRecord(g) && id(g.id) && (g.access === "read" || g.access === "write") &&
          (g.paths === undefined || Array.isArray(g.paths) && g.paths.every(p => typeof p === "string")));
    case "GetProjectHistory":
      return id(result.graph_version) && Number.isInteger(result.page) && result.page >= 0 &&
        Number.isInteger(result.page_size) && result.page_size > 0 && /^\d+$/.test(result.total) &&
        Array.isArray(result.tasks) && result.tasks.length <= result.page_size &&
        result.tasks.every(t => id(t?.task_id) && ["DELETED", "REPLACED"].includes(t.status));
    case "GetTaskHistory":
      return id(result.task_id) && id(result.node_version) && id(result.observed_at) &&
        Array.isArray(result.attempts) && result.attempts.every(a =>
          isRecord(a) && id(a.holder) && Number.isInteger(a.attempt_no) &&
          Number.isInteger(a.attempt_limit) && id(a.expires_at) &&
          (a.started_at === null || id(a.started_at)) && (a.ended_at === null || id(a.ended_at)));
    case "GetTaskResult":
      return id(result.task_id) && id(result.delivery_id) && id(result.outputs_json) &&
        Array.isArray(result.artifacts) && result.artifacts.every(a =>
          id(a?.id) && id(a.result_revision) && Array.isArray(a.paths));
    case "ListTaskAttachments":
      return id(result.task_id) && typeof result.has_more === "boolean" &&
        Array.isArray(result.attachments) && (!result.has_more || result.attachments.length > 0) &&
        result.attachments.every(a => id(a?.attachment_id) && id(a.name) &&
          /^\d+$/.test(a.size_bytes) && /^[a-f0-9]{64}$/.test(a.sha256));
    case "ListFailedTasks":
      return Array.isArray(result.tasks);
    case "AddTask":
      return id(result.task_id) && result.status === "PENDING";
    case "DeleteTask":
      return id(result.task_id) && result.status === "DELETED";
    default:
      return false;
  }
}

function failure(status, body) {
  // Never use the server's raw response text as an error message.
  if (status === 401) return new ApiError("UNAUTHENTICATED", status);
  if (status === 403) return new ApiError("PERMISSION_DENIED", status);
  const code = body?.code;
  const ids = body?.related_task_ids;
  return new ApiError(
    typeof code === "string" && /^[A-Z_]{1,64}$/.test(code) ? code : "HTTP_ERROR",
    status,
    Array.isArray(ids) && ids.every(id => typeof id === "string") ? ids : [],
  );
}

export class ProjectApi {
  #token;
  #project;
  #caller;
  #transport;
  #timeoutMs;
  #pending = new Set();

  constructor(project, token, { transport = globalThis.fetch, timeoutMs = 20_000 } = {}) {
    if (!project.trim()) throw new ApiError("PROJECT_REQUIRED");
    if (!/^[A-Za-z0-9._~+/-]+=*$/.test(token.trim())) throw new ApiError("INVALID_TOKEN");
    this.#project = project;
    this.#token = token.trim();
    this.#transport = transport.bind(globalThis);
    this.#timeoutMs = timeoutMs;
  }

  get closed() {
    return !this.#token;
  }

  close() {
    this.#token = "";
    this.#caller = undefined;
    for (const request of this.#pending) request.abort();
    this.#pending.clear();
  }

  // Calling prepare twice creates two independent operations. Keep the
  // returned handle while a write's outcome is uncertain, even if polling
  // has since observed another change.
  prepare(operation) {
    if (this.closed) throw new ApiError("SESSION_CLOSED");
    const { method } = operation;
    if (!this.#caller && method !== "GetProjectStatus") throw new ApiError("STATUS_REQUIRED");
    const bytes = crypto.getRandomValues(new Uint8Array(16));
    const id = Array.from(bytes, n => n.toString(16).padStart(2, "0")).join("");
    const body = JSON.stringify({
      project_id: this.#project,
      request_id: id,
      expected_caller_id: this.#caller,
      operation,
    });
    return Object.freeze({ id, send: () => this.#send(body, method) });
  }

  async #send(body, method) {
    if (this.closed) throw new ApiError("SESSION_CLOSED");
    const statusRead = method === "GetProjectStatus";
    const request = new AbortController();
    const timer = setTimeout(() => request.abort(), this.#timeoutMs);
    this.#pending.add(request);
    try {
      const response = await this.#transport("/api", {
        method: "POST",
        mode: "same-origin",
        credentials: "omit",
        redirect: "error",
        cache: "no-store",
        // A same-origin POST must preserve Origin for the Master's check.
        // Send only the origin, never the page path or query string.
        referrerPolicy: "strict-origin",
        headers: {
          Authorization: "Bearer " + this.#token,
          "Content-Type": "application/json",
        },
        body,
        signal: request.signal,
      });
      if (this.closed) throw new ApiError("SESSION_CLOSED");
      if (response.status === 401 || response.status === 403) {
        // An admin may have lost the privilege to perform one action
        // while still being allowed to see the public project state.
        if (response.status === 401 || statusRead) this.close();
        else request.abort();
        throw failure(response.status);
      }
      if (method === "DownloadTaskAttachment" && response.ok) {
        if (response.headers.get("Content-Type") !== "application/octet-stream") {
          throw new ApiError("INVALID_RESPONSE");
        }
        // The normal JSON deadline applies to acquiring the stream. Large
        // downloads remain cancellable by closing the session.
        clearTimeout(timer);
        const blob = await response.blob();
        if (this.closed) throw new ApiError("SESSION_CLOSED");
        return blob;
      }
      const data = await response.json().catch(() => null);
      if (this.closed) throw new ApiError("SESSION_CLOSED");
      if (request.signal.aborted) throw new ApiError("TIMEOUT", 408);
      // Headers alone don't recover a recorded refusal. If its transfer
      // was interrupted, replay the same request to get the full details.
      if (!isRecord(data) || (!response.ok && typeof data.code !== "string")) {
        throw new ApiError("INVALID_RESPONSE", response.status);
      }
      if (!response.ok) throw failure(response.status, data);
      if (!validResult(method, data?.result) || !["member", "admin"].includes(data.role)) {
        throw new ApiError("INVALID_RESPONSE");
      }
      if (statusRead) {
        if (data.result.project_id !== this.#project ||
            typeof data.caller_id !== "string" || !data.caller_id) {
          throw new ApiError("INVALID_RESPONSE");
        }
        if (this.#caller && data.caller_id !== this.#caller) {
          this.close();
          throw failure(401);
        }
        this.#caller = data.caller_id;
      }
      return data;
    } catch (error) {
      if (error instanceof ApiError) throw error;
      if (this.closed) throw new ApiError("SESSION_CLOSED");
      if (request.signal.aborted) throw new ApiError("TIMEOUT", 408);
      throw new ApiError("NETWORK_ERROR");
    } finally {
      clearTimeout(timer);
      this.#pending.delete(request);
    }
  }
}
