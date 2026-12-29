PRAGMA foreign_keys = ON;
PRAGMA locking_mode = EXCLUSIVE;
BEGIN EXCLUSIVE;

CREATE TABLE IF NOT EXISTS master_clock (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    observed_at INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS projects (
    project_id TEXT PRIMARY KEY,
    graph_version INTEGER NOT NULL DEFAULT 0
) STRICT;

CREATE TABLE IF NOT EXISTS tasks (
    creation_order INTEGER PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects,
    task_id TEXT NOT NULL,
    payload BLOB NOT NULL,
    scope BLOB NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING','RUNNING','DONE','FAILED','REPLACED','DELETED')),
    node_version INTEGER NOT NULL DEFAULT 1,
    UNIQUE (project_id, task_id)
) STRICT;

CREATE TABLE IF NOT EXISTS dependencies (
    project_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    depends_on TEXT NOT NULL,
    PRIMARY KEY (project_id, task_id, depends_on),
    FOREIGN KEY (project_id, task_id) REFERENCES tasks(project_id, task_id),
    FOREIGN KEY (project_id, depends_on) REFERENCES tasks(project_id, task_id)
) STRICT;

CREATE TABLE IF NOT EXISTS artifacts (
    project_id TEXT NOT NULL REFERENCES projects,
    artifact_id TEXT NOT NULL,
    revision TEXT,
    uri TEXT,
    PRIMARY KEY (project_id, artifact_id)
) STRICT;

CREATE TABLE IF NOT EXISTS receipts (
    project_id TEXT NOT NULL,
    caller_id TEXT NOT NULL,
    method TEXT NOT NULL,
    request_id TEXT NOT NULL,
    fingerprint BLOB NOT NULL,
    result BLOB NOT NULL,
    PRIMARY KEY (project_id, caller_id, method, request_id)
) STRICT;

CREATE TABLE IF NOT EXISTS attempts (
    project_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    lease_id TEXT NOT NULL,
    holder TEXT NOT NULL,
    node_version INTEGER NOT NULL,
    attempt_no INTEGER NOT NULL,
    attempt_limit INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    ended_at INTEGER,
    outcome TEXT,
    reason TEXT,
    help_request TEXT,
    PRIMARY KEY (project_id, lease_id),
    UNIQUE (project_id, task_id, node_version),
    FOREIGN KEY (project_id, task_id) REFERENCES tasks(project_id, task_id)
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS active_holder ON attempts(project_id, holder) WHERE ended_at IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS active_task ON attempts(project_id, task_id) WHERE ended_at IS NULL;
CREATE INDEX IF NOT EXISTS expiring ON attempts(project_id, expires_at) WHERE ended_at IS NULL;

COMMIT;
