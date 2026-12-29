PRAGMA foreign_keys = ON;
PRAGMA locking_mode = EXCLUSIVE;
BEGIN EXCLUSIVE;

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

COMMIT;
