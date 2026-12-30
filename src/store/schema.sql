PRAGMA foreign_keys = ON;
PRAGMA locking_mode = EXCLUSIVE;
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA temp_store = MEMORY;
PRAGMA cache_size = -65536;
BEGIN EXCLUSIVE;

CREATE TABLE IF NOT EXISTS master_clock (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    observed_at INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS projects (
    project_id TEXT PRIMARY KEY,
    graph_version INTEGER NOT NULL DEFAULT 0
) STRICT;

CREATE TABLE IF NOT EXISTS maintenance_runs (
    project_id TEXT NOT NULL REFERENCES projects,
    invocation_id TEXT NOT NULL,
    started_at INTEGER NOT NULL,
    result BLOB,
    PRIMARY KEY (project_id,invocation_id)
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS active_review ON maintenance_runs(project_id) WHERE result IS NULL;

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

CREATE INDEX IF NOT EXISTS unfinished_tasks ON tasks(project_id)
    WHERE status NOT IN ('DONE','DELETED','REPLACED');
CREATE INDEX IF NOT EXISTS current_tasks ON tasks(project_id,creation_order)
    WHERE status NOT IN ('DELETED','REPLACED');
CREATE INDEX IF NOT EXISTS historical_tasks ON tasks(project_id,creation_order)
    WHERE status IN ('DELETED','REPLACED');
CREATE INDEX IF NOT EXISTS failed_tasks ON tasks(project_id,creation_order)
    WHERE status='FAILED';

CREATE TABLE IF NOT EXISTS task_names (
    project_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    name TEXT NOT NULL,
    PRIMARY KEY (project_id, task_id),
    FOREIGN KEY (project_id, task_id) REFERENCES tasks(project_id, task_id)
) STRICT;

-- Administrator retry overrides for reopened FAILED tasks.
CREATE TABLE IF NOT EXISTS task_retry_overrides (
    project_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    retry_node_version INTEGER NOT NULL,
    attempt_limit INTEGER NOT NULL CHECK (attempt_limit > 0),
    hint TEXT,
    PRIMARY KEY (project_id, task_id),
    FOREIGN KEY (project_id, task_id) REFERENCES tasks(project_id, task_id)
) STRICT;

-- Optional per-task execution settings such as per-task timeout.
CREATE TABLE IF NOT EXISTS task_options (
    project_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    timeout_ms INTEGER CHECK (timeout_ms IS NULL OR timeout_ms > 0),
    PRIMARY KEY (project_id, task_id),
    FOREIGN KEY (project_id, task_id) REFERENCES tasks(project_id, task_id)
) STRICT;

-- Optional scheduling metadata: higher priority runs first; tags filter eligible Slaves.
CREATE TABLE IF NOT EXISTS task_scheduling (
    project_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    tags BLOB NOT NULL DEFAULT X'5b5d',
    PRIMARY KEY (project_id, task_id),
    FOREIGN KEY (project_id, task_id) REFERENCES tasks(project_id, task_id)
) STRICT;

CREATE TABLE IF NOT EXISTS dependencies (
    project_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    depends_on TEXT NOT NULL,
    PRIMARY KEY (project_id, task_id, depends_on),
    FOREIGN KEY (project_id, task_id) REFERENCES tasks(project_id, task_id),
    FOREIGN KEY (project_id, depends_on) REFERENCES tasks(project_id, task_id)
) STRICT;
CREATE INDEX IF NOT EXISTS successors ON dependencies(project_id,depends_on,task_id);

CREATE TABLE IF NOT EXISTS artifacts (
    project_id TEXT NOT NULL REFERENCES projects,
    artifact_id TEXT NOT NULL,
    revision TEXT,
    uri TEXT,
    PRIMARY KEY (project_id, artifact_id)
) STRICT;

CREATE TABLE IF NOT EXISTS artifact_sources (
    project_id TEXT NOT NULL,
    artifact_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('file','git')),
    initial_revision TEXT,
    initial_uri TEXT,
    PRIMARY KEY (project_id,artifact_id),
    FOREIGN KEY (project_id,artifact_id) REFERENCES artifacts(project_id,artifact_id)
) STRICT;

CREATE VIEW IF NOT EXISTS current_artifacts AS
    SELECT a.*,s.kind FROM artifacts a JOIN artifact_sources s USING(project_id,artifact_id);

CREATE TABLE IF NOT EXISTS integration_snapshots (
    publication_order INTEGER PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects,
    snapshot_id TEXT NOT NULL,
    changes BLOB NOT NULL,
    UNIQUE (project_id,snapshot_id)
) STRICT;
CREATE INDEX IF NOT EXISTS snapshot_head ON integration_snapshots(project_id,publication_order);

CREATE VIEW IF NOT EXISTS current_edges AS
    SELECT e.project_id, e.task_id, e.depends_on FROM dependencies e
    JOIN tasks p ON p.project_id=e.project_id AND p.task_id=e.depends_on
    JOIN tasks c ON c.project_id=e.project_id AND c.task_id=e.task_id
    WHERE p.status NOT IN ('DELETED','REPLACED') AND c.status NOT IN ('DELETED','REPLACED');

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
CREATE UNIQUE INDEX IF NOT EXISTS attempt_binding ON attempts(project_id, task_id, lease_id);

-- Attempts from earlier Masters have no row here. Their start time is unknown.
CREATE TABLE IF NOT EXISTS attempt_details (
    project_id TEXT NOT NULL,
    lease_id TEXT NOT NULL,
    instance_id TEXT,
    started_at INTEGER NOT NULL,
    PRIMARY KEY (project_id,lease_id),
    FOREIGN KEY (project_id,lease_id) REFERENCES attempts(project_id,lease_id)
) STRICT;

-- A fresh renewal records the Master's observation. Claims and RPC
-- replays never manufacture a heartbeat for an unconfirmed lease.
CREATE TABLE IF NOT EXISTS lease_heartbeats (
    project_id TEXT NOT NULL,
    lease_id TEXT NOT NULL,
    last_heartbeat_at INTEGER NOT NULL,
    PRIMARY KEY (project_id,lease_id),
    FOREIGN KEY (project_id,lease_id) REFERENCES attempts(project_id,lease_id)
) STRICT;

CREATE TABLE IF NOT EXISTS lease_progress (
    project_id TEXT NOT NULL,
    lease_id TEXT NOT NULL,
    message TEXT,
    percent INTEGER CHECK (percent IS NULL OR (percent >= 0 AND percent <= 100)),
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (project_id, lease_id),
    FOREIGN KEY (project_id, lease_id) REFERENCES attempts(project_id, lease_id)
) STRICT;

CREATE TABLE IF NOT EXISTS attempt_diagnostics (
    project_id TEXT NOT NULL,
    lease_id TEXT NOT NULL,
    diagnostics TEXT NOT NULL,
    PRIMARY KEY (project_id, lease_id),
    FOREIGN KEY (project_id, lease_id) REFERENCES attempts(project_id, lease_id)
) STRICT;

-- Only time spent ready for dispatch counts as queue wait. A claim binds
-- the open entry to one attempt. Legacy attempts have no fabricated entry.
CREATE TABLE IF NOT EXISTS queue_entries (
    project_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    queued_at INTEGER NOT NULL,
    lease_id TEXT,
    UNIQUE (project_id, lease_id),
    FOREIGN KEY (project_id, task_id) REFERENCES tasks(project_id, task_id),
    FOREIGN KEY (project_id, task_id, lease_id) REFERENCES attempts(project_id, task_id, lease_id)
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS ready_since ON queue_entries(project_id,task_id) WHERE lease_id IS NULL;

CREATE TABLE IF NOT EXISTS attempt_snapshots (
    project_id TEXT NOT NULL,
    lease_id TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    artifacts BLOB NOT NULL,
    PRIMARY KEY (project_id,lease_id),
    FOREIGN KEY (project_id,lease_id) REFERENCES attempts(project_id,lease_id),
    FOREIGN KEY (project_id,snapshot_id) REFERENCES integration_snapshots(project_id,snapshot_id)
) STRICT;

CREATE TABLE IF NOT EXISTS deliveries (
    project_id TEXT NOT NULL,
    delivery_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    lease_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('DONE','PENDING','FAILED','REPLACED')),
    outputs BLOB,
    PRIMARY KEY (project_id, delivery_id),
    UNIQUE (project_id, lease_id),
    UNIQUE (project_id, task_id, delivery_id),
    FOREIGN KEY (project_id, task_id) REFERENCES tasks(project_id, task_id),
    FOREIGN KEY (project_id, task_id, lease_id) REFERENCES attempts(project_id, task_id, lease_id),
    CHECK ((status='DONE') = (outputs IS NOT NULL))
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS task_success ON deliveries(project_id, task_id) WHERE status='DONE';

CREATE TABLE IF NOT EXISTS integrated_deliveries (
    project_id TEXT NOT NULL,
    delivery_id TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    PRIMARY KEY (project_id,delivery_id),
    FOREIGN KEY (project_id,delivery_id) REFERENCES deliveries(project_id,delivery_id),
    FOREIGN KEY (project_id,snapshot_id) REFERENCES integration_snapshots(project_id,snapshot_id)
) STRICT;

CREATE TABLE IF NOT EXISTS artifact_publications (
    project_id TEXT NOT NULL,
    delivery_id TEXT NOT NULL,
    artifact_id TEXT NOT NULL,
    base_revision TEXT,
    result_revision TEXT NOT NULL,
    uri TEXT NOT NULL,
    paths BLOB NOT NULL,
    PRIMARY KEY (project_id,delivery_id,artifact_id),
    FOREIGN KEY (project_id,delivery_id) REFERENCES integrated_deliveries(project_id,delivery_id),
    FOREIGN KEY (project_id,artifact_id) REFERENCES artifacts(project_id,artifact_id)
) STRICT;
CREATE INDEX IF NOT EXISTS published_revisions ON artifact_publications(project_id,artifact_id,result_revision);
CREATE INDEX IF NOT EXISTS published_locations ON artifact_publications(project_id,artifact_id,uri);

CREATE TABLE IF NOT EXISTS attachment_storage (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1),
    directory_id TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS upload_headers (
    project_id TEXT NOT NULL,
    caller_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    method TEXT NOT NULL DEFAULT 'UploadAttachment' CHECK(method='UploadAttachment'),
    fingerprint BLOB NOT NULL,
    PRIMARY KEY (project_id,caller_id,request_id),
    FOREIGN KEY (project_id,caller_id,method,request_id)
        REFERENCES receipts(project_id,caller_id,method,request_id) DEFERRABLE INITIALLY DEFERRED
) STRICT;

CREATE TABLE IF NOT EXISTS attachments (
    project_id TEXT NOT NULL,
    attachment_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    lease_id TEXT NOT NULL,
    holder TEXT NOT NULL,
    name TEXT NOT NULL,
    size_bytes INTEGER NOT NULL CHECK(size_bytes>=0),
    sha256 TEXT NOT NULL,
    storage_key TEXT NOT NULL UNIQUE,
    PRIMARY KEY (project_id,attachment_id),
    FOREIGN KEY (project_id,task_id,lease_id) REFERENCES attempts(project_id,task_id,lease_id)
) STRICT;
CREATE INDEX IF NOT EXISTS staged_files ON attachments(project_id,lease_id);

CREATE TABLE IF NOT EXISTS delivery_attachments (
    project_id TEXT NOT NULL,
    delivery_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    attachment_id TEXT NOT NULL,
    PRIMARY KEY (project_id,delivery_id,position),
    UNIQUE (project_id,attachment_id),
    FOREIGN KEY (project_id,delivery_id) REFERENCES deliveries(project_id,delivery_id),
    FOREIGN KEY (project_id,attachment_id) REFERENCES attachments(project_id,attachment_id)
) STRICT;

-- Retained input references from previous assignments grant no access.
CREATE VIEW IF NOT EXISTS current_input_files AS
    SELECT i.project_id,i.consumer_id,i.producer_id,d.position,
           f.attachment_id,f.name,f.size_bytes,f.sha256,f.storage_key
    FROM input_refs i
    JOIN current_edges e ON e.project_id=i.project_id
        AND e.task_id=i.consumer_id AND e.depends_on=i.producer_id
    JOIN delivery_attachments d ON d.project_id=i.project_id AND d.delivery_id=i.delivery_id
    -- Visit a consumer's bindings before the file lookup. Otherwise SQLite
    -- can choose to scan every attachment in the project on each claim.
    CROSS JOIN attachments f ON f.project_id=d.project_id AND f.attachment_id=d.attachment_id
        AND f.task_id=i.producer_id;

CREATE TABLE IF NOT EXISTS attachment_cleanup (
    project_id TEXT NOT NULL,
    lease_id TEXT NOT NULL,
    PRIMARY KEY(project_id,lease_id),
    FOREIGN KEY(project_id,lease_id) REFERENCES attempts(project_id,lease_id)
) STRICT;
-- Staged files can be selected later in this same transaction. Defer the
-- decision about which files to remove until after its commit.
CREATE TRIGGER IF NOT EXISTS lease_cleanup AFTER UPDATE OF ended_at ON attempts
WHEN OLD.ended_at IS NULL AND NEW.ended_at IS NOT NULL AND EXISTS (
    SELECT 1 FROM attachments f WHERE f.project_id=NEW.project_id AND f.lease_id=NEW.lease_id
)
BEGIN
    INSERT INTO attachment_cleanup(project_id,lease_id) VALUES (NEW.project_id,NEW.lease_id);
END;

CREATE TABLE IF NOT EXISTS input_refs (
    project_id TEXT NOT NULL,
    consumer_id TEXT NOT NULL,
    producer_id TEXT NOT NULL,
    delivery_id TEXT NOT NULL,
    PRIMARY KEY (project_id, consumer_id, producer_id),
    FOREIGN KEY (project_id, consumer_id) REFERENCES tasks(project_id, task_id),
    FOREIGN KEY (project_id, producer_id, delivery_id) REFERENCES deliveries(project_id, task_id, delivery_id)
) STRICT;

CREATE TABLE IF NOT EXISTS replacements (
    project_id TEXT NOT NULL,
    parent_id TEXT NOT NULL,
    local_id TEXT NOT NULL,
    child_id TEXT NOT NULL,
    branch_done INTEGER NOT NULL DEFAULT 0 CHECK (branch_done IN (0,1)),
    PRIMARY KEY (project_id, parent_id, local_id),
    UNIQUE (project_id, child_id),
    FOREIGN KEY (project_id, parent_id) REFERENCES tasks(project_id, task_id),
    FOREIGN KEY (project_id, child_id) REFERENCES tasks(project_id, task_id)
) STRICT;
CREATE INDEX IF NOT EXISTS unfinished_children ON replacements(project_id, parent_id) WHERE branch_done=0;

COMMIT;
