-- Private to this writer. Retain one marker per changed task, regardless
-- of the number of tabs, retries or missed polls. Rollback covers markers.
CREATE TEMP TABLE dashboard_projects (
    project_id TEXT PRIMARY KEY,
    epoch TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 0
) STRICT;

CREATE TEMP TABLE dashboard_changes (
    project_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    PRIMARY KEY(project_id, task_id)
) STRICT;
CREATE INDEX temp.dashboard_since ON dashboard_changes(project_id, revision);

CREATE TEMP TRIGGER dashboard_insert AFTER INSERT ON main.tasks
WHEN EXISTS (SELECT 1 FROM dashboard_projects WHERE project_id=NEW.project_id)
BEGIN
    UPDATE dashboard_projects SET revision=revision+1 WHERE project_id=NEW.project_id;
    INSERT INTO dashboard_changes
        SELECT project_id, NEW.task_id, revision FROM dashboard_projects WHERE project_id=NEW.project_id;
END;

CREATE TEMP TRIGGER dashboard_update AFTER UPDATE OF node_version,status ON main.tasks
WHEN EXISTS (SELECT 1 FROM dashboard_projects WHERE project_id=NEW.project_id)
BEGIN
    UPDATE dashboard_projects SET revision=revision+1 WHERE project_id=NEW.project_id;
    INSERT INTO dashboard_changes
        SELECT project_id, NEW.task_id, revision FROM dashboard_projects WHERE project_id=NEW.project_id
        ON CONFLICT(project_id,task_id) DO UPDATE SET revision=excluded.revision;
END;
