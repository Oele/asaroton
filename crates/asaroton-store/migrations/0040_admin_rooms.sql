CREATE TABLE admin_room_blocks (
    room_id TEXT PRIMARY KEY,
    operator_id TEXT NOT NULL
);

CREATE TABLE admin_room_tasks (
    task_id TEXT PRIMARY KEY,
    room_id TEXT NOT NULL,
    action TEXT NOT NULL,
    status TEXT NOT NULL,
    updated_ms BIGINT NOT NULL,
    active_room TEXT UNIQUE,
    outcome TEXT,
    failure TEXT
);
CREATE INDEX admin_tasks_room ON admin_room_tasks (room_id, updated_ms);
