-- One row per process of every installation, projected from their events. It can be rebuilt from their topics.
CREATE TABLE process (
    installation       varchar(63)  NOT NULL,
    process_id         varchar(255) NOT NULL,
    business_key       text,
    name               text,
    definition_id      varchar(255),
    definition_version integer      NOT NULL DEFAULT 0,
    status             varchar(64),
    completion         integer      NOT NULL DEFAULT 0,
    shard_id           varchar(255),
    created            timestamp,
    started            timestamp,
    finished           timestamp,
    occurred_at        timestamp    NOT NULL,   -- of the last event applied: an older one changes nothing
    PRIMARY KEY (installation, process_id)
);
CREATE INDEX idx_process_created ON process (created DESC, installation, process_id);
CREATE INDEX idx_process_status ON process (status, created DESC);
CREATE INDEX idx_process_definition ON process (definition_id, created DESC);
CREATE INDEX idx_process_key ON process (lower(business_key) text_pattern_ops);

CREATE TABLE process_attribute (
    installation varchar(63)  NOT NULL,
    process_id   varchar(255) NOT NULL,
    name         varchar(64)  NOT NULL,
    text_value   text,
    number_value double precision,
    date_value   timestamp,
    PRIMARY KEY (installation, process_id, name),
    FOREIGN KEY (installation, process_id) REFERENCES process ON DELETE CASCADE
);
CREATE INDEX idx_attribute_text ON process_attribute (name, text_value);
CREATE INDEX idx_attribute_number ON process_attribute (name, number_value);

-- Who asked for what, and what the installation answered. This is not rebuilt from anywhere: back it up.
CREATE TABLE operation (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    asked_at     timestamptz  NOT NULL DEFAULT now(),
    subject      varchar(255) NOT NULL,
    installation varchar(63)  NOT NULL,
    process_id   varchar(255) NOT NULL,
    action       varchar(32)  NOT NULL,
    answered_at  timestamptz,
    answer       integer,                       -- the HTTP status; null: no answer, so it may or may not have been done
    detail       varchar(1000)
);
CREATE INDEX idx_operation_process ON operation (installation, process_id, asked_at DESC);
