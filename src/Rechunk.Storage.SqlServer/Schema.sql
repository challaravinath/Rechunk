-- Tables for Rechunk.Storage.SqlServer.
-- {{SCHEMA}} is replaced with the schema name. The default is rechunk.
-- The script is safe to run more than once. It does not create foreign keys.
-- Long ids are stored in full and indexed by a SHA-256 of the text, because a SQL index key cannot hold them.
-- Text columns added for the subject index, wrapped keys, audit log and dead letters use Latin1_General_BIN2,
-- so equality and ordering match an ordinal comparison. An older exact table gains lease_token when this script runs.

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'{{SCHEMA}}')
    EXEC(N'CREATE SCHEMA [{{SCHEMA}}]');

IF OBJECT_ID(N'{{SCHEMA}}.exact', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[exact] (
        scope         NVARCHAR(400)  NOT NULL,
        hash          VARBINARY(32)  NOT NULL,
        chunk         NVARCHAR(MAX)  NOT NULL,
        chunk_key     AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', chunk)) PERSISTED NOT NULL,
        committed     BIT            NOT NULL,
        holder        NVARCHAR(400)  NOT NULL,
        lease_until   BIGINT         NOT NULL,
        lease_token   NVARCHAR(64)   NOT NULL CONSTRAINT df_exact_lease_token DEFAULT N'',
        hash_version  INT            NOT NULL,
        key_version   INT            NOT NULL,
        text_id       NVARCHAR(MAX)  NOT NULL,
        text_key      AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', text_id)) PERSISTED NOT NULL,
        CONSTRAINT pk_exact PRIMARY KEY (scope, hash)
    );
END

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_exact_owner' AND object_id = OBJECT_ID(N'{{SCHEMA}}.exact'))
    CREATE INDEX ix_exact_owner ON [{{SCHEMA}}].[exact] (scope, chunk_key) INCLUDE (hash) WHERE committed = 1;

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_exact_text' AND object_id = OBJECT_ID(N'{{SCHEMA}}.exact'))
    CREATE INDEX ix_exact_text ON [{{SCHEMA}}].[exact] (scope, text_key) WHERE text_id <> N'';

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_exact_expired' AND object_id = OBJECT_ID(N'{{SCHEMA}}.exact'))
    CREATE INDEX ix_exact_expired ON [{{SCHEMA}}].[exact] (scope, lease_until) WHERE committed = 0;

IF COL_LENGTH(N'{{SCHEMA}}.exact', N'lease_token') IS NULL
    ALTER TABLE [{{SCHEMA}}].[exact] ADD lease_token NVARCHAR(64) NOT NULL CONSTRAINT df_exact_lease_token DEFAULT N'';

IF OBJECT_ID(N'{{SCHEMA}}.scope_version', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[scope_version] (
        scope         NVARCHAR(400) NOT NULL,
        hash_version  INT           NOT NULL,
        key_version   INT           NOT NULL,
        CONSTRAINT pk_scope_version PRIMARY KEY (scope)
    );
END

IF OBJECT_ID(N'{{SCHEMA}}.band_entry', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[band_entry] (
        scope    NVARCHAR(400)  NOT NULL,
        kind     TINYINT        NOT NULL,
        id       NVARCHAR(MAX)  NOT NULL,
        id_key   AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', id)) PERSISTED NOT NULL,
        payload  VARBINARY(MAX) NOT NULL,
        CONSTRAINT pk_band_entry PRIMARY KEY (scope, kind, id_key)
    );
END

IF OBJECT_ID(N'{{SCHEMA}}.band_key', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[band_key] (
        scope   NVARCHAR(400) NOT NULL,
        kind    TINYINT       NOT NULL,
        band    INT           NOT NULL,
        [key]   BIGINT        NOT NULL,
        id_key  VARBINARY(32) NOT NULL,
        CONSTRAINT pk_band_key PRIMARY KEY (scope, kind, band, [key], id_key)
    );
END

IF OBJECT_ID(N'{{SCHEMA}}.doc', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[doc] (
        scope          NVARCHAR(400) NOT NULL,
        document       NVARCHAR(MAX) NOT NULL,
        document_key   AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', document)) PERSISTED NOT NULL,
        revision       INT           NOT NULL,
        updated_at     BIGINT        NOT NULL,
        source         NVARCHAR(400) NULL,
        CONSTRAINT pk_doc PRIMARY KEY (scope, document_key)
    );
END

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_doc_source' AND object_id = OBJECT_ID(N'{{SCHEMA}}.doc'))
    CREATE INDEX ix_doc_source ON [{{SCHEMA}}].[doc] (scope, source, document_key);

IF OBJECT_ID(N'{{SCHEMA}}.doc_chunk', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[doc_chunk] (
        scope             NVARCHAR(400) NOT NULL,
        document          NVARCHAR(MAX) NOT NULL,
        document_key      AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', document)) PERSISTED NOT NULL,
        seq               INT           NOT NULL,
        ordinal           INT           NOT NULL,
        id                NVARCHAR(MAX) NOT NULL,
        id_key            AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', id)) PERSISTED NOT NULL,
        target            NVARCHAR(MAX) NOT NULL,
        target_key        AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', target)) PERSISTED NOT NULL,
        language          NVARCHAR(64)  NULL,
        first_revision    INT           NOT NULL,
        previous_ordinal  INT           NULL,
        replaces          NVARCHAR(MAX) NULL,
        CONSTRAINT pk_doc_chunk PRIMARY KEY (scope, document_key, seq)
    );
END

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_doc_chunk_id' AND object_id = OBJECT_ID(N'{{SCHEMA}}.doc_chunk'))
    CREATE INDEX ix_doc_chunk_id ON [{{SCHEMA}}].[doc_chunk] (scope, id_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_doc_chunk_target' AND object_id = OBJECT_ID(N'{{SCHEMA}}.doc_chunk'))
    CREATE INDEX ix_doc_chunk_target ON [{{SCHEMA}}].[doc_chunk] (scope, target_key);

IF OBJECT_ID(N'{{SCHEMA}}.ref', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[ref] (
        scope        NVARCHAR(400) NOT NULL,
        chunk        NVARCHAR(MAX) NOT NULL,
        chunk_key    AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', chunk)) PERSISTED NOT NULL,
        count        INT           NOT NULL,
        state        TINYINT       NOT NULL,
        holder       NVARCHAR(400) NOT NULL,
        lease_until  BIGINT        NOT NULL,
        CONSTRAINT pk_ref PRIMARY KEY (scope, chunk_key)
    );
END

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_ref_pending' AND object_id = OBJECT_ID(N'{{SCHEMA}}.ref'))
    CREATE INDEX ix_ref_pending ON [{{SCHEMA}}].[ref] (scope, chunk_key) WHERE count = 0;

IF OBJECT_ID(N'{{SCHEMA}}.alias', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[alias] (
        scope       NVARCHAR(400) NOT NULL,
        target      NVARCHAR(MAX) NOT NULL,
        target_key  AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', target)) PERSISTED NOT NULL,
        alias       NVARCHAR(MAX) NOT NULL,
        alias_key   AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', alias)) PERSISTED NOT NULL,
        CONSTRAINT pk_alias PRIMARY KEY (scope, target_key, alias_key)
    );
END

IF OBJECT_ID(N'{{SCHEMA}}.subject', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[subject] (
        scope        NVARCHAR(400) COLLATE Latin1_General_BIN2 NOT NULL,
        chunk        NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        chunk_key    AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', chunk)) PERSISTED NOT NULL,
        kind         NVARCHAR(400) COLLATE Latin1_General_BIN2 NOT NULL,
        subject      NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        subject_key  AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', subject)) PERSISTED NOT NULL,
        CONSTRAINT pk_subject PRIMARY KEY (scope, chunk_key, subject_key)
    );
END

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_subject_lookup' AND object_id = OBJECT_ID(N'{{SCHEMA}}.subject'))
    CREATE INDEX ix_subject_lookup ON [{{SCHEMA}}].[subject] (scope, kind, subject_key);

IF OBJECT_ID(N'{{SCHEMA}}.wrapped_key', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[wrapped_key] (
        scope              NVARCHAR(400)  COLLATE Latin1_General_BIN2 NOT NULL,
        version            INT            NOT NULL,
        nonce              VARBINARY(MAX) NOT NULL,
        tag                VARBINARY(MAX) NOT NULL,
        ciphertext         VARBINARY(MAX) NOT NULL,
        protector_id       NVARCHAR(400)  COLLATE Latin1_General_BIN2 NULL,
        protector_version  NVARCHAR(200)  COLLATE Latin1_General_BIN2 NULL,
        wrap_algorithm     NVARCHAR(100)  COLLATE Latin1_General_BIN2 NULL,
        CONSTRAINT pk_wrapped_key PRIMARY KEY (scope)
    );
END

IF OBJECT_ID(N'{{SCHEMA}}.wrapped_key_history', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[wrapped_key_history] (
        scope              NVARCHAR(400)  COLLATE Latin1_General_BIN2 NOT NULL,
        version            INT            NOT NULL,
        nonce              VARBINARY(MAX) NOT NULL,
        tag                VARBINARY(MAX) NOT NULL,
        ciphertext         VARBINARY(MAX) NOT NULL,
        protector_id       NVARCHAR(400)  COLLATE Latin1_General_BIN2 NULL,
        protector_version  NVARCHAR(200)  COLLATE Latin1_General_BIN2 NULL,
        wrap_algorithm     NVARCHAR(100)  COLLATE Latin1_General_BIN2 NULL,
        CONSTRAINT pk_wrapped_key_history PRIMARY KEY (scope, version)
    );
END

IF OBJECT_ID(N'{{SCHEMA}}.audit', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[audit] (
        id            NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        id_key        AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', id)) PERSISTED NOT NULL,
        at_ms         BIGINT        NOT NULL,
        scope         NVARCHAR(400) COLLATE Latin1_General_BIN2 NOT NULL,
        document      NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        document_key  AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', document)) PERSISTED NOT NULL,
        chunk         NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        chunk_key     AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', chunk)) PERSISTED NOT NULL,
        source        NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        source_key    AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', source)) PERSISTED NOT NULL,
        kind          INT           NOT NULL,
        body          NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        CONSTRAINT pk_audit PRIMARY KEY (id_key)
    );
END

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_audit_time' AND object_id = OBJECT_ID(N'{{SCHEMA}}.audit'))
    CREATE INDEX ix_audit_time ON [{{SCHEMA}}].[audit] (at_ms, id_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_audit_document' AND object_id = OBJECT_ID(N'{{SCHEMA}}.audit'))
    CREATE INDEX ix_audit_document ON [{{SCHEMA}}].[audit] (document_key, at_ms, id_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_audit_chunk' AND object_id = OBJECT_ID(N'{{SCHEMA}}.audit'))
    CREATE INDEX ix_audit_chunk ON [{{SCHEMA}}].[audit] (chunk_key, at_ms, id_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_audit_source' AND object_id = OBJECT_ID(N'{{SCHEMA}}.audit'))
    CREATE INDEX ix_audit_source ON [{{SCHEMA}}].[audit] (source_key, at_ms, id_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_audit_scope' AND object_id = OBJECT_ID(N'{{SCHEMA}}.audit'))
    CREATE INDEX ix_audit_scope ON [{{SCHEMA}}].[audit] (scope, at_ms, id_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_audit_kind' AND object_id = OBJECT_ID(N'{{SCHEMA}}.audit'))
    CREATE INDEX ix_audit_kind ON [{{SCHEMA}}].[audit] (kind, at_ms, id_key);

IF OBJECT_ID(N'{{SCHEMA}}.audit_finding', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[audit_finding] (
        type       NVARCHAR(400) COLLATE Latin1_General_BIN2 NOT NULL,
        event_id   NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        event_key  AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', event_id)) PERSISTED NOT NULL,
        CONSTRAINT pk_audit_finding PRIMARY KEY (type, event_key)
    );
END

IF OBJECT_ID(N'{{SCHEMA}}.audit_outbox', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[audit_outbox] (
        seq     BIGINT IDENTITY(1, 1) NOT NULL,
        id      NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        id_key  AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', id)) PERSISTED NOT NULL,
        body    NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        CONSTRAINT pk_audit_outbox PRIMARY KEY (seq),
        CONSTRAINT uq_audit_outbox_id UNIQUE (id_key)
    );
END

IF OBJECT_ID(N'{{SCHEMA}}.dead_letter', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[dead_letter] (
        id            NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        id_key        AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', id)) PERSISTED NOT NULL,
        scope         NVARCHAR(400) COLLATE Latin1_General_BIN2 NOT NULL,
        chunk         NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        chunk_key     AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', chunk)) PERSISTED NOT NULL,
        document      NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NULL,
        document_key  AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', document)) PERSISTED,
        ordinal       INT           NOT NULL,
        stage         INT           NOT NULL,
        reason        NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        attempts      INT           NOT NULL,
        failed_at     BIGINT        NOT NULL,
        body          NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NULL,
        language      NVARCHAR(64)  COLLATE Latin1_General_BIN2 NULL,
        CONSTRAINT pk_dead_letter PRIMARY KEY (id_key)
    );
END

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_dead_letter_time' AND object_id = OBJECT_ID(N'{{SCHEMA}}.dead_letter'))
    CREATE INDEX ix_dead_letter_time ON [{{SCHEMA}}].[dead_letter] (failed_at, id_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_dead_letter_scope' AND object_id = OBJECT_ID(N'{{SCHEMA}}.dead_letter'))
    CREATE INDEX ix_dead_letter_scope ON [{{SCHEMA}}].[dead_letter] (scope, failed_at, id_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_dead_letter_stage' AND object_id = OBJECT_ID(N'{{SCHEMA}}.dead_letter'))
    CREATE INDEX ix_dead_letter_stage ON [{{SCHEMA}}].[dead_letter] (stage, failed_at, id_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_dead_letter_chunk' AND object_id = OBJECT_ID(N'{{SCHEMA}}.dead_letter'))
    CREATE INDEX ix_dead_letter_chunk ON [{{SCHEMA}}].[dead_letter] (chunk_key, failed_at, id_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_dead_letter_document' AND object_id = OBJECT_ID(N'{{SCHEMA}}.dead_letter'))
    CREATE INDEX ix_dead_letter_document ON [{{SCHEMA}}].[dead_letter] (document_key, failed_at, id_key);

IF OBJECT_ID(N'{{SCHEMA}}.erasure_plan', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[erasure_plan] (
        scope              NVARCHAR(400) NOT NULL,
        id                 NVARCHAR(64)  COLLATE Latin1_General_BIN2 NOT NULL,
        kind               INT           NOT NULL,
        selector           NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        selector_key       AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', selector)) PERSISTED NOT NULL,
        document           NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NULL,
        source             NVARCHAR(400) COLLATE Latin1_General_BIN2 NULL,
        subject_kind       NVARCHAR(400) COLLATE Latin1_General_BIN2 NULL,
        subject_id         NVARCHAR(200) COLLATE Latin1_General_BIN2 NULL,
        reason             NVARCHAR(400) COLLATE Latin1_General_BIN2 NOT NULL,
        requested_by       NVARCHAR(400) COLLATE Latin1_General_BIN2 NOT NULL,
        status             INT           NOT NULL,
        created_at         BIGINT        NOT NULL,
        updated_at         BIGINT        NOT NULL,
        batch_size         INT           NOT NULL,
        manifests_done     BIT           NOT NULL,
        letters_done       BIT           NOT NULL,
        vectors_deleted    INT           NOT NULL,
        state_rows         INT           NOT NULL,
        documents          INT           NOT NULL,
        refs_removed       INT           NOT NULL,
        revisions          INT           NOT NULL,
        subject_links      INT           NOT NULL,
        linked_chunks      INT           NOT NULL,
        extra_rows         INT           NOT NULL,
        receipt_ready      BIT           NOT NULL,
        receipt_available  BIT           NOT NULL,
        receipt_id         NVARCHAR(64)  COLLATE Latin1_General_BIN2 NULL,
        receipt_at         BIGINT        NULL,
        key_version        INT           NULL,
        signature          NVARCHAR(128) COLLATE Latin1_General_BIN2 NULL,
        audit_receipt_id   NVARCHAR(64)  COLLATE Latin1_General_BIN2 NULL,
        CONSTRAINT pk_erasure_plan PRIMARY KEY (scope, id)
    );
END

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_erasure_open' AND object_id = OBJECT_ID(N'{{SCHEMA}}.erasure_plan'))
    CREATE INDEX ix_erasure_open ON [{{SCHEMA}}].[erasure_plan] (scope, status, created_at, id);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_erasure_subject' AND object_id = OBJECT_ID(N'{{SCHEMA}}.erasure_plan'))
    CREATE INDEX ix_erasure_subject ON [{{SCHEMA}}].[erasure_plan] (scope, subject_id) WHERE subject_id IS NOT NULL;

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ux_erasure_selector' AND object_id = OBJECT_ID(N'{{SCHEMA}}.erasure_plan'))
    CREATE UNIQUE INDEX ux_erasure_selector ON [{{SCHEMA}}].[erasure_plan] (scope, selector_key) WHERE status <> 2;

IF OBJECT_ID(N'{{SCHEMA}}.erasure_chunk', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[erasure_chunk] (
        scope        NVARCHAR(400) NOT NULL,
        plan_id      NVARCHAR(64)  COLLATE Latin1_General_BIN2 NOT NULL,
        chunk        NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        chunk_key    AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', chunk)) PERSISTED NOT NULL,
        role         INT           NOT NULL,
        done         BIT           NOT NULL,
        document     NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NULL,
        source       NVARCHAR(400) COLLATE Latin1_General_BIN2 NULL,
        CONSTRAINT pk_erasure_chunk PRIMARY KEY (scope, plan_id, chunk_key)
    );
END

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_erasure_chunk_lookup' AND object_id = OBJECT_ID(N'{{SCHEMA}}.erasure_chunk'))
    CREATE INDEX ix_erasure_chunk_lookup ON [{{SCHEMA}}].[erasure_chunk] (scope, chunk_key);

IF OBJECT_ID(N'{{SCHEMA}}.erasure_doc', N'U') IS NULL
BEGIN
    CREATE TABLE [{{SCHEMA}}].[erasure_doc] (
        scope          NVARCHAR(400) NOT NULL,
        plan_id        NVARCHAR(64)  COLLATE Latin1_General_BIN2 NOT NULL,
        document       NVARCHAR(MAX) COLLATE Latin1_General_BIN2 NOT NULL,
        document_key   AS CONVERT(VARBINARY(32), HASHBYTES('SHA2_256', document)) PERSISTED NOT NULL,
        cleared        BIT           NOT NULL,
        CONSTRAINT pk_erasure_doc PRIMARY KEY (scope, plan_id, document_key)
    );
END

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_erasure_doc_lookup' AND object_id = OBJECT_ID(N'{{SCHEMA}}.erasure_doc'))
    CREATE INDEX ix_erasure_doc_lookup ON [{{SCHEMA}}].[erasure_doc] (scope, document_key);
