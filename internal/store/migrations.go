package store

import (
	"database/sql"
	"errors"
	"fmt"
)

// LatestSchemaVersion es la última versión de esquema soportada por este binario.
const LatestSchemaVersion = 2

// deliveryTurnVersion es la versión que añadió deliveries.turn. Una base anterior
// abierta en solo lectura (S3) no se puede migrar: se usa el turno del mensaje.
const (
	deliveryTurnVersion = 2
	messageTurnSQL      = "COALESCE((SELECT m.turn FROM messages m WHERE m.id = deliveries.message_id), 0)"
)

// ErrFutureSchema indica que la base de datos tiene una versión de esquema más
// nueva que la soportada por el binario (S4).
var ErrFutureSchema = errors.New("la base de datos tiene una versión de esquema futura no soportada")

type migration struct {
	version int
	name    string
	sql     string
}

var migrations = []migration{
	{
		version: 1,
		name:    "esquema inicial",
		sql: `
CREATE TABLE IF NOT EXISTS nodes (
	id TEXT PRIMARY KEY,
	url TEXT,
	public_key TEXT NOT NULL DEFAULT '',
	enabled INTEGER NOT NULL DEFAULT 1,
	version INTEGER NOT NULL,
	node_id TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	deleted INTEGER NOT NULL DEFAULT 0,
	lineage TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS clients (
	id TEXT PRIMARY KEY,
	name TEXT NOT NULL,
	enabled INTEGER NOT NULL DEFAULT 1,
	version INTEGER NOT NULL,
	node_id TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	deleted INTEGER NOT NULL DEFAULT 0,
	lineage TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS tokens (
	id TEXT PRIMARY KEY,
	client_id TEXT NOT NULL,
	hash TEXT NOT NULL DEFAULT '',
	prefix TEXT NOT NULL,
	rate_limit INTEGER NOT NULL,
	enabled INTEGER NOT NULL DEFAULT 1,
	version INTEGER NOT NULL,
	node_id TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	deleted INTEGER NOT NULL DEFAULT 0,
	lineage TEXT NOT NULL DEFAULT '[]'
);
CREATE INDEX IF NOT EXISTS idx_tokens_client ON tokens(client_id);
CREATE INDEX IF NOT EXISTS idx_tokens_hash ON tokens(hash);

CREATE TABLE IF NOT EXISTS destinations (
	id TEXT PRIMARY KEY,
	name TEXT NOT NULL,
	type TEXT NOT NULL,
	config_json TEXT NOT NULL DEFAULT '',
	secret_enc TEXT NOT NULL DEFAULT '',
	enabled INTEGER NOT NULL DEFAULT 1,
	version INTEGER NOT NULL,
	node_id TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	deleted INTEGER NOT NULL DEFAULT 0,
	lineage TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS routes (
	id TEXT PRIMARY KEY,
	token_id TEXT NOT NULL,
	category TEXT NOT NULL,
	destination_id TEXT NOT NULL,
	version INTEGER NOT NULL,
	node_id TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	deleted INTEGER NOT NULL DEFAULT 0,
	lineage TEXT NOT NULL DEFAULT '[]'
);
CREATE INDEX IF NOT EXISTS idx_routes_token_cat ON routes(token_id, category);

CREATE TABLE IF NOT EXISTS admins (
	id TEXT PRIMARY KEY,
	username TEXT NOT NULL,
	password_hash TEXT NOT NULL DEFAULT '',
	version INTEGER NOT NULL,
	node_id TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	deleted INTEGER NOT NULL DEFAULT 0,
	lineage TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS messages (
	id TEXT PRIMARY KEY,
	token_id TEXT NOT NULL,
	idempotency_key TEXT NOT NULL,
	body_hash TEXT NOT NULL,
	payload_enc TEXT NOT NULL,
	category TEXT NOT NULL DEFAULT '',
	owner TEXT NOT NULL,
	turn INTEGER NOT NULL DEFAULT 0,
	lease_until TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	expires_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_created_at ON messages(created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_messages_token ON messages(token_id);

CREATE TABLE IF NOT EXISTS deliveries (
	message_id TEXT NOT NULL,
	destination_id TEXT NOT NULL,
	status TEXT NOT NULL,
	attempts INTEGER NOT NULL DEFAULT 0,
	next_at TEXT NOT NULL DEFAULT '',
	last_error TEXT,
	tried_by TEXT NOT NULL DEFAULT '[]',
	updated_at TEXT NOT NULL,
	PRIMARY KEY (message_id, destination_id),
	FOREIGN KEY (message_id) REFERENCES messages(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_deliveries_status ON deliveries(status);
CREATE INDEX IF NOT EXISTS idx_deliveries_msg_status ON deliveries(message_id, status);
CREATE INDEX IF NOT EXISTS idx_deliveries_dest ON deliveries(destination_id);

CREATE TABLE IF NOT EXISTS local (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	node_id TEXT NOT NULL,
	private_key_enc TEXT NOT NULL,
	history_days INTEGER NOT NULL DEFAULT 30
);

CREATE TABLE IF NOT EXISTS invites (
	secret_hash TEXT PRIMARY KEY,
	node_id TEXT NOT NULL,
	url TEXT NOT NULL,
	expires_at TEXT NOT NULL,
	used_at TEXT
);

CREATE TABLE IF NOT EXISTS sessions (
	id_hash TEXT PRIMARY KEY,
	admin_id TEXT NOT NULL,
	expires_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS conflicts (
	id TEXT PRIMARY KEY,
	kind TEXT NOT NULL,
	record_id TEXT NOT NULL,
	name TEXT NOT NULL,
	winner_node TEXT NOT NULL,
	winner_version INTEGER NOT NULL,
	loser_node TEXT NOT NULL,
	loser_version INTEGER NOT NULL,
	discarded_json TEXT NOT NULL,
	detected_at TEXT NOT NULL
);
`,
	},
	{
		version: 2,
		name:    "turno por entrega",
		sql: `
ALTER TABLE deliveries ADD COLUMN turn INTEGER NOT NULL DEFAULT 0;
UPDATE deliveries SET turn = COALESCE((SELECT m.turn FROM messages m WHERE m.id = deliveries.message_id), 0);
`,
	},
}

func schemaVersion(db *sql.DB) (int, error) {
	var exists int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='schema_migrations'`).Scan(&exists); err != nil {
		return 0, fmt.Errorf("comprobar schema_migrations: %w", err)
	}
	if exists == 0 {
		return 0, nil
	}
	var ver sql.NullInt64
	if err := db.QueryRow(`SELECT MAX(version) FROM schema_migrations`).Scan(&ver); err != nil {
		return 0, fmt.Errorf("leer versión de esquema: %w", err)
	}
	if !ver.Valid {
		return 0, nil
	}
	return int(ver.Int64), nil
}

// runMigrations aplica cada migración pendiente en su propia transacción (S4).
// Si la base tiene una versión superior a LatestSchemaVersion, devuelve ErrFutureSchema.
func runMigrations(db *sql.DB) error {
	cur, err := schemaVersion(db)
	if err != nil {
		return err
	}
	if cur > LatestSchemaVersion {
		return fmt.Errorf("%w: encontrada v%d, soportada hasta v%d", ErrFutureSchema, cur, LatestSchemaVersion)
	}

	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')))`); err != nil {
		return fmt.Errorf("crear tabla schema_migrations: %w", err)
	}

	for _, m := range migrations {
		if m.version <= cur {
			continue
		}
		tx, err := db.Begin()
		if err != nil {
			return fmt.Errorf("iniciar migración %d: %w", m.version, err)
		}
		if _, err := tx.Exec(m.sql); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("ejecutar migración %d (%s): %w", m.version, m.name, err)
		}
		if _, err := tx.Exec(`INSERT INTO schema_migrations (version, name) VALUES (?, ?)`, m.version, m.name); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("registrar migración %d: %w", m.version, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("confirmar migración %d: %w", m.version, err)
		}
	}
	return nil
}
