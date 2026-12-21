package ingest

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"
)

const (
	diagnosisModeHeader    = "X-AIVision-Diagnosis-Storage-Mode"
	diagnosisKeyHeader     = "X-AIVision-Diagnosis-Storage-Key"
	diagnosisSplit         = "split"
	diagnosisLegacy        = "legacy"
	diagnosisSchemaVersion = 1
)

var installationIDPattern = regexp.MustCompile("^[0-9a-f]{32}$")

type diagnosisStorage struct {
	SchemaVersion  int    `json:"schema_version"`
	InstallationID string `json:"installation_id"`
	Mode           string `json:"mode"`
	Prefix         string `json:"prefix"`
	BusinessTable  string `json:"business_table"`
	ResultTable    string `json:"result_table"`
}

func diagnosisOutputsTable(prefix string) string { return tableName(prefix, "diagnosis_outputs") }

func configuredDiagnosisStorage(prefix, internalKey string) (diagnosisStorage, string, error) {
	mode := os.Getenv("AIVISION_DIAGNOSIS_STORAGE_MODE")
	key := os.Getenv("AIVISION_DIAGNOSIS_STORAGE_KEY")
	if mode == "" {
		mode = diagnosisLegacy
	}
	if mode != diagnosisLegacy && mode != diagnosisSplit {
		return diagnosisStorage{}, "", errors.New("unsupported diagnosis storage mode")
	}
	if mode == diagnosisSplit && (strings.TrimSpace(key) == "" || strings.TrimSpace(internalKey) == "") {
		return diagnosisStorage{}, "", errors.New("split storage requires discovery and ingestion credentials")
	}
	if key != "" && (key == internalKey || key == os.Getenv("SIGNOZ_TRACE_DELETION_KEY") || strings.TrimSpace(key) != key) {
		return diagnosisStorage{}, "", errors.New("diagnosis discovery requires a distinct credential")
	}
	storage := diagnosisStorage{
		SchemaVersion: diagnosisSchemaVersion, Mode: mode, Prefix: prefix,
		BusinessTable: prefix + "_traces", ResultTable: prefix + "_traces",
	}
	if mode == diagnosisSplit {
		storage.ResultTable = prefix + "_diagnosis_outputs"
	}
	return storage, key, nil
}

// A partial restore of the ownership or withdrawal tables may allow stale
// writes. Check the entire ingest namespace before reserving or resuming it.
func (s diagnosisStorage) checkTables(ctx context.Context, db *sql.DB, fresh bool) error {
	suffixes := []string{"traces", "diagnosis_outputs", "logs", "metric_samples", "trace_media", "trace_media_quota", "trace_media_original",
		agentDeletionTable, writerDeletionTable, ownershipDeletionTable, commandDeletionTable, markerDeletionTable, evidenceDeletionTable, evidenceMediaDeletionTable}
	names := make([]any, len(suffixes))
	for i, suffix := range suffixes {
		names[i] = strings.ToLower(s.Prefix + "_" + suffix)
	}
	query := "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND LOWER(TABLE_NAME) IN (" + strings.TrimSuffix(strings.Repeat("?,", len(names)), ",") + ")"
	if !fresh {
		query += " AND TABLE_TYPE='BASE TABLE'"
	}
	var count int
	if err := db.QueryRowContext(ctx, query, names...).Scan(&count); err != nil {
		return err
	}
	if fresh && count != 0 {
		return errors.New("split diagnosis storage requires a clean telemetry namespace")
	}
	if !fresh && count != len(names) {
		return errors.New("incomplete diagnosis storage or withdrawal tables")
	}
	return nil
}

// Use a single, durable reservation instead of a transaction lock: the database
// commits DDL implicitly. Only the winner of the first INSERT may initialize
// split tables. A failed bootstrap leaves a not-ready record for operator repair.
// Existing read-model workers may already have initialized their own metadata,
// so check the raw ingest and deletion namespace before creating any of its DDL.
func (s *diagnosisStorage) initialize(ctx context.Context, db *sql.DB) error {
	control := tableName(s.Prefix, "diagnosis_storage")
	_, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+control+` (
 id TINYINT NOT NULL PRIMARY KEY, installation_id CHAR(32) NOT NULL, storage_mode VARCHAR(16) NOT NULL,
 schema_version INT NOT NULL, ready BOOLEAN NOT NULL DEFAULT FALSE
 ) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`)
	if err != nil {
		return fmt.Errorf("ensure diagnosis storage control: %w", err)
	}
	var mode, installationID string
	var version int
	var ready bool
	err = db.QueryRowContext(ctx, "SELECT storage_mode,schema_version,ready,installation_id FROM "+control+" WHERE id=1").Scan(&mode, &version, &ready, &installationID)
	first := errors.Is(err, sql.ErrNoRows)
	if first {
		if s.InstallationID != "" {
			return errors.New("diagnosis storage control record missing")
		}
		if s.Mode == diagnosisSplit {
			if err := s.checkTables(ctx, db, true); err != nil {
				return err
			}
		} else {
			// Never reinterpret a split installation that lost its control
			// record as legacy. A legacy install can have an unused table.
			marked, err := schemaObjectExists(ctx, db, `SELECT COUNT(*) FROM information_schema.STATISTICS
 WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND INDEX_NAME='idx_diagnosis_scope_time'`, s.Prefix+"_diagnosis_outputs")
			if err != nil {
				return err
			}
			if marked {
				return errors.New("diagnosis storage control record missing")
			}
		}
		// Different databases may use identical table names. Bind discovery
		// and SQL readers to one installation, including after a restore.
		var id [16]byte
		if _, err := rand.Read(id[:]); err != nil {
			return fmt.Errorf("generate diagnosis installation ID: %w", err)
		}
		installationID = hex.EncodeToString(id[:])
		if _, err := db.ExecContext(ctx, "INSERT INTO "+control+" (id,storage_mode,schema_version,installation_id,ready) VALUES (1,?,?,?,?)", s.Mode, s.SchemaVersion, installationID, s.Mode == diagnosisLegacy); err != nil {
			return fmt.Errorf("reserve diagnosis storage mode: %w", err)
		}
	} else if err != nil {
		return err
	} else if mode != s.Mode || version != s.SchemaVersion || !ready {
		return errors.New("diagnosis storage mode, version or initialization state mismatch")
	}
	if !installationIDPattern.MatchString(installationID) || (s.InstallationID != "" && s.InstallationID != installationID) {
		return errors.New("invalid or changed diagnosis installation ID")
	}
	s.InstallationID = installationID
	if !first && s.Mode == diagnosisSplit {
		// A missing table may mean data loss. Do not recreate it on restart.
		return s.validate(ctx, db)
	}
	if err := ensureSchema(ctx, db, s.Prefix); err != nil {
		return err
	}
	if err := ensureTraceDeletionSchema(ctx, db, s.Prefix); err != nil {
		return err
	}
	if first && s.Mode == diagnosisSplit {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(diagnosisTableDDL, diagnosisOutputsTable(s.Prefix))); err != nil {
			return fmt.Errorf("create diagnosis outputs: %w", err)
		}
		if err := s.validate(ctx, db); err != nil {
			return err
		}
		result, err := db.ExecContext(ctx, "UPDATE "+control+" SET ready=TRUE WHERE id=1 AND schema_version=? AND storage_mode=? AND installation_id=?", s.SchemaVersion, s.Mode, s.InstallationID)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return errors.New("diagnosis storage reservation lost")
		}
	}
	return nil
}

// Check physical base tables, the complete public row shape and the scoped
// primary key. Ignore generated columns used only by business projections.
func (s diagnosisStorage) validate(ctx context.Context, db *sql.DB) error {
	columns := strings.Join(strings.Fields(spanColumnNames), "")
	if err := s.checkTables(ctx, db, false); err != nil {
		return err
	}
	var matching int
	err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.COLUMNS b
 JOIN information_schema.COLUMNS r ON b.TABLE_SCHEMA=r.TABLE_SCHEMA AND b.COLUMN_NAME=r.COLUMN_NAME
 AND b.COLUMN_TYPE=r.COLUMN_TYPE AND b.IS_NULLABLE=r.IS_NULLABLE
 WHERE b.TABLE_SCHEMA=DATABASE() AND b.TABLE_NAME=? AND r.TABLE_NAME=? AND b.COLUMN_NAME IN `+
		"('"+strings.ReplaceAll(columns, ",", "','")+"')", s.BusinessTable, s.ResultTable).Scan(&matching)
	if err != nil {
		return err
	}
	if matching != strings.Count(spanInsertColumns, "?") {
		return errors.New("diagnosis storage span columns missing or incompatible")
	}
	for _, name := range []string{s.BusinessTable, s.ResultTable} {
		var key sql.NullString
		err := db.QueryRowContext(ctx, `SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY ORDINAL_POSITION)
 FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND CONSTRAINT_NAME='PRIMARY'`, name).Scan(&key)
		if err != nil {
			return err
		}
		if key.String != "org_id,space_id,trace_id,span_id" {
			return errors.New("invalid diagnosis storage physical key")
		}
	}
	return nil
}

func (ep *endpoint) handleDiagnosisStorage(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	keys := r.Header.Values(diagnosisKeyHeader)
	if len(keys) != 1 || ep.diagnosisKey == "" || subtle.ConstantTimeCompare([]byte(keys[0]), []byte(ep.diagnosisKey)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	s := ep.storage
	var ready int
	err := ep.db.QueryRowContext(r.Context(), "SELECT 1 FROM "+tableName(s.Prefix, "diagnosis_storage")+" WHERE id=1 AND ready=TRUE AND schema_version=? AND storage_mode=? AND installation_id=?", s.SchemaVersion, s.Mode, s.InstallationID).Scan(&ready)
	if err != nil || (s.Mode == diagnosisSplit && s.validate(r.Context(), ep.db) != nil) {
		http.Error(w, "diagnosis storage unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s)
}
