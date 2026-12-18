package engine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	_ "github.com/pingcap/tidb/pkg/parser/test_driver"

	"xdts.io/mysql/internal/iproto"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

type ddlTable struct{ schema, name string }

func (t ddlTable) key() string                    { return t.schema + "." + t.name }
func (t ddlTable) qualifiedName() (string, error) { return qualifiedTableName(t.schema, t.name) }

type ddlStatement struct {
	node   ast.StmtNode
	kind   string
	tables []ddlTable
}

// ddlSession keeps metadata inspection and execution on the connection
// holding the DDL ownership lock. It is local to one loadDDLStrict invocation.
type ddlSession struct{ conn *sql.Conn }

// restoreFlags renders a statement for a MySQL target. The lexer has already resolved the
// escapes in the string literals it read, so a backslash in a literal's value stands for
// itself and has to be written doubled; the target reads a single one as the start of an
// escape sequence.
const restoreFlags = format.DefaultRestoreFlags | format.RestoreStringEscapeBackslash

type ddlTableMapper struct{ names map[string]ddlTable }

// Enter replaces table names according to the worker's compiled mapping.
func (v *ddlTableMapper) Enter(node ast.Node) (ast.Node, bool) {
	if t, ok := node.(*ast.TableName); ok {
		if mapped, found := v.names[t.Schema.O+"."+t.Name.O]; found {
			t.Schema = ast.NewCIStr(mapped.schema)
			t.Name = ast.NewCIStr(mapped.name)
		}
	}
	return node, false
}

// Leave completes traversal without changing the mapped node.
func (v *ddlTableMapper) Leave(node ast.Node) (ast.Node, bool) { return node, true }
func (e *Engine) transformDDL(event *datav1alpha1.RowEvent, pair *runtimev1alpha1.PairConfig) (*datav1alpha1.RowEvent, error) {
	event = iproto.CloneMessage(event)
	if !e.config.Pipeline.Parameters.SyncDdl {
		return event, errors.New("ddl synchronization is disabled")
	}
	if len(pair.Pair.Columns) > 0 {
		return event, errors.New("ddl with column filtering requires explicit migration")
	}
	stmt, err := parseDDL(event.Sql, event.Schema)
	if err != nil {
		return event, err
	}
	for _, table := range stmt.tables {
		if strings.HasPrefix(strings.ToLower(table.name), "xdts_") {
			return event, errors.New("ddl must not modify internal tables")
		}
	}
	if create, ok := stmt.node.(*ast.CreateTableStmt); ok {
		for _, constraint := range create.Constraints {
			if constraint.Tp == ast.ConstraintForeignKey {
				return event, errors.New("ddl foreign keys require explicit migration")
			}
		}
	}
	if alter, ok := stmt.node.(*ast.AlterTableStmt); ok {
		for _, spec := range alter.Specs {
			switch spec.Tp {
			case ast.AlterTableOption, ast.AlterTableAddColumns, ast.AlterTableAddConstraint, ast.AlterTableDropColumn, ast.AlterTableDropPrimaryKey, ast.AlterTableDropIndex, ast.AlterTableModifyColumn, ast.AlterTableChangeColumn, ast.AlterTableRenameColumn, ast.AlterTableAlterColumn, ast.AlterTableLock, ast.AlterTableAlgorithm, ast.AlterTableRenameIndex:
			default:
				return event, errors.New("ddl alteration requires explicit migration")
			}
			for _, option := range spec.Options {
				if option.Tp == ast.TableOptionAutoIncrement {
					return event, errors.New("ddl auto increment reset requires explicit migration")
				}
			}
			if spec.Constraint != nil && spec.Constraint.Tp == ast.ConstraintForeignKey {
				return event, errors.New("ddl foreign keys require explicit migration")
			}
		}
	}
	names := make(map[string]ddlTable)
	for _, table := range stmt.tables {
		id, selectErr := e.sourceRules.SelectSource(table.schema, table.name)
		if selectErr != nil {
			return event, selectErr
		}
		if id == "" || id != pair.Pair.Id {
			return event, errors.New("ddl crosses mapping rule boundaries; explicit migration is required")
		}
		schema, name, mapErr := e.mappings[pair.Pair.Id].MapNames(table.schema, table.name)
		if mapErr != nil {
			return event, mapErr
		}
		target := ddlTable{schema: schema, name: name}
		if strings.HasPrefix(strings.ToLower(target.name), "xdts_") {
			return event, errors.New("ddl target uses reserved xdts prefix")
		}
		names[table.key()] = target
	}
	if len(stmt.tables) == 2 && names[stmt.tables[0].key()] == names[stmt.tables[1].key()] {
		return event, errors.New("ddl rename maps both tables to one target")
	}
	stmt.node.Accept(&ddlTableMapper{names: names})
	event.Sql, err = restoreDDL(stmt.node)
	event.Schema = names[stmt.tables[0].key()].schema
	event.Table = names[stmt.tables[0].key()].name
	return event, err
}
func (s *ddlSession) readTableFingerprint(ctx context.Context, table ddlTable) (string, error) {
	q, err := table.qualifiedName()
	if err != nil {
		return "", err
	}
	var name, definition string
	if err = s.conn.QueryRowContext(ctx, "SHOW CREATE TABLE "+q).Scan(&name, &definition); err != nil {
		var count int
		if check := s.conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", table.schema, table.name).Scan(&count); check == nil && count == 0 {
			return "absent", nil
		}
		return "", errors.New("ddl table metadata unavailable")
	}
	stmt, err := parseDDL(definition, table.schema)
	if err != nil {
		return "", err
	}
	create, ok := stmt.node.(*ast.CreateTableStmt)
	if !ok {
		return "", errors.New("ddl metadata is not a table")
	}
	create.Table.Schema = ast.NewCIStr("")
	create.Table.Name = ast.NewCIStr("_table_")
	create.TemporaryKeyword = ast.TemporaryNone
	options := create.Options[:0]
	for _, option := range create.Options {
		if option.Tp != ast.TableOptionAutoIncrement {
			options = append(options, option)
		}
	}
	create.Options = options
	normalized, err := restoreDDL(create)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(normalized))
	return hex.EncodeToString(sum[:]), nil
}
func (s *ddlSession) tableStateDigest(ctx context.Context, tables []ddlTable, truncated bool, overrides map[string]string) (string, error) {
	states := make([]string, 0, len(tables))
	for _, table := range tables {
		fingerprint, exists := overrides[table.key()]
		var err error
		if !exists {
			fingerprint, err = s.readTableFingerprint(ctx, table)
			if err != nil {
				return "", err
			}
		}
		if truncated && fingerprint != "absent" {
			count := int64(0)
			if !exists {
				q, _ := table.qualifiedName()
				if err = s.conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+q).Scan(&count); err != nil {
					return "", errors.New("ddl truncate state unavailable")
				}
			}
			fingerprint += fmt.Sprintf("/rows=%d", count)
		}
		states = append(states, table.key()+"="+fingerprint)
	}
	sort.Strings(states)
	sum := sha256.Sum256([]byte(strings.Join(states, "\n")))
	return hex.EncodeToString(sum[:]), nil
}
func (s *ddlSession) predictTableFingerprints(ctx context.Context, stmt ddlStatement) (map[string]string, error) {
	first := stmt.tables[0]
	current, err := s.readTableFingerprint(ctx, first)
	if err != nil {
		return nil, err
	}
	expected := make(map[string]string)
	switch stmt.kind {
	case "drop":
		expected[first.key()] = "absent"
		return expected, nil
	case "truncate":
		if current == "absent" {
			return nil, errors.New("ddl truncate source table missing")
		}
		expected[first.key()] = current
		return expected, nil
	case "rename":
		if current == "absent" {
			return nil, errors.New("ddl rename source table missing")
		}
		destination, readErr := s.readTableFingerprint(ctx, stmt.tables[1])
		if readErr != nil {
			return nil, readErr
		}
		if destination != "absent" {
			return nil, errors.New("ddl rename destination already exists")
		}
		expected[first.key()] = "absent"
		expected[stmt.tables[1].key()] = current
		return expected, nil
	}
	if stmt.kind == "create" && stmt.node.(*ast.CreateTableStmt).IfNotExists && current != "absent" {
		expected[first.key()] = current
		return expected, nil
	}
	if stmt.kind == "alter" {
		var constraints int
		if err = s.conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA=? AND TABLE_NAME=?", first.schema, first.name).Scan(&constraints); err != nil {
			return nil, errors.New("ddl foreign key inspection failed")
		}
		if constraints > 0 {
			return nil, errors.New("ddl alter on foreign key tables requires explicit migration")
		}
	}
	// CREATE and ALTER have server-dependent postconditions. Never issue
	// auxiliary DDL. An unresolved commit requires operator reconciliation.
	return nil, nil
}

// loadDDLStrict journals intent before MySQL's implicit commit. A replay completes a
// receipt only when the observed schema agrees with the predicted postcondition.
func (e *Engine) loadDDLStrict(ctx context.Context, batch string, event *datav1alpha1.RowEvent, source *corev1alpha1.DataSource) error {
	db, err := e.databases.Open(source)
	if err != nil {
		return err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return errors.New("ddl target connection failed")
	}
	defer conn.Close()
	session := ddlSession{conn: conn}
	digest := sha256.Sum256([]byte(e.config.Pipeline.Id))
	lock := "xdts.ddl." + hex.EncodeToString(digest[:24])
	var acquired sql.NullInt64
	if err = conn.QueryRowContext(ctx, "SELECT GET_LOCK(?,10)", lock).Scan(&acquired); err != nil || !acquired.Valid || acquired.Int64 != 1 {
		return errors.New("ddl target ownership unavailable")
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, _ = conn.ExecContext(cleanup, "SELECT RELEASE_LOCK(?)", lock)
	}()
	stmt, err := parseDDL(event.Sql, event.Schema)
	if err != nil {
		return err
	}
	statementSum := sha256.Sum256([]byte(event.Sql))
	statementHash := hex.EncodeToString(statementSum[:])
	var journal ddlJournalRecord
	found, err := e.loadRecord("ddl-journal", batch, &journal)
	if err != nil {
		return errors.New("ddl journal read failed")
	}
	if found && journal.StatementHash != statementHash {
		return errors.New("ddl batch identity reused with different statement or intent")
	}
	before, after, server := journal.BeforeHash, journal.AfterHash, journal.Server
	if found && journal.Completed {
		return nil
	}
	current, readErr := session.tableStateDigest(ctx, stmt.tables, stmt.kind == "truncate", nil)
	if readErr != nil {
		return readErr
	}
	if found {
		if after == "" {
			return errors.New("DDL_OUTCOME_UNKNOWN: verify target before resuming")
		}
		if current == after {
			return e.persistDDLJournal(batch, statementHash, before, after, server, true)
		}
		if stmt.kind == "truncate" || stmt.kind == "drop" {
			// A disconnected session can still be waiting for a metadata lock. Reacquiring the pipeline
			// lock rules out a late execution only on the original server. Retry destructive DDL only if
			// the table there still matches the recorded precondition.
			if current != before || !session.isServer(ctx, server) {
				return errors.New("incomplete destructive ddl intent is ambiguous; manual resolution required")
			}
		} else if current != before {
			return errors.New("ddl recovery found unexpected target schema; migration required")
		}
	} else {
		before = current
		predicted, predictErr := session.predictTableFingerprints(ctx, stmt)
		if predictErr != nil {
			return predictErr
		}
		if predicted != nil {
			after, err = session.tableStateDigest(ctx, stmt.tables, stmt.kind == "truncate", predicted)
		}
		if err != nil {
			return err
		}
		server = session.serverIdentity(ctx)
	}
	if err = e.persistDDLJournal(batch, statementHash, before, after, server, false); err != nil {
		return err
	}
	query, err := restoreDDL(stmt.node)
	if err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, query)
	if err != nil {
		// A server rejection is skippable only if the original table still has
		// the exact precondition. Lost connections and ambiguous effects stop.
		if code, ok := skippableDDLErrorCode(err); ok && ctx.Err() == nil {
			unchanged, checkErr := session.tableStateDigest(ctx, stmt.tables, stmt.kind == "truncate", nil)
			if checkErr == nil && unchanged == before {
				return &rejectedDDLError{code: code}
			}
		}
		return newDatabaseOperationError("target ddl execution failed", err)
	}
	actual, err := session.tableStateDigest(ctx, stmt.tables, stmt.kind == "truncate", nil)
	if err != nil {
		return err
	}
	if after != "" && actual != after {
		return errors.New("target ddl postcondition mismatch")
	}
	return e.persistDDLJournal(batch, statementHash, before, actual, server, true)
}

// serverIdentity is the UUID that the target server gives itself, or "" when it gives none.
func (s *ddlSession) serverIdentity(ctx context.Context) string {
	var identity sql.NullString
	if err := s.conn.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&identity); err != nil || !identity.Valid {
		return ""
	}
	return identity.String
}

// isServer reports whether the target server is the one that has the recorded identity. A server
// that gives none, or a journal that records none, is not.
func (s *ddlSession) isServer(ctx context.Context, recorded string) bool {
	return recorded != "" && s.serverIdentity(ctx) == recorded
}

// persistDDLJournal records the DDL outcome separately from the implicit MySQL commit.
func (e *Engine) persistDDLJournal(batch, hash, before, after, server string, completed bool) error {
	var recorded ddlJournalRecord
	found, err := e.loadRecord("ddl-journal", batch, &recorded)
	if err != nil {
		return errors.New("ddl intent persistence failed")
	}
	if found && (recorded.StatementHash != hash || recorded.BeforeHash != before || recorded.AfterHash != after && !(completed && !recorded.Completed && recorded.AfterHash == "")) {
		return errors.New("ddl journal intent mismatch")
	}
	if found && (recorded.Completed || !completed) {
		return nil
	}
	if found {
		// The server that took the intent is the one the journal names, whichever server completes it.
		server = recorded.Server
	}
	if err = e.saveRecord("ddl-journal", batch, ddlJournalRecord{StatementHash: hash, BeforeHash: before, AfterHash: after, Completed: completed, Server: server}); err != nil {
		return errors.New("ddl intent persistence failed")
	}
	return nil
}

// sourceDDL identifies transaction boundaries. When DDL replication is enabled, an
// unrecognized change that may affect a replicated table requires manual migration.
func (e *Engine) sourceDDL(query, schema string) (bool, error) {
	node, err := parser.New().ParseOneStmt(query, "", "")
	if err == nil {
		_, ok := node.(ast.DDLNode)
		return ok, nil
	}
	tables, tableDDL := unparsedTableDDL(query, schema)
	if !tableDDL {
		return false, nil
	}
	replicated := len(tables) == 0
	var affected ddlTable
	for _, table := range tables {
		if strings.HasPrefix(strings.ToLower(table.name), "xdts_") {
			continue
		}
		id, selectErr := e.sourceRules.SelectSource(table.schema, table.name)
		if selectErr != nil {
			return false, selectErr
		}
		if id != "" {
			replicated, affected = true, table
			break
		}
	}
	if !replicated {
		return false, nil
	}
	if !e.config.Pipeline.Parameters.SyncDdl {
		return true, nil
	}
	slog.Warn("source ddl could not be parsed", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("namespace", affected.schema), slog.String("table", affected.name))
	return false, errors.New("source ddl could not be parsed; explicit migration is required")
}

// replicatesSchema reports whether a source schema holds, or may hold, tables that the
// pipeline replicates.
func (e *Engine) replicatesSchema(schema string) bool {
	for _, plan := range e.mappings {
		if plan.MatchesSourceSchema(schema) {
			return true
		}
	}
	return false
}

func (e *Engine) sourceDDLEvents(query, schema string, at time.Time) ([]*datav1alpha1.RowEvent, error) {
	// The statement is carried as the binlog has it, in the character set of the session that
	// ran it. One that is not valid UTF-8 cannot be encoded into a batch.
	if !utf8.ValidString(query) {
		return nil, errors.New("source ddl is not valid utf-8; transcoding is not supported")
	}
	node, err := parser.New().ParseOneStmt(query, "", "")
	if err != nil {
		return nil, errors.New("source ddl parsing failed")
	}
	// DDL for a whole database has no table to be mapped. Dropping one drops all of its
	// tables, which the target keeps unless it is migrated; creating or altering one
	// changes only what new tables are given by default.
	switch database := node.(type) {
	case *ast.DropDatabaseStmt:
		if e.replicatesSchema(database.Name.O) {
			return nil, errors.New("ddl drop database requires explicit migration")
		}
	case *ast.AlterDatabaseStmt:
		e.warnDatabaseDDLIgnored("alter database", database.Name.O)
	case *ast.CreateDatabaseStmt:
		e.warnDatabaseDDLIgnored("create database", database.Name.O)
	}
	tables := modifiedDDLTables(node, schema)
	selected := ""
	for _, table := range tables {
		if strings.HasPrefix(strings.ToLower(table.name), "xdts_") {
			continue
		}
		id, selectErr := e.sourceRules.SelectSource(table.schema, table.name)
		if selectErr != nil {
			return nil, selectErr
		}
		if id != "" {
			selected = id
			break
		}
	}
	if selected == "" {
		return nil, nil
	}
	stmt, err := parseDDL(query, schema)
	if err != nil {
		return nil, err
	}
	for _, table := range stmt.tables {
		id, selectErr := e.sourceRules.SelectSource(table.schema, table.name)
		if selectErr != nil {
			return nil, selectErr
		}
		if id == "" || id != selected {
			return nil, errors.New("ddl crosses mapping rule boundaries; explicit migration is required")
		}
	}
	first := stmt.tables[0]
	return []*datav1alpha1.RowEvent{{PairId: selected, Kind: "ddl", Schema: first.schema, Table: first.name, Sql: query, At: metav1.Timestamp(at)}}, nil
}

// warnDatabaseDDLIgnored says that a statement for a database that holds replicated
// tables is not carried to the target.
func (e *Engine) warnDatabaseDDLIgnored(statement, schema string) {
	if e.replicatesSchema(schema) {
		slog.Warn("source database ddl not replicated", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("statement", statement), slog.String("namespace", schema))
	}
}

func parseDDL(query, defaultSchema string) (ddlStatement, error) {
	node, err := parser.New().ParseOneStmt(query, "", "")
	if err != nil {
		return ddlStatement{}, errors.New("invalid ddl statement")
	}
	stmt := ddlStatement{node: node}
	add := func(t *ast.TableName) error {
		if t == nil {
			return errors.New("ddl table missing")
		}
		if t.Schema.O == "" {
			t.Schema = ast.NewCIStr(defaultSchema)
		}
		if !metav1.ValidIdentifier(t.Schema.O) || !metav1.ValidIdentifier(t.Name.O) {
			return errors.New("invalid ddl table")
		}
		stmt.tables = append(stmt.tables, ddlTable{t.Schema.O, t.Name.O})
		return nil
	}
	switch n := node.(type) {
	case *ast.CreateTableStmt:
		stmt.kind = "create"
		if n.Select != nil || n.ReferTable != nil || n.TemporaryKeyword != ast.TemporaryNone {
			return stmt, errors.New("ddl create select, like or temporary requires explicit migration")
		}
		err = add(n.Table)
	case *ast.AlterTableStmt:
		stmt.kind = "alter"
		err = add(n.Table)
		for _, spec := range n.Specs {
			if spec.NewTable != nil {
				return stmt, errors.New("use standalone rename table for ddl replication")
			}
		}
	case *ast.CreateIndexStmt:
		stmt.kind = "alter"
		err = add(n.Table)
	case *ast.DropIndexStmt:
		stmt.kind = "alter"
		err = add(n.Table)
	case *ast.DropTableStmt:
		stmt.kind = "drop"
		if len(n.Tables) != 1 || n.IsView {
			return stmt, errors.New("ddl requires one base table")
		}
		err = add(n.Tables[0])
	case *ast.RenameTableStmt:
		stmt.kind = "rename"
		if len(n.TableToTables) != 1 {
			return stmt, errors.New("ddl rename requires one table")
		}
		if err = add(n.TableToTables[0].OldTable); err == nil {
			err = add(n.TableToTables[0].NewTable)
		}
	case *ast.TruncateTableStmt:
		stmt.kind = "truncate"
		err = add(n.Table)
	default:
		return stmt, errors.New("unsupported ddl statement")
	}
	return stmt, err
}

// restoreDDL renders a parsed statement as the text sent to the target, and hashed into
// the table fingerprints.
func restoreDDL(node ast.Node) (string, error) {
	var b strings.Builder
	err := node.Restore(format.NewRestoreCtx(restoreFlags, &b))
	if err != nil {
		return "", errors.New("ddl rendering failed")
	}
	return b.String(), nil
}

func ddlBatchIdentity(batch, pair string) string {
	sum := sha256.Sum256([]byte(batch + "/" + pair))
	return hex.EncodeToString(sum[:])
}

func modifiedDDLTables(node ast.StmtNode, schema string) []ddlTable {
	tables := make([]ddlTable, 0)
	add := func(table *ast.TableName) {
		if table == nil {
			return
		}
		ns := table.Schema.O
		if ns == "" {
			ns = schema
		}
		tables = append(tables, ddlTable{ns, table.Name.O})
	}
	switch n := node.(type) {
	case *ast.CreateTableStmt:
		add(n.Table)
	case *ast.AlterTableStmt:
		add(n.Table)
	case *ast.DropTableStmt:
		for _, t := range n.Tables {
			add(t)
		}
	case *ast.RenameTableStmt:
		for _, pair := range n.TableToTables {
			add(pair.OldTable)
			add(pair.NewTable)
		}
	case *ast.TruncateTableStmt:
		add(n.Table)
	case *ast.CreateIndexStmt:
		add(n.Table)
	case *ast.DropIndexStmt:
		add(n.Table)
	}
	return tables
}
