package server

import (
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/miniflakedb/miniflake/internal/binding"
	"github.com/miniflakedb/miniflake/internal/orchestrator"
	"github.com/miniflakedb/miniflake/internal/session"
)

// sessionIDCounter avoids collisions on concurrent logins. Snowflake clients
// dedupe sessions by SessionID; a time.UnixMilli()%100k value (the prior
// derivation) collides under load.
var sessionIDCounter uint64

// QueryEngine is the interface the server uses to execute SQL. It matches the
// signatures of internal/engine.Engine so that package never needs to be
// imported here.
type QueryEngine interface {
	Execute(ctx context.Context, sql string, args ...interface{}) ([]string, [][]interface{}, error)
	ExecNoResult(ctx context.Context, sql string, args ...interface{}) (int64, error)
}

// Server is the HTTP front-end that speaks the Snowflake wire protocol.
type Server struct {
	engine       QueryEngine
	orchestrator *orchestrator.Orchestrator
	sessionMgr   *session.Manager
	host         string
	port         int
	stageDir     string

	results *resultStore

	httpServer *http.Server
	tlsConfig  *tls.Config
	certPath   string

	// stateMu gates access to shared MiniFlake state the same way ministack
	// serializes /_ministack/reset: exclusive Lock for reset, RLock for every
	// other request so a wipe never overlaps with a query.
	stateMu sync.RWMutex
}

// New creates a Server. Call ListenAndServe to start it.
// If orch is non-nil, query handling goes through the orchestrator.
func New(engine QueryEngine, sessionMgr *session.Manager, host string, port int, stageDir string, orch ...*orchestrator.Orchestrator) *Server {
	s := &Server{
		engine:     engine,
		sessionMgr: sessionMgr,
		host:       host,
		port:       port,
		stageDir:   stageDir,
		results:    newResultStore(maxStoredResults),
	}
	if len(orch) > 0 && orch[0] != nil {
		s.orchestrator = orch[0]
	}

	mux := http.NewServeMux()

	// Snowflake wire-protocol routes.
	mux.HandleFunc("/session/v1/login-request", s.handleLogin)
	mux.HandleFunc("/session/token-request", s.handleTokenRefresh)
	mux.HandleFunc("/session/authenticator-request", s.handleAuthenticator)
	mux.HandleFunc("/session", s.handleSession) // DELETE = logout
	mux.HandleFunc("/queries/v1/query-request", s.handleQueryRequest)
	mux.HandleFunc("/queries/v1/abort-request", s.handleAbortRequest)
	mux.HandleFunc("/monitoring/queries/", s.handleQueryStatus)
	// GET /queries/{queryId}/result — fetch a finished query's result by ID
	// (getResultsFromQueryId in Node, get_results_from_sfqid in Python,
	// and the driver's own refresh after a failure without sqlState).
	mux.HandleFunc("/queries/", s.handleQueryResult)

	// SQL API v2.
	mux.HandleFunc("/api/v2/statements", s.handleV2Statements)
	mux.HandleFunc("/api/v2/statements/", s.handleV2StatementsID)

	// Telemetry (stub — gosnowflake sends telemetry data here).
	mux.HandleFunc("/telemetry/send", s.handleTelemetry)
	mux.HandleFunc("/session/heartbeat", s.handleHeartbeat)

	// Snowpipe REST ingest.
	mux.HandleFunc("/v1/data/pipes/", s.handleSnowpipeIngest)

	// Internal.
	mux.HandleFunc("/_miniflake/health", s.handleHealth)
	mux.HandleFunc("/_miniflake/reset", s.handleReset)

	s.httpServer = &http.Server{
		Addr:    fmt.Sprintf("%s:%d", host, port),
		Handler: withDecompressedBody(s.withStateLock(mux)),
	}

	return s
}

// withDecompressedBody transparently inflates request bodies that arrive with
// Content-Encoding: gzip, so every handler can decode r.Body directly.
//
// The Snowflake drivers compress the bodies they send. snowflake-connector-python
// gzips every request, including the initial login-request, so without this the
// handlers hand a gzip stream to json.Decode and the driver never gets past
// authentication. gosnowflake does not compress by default, which is why the
// integration suite did not catch it.
func withDecompressedBody(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body == nil || !hasGzipEncoding(r.Header.Get("Content-Encoding")) {
			next.ServeHTTP(w, r)
			return
		}

		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			errorResponse(w, http.StatusBadRequest, "400", "invalid request body")
			return
		}
		defer zr.Close()

		// Keep the original Closer so the underlying connection is released.
		r.Body = gzipBody{Reader: zr, Closer: r.Body}
		// The body is no longer encoded and its length is now unknown; leaving
		// these set would misdescribe what handlers read.
		r.Header.Del("Content-Encoding")
		r.Header.Del("Content-Length")
		r.ContentLength = -1

		next.ServeHTTP(w, r)
	})
}

// gzipBody pairs the inflating reader with the original body's Closer.
type gzipBody struct {
	io.Reader
	io.Closer
}

// hasGzipEncoding reports whether a Content-Encoding header selects gzip.
// The header is a comma-separated list and is case-insensitive.
func hasGzipEncoding(header string) bool {
	for _, enc := range strings.Split(header, ",") {
		if strings.EqualFold(strings.TrimSpace(enc), "gzip") {
			return true
		}
	}
	return false
}

// withStateLock wraps the serve mux so POST /_miniflake/reset takes an
// exclusive lock while every other request (except health) takes a shared
// one. Health stays unlocked so liveness checks still work during a wipe.
// Non-POST methods on /_miniflake/reset do not take the exclusive lock
// (they only need to return 405).
func (s *Server) withStateLock(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_miniflake/health":
			next.ServeHTTP(w, r)
			return
		case "/_miniflake/reset":
			if r.Method != http.MethodPost {
				next.ServeHTTP(w, r)
				return
			}
			s.stateMu.Lock()
			defer s.stateMu.Unlock()
			next.ServeHTTP(w, r)
			return
		default:
			s.stateMu.RLock()
			defer s.stateMu.RUnlock()
			next.ServeHTTP(w, r)
		}
	})
}

// ListenAndServe starts the server (blocking). When TLS is enabled (see
// EnableTLS) it accepts HTTPS and plain HTTP on the same port; otherwise it
// serves plain HTTP only.
func (s *Server) ListenAndServe() error {
	ln, err := net.Listen("tcp", s.httpServer.Addr)
	if err != nil {
		return err
	}
	if s.tlsConfig != nil {
		ln = &autoListener{Listener: ln, tlsConfig: s.tlsConfig}
	}
	return s.httpServer.Serve(ln)
}

// Shutdown gracefully shuts down the server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}

// ---------------------------------------------------------------------------
// Request / response types
// ---------------------------------------------------------------------------

// queryFailure maps an execution error to the Snowflake error code, message
// and response data for a FAILED_WITH_ERROR query. Errors without a specific
// Snowflake equivalent fall back to the generic 002043.
//
// Every failure carries a sqlState, as Snowflake's do. Drivers depend on it:
// snowflake-sdk (Node.js) treats a failure without sqlState as possibly
// transient, refetches it through /queries/{id}/result and replaces the
// message with "Request to Snowflake failed.".
func queryFailure(err error, queryID, sqlText string) (code, msg string, data map[string]interface{}) {
	code, msg, sqlState := mapEngineError(err)
	data = map[string]interface{}{
		"queryId":     queryID,
		"queryStatus": "FAILED_WITH_ERROR",
		"sqlText":     sqlText,
		"sqlState":    sqlState,
	}
	return code, msg, data
}

// engineErrorMappings maps DuckDB error text to the Snowflake error code and
// SQLSTATE of the matching Snowflake failure. First match wins. The message
// is kept (it names the object, and DuckDB's "Did you mean" hint is useful),
// except where Snowflake's own wording is fixed (division by zero).
var engineErrorMappings = []struct {
	match          []string // all must be present
	code, sqlState string
	message        string // "" keeps the engine's message
}{
	{[]string{"Division by zero"}, "100051", "22012", "Division by zero"},
	{[]string{"Parser Error"}, "001003", "42000", ""},
	// Object 'X' does not exist or not authorized.
	{[]string{"Catalog Error", "Table with name", "does not exist"}, "002003", "42S02", ""},
	{[]string{"Catalog Error", "View with name", "does not exist"}, "002003", "42S02", ""},
	{[]string{"Catalog Error", "Schema with name", "does not exist"}, "002003", "02000", ""},
	// Unknown function X / Unknown user-defined function X.
	{[]string{"Catalog Error", "Function with name", "does not exist"}, "002140", "42601", ""},
	{[]string{"Catalog Error", "Macro Function with name", "does not exist"}, "002140", "42601", ""},
	// invalid identifier 'X'
	{[]string{"Binder Error", "Referenced column", "not found"}, "000904", "42000", ""},
	{[]string{"Constraint Error", "NOT NULL constraint"}, "100072", "22000", ""},
	{[]string{"Conversion Error"}, "100038", "22018", ""},
	{[]string{"Out of Range Error"}, "100046", "22003", ""},
}

func mapEngineError(err error) (code, msg, sqlState string) {
	var sfErr *orchestrator.SnowflakeError
	if errors.As(err, &sfErr) {
		return sfErr.Code, sfErr.Message, sfErr.SQLState
	}
	msg = err.Error()
	for _, m := range engineErrorMappings {
		matched := true
		for _, sub := range m.match {
			if !strings.Contains(msg, sub) {
				matched = false
				break
			}
		}
		if matched {
			if m.message != "" {
				msg = m.message
			}
			return m.code, msg, m.sqlState
		}
	}
	// Anything else is reported as a generic SQL compilation failure.
	return "002043", msg, "42000"
}

// isQueryStatement reports whether sql is a read-only statement that is safe
// to run for describe-only requests.
func isQueryStatement(sql string) bool {
	upper := strings.ToUpper(strings.TrimSpace(sql))
	for _, p := range []string{"SELECT", "WITH", "SHOW", "DESC ", "DESCRIBE", "EXPLAIN", "LIST"} {
		if strings.HasPrefix(upper, p) {
			return true
		}
	}
	return false
}

// Snowflake statement type ids (see the drivers' SFStatementType).
const (
	stmtSelect      int64 = 0x1000
	stmtInsert      int64 = 0x3100
	stmtUpdate      int64 = 0x3200
	stmtDelete      int64 = 0x3300
	stmtMerge       int64 = 0x3400
	stmtCopy        int64 = 0x3600
	stmtAlterSess   int64 = 0x4100
	stmtUse         int64 = 0x4300
	stmtShow        int64 = 0x4400
	stmtDescribe    int64 = 0x4500
	stmtTransaction int64 = 0x5000
	stmtDDL         int64 = 0x6000
)

// statementTypeID classifies sql by its leading keyword. Statements it does
// not recognise return 0 (UNKNOWN), which drivers treat as returning rows.
func statementTypeID(sql string) int64 {
	words := strings.Fields(strings.ToUpper(sql))
	if len(words) == 0 {
		return 0
	}
	first := strings.TrimRight(words[0], ";(")
	switch first {
	case "SELECT", "WITH":
		return stmtSelect
	case "INSERT":
		return stmtInsert
	case "UPDATE":
		return stmtUpdate
	case "DELETE":
		return stmtDelete
	case "MERGE":
		return stmtMerge
	case "COPY":
		return stmtCopy
	case "SHOW":
		return stmtShow
	case "DESC", "DESCRIBE":
		return stmtDescribe
	case "BEGIN", "START", "COMMIT", "ROLLBACK":
		return stmtTransaction
	case "CREATE", "DROP", "ALTER", "TRUNCATE", "UNDROP", "COMMENT", "GRANT", "REVOKE":
		if first == "ALTER" && len(words) > 1 && words[1] == "SESSION" {
			return stmtAlterSess
		}
		return stmtDDL
	case "USE":
		if len(words) > 1 {
			switch words[1] {
			case "DATABASE":
				return stmtUse + 1
			case "SCHEMA":
				return stmtUse + 2
			case "WAREHOUSE":
				return stmtUse + 3
			}
		}
		return stmtUse
	}
	return 0
}

func (s *Server) writeBindFailure(w http.ResponseWriter, queryID, sqlText, sqlState, msg string) {
	code := "000008"
	s.writeQueryResponse(w, queryID, snowflakeResponse{
		Data:    map[string]interface{}{"queryId": queryID, "queryStatus": "FAILED_WITH_ERROR", "sqlText": sqlText, "sqlState": sqlState},
		Code:    &code,
		Message: &msg,
		Success: false,
	})
}

// writeQueryFailure answers a failed query-request and keeps the failure so
// /queries/{id}/result and /monitoring/queries/{id} can report it.
func (s *Server) writeQueryFailure(w http.ResponseWriter, queryID, sqlText string, err error) {
	code, msg, data := queryFailure(err, queryID, sqlText)
	s.writeQueryResponse(w, queryID, snowflakeResponse{
		Data:    data,
		Code:    &code,
		Message: &msg,
		Success: false,
	})
}

// writeQueryResponse writes a query-request answer and stores it under its
// query ID.
func (s *Server) writeQueryResponse(w http.ResponseWriter, queryID string, resp snowflakeResponse) {
	if s.results != nil {
		s.results.put(queryID, resp)
	}
	writeJSON(w, http.StatusOK, resp)
}

type snowflakeResponse struct {
	Data    interface{} `json:"data"`
	Code    *string     `json:"code"`
	Message *string     `json:"message"`
	Success bool        `json:"success"`
}

type loginRequestBody struct {
	Data struct {
		LoginName     string `json:"LOGIN_NAME"`
		Password      string `json:"PASSWORD"`
		AccountName   string `json:"ACCOUNT_NAME"`
		DatabaseName  string `json:"DATABASE_NAME"`
		SchemaName    string `json:"SCHEMA_NAME"`
		WarehouseName string `json:"WAREHOUSE_NAME"`
	} `json:"data"`
}

type loginResponseData struct {
	Token               string               `json:"token"`
	MasterToken         string               `json:"masterToken"`
	SessionID           int64                `json:"sessionId"`
	MasterValidityInSec int                  `json:"masterValidityInSeconds"`
	DisplayUserName     string               `json:"displayUserName"`
	ServerVersion       string               `json:"serverVersion"`
	SessionInfo         loginSessionInfo     `json:"sessionInfo"`
	Parameters          []nameValueParameter `json:"parameters"`
}

type queryRequestBody struct {
	SQLText             string                     `json:"sqlText"`
	AsyncExec           bool                       `json:"asyncExec"`
	SequenceID          int                        `json:"sequenceId"`
	QuerySubmissionTime int64                      `json:"querySubmissionTime"`
	Bindings            map[string]binding.Binding `json:"bindings,omitempty"`
	BindStage           string                     `json:"bindStage,omitempty"`
	DescribeOnly        bool                       `json:"describeOnly,omitempty"`
}

type rowTypeField struct {
	Name string `json:"name"`
	Type string `json:"type"`
	// Length, Precision, Scale and ByteLength are pointers with no omitempty
	// so a nil value marshals to JSON null rather than dropping the key.
	// Strict drivers (snowflake-connector-python's ResultMetadata.from_column)
	// read col["length"], col["precision"] and col["scale"] by direct key
	// access, so the keys must always be present; null is accepted, a missing
	// key is a KeyError. gosnowflake is unaffected either way (it unmarshals
	// these into int64, and JSON null into a Go int is a no-op).
	Length     *int `json:"length"`
	Precision  *int `json:"precision"`
	Scale      *int `json:"scale"`
	ByteLength *int `json:"byteLength"`
	Nullable   bool `json:"nullable"`
}

type queryResponseData struct {
	QueryID           string          `json:"queryId"`
	SQLText           string          `json:"sqlText"`
	QueryResultFormat string          `json:"queryResultFormat"`
	RowType           []rowTypeField  `json:"rowtype"`
	RowSet            [][]interface{} `json:"rowset"`
	Total             int             `json:"total"`
	Returned          int             `json:"returned"`
	QueryStatus       string          `json:"queryStatus"`
	// StatementTypeID tells drivers whether a statement is a query, DML or
	// DDL. JDBC refuses executeBatch/executeUpdate on UNKNOWN (0), and
	// gosnowflake only reports rows affected for DML ids.
	StatementTypeID    int64 `json:"statementTypeId"`
	ArrayBindSupported bool  `json:"arrayBindSupported,omitempty"`
}

type loginSessionInfo struct {
	DatabaseName  string `json:"databaseName"`
	SchemaName    string `json:"schemaName"`
	WarehouseName string `json:"warehouseName"`
	RoleName      string `json:"roleName"`
}

type nameValueParameter struct {
	Name  string      `json:"name"`
	Value interface{} `json:"value"`
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func errorResponse(w http.ResponseWriter, httpStatus int, code, message string) {
	writeJSON(w, httpStatus, snowflakeResponse{
		Data:    nil,
		Code:    &code,
		Message: &message,
		Success: false,
	})
}

func successResponse(w http.ResponseWriter, data interface{}) {
	writeJSON(w, http.StatusOK, snowflakeResponse{
		Data:    data,
		Code:    nil,
		Message: nil,
		Success: true,
	})
}

// extractToken pulls the session token from the Authorization header.
// Snowflake uses: Authorization: Snowflake Token="<token>"
func extractToken(r *http.Request) string {
	auth := r.Header.Get("Authorization")
	if auth == "" {
		return ""
	}
	// Format: Snowflake Token="xxx"
	const prefix = "Snowflake Token=\""
	idx := strings.Index(auth, prefix)
	if idx < 0 {
		return ""
	}
	rest := auth[idx+len(prefix):]
	end := strings.Index(rest, "\"")
	if end < 0 {
		return rest
	}
	return rest[:end]
}

// generateQueryID creates a unique query identifier in the 8-4-4-4-12
// lowercase-hex UUID layout real Snowflake query IDs use. Drivers validate
// it: snowflake-sdk (Node.js) rejects any other shape client-side before it
// calls getQueryStatus or getResultsFromQueryId.
func generateQueryID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// ---------------------------------------------------------------------------
// Type mapping
// ---------------------------------------------------------------------------

// snowflakeTypeName maps a Go/DuckDB value to the Snowflake type string.
func snowflakeTypeName(v interface{}) string {
	switch v.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return "fixed"
	case float32, float64:
		return "real"
	case bool:
		return "boolean"
	case time.Time:
		return "timestamp_ntz"
	case []byte:
		return "binary"
	default:
		return "text"
	}
}

func intPtr(n int) *int { return &n }

// snowflakeColumnMetadata returns the length/precision/scale/byteLength that a
// Snowflake rowtype entry carries for a given wire type. The values follow
// Snowflake's own conventions: NUMBER reports precision/scale (default 38,0),
// timestamps report scale (fractional-second digits, default 9), VARCHAR and
// BINARY report length/byteLength, and everything else reports null. Callers
// attach these so strict drivers can build their column metadata without a
// KeyError; the exact magnitudes are best-effort, since the type itself is
// inferred from the first row's value rather than a declared column type.
func snowflakeColumnMetadata(typeName string) (length, precision, scale, byteLength *int) {
	switch typeName {
	case "fixed":
		return nil, intPtr(38), intPtr(0), nil
	case "text":
		return intPtr(16777216), nil, nil, intPtr(16777216)
	case "binary":
		return intPtr(8388608), nil, nil, intPtr(8388608)
	case "timestamp_ntz", "timestamp_ltz", "timestamp_tz", "time":
		return nil, intPtr(0), intPtr(9), nil
	default: // real, boolean, date, and anything else
		return nil, nil, nil, nil
	}
}

// cellToString converts a value from the engine into a string for the rowset.
// Snowflake wire format sends dates as epoch days and timestamps as epoch
// seconds with nanosecond fractions. The gosnowflake driver expects this.
func cellToString(v interface{}) string {
	if v == nil {
		return "null"
	}
	switch val := v.(type) {
	case time.Time:
		// Return as epoch seconds with nanosecond precision.
		// The gosnowflake driver parses this based on the type field.
		epoch := val.Unix()
		nanos := val.Nanosecond()
		if nanos == 0 {
			return fmt.Sprintf("%d.000000000", epoch)
		}
		return fmt.Sprintf("%d.%09d", epoch, nanos)
	case []byte:
		return fmt.Sprintf("%x", val)
	case map[string]interface{}, []interface{}:
		// JSON columns (VARIANT / OBJECT / ARRAY) scan into Go maps and slices.
		if b, err := json.Marshal(val); err == nil {
			return string(b)
		}
		return fmt.Sprintf("%v", val)
	case bool:
		// Snowflake wire format encodes booleans as "1"/"0", not "true"/"false".
		// gosnowflake accepts both (strconv.ParseBool), but
		// snowflake-connector-python treats a value as true only if it is "1"
		// or "TRUE", so "true" would silently decode to False.
		if val {
			return "1"
		}
		return "0"
	default:
		return fmt.Sprintf("%v", val)
	}
}

// buildRowSet converts engine rows into the Snowflake-wire-format rowset.
// Per the Snowflake HTTP JSON protocol, every non-null cell is emitted as a
// string (cellToString does the per-type formatting); nulls flow through as
// JSON null so the gosnowflake driver hits its IsNull path correctly.
func buildRowSet(rows [][]interface{}) [][]interface{} {
	return buildRowSetTyped(rows, nil)
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		errorResponse(w, http.StatusMethodNotAllowed, "405", "method not allowed")
		return
	}

	var body loginRequestBody
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		errorResponse(w, http.StatusBadRequest, "400", "invalid request body")
		return
	}

	// gosnowflake passes the connection-level database/schema/warehouse as
	// URL query parameters (?databaseName=...&schemaName=...&warehouse=...)
	// instead of body fields. The body-form is honored too in case any
	// SDK does send them that way — body takes precedence over query.
	q := r.URL.Query()
	database := body.Data.DatabaseName
	if database == "" {
		database = q.Get("databaseName")
	}
	schema := body.Data.SchemaName
	if schema == "" {
		schema = q.Get("schemaName")
	}
	warehouse := body.Data.WarehouseName
	if warehouse == "" {
		warehouse = q.Get("warehouse")
	}

	sess := s.sessionMgr.CreateSession(
		body.Data.LoginName,
		database,
		schema,
		warehouse,
		"SYSADMIN", // default role
	)

	successResponse(w, loginResponseData{
		Token:               sess.Token,
		MasterToken:         sess.ID, // use session ID as master token
		SessionID:           int64(atomic.AddUint64(&sessionIDCounter, 1)),
		MasterValidityInSec: 14400,
		DisplayUserName:     strings.ToUpper(body.Data.LoginName),
		ServerVersion:       "10.37.0", // Snowflake release current as of 2026-10
		SessionInfo: loginSessionInfo{
			DatabaseName:  database,
			SchemaName:    schema,
			WarehouseName: warehouse,
			RoleName:      "SYSADMIN",
		},
		Parameters: loginParameters(),
	})
}

func loginParameters() []nameValueParameter {
	defaults := orchestrator.DefaultSessionParameters()
	out := make([]nameValueParameter, len(defaults))
	for i, p := range defaults {
		out[i] = nameValueParameter{Name: p.Name, Value: p.Value}
	}
	return out
}

func (s *Server) handleTokenRefresh(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		errorResponse(w, http.StatusMethodNotAllowed, "405", "method not allowed")
		return
	}

	token := extractToken(r)
	sess, ok := s.sessionMgr.GetSession(token)
	if !ok {
		errorResponse(w, http.StatusUnauthorized, "390100", "session token is invalid")
		return
	}
	s.sessionMgr.UpdateActivity(token)

	successResponse(w, loginResponseData{
		Token:               sess.Token,
		MasterToken:         sess.ID,
		SessionID:           int64(atomic.AddUint64(&sessionIDCounter, 1)),
		MasterValidityInSec: 14400,
		DisplayUserName:     strings.ToUpper(sess.User),
	})
}

func (s *Server) handleAuthenticator(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		errorResponse(w, http.StatusMethodNotAllowed, "405", "method not allowed")
		return
	}
	// Stub: always succeed.
	successResponse(w, map[string]interface{}{
		"tokenUrl": "",
		"ssoUrl":   "",
		"proofKey": "",
	})
}

func (s *Server) handleSession(w http.ResponseWriter, r *http.Request) {
	// gosnowflake sends DELETE /session?delete=true&requestId=...
	// Accept both DELETE method and ?delete=true query param.
	if r.Method != http.MethodDelete && r.URL.Query().Get("delete") != "true" {
		errorResponse(w, http.StatusMethodNotAllowed, "405", "method not allowed")
		return
	}

	token := extractToken(r)
	if token != "" {
		if sess, ok := s.sessionMgr.GetSession(token); ok && s.orchestrator != nil {
			s.orchestrator.CloseSession(sess.ID)
		}
		s.sessionMgr.DeleteSession(token)
	}
	successResponse(w, nil)
}

func (s *Server) handleQueryRequest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		errorResponse(w, http.StatusMethodNotAllowed, "405", "method not allowed")
		return
	}

	token := extractToken(r)
	if token != "" {
		s.sessionMgr.UpdateActivity(token)
	}

	var body queryRequestBody
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		errorResponse(w, http.StatusBadRequest, "400", "invalid request body")
		return
	}

	sqlText := strings.TrimSpace(body.SQLText)
	if sqlText == "" {
		errorResponse(w, http.StatusBadRequest, "400", "empty SQL text")
		return
	}

	queryID := generateQueryID()
	ctx := r.Context()

	if body.BindStage != "" {
		s.writeBindFailure(w, queryID, sqlText, "0A000", "staged array binding (bindStage) is not supported")
		return
	}

	// Describe-only requests ask for result metadata and must never run the
	// statement. Drivers send them without bind values (e.g. on addBatch).
	execText := sqlText
	if body.DescribeOnly {
		if !isQueryStatement(sqlText) {
			code := "090000"
			s.writeQueryResponse(w, queryID, snowflakeResponse{
				Data: queryResponseData{
					QueryID:            queryID,
					SQLText:            sqlText,
					QueryResultFormat:  "json",
					RowType:            []rowTypeField{},
					RowSet:             [][]interface{}{},
					QueryStatus:        "SUCCESS",
					StatementTypeID:    statementTypeID(sqlText),
					ArrayBindSupported: statementTypeID(sqlText) == stmtInsert,
				},
				Code:    &code,
				Success: true,
			})
			return
		}
		if len(body.Bindings) == 0 {
			execText = binding.FillNull(sqlText)
		}
	}

	stmts, err := binding.Expand(execText, body.Bindings)
	if err != nil {
		s.writeBindFailure(w, queryID, sqlText, "07001", err.Error())
		return
	}

	// If orchestrator is wired, route through it.
	if s.orchestrator != nil {
		// A non-empty token that doesn't resolve = invalid/expired session.
		// Reject rather than silently falling through to a temp session
		// (which would let an attacker query without re-authenticating).
		// An empty token is allowed and creates a temp session below.
		sess, ok := s.sessionMgr.GetSession(token)
		if !ok && token != "" {
			errorResponse(w, http.StatusUnauthorized, "390100", "session token is invalid")
			return
		}
		if sess == nil {
			// Create a temporary session for unauthenticated queries.
			sess = &session.Session{
				Database:  "miniflake",
				Schema:    "main",
				Warehouse: "COMPUTE_WH",
				Role:      "SYSADMIN",
			}
		}
		result, err := s.executeStatements(ctx, sess, stmts)
		if err != nil {
			s.writeQueryFailure(w, queryID, sqlText, err)
			return
		}

		wireTypes := wireColumnTypes(result.Columns, result.ColumnTypes, result.Rows)
		rowSet := buildRowSetTyped(result.Rows, wireTypes)
		if body.DescribeOnly {
			rowSet = [][]interface{}{}
		}

		code := "090000"
		s.writeQueryResponse(w, queryID, snowflakeResponse{
			Data: queryResponseData{
				QueryID:            queryID,
				SQLText:            sqlText,
				QueryResultFormat:  "json",
				RowType:            buildRowType(result.Columns, wireTypes),
				RowSet:             rowSet,
				Total:              len(rowSet),
				Returned:           len(rowSet),
				QueryStatus:        "SUCCESS",
				StatementTypeID:    statementTypeID(sqlText),
				ArrayBindSupported: statementTypeID(sqlText) == stmtInsert,
			},
			Code:    &code,
			Message: nil,
			Success: true,
		})
		return
	}

	// Fallback: direct engine execution (no orchestrator).
	execSQL := stmts[0]
	upper := strings.ToUpper(sqlText)
	isQuery := len(stmts) == 1 && (strings.HasPrefix(upper, "SELECT") ||
		strings.HasPrefix(upper, "SHOW") ||
		strings.HasPrefix(upper, "DESCRIBE") ||
		strings.HasPrefix(upper, "DESC") ||
		strings.HasPrefix(upper, "EXPLAIN") ||
		strings.HasPrefix(upper, "LIST") ||
		strings.HasPrefix(upper, "WITH"))

	if isQuery {
		cols, rows, err := s.engine.Execute(ctx, execSQL)
		if err != nil {
			s.writeQueryFailure(w, queryID, sqlText, err)
			return
		}

		wireTypes := wireColumnTypes(cols, nil, rows)
		rowType := buildRowType(cols, wireTypes)
		rowSet := buildRowSetTyped(rows, wireTypes)
		if body.DescribeOnly {
			rowSet = [][]interface{}{}
		}

		code := "090000"
		s.writeQueryResponse(w, queryID, snowflakeResponse{
			Data: queryResponseData{
				QueryID:            queryID,
				SQLText:            sqlText,
				QueryResultFormat:  "json",
				RowType:            rowType,
				RowSet:             rowSet,
				Total:              len(rowSet),
				Returned:           len(rowSet),
				QueryStatus:        "SUCCESS",
				StatementTypeID:    statementTypeID(sqlText),
				ArrayBindSupported: statementTypeID(sqlText) == stmtInsert,
			},
			Code:    &code,
			Message: nil,
			Success: true,
		})
	} else {
		var affected int64
		var err error
		for _, stmt := range stmts {
			var n int64
			if n, err = s.engine.ExecNoResult(ctx, stmt); err != nil {
				break
			}
			affected += n
		}
		if err != nil {
			s.writeQueryFailure(w, queryID, sqlText, err)
			return
		}

		code := "090000"
		s.writeQueryResponse(w, queryID, snowflakeResponse{
			Data: queryResponseData{
				QueryID:            queryID,
				SQLText:            sqlText,
				QueryResultFormat:  "json",
				RowType:            []rowTypeField{{Name: "rows_affected", Type: "fixed", Precision: intPtr(38), Scale: intPtr(0), Nullable: false}},
				RowSet:             [][]interface{}{{fmt.Sprintf("%d", affected)}},
				Total:              1,
				Returned:           1,
				QueryStatus:        "SUCCESS",
				StatementTypeID:    statementTypeID(sqlText),
				ArrayBindSupported: statementTypeID(sqlText) == stmtInsert,
			},
			Code:    &code,
			Message: nil,
			Success: true,
		})
	}
}

// executeStatements runs the statements produced by bulk binding expansion in
// order and merges DML results into one row count. Execution stops at the
// first error.
func (s *Server) executeStatements(ctx context.Context, sess *session.Session, stmts []string) (*orchestrator.QueryResult, error) {
	if len(stmts) == 1 {
		return s.orchestrator.ExecuteSQL(ctx, sess, stmts[0])
	}
	var total int64
	var last *orchestrator.QueryResult
	for _, stmt := range stmts {
		res, err := s.orchestrator.ExecuteSQL(ctx, sess, stmt)
		if err != nil {
			return nil, err
		}
		if res.StatementType != "DML" {
			return nil, fmt.Errorf("array binding is only supported for DML statements")
		}
		total += res.RowsAffected
		last = res
	}
	merged := *last
	merged.RowsAffected = total
	merged.Rows = [][]interface{}{{total, int64(0), int64(0)}}
	return &merged, nil
}

func (s *Server) handleAbortRequest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		errorResponse(w, http.StatusMethodNotAllowed, "405", "method not allowed")
		return
	}
	// Stub: queries run synchronously, so there's nothing to abort.
	successResponse(w, map[string]interface{}{})
}

func (s *Server) handleQueryStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		errorResponse(w, http.StatusMethodNotAllowed, "405", "method not allowed")
		return
	}

	// Extract query ID from path: /monitoring/queries/{queryId}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/monitoring/queries/"), "/")
	queryID := parts[0]

	// Queries run synchronously, so a query is finished by the time anyone
	// asks. One we no longer hold (or never ran) reports SUCCESS, as before.
	entry := queryStatusEntry{ID: queryID, Status: "SUCCESS"}
	if stored, ok := s.results.get(queryID); ok {
		entry = stored.status()
	}
	// Drivers read data.queries[0] (gosnowflake's checkQueryStatus,
	// snowflake-sdk's getQueryStatus); queryId/queryStatus stay for clients
	// of the earlier shape.
	successResponse(w, map[string]interface{}{
		"queryId":     queryID,
		"queryStatus": entry.Status,
		"queries":     []queryStatusEntry{entry},
	})
}

// handleQueryResult implements GET /queries/{queryId}/result: the stored
// answer of a finished query, in the same envelope query-request returned
// (rowtype, rowset, ... or the original failure).
func (s *Server) handleQueryResult(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(strings.TrimPrefix(r.URL.Path, "/queries/"), "/"), "/")
	if len(parts) != 2 || parts[1] != "result" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		errorResponse(w, http.StatusMethodNotAllowed, "405", "method not allowed")
		return
	}
	queryID := parts[0]
	stored, ok := s.results.get(queryID)
	if !ok {
		code, msg := "000709", fmt.Sprintf("Statement %s not found", queryID)
		writeJSON(w, http.StatusOK, snowflakeResponse{
			Data:    map[string]interface{}{"queryId": queryID, "sqlState": "02000"},
			Code:    &code,
			Message: &msg,
			Success: false,
		})
		return
	}
	writeJSON(w, http.StatusOK, stored.resp)
}

// ---------------------------------------------------------------------------
// SQL API v2
// ---------------------------------------------------------------------------

// The SQL API v2 answers at the top level of the JSON body (ResultSet,
// QueryFailureStatus, CancelStatus), not inside the session API's
// {data, code, message, success} envelope. Its handlers write through
// v2Success / v2Error only; successResponse and errorResponse stay for the
// session endpoints that gosnowflake, JDBC and Python use.
// https://docs.snowflake.com/en/developer-guide/sql-api/reference

const (
	v2CodeSuccess    = "090001"
	v2SQLStateOK     = "00000"
	v2MessageSuccess = "Statement executed successfully."
)

// v2Error is the SQL API error body (QueryFailureStatus). handle is empty for
// requests rejected before a statement was created (bad method or body).
type v2Error struct {
	Code               string `json:"code"`
	SQLState           string `json:"sqlState,omitempty"`
	Message            string `json:"message"`
	StatementHandle    string `json:"statementHandle,omitempty"`
	StatementStatusURL string `json:"statementStatusUrl,omitempty"`
	CreatedOn          int64  `json:"createdOn,omitempty"`
}

func v2StatusURL(handle string) string {
	return "/api/v2/statements/" + handle
}

func writeV2Error(w http.ResponseWriter, httpStatus int, code, sqlState, message, handle string) {
	body := v2Error{Code: code, SQLState: sqlState, Message: message}
	if handle != "" {
		body.StatementHandle = handle
		body.StatementStatusURL = v2StatusURL(handle)
		body.CreatedOn = time.Now().UnixMilli()
	}
	writeJSON(w, httpStatus, body)
}

// v2DMLColumn names the row-count column Snowflake returns for DML, and the
// stats key that carries the same count.
var v2DMLColumn = map[int64]struct{ column, stat string }{
	stmtInsert: {"number of rows inserted", "numRowsInserted"},
	stmtUpdate: {"number of rows updated", "numRowsUpdated"},
	stmtDelete: {"number of rows deleted", "numRowsDeleted"},
}

// v2ResultSet builds the ResultSet body for a finished statement. For
// INSERT/UPDATE/DELETE, DuckDB's single "Count" result becomes Snowflake's
// "number of rows ..." column plus a stats object.
func v2ResultSet(handle, sqlText string, cols []string, rows [][]interface{}) map[string]interface{} {
	body := map[string]interface{}{
		"code":               v2CodeSuccess,
		"sqlState":           v2SQLStateOK,
		"message":            v2MessageSuccess,
		"statementHandle":    handle,
		"statementStatusUrl": v2StatusURL(handle),
		"createdOn":          time.Now().UnixMilli(),
	}
	if dml, ok := v2DMLColumn[statementTypeID(sqlText)]; ok {
		if count, ok := singleCount(cols, rows); ok {
			cols = []string{dml.column}
			rows = [][]interface{}{{count}}
			body["stats"] = map[string]int64{dml.stat: count}
		}
	}

	rowType := make([]map[string]interface{}, len(cols))
	for i, col := range cols {
		typeName := "text"
		if len(rows) > 0 && i < len(rows[0]) {
			typeName = snowflakeTypeName(rows[0][i])
		}
		length, precision, scale, byteLength := snowflakeColumnMetadata(typeName)
		rowType[i] = map[string]interface{}{
			"name":       col,
			"type":       typeName,
			"length":     length,
			"precision":  precision,
			"scale":      scale,
			"byteLength": byteLength,
			"nullable":   true,
		}
	}

	data := make([][]*string, len(rows))
	for i, row := range rows {
		data[i] = make([]*string, len(row))
		for j, cell := range row {
			if cell == nil {
				continue // SQL NULL is JSON null in jsonv2
			}
			s := cellToString(cell)
			data[i][j] = &s
		}
	}

	body["resultSetMetaData"] = map[string]interface{}{
		"numRows":       len(data),
		"format":        "jsonv2",
		"rowType":       rowType,
		"partitionInfo": []map[string]int{{"rowCount": len(data)}},
	}
	body["data"] = data
	return body
}

// singleCount reports the row count when a result is one row of one integer
// column, the shape DuckDB returns for DML.
func singleCount(cols []string, rows [][]interface{}) (int64, bool) {
	if len(cols) != 1 || len(rows) != 1 || len(rows[0]) != 1 {
		return 0, false
	}
	switch n := rows[0][0].(type) {
	case int64:
		return n, true
	case int32:
		return int64(n), true
	case int:
		return int64(n), true
	}
	return 0, false
}

func (s *Server) handleV2Statements(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeV2Error(w, http.StatusMethodNotAllowed, "405", "", "method not allowed", "")
		return
	}

	token := extractToken(r)
	if token != "" {
		s.sessionMgr.UpdateActivity(token)
	}

	var body struct {
		Statement string `json:"statement"`
		Timeout   int    `json:"timeout"`
		Database  string `json:"database"`
		Schema    string `json:"schema"`
		Warehouse string `json:"warehouse"`
		Role      string `json:"role"`

		Bindings map[string]binding.Binding `json:"bindings"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeV2Error(w, http.StatusBadRequest, "400", "", "invalid request body", "")
		return
	}

	sqlText := strings.TrimSpace(body.Statement)
	if sqlText == "" {
		writeV2Error(w, http.StatusBadRequest, "400", "", "empty statement", "")
		return
	}

	queryID := generateQueryID()
	ctx := r.Context()

	sqlText, bindErr := binding.Substitute(sqlText, body.Bindings)
	if bindErr != nil {
		writeV2Error(w, http.StatusUnprocessableEntity, "000008", "", bindErr.Error(), queryID)
		return
	}

	cols, rows, err := s.engine.Execute(ctx, sqlText)
	if err != nil {
		// Try as DML.
		affected, err2 := s.engine.ExecNoResult(ctx, sqlText)
		if err2 != nil {
			code, msg, data := queryFailure(err, queryID, sqlText)
			sqlState, _ := data["sqlState"].(string)
			writeV2Error(w, http.StatusUnprocessableEntity, code, sqlState, msg, queryID)
			return
		}
		cols, rows = []string{"Count"}, [][]interface{}{{affected}}
	}

	writeJSON(w, http.StatusOK, v2ResultSet(queryID, sqlText, cols, rows))
}

func (s *Server) handleV2StatementsID(w http.ResponseWriter, r *http.Request) {
	// Path: /api/v2/statements/{handle} or /api/v2/statements/{handle}/cancel
	path := strings.TrimPrefix(r.URL.Path, "/api/v2/statements/")
	parts := strings.Split(path, "/")
	handle := parts[0]

	if len(parts) >= 2 && parts[1] == "cancel" {
		// CancelStatus. Statements run synchronously, so there is nothing
		// left to cancel; answer as Snowflake does for a cancel request.
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"code":               "000604",
			"sqlState":           "57014",
			"message":            "SQL execution canceled",
			"statementHandle":    handle,
			"statementStatusUrl": v2StatusURL(handle),
		})
		return
	}

	if r.Method != http.MethodGet {
		writeV2Error(w, http.StatusMethodNotAllowed, "405", "", "method not allowed", "")
		return
	}

	// Poll — statements run synchronously, so a handle is always finished.
	// Results are not kept, so the body has the status fields only.
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"code":               v2CodeSuccess,
		"sqlState":           v2SQLStateOK,
		"message":            v2MessageSuccess,
		"statementHandle":    handle,
		"statementStatusUrl": v2StatusURL(handle),
	})
}

// ---------------------------------------------------------------------------
// Internal
// ---------------------------------------------------------------------------

func (s *Server) handleTelemetry(w http.ResponseWriter, r *http.Request) {
	// Accept and discard telemetry data from the gosnowflake driver.
	successResponse(w, map[string]interface{}{})
}

func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	token := extractToken(r)
	if token != "" {
		s.sessionMgr.UpdateActivity(token)
	}
	successResponse(w, map[string]interface{}{})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// handleReset implements POST /_miniflake/reset. It wipes DuckDB user objects
// and in-process subsystem state so CI can isolate runs without restarting
// the process. GET and other methods return 405. The exclusive state lock is
// taken by withStateLock before this handler runs.
func (s *Server) handleReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		errorResponse(w, http.StatusMethodNotAllowed, "405", "method not allowed")
		return
	}
	if s.orchestrator == nil {
		errorResponse(w, http.StatusServiceUnavailable, "503", "orchestrator not configured")
		return
	}

	if err := s.orchestrator.Reset(r.Context()); err != nil {
		errorResponse(w, http.StatusInternalServerError, "500", err.Error())
		return
	}
	if s.sessionMgr != nil {
		s.sessionMgr.Reset()
	}
	s.results.reset()
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// handleSnowpipeIngest implements the Snowpipe REST ingest endpoint:
//
//	POST /v1/data/pipes/{db}/{schema}/{pipe}/insertFiles
//	Body: {"files": [{"path": "path/in/stage"}, ...]}
//
// Real Snowflake returns a request id and the file load status. We hand the
// file list off to the snowpipe engine via the orchestrator and return the
// same shape — the orchestrator is required (no fallback) because pipe state
// lives in the snowpipe.Engine which is only constructed via orchestrator.
func (s *Server) handleSnowpipeIngest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		errorResponse(w, http.StatusMethodNotAllowed, "405", "method not allowed")
		return
	}
	if s.orchestrator == nil {
		errorResponse(w, http.StatusServiceUnavailable, "503", "orchestrator not configured")
		return
	}
	// Path: /v1/data/pipes/{db}/{schema}/{pipe}/insertFiles
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/data/pipes/"), "/")
	if len(parts) != 4 || parts[3] != "insertFiles" {
		errorResponse(w, http.StatusNotFound, "404", "unknown pipe endpoint")
		return
	}
	db, schema, pipe := parts[0], parts[1], parts[2]

	var body struct {
		Files []struct {
			Path string `json:"path"`
			Size int64  `json:"size"`
		} `json:"files"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		errorResponse(w, http.StatusBadRequest, "400", "invalid request body")
		return
	}
	if len(body.Files) == 0 {
		errorResponse(w, http.StatusBadRequest, "400", "files list is required")
		return
	}
	files := make([]string, 0, len(body.Files))
	for _, f := range body.Files {
		files = append(files, f.Path)
	}
	if err := s.orchestrator.InsertPipeFiles(r.Context(), db, schema, pipe, files); err != nil {
		errorResponse(w, http.StatusBadRequest, "002043", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"requestId":  generateQueryID(),
		"pipe":       fmt.Sprintf("%s.%s.%s", db, schema, pipe),
		"statusCode": 200,
		"message":    "SUCCESS",
	})
}
