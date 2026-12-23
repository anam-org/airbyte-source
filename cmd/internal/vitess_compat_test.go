package internal

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"github.com/planetscale/psdb/auth"
	grpcclient "github.com/planetscale/psdb/core/pool"
	clientoptions "github.com/planetscale/psdb/core/pool/options"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/proto/vtgate"
	"vitess.io/vitess/go/vt/proto/vtgateservice"
)

// The tests in this file pin what the connector relies on from vitess, psdb and grpc.
// Every expected value was produced with vitess 0.17.6 and grpc 1.65.0, and this file
// compiles against both those versions and later ones, so it can be run on either side
// of a dependency upgrade.

const otherSID = "00000000-0000-0000-0000-00000000000f"

// A cursor saved by the vitess 0.17.6 build, part-way through a copy.
const savedCopyCursor = "CgEtEgJkYhoxTXlTUUw1Ni9lNGUyMGYwNi1lMjhmLTExZWMtOGQyMC04ZTdhYzA5Y2I2NGM6MS0xMCIRCgcKAmlkEJUwIgYKAQISATc="

// Made-up values, sent only to the in-process test server.
const (
	fakeUser     = "not-a-real-user"
	fakePassword = "not-a-real-password"
)

func TestCompatRecordValues(t *testing.T) {
	digits := strings.Repeat("9", 65)
	scale := strings.Repeat("9", 30)
	for _, test := range []struct {
		name, columnType string
		mysqlType        query.Type
		raw, want        string
	}{
		{"decimal", "decimal(10,2)", query.Type_DECIMAL, "12.50", `12.50`},
		{"decimal without leading zero", "decimal(10,2)", query.Type_DECIMAL, ".50", `0.50`},
		{"negative decimal without leading zero", "decimal(10,2)", query.Type_DECIMAL, "-.50", `-0.50`},
		{"longest decimal", "decimal(65,0)", query.Type_DECIMAL, digits, digits},
		{"longest scale", "decimal(30,30)", query.Type_DECIMAL, "-." + scale, "-0." + scale},
		{"datetime", "datetime(6)", query.Type_DATETIME, "2026-11-13 09:08:07.123456", `"2026-11-13T09:08:07.123456"`},
		{"zero datetime", "datetime", query.Type_DATETIME, "0000-00-00 00:00:00", `"1970-01-01T00:00:00.000000"`},
		{"date", "date", query.Type_DATE, "2026-11-13", `"2026-11-13"`},
		{"time", "time", query.Type_TIME, "09:08:07", `"09:08:07"`},
		{"timestamp", "timestamp", query.Type_TIMESTAMP, "2026-11-13 09:08:07", `"2026-11-13 09:08:07"`},
		{"enum index", "enum('apple','banana')", query.Type_ENUM, "2", `"banana"`},
		{"enum value", "enum('apple','banana')", query.Type_ENUM, "apple", `"apple"`},
		{"set index", "set('a','b','c')", query.Type_SET, "5", `"a,c"`},
		{"set value", "set('a','b','c')", query.Type_SET, "a,c", `"a,c"`},
		{"tinyint(1)", "tinyint(1)", query.Type_INT8, "1", `true`},
		{"unsigned bigint", "bigint unsigned", query.Type_UINT64, "18446744073709551615", `18446744073709551615`},
		{"float", "double", query.Type_FLOAT64, "1e+20", `1e+20`},
		{"json", "json", query.Type_JSON, `{"a": [1, "é"]}`, `"{\"a\": [1, \"é\"]}"`},
		{"text", "text", query.Type_TEXT, "line\n<b> \"é\"", `"line\n\u003cb\u003e \"é\""`},
		{"blob", "blob", query.Type_BLOB, "bytes", `"bytes"`},
		{"bit", "bit(8)", query.Type_BIT, "\x05", `"\u0005"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			result := sqltypes.Proto3ToResult(&query.QueryResult{
				Fields: []*query.Field{{Name: "v", Type: test.mysqlType, ColumnType: test.columnType}, {Name: "n", Type: test.mysqlType, ColumnType: test.columnType}},
				Rows:   []*query.Row{{Lengths: []int64{int64(len(test.raw)), -1}, Values: []byte(test.raw)}},
			})
			got, err := json.Marshal(QueryResultToRecords(result, &PlanetScaleSource{})[0])
			require.NoError(t, err)
			require.Equal(t, `{"n":null,"v":`+test.want+`}`, string(got))
		})
	}
}

func TestCompatPositionComparison(t *testing.T) {
	a, b := testSID, otherSID
	for _, test := range []struct {
		name, left, right   string
		equal, after        bool
		leftRank, rightRank uint64
	}{
		{"same", a + ":1-10", a + ":1-10", true, false, 10, 10},
		{"later", a + ":1-11", a + ":1-10", false, true, 11, 10},
		{"earlier", a + ":1-10", a + ":1-11", false, false, 10, 11},
		{"new primary extends history", a + ":1-10," + b + ":1", a + ":1-10", false, true, 11, 10},
		{"missing server", a + ":1-10", a + ":1-10," + b + ":1", false, false, 10, 11},
		{"unrelated servers", a + ":1-10", b + ":1-5", false, false, 10, 5},
		{"gap filled", a + ":1-10", a + ":1-5:7-10", false, true, 10, 9},
		{"gap not covered", a + ":1-5:7-10", a + ":1-6", false, false, 9, 6},
		{"order and spacing", b + ":1, " + a + ":7-10:1-5", a + ":1-5:7-10," + b + ":1", true, false, 10, 10},
		{"upper case", strings.ToUpper(b) + ":1-3", b + ":1-3", true, false, 3, 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			left, right := "MySQL56/"+test.left, "MySQL56/"+test.right
			require.Equal(t, test.equal, positionEqual(left, right))
			require.Equal(t, test.after, positionAfter(left, right))
			for position, want := range map[string]uint64{left: test.leftRank, right: test.rightRank} {
				got, err := transactionRank(position)
				require.NoError(t, err)
				require.Equal(t, want, got)
			}
		})
	}
	for _, invalid := range []string{"", "current", a + ":1-10", "MySQL56/nonsense", "MariaDB/0-1-2"} {
		_, err := transactionRank(invalid)
		require.Error(t, err, invalid)
	}
}

// The saved state must survive the upgrade and a rollback, so the bytes are pinned.
func TestCompatSavedCursor(t *testing.T) {
	want := &psdbconnect.TableCursor{Keyspace: "db", Shard: "-", Position: pos(10), LastKnownPk: &query.QueryResult{
		Fields: []*query.Field{{Name: "id", Type: query.Type_VARCHAR}},
		Rows:   []*query.Row{{Lengths: []int64{1}, Values: []byte("7")}},
	}}
	saved, err := TableCursorToSerializedCursor(want)
	require.NoError(t, err)
	require.Equal(t, savedCopyCursor, saved.Cursor)

	got, err := SerializedCursor{Cursor: savedCopyCursor}.SerializedCursorToTableCursor(ConfiguredStream{})
	require.NoError(t, err)
	require.Equal(t, want.String(), got.String())
}

// A vtgate that streams fixed responses and records how the connector called it.
type vtgateServer struct {
	vtgateservice.UnimplementedVitessServer
	responses []*vtgate.VStreamResponse

	mu          sync.Mutex
	request     *vtgate.VStreamRequest
	metadata    metadata.MD
	compression string
}

func (s *vtgateServer) VStream(request *vtgate.VStreamRequest, stream vtgateservice.Vitess_VStreamServer) error {
	s.mu.Lock()
	s.request = request
	s.metadata, _ = metadata.FromIncomingContext(stream.Context())
	s.mu.Unlock()
	for _, response := range s.responses {
		if err := stream.Send(response); err != nil {
			return err
		}
	}
	return nil
}

func (s *vtgateServer) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }
func (s *vtgateServer) HandleRPC(_ context.Context, event stats.RPCStats) {
	if header, ok := event.(*stats.InHeader); ok {
		s.mu.Lock()
		s.compression = header.Compression
		s.mu.Unlock()
	}
}
func (s *vtgateServer) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (s *vtgateServer) HandleConn(context.Context, stats.ConnStats) {}

// The other tests replace the gRPC client. This one keeps the connector's own connection
// pool, credentials, snappy compression and protobuf codec, so a dependency that stops
// registering one of those, or reuses a receive buffer that a held row still points at,
// fails here rather than in a sync. Only TLS is left out.
func TestCompatOrderedSyncOverGRPC(t *testing.T) {
	const packets, rowsPerPacket = 40, 25
	value := func(n int) string {
		// Above gRPC's 1 KiB buffer-pooling threshold, and different in every row.
		return strings.Repeat(fmt.Sprintf("%06d|", n), 300)
	}
	change := func(row string) *query.Row {
		return &query.Row{Lengths: []int64{6, int64(len(row))}, Values: []byte(row[:6] + row)}
	}

	server := &vtgateServer{responses: []*vtgate.VStreamResponse{{Events: []*binlogdata.VEvent{{Type: binlogdata.VEventType_BEGIN}, fields()}}}}
	for p := range packets {
		var changes []*binlogdata.RowChange
		for r := range rowsPerPacket {
			changes = append(changes, &binlogdata.RowChange{After: change(value(p*rowsPerPacket + r))})
		}
		server.responses = append(server.responses, &vtgate.VStreamResponse{Events: []*binlogdata.VEvent{{Type: binlogdata.VEventType_ROW, RowEvent: &binlogdata.RowEvent{RowChanges: changes}}}})
	}
	// The transaction ends by deleting its first row.
	server.responses = append(server.responses,
		&vtgate.VStreamResponse{Events: []*binlogdata.VEvent{{Type: binlogdata.VEventType_ROW, Timestamp: 1793664000, RowEvent: &binlogdata.RowEvent{RowChanges: []*binlogdata.RowChange{{Before: change(value(0))}}}}}},
		&vtgate.VStreamResponse{Events: []*binlogdata.VEvent{vgtid(11, nil), commitEvent()}},
	)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer(grpc.StatsHandler(server))
	vtgateservice.RegisterVitessServer(grpcServer, server)
	go func() { _ = grpcServer.Serve(listener) }()
	defer grpcServer.Stop()

	b := &bytes.Buffer{}
	ped := PlanetScaleEdgeDatabase{Logger: NewLogger(b)}
	ped.vtgateClientFn = func(ctx context.Context, _ PlanetScaleSource) (vtgateservice.VitessClient, error) {
		// The same options as initializeVTGateClient, without TLS.
		conn, err := grpcclient.Dial(ctx, listener.Addr().String(),
			clientoptions.WithCompression(true),
			clientoptions.WithConnectionPool(1),
			clientoptions.WithExtraCallOption(auth.NewBasicAuth(fakeUser, fakePassword).CallOption()),
		)
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { _ = conn.Close() })
		return vtgateservice.NewVitessClient(conn), nil
	}

	tc := &psdbconnect.TableCursor{Keyspace: "db", Shard: "-", Position: pos(10)}
	stream := Stream{Name: "users", Namespace: "db", PrimaryKeys: [][]string{{"id"}}}
	_, count, err := ped.syncOrdered(context.Background(), "incremental", tc, pos(11), stream, PlanetScaleSource{OrderedCDC: true, DeleteTables: "users"}, psdbconnect.TabletType_primary, time.Minute)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, packets*rowsPerPacket+1, count)
	require.Equal(t, pos(11), tc.Position)

	records := decodeRecords(t, b)
	require.Len(t, records, packets*rowsPerPacket+1)
	for i, record := range records[:packets*rowsPerPacket] {
		require.Equal(t, value(i), record.Data["status"], "row %d", i)
		require.Equal(t, fmt.Sprintf("%020d:0:%020d", 11, i+1), record.Data[orderingField])
	}
	require.Equal(t, map[string]interface{}{
		"id":           "000000",
		deletedAtField: "2026-11-03T00:00:00Z",
		orderingField:  fmt.Sprintf("%020d:0:%020d", 11, packets*rowsPerPacket+1),
	}, records[len(records)-1].Data)

	server.mu.Lock()
	defer server.mu.Unlock()
	require.Equal(t, "snappy", server.compression)
	require.Equal(t, []string{"Basic " + base64.StdEncoding.EncodeToString([]byte(fakeUser+":"+fakePassword))}, server.metadata.Get("authorization"))
	require.Equal(t, []string{listener.Addr().String()}, server.metadata.Get(":authority"))
	require.Equal(t, pos(10), server.request.Vgtid.ShardGtids[0].Gtid)
	require.Equal(t, "SELECT * FROM `users`", server.request.Filter.Rules[0].Filter)
	require.True(t, server.request.Flags.MinimizeSkew)
}
