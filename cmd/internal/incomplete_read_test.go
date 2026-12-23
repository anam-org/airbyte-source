package internal

import (
	"bytes"
	"context"
	"testing"

	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/proto/vtgate"
	"vitess.io/vitess/go/vt/proto/vtgateservice"
)

func lastPK(id string) *query.QueryResult {
	return &query.QueryResult{Rows: []*query.Row{{Lengths: []int64{int64(len(id))}, Values: []byte(id)}}}
}

// Each stream commits one row, starts another transaction and then stops with an error.
func TestReadStoppedByAnErrorKeepsTheLastCommittedPosition(t *testing.T) {
	for _, test := range []struct {
		name, syncMode string
		code           codes.Code
		copying        bool
		wantError      bool
	}{
		{"incremental at its time limit", "incremental", codes.DeadlineExceeded, false, false},
		{"incremental copy at its time limit", "incremental", codes.DeadlineExceeded, true, false},
		{"incremental with a failed stream", "incremental", codes.Unavailable, false, true},
		{"incremental copy with a failed stream", "incremental", codes.Unknown, true, true},
		{"full refresh at its time limit", "full_refresh", codes.DeadlineExceeded, true, true},
		{"full refresh with a failed stream", "full_refresh", codes.Unavailable, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			start := &psdbconnect.TableCursor{Keyspace: "db", Shard: "-", Position: pos(10)}
			var committedPK, unreadPK *query.QueryResult
			if test.copying {
				start.Position = ""
				committedPK, unreadPK = lastPK("1"), lastPK("2")
			}
			calls := 0
			vsc := &vstreamClientMock{vstreamFn: func(context.Context, *vtgate.VStreamRequest, ...grpc.CallOption) (vtgateservice.Vitess_VStreamClient, error) {
				calls++
				responses := []*vstreamResponse{{response: &vtgate.VStreamResponse{Events: []*binlogdata.VEvent{vgtid(20, nil)}}}}
				if calls > 1 {
					responses = []*vstreamResponse{
						{response: &vtgate.VStreamResponse{Events: []*binlogdata.VEvent{fields(), row("read"), vgtid(11, committedPK), commitEvent()}}},
						{response: &vtgate.VStreamResponse{Events: []*binlogdata.VEvent{row("unread"), vgtid(12, unreadPK)}}},
						{err: status.Error(test.code, "stopped")},
					}
				}
				return &vtgateVStreamClientMock{vstreamResponses: responses}, nil
			}}
			b := &bytes.Buffer{}
			ped := PlanetScaleEdgeDatabase{Logger: NewLogger(b), vtgateClientFn: func(context.Context, PlanetScaleSource) (vtgateservice.VitessClient, error) { return vsc, nil }}

			saved, err := ped.Read(context.Background(), b, PlanetScaleSource{OrderedCDC: true}, ConfiguredStream{Stream: Stream{Name: "users", Namespace: "db"}, SyncMode: test.syncMode}, start)
			if test.wantError {
				require.ErrorIs(t, err, ErrIncompleteRead)
				require.ErrorContains(t, err, test.code.String())
			} else {
				require.NoError(t, err)
			}

			// The saved cursor covers the row that was read and not the one that wasn't.
			records := decodeRecords(t, b)
			require.Len(t, records, 1)
			require.Equal(t, "read", records[0].Data["status"])
			cursor, err := saved.SerializedCursorToTableCursor(ConfiguredStream{})
			require.NoError(t, err)
			require.Equal(t, pos(11), cursor.Position)
			require.Equal(t, committedPK.String(), cursor.LastKnownPk.String())
		})
	}
}
