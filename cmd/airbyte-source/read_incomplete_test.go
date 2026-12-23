package airbyte_source

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"testing"

	"github.com/planetscale/airbyte-source/cmd/internal"
	psdbconnect "github.com/planetscale/airbyte-source/proto/psdbconnect/v1alpha1"
	"github.com/stretchr/testify/require"
)

func TestRead_IncompleteReadFailsAndKeepsIncrementalProgress(t *testing.T) {
	saved := &internal.SerializedCursor{Cursor: "progress"}
	for _, test := range []struct {
		syncMode   string
		wantStates int
	}{
		{"incremental", 1},
		{"full_refresh", 0},
	} {
		t.Run(test.syncMode, func(t *testing.T) {
			db := &mockDatabase{shards: []string{"-"}, readFunc: func(context.Context, io.Writer, internal.PlanetScaleSource, internal.ConfiguredStream, *psdbconnect.TableCursor) (*internal.SerializedCursor, error) {
				return saved, fmt.Errorf("%w: stopped", internal.ErrIncompleteRead)
			}}
			catalog, err := json.Marshal(internal.ConfiguredCatalog{Streams: []internal.ConfiguredStream{{Stream: internal.Stream{Name: "users", Namespace: "testdb"}, SyncMode: test.syncMode}}})
			require.NoError(t, err)
			b, h := setupReadCommand(t, db, string(catalog))
			cmd := ReadCommand(h)
			cmd.SetOut(b)
			require.NoError(t, cmd.Flag("config").Value.Set(writeTempFile(t, newTestConfig())))
			require.NoError(t, cmd.Flag("catalog").Value.Set(writeTempFile(t, catalog)))
			require.NoError(t, cmd.Execute())

			var statuses []string
			states := 0
			for _, message := range parseOutputMessages(t, b) {
				if message.State != nil {
					states++
					require.Equal(t, saved, message.State.Stream.StreamState.Shards["-"])
					require.Equal(t, []string{internal.STREAM_STATUS_STARTED}, statuses, "progress is saved before the stream is marked incomplete")
				}
				if message.Trace != nil && message.Trace.StreamStatus != nil {
					statuses = append(statuses, message.Trace.StreamStatus.Status)
				}
			}
			require.Equal(t, test.wantStates, states)
			require.Equal(t, []string{internal.STREAM_STATUS_STARTED, internal.STREAM_STATUS_INCOMPLETE}, statuses)
		})
	}
}
