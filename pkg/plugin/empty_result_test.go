package plugin

import (
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/data"
)

func longFrame(rows int) *data.Frame {
	f := data.NewFrame("",
		data.NewField("time", nil, []time.Time{}),
		data.NewField("usage", nil, []*float64{}),
		data.NewField("host", nil, []*string{}),
	)
	for i := 0; i < rows; i++ {
		v, h := float64(i), "a"
		f.AppendRow(time.Unix(int64(i*60), 0).UTC(), &v, &h)
	}
	return f
}

// A query with a label column that matched no rows came back as an empty long
// frame, and panels showed "Long data must be converted to wide" instead of
// "No data".
func TestPrepareFramesEmptyLongResult(t *testing.T) {
	in := longFrame(0)
	in.Meta = &data.FrameMeta{ExecutedQueryString: "SELECT 1"}
	addNotice(in, data.Notice{Severity: data.NoticeSeverityWarning, Text: "kept"})

	out := prepareFrames(in, ArcQuery{RefID: "B", Format: "time_series"})
	if len(out) != 1 {
		t.Fatalf("got %d frames, want 1", len(out))
	}
	f := out[0]
	if len(f.Fields) != 0 {
		t.Errorf("got %d fields, want none", len(f.Fields))
	}
	if f.RefID != "B" {
		t.Errorf("RefID = %q, want B", f.RefID)
	}
	if f.Meta == nil {
		t.Fatal("meta was dropped")
	}
	if f.Meta.Type == data.FrameTypeTimeSeriesLong {
		t.Error("an empty result is still marked as long")
	}
	if f.Meta.ExecutedQueryString != "SELECT 1" || len(f.Meta.Notices) != 1 {
		t.Errorf("executed query or notices lost: %+v", f.Meta)
	}
}

func TestPrepareFramesLongAndTableUnchanged(t *testing.T) {
	out := prepareFrames(longFrame(2), ArcQuery{RefID: "A", Format: "time_series"})
	if len(out) != 1 || out[0].Rows() != 2 || out[0].Meta.Type != data.FrameTypeTimeSeriesWide {
		t.Errorf("a long result with rows is not converted to wide: %+v", out)
	}

	// A table keeps its columns when empty, so the panel can show the header.
	out = prepareFrames(longFrame(0), ArcQuery{RefID: "A", Format: "table"})
	if len(out) != 1 || len(out[0].Fields) != 3 {
		t.Errorf("an empty table lost its columns: %+v", out)
	}
}
