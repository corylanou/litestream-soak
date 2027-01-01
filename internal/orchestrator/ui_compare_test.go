package orchestrator

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/corylanou/litestream-soak/internal/model"
)

func fptr(v float64) *float64 { return &v }

func TestComputePerfDelta(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		a, b    *float64
		mult    bool
		wantHas bool
		wantDir string
		wantSub string
	}{
		{"nil a", nil, fptr(10), false, false, "flat", "—"},
		{"zero a", fptr(0), fptr(10), false, false, "flat", "—"},
		{"flat within 5%", fptr(100), fptr(104.9), false, true, "flat", "about the same"},
		{"lower is good", fptr(400), fptr(250), false, true, "good", "lower"},
		{"higher is bad", fptr(100), fptr(120), false, true, "bad", "higher"},
		{"ratio 1.5x faster", fptr(150), fptr(100), true, true, "good", "1.5× faster"},
		{"bench multiplier faster", fptr(900), fptr(300), true, true, "good", "3.0× faster"},
		{"bench multiplier slower", fptr(300), fptr(600), true, true, "bad", "2.0× slower"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := computePerfDelta(tc.a, tc.b, tc.mult)
			if got.HasDelta != tc.wantHas {
				t.Fatalf("HasDelta = %v, want %v", got.HasDelta, tc.wantHas)
			}
			if got.Direction != tc.wantDir || !strings.Contains(got.Text, tc.wantSub) {
				t.Fatalf("got = %+v, want dir=%q text containing %q", got, tc.wantDir, tc.wantSub)
			}
		})
	}
}

func TestBuildCompareVerdict(t *testing.T) {
	t.Parallel()

	runA := perfRunSummary{Ref: "v0.5.22", ShortSHA: "dd363f05"}
	runB := perfRunSummary{Ref: "main", ShortSHA: "f5caac05"}

	tests := []struct {
		name      string
		headlines []CompareHeadline
		failuresB int
		want      string
	}{
		{
			name: "two wins zero failures",
			headlines: []CompareHeadline{
				{WinName: "restore", Delta: computePerfDelta(fptr(3700), fptr(970), true)},
				{WinName: "first copy", Delta: computePerfDelta(fptr(41000), fptr(20000), true)},
				{WinName: "CPU", Delta: computePerfDelta(fptr(4.2), fptr(3.4), false)},
			},
			failuresB: 0,
			want:      "main (f5caac05) vs v0.5.22: faster restore and first copy, 0 failures",
		},
		{
			name: "all flat",
			headlines: []CompareHeadline{
				{WinName: "restore", Delta: computePerfDelta(fptr(100), fptr(102), true)},
				{WinName: "CPU", Delta: computePerfDelta(fptr(4.0), fptr(3.9), false)},
			},
			failuresB: 0,
			want:      "main (f5caac05) vs v0.5.22: no significant change, 0 failures",
		},
		{
			name: "regression leads sentence with failures counted",
			headlines: []CompareHeadline{
				{WinName: "restore", Delta: computePerfDelta(fptr(100), fptr(200), true)},
				{WinName: "CPU", Delta: computePerfDelta(fptr(4.0), fptr(2.0), false)},
			},
			failuresB: 2,
			want:      "main (f5caac05) vs v0.5.22: slower restore, lower CPU, 2 failures",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := buildCompareVerdict(runA, runB, tc.headlines, tc.failuresB)
			if got != tc.want {
				t.Fatalf("verdict = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestPerfBucketWidthThresholds(t *testing.T) {
	t.Parallel()

	if got := perfBucketWidthMinutes(6 * time.Hour); got != 5 {
		t.Fatalf("6h bucket = %d, want 5", got)
	}
	if got := perfBucketWidthMinutes(12 * time.Hour); got != 5 {
		t.Fatalf("12h bucket = %d, want 5", got)
	}
	if got := perfBucketWidthMinutes(24 * time.Hour); got != 15 {
		t.Fatalf("24h bucket = %d, want 15", got)
	}
	if got := perfBucketWidthMinutes(72 * time.Hour); got != 60 {
		t.Fatalf("72h bucket = %d, want 60", got)
	}
}

func TestBuildPerfComparisonV2LayoutAndCharts(t *testing.T) {
	t.Parallel()

	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	startA := now.Add(-24 * time.Hour)
	endA := now
	startB := now.Add(-6 * time.Hour)

	var ptsA, ptsB []model.PerfPoint
	for i := 0; i < 8; i++ {
		ptsA = append(ptsA, model.PerfPoint{
			DeploymentID:     1,
			Profile:          "gate-remote",
			At:               startA.Add(time.Duration(i*30) * time.Minute),
			CPUPct:           fptr(4.0),
			RSSMB:            fptr(120.0),
			SyncP95MS:        fptr(400.0),
			RestoreP50MS:     fptr(1000.0),
			IntegrityCheckMS: fptr(400.0),
			CompareMS:        fptr(500.0),
			VerifyTotalMS:    fptr(2000.0),
			ChecksPassed:     1,
		})
		ptsB = append(ptsB, model.PerfPoint{
			DeploymentID:     2,
			Profile:          "gate-remote",
			At:               startB.Add(time.Duration(i*30) * time.Minute),
			CPUPct:           fptr(2.0),
			RSSMB:            fptr(80.0),
			SyncP95MS:        fptr(390.0),
			RestoreP50MS:     fptr(500.0),
			IntegrityCheckMS: fptr(395.0),
			CompareMS:        fptr(498.0),
			VerifyTotalMS:    fptr(1450.0),
			ChecksPassed:     1,
		})
	}
	// Late spike on A outside the 6h common window must NOT appear in chart data or headlines.
	ptsA = append(ptsA, model.PerfPoint{
		DeploymentID: 1,
		Profile:      "gate-remote",
		At:           startA.Add(18 * time.Hour),
		CPUPct:       fptr(80.0),
		RSSMB:        fptr(900.0),
	})

	a := perfCompareInput{
		Run: model.PerfRun{
			DeploymentID:  1,
			Source:        "rcbase-dd363f05-1",
			LitestreamRef: "v0.5.22",
			LitestreamSHA: "dd363f0500000000000000000000000000000000",
			GitSHA:        "harnessA",
			StartedAt:     startA,
			EndedAt:       &endA,
			Profiles:      []string{"gate-remote"},
		},
		Points: ptsA,
		Bench: []model.PerfBenchResult{
			{DeploymentID: 1, Scenario: "first_copy", Metric: "duration_ms", Value: 719, Variant: "mixed"},
			{DeploymentID: 1, Scenario: "snapshot_restore", Metric: "duration_ms", Value: 915, Variant: "mixed"},
		},
	}
	b := perfCompareInput{
		Run: model.PerfRun{
			DeploymentID:  2,
			Source:        "rc-f5caac05-1",
			LitestreamRef: "main",
			LitestreamSHA: "f5caac0500000000000000000000000000000000",
			GitSHA:        "harnessA",
			StartedAt:     startB,
			EndedAt:       nil,
			Profiles:      []string{"gate-remote"},
		},
		Points: ptsB,
		Bench: []model.PerfBenchResult{
			{DeploymentID: 2, Scenario: "first_copy", Metric: "duration_ms", Value: 247, Variant: "mixed"},
			{DeploymentID: 2, Scenario: "snapshot_restore", Metric: "duration_ms", Value: 141, Variant: "mixed"},
		},
	}

	view := buildPerfComparison(a, b, "", nil, now)
	if view.Profile != "gate-remote" {
		t.Fatalf("Profile = %q, want gate-remote", view.Profile)
	}
	if view.LargeDB != nil {
		t.Fatalf("LargeDB should be nil when gate-large-db is absent")
	}
	// Every chart x must be trimmed to the 6h common window.
	for id, spec := range view.ChartData.Compare.Charts {
		for _, pt := range append(append([]compareChartPoint(nil), spec.A...), spec.B...) {
			if pt.X > view.ChartData.Compare.Hours {
				t.Fatalf("chart %s has point x=%v > common hours %v", id, pt.X, view.ChartData.Compare.Hours)
			}
		}
	}
	// Peak memory over common 6h window must be 120 MB -> 80 MB (NOT 900 MB from 18h).
	if view.Headlines[3].Values != "120 MB → 80 MB" {
		t.Fatalf("Peak memory values = %q, want 120 MB → 80 MB", view.Headlines[3].Values)
	}

	var buf bytes.Buffer
	page := perfComparePageData{
		ActiveOptions:   []perfRunOption{{DeploymentID: 2, Label: "main · f5caac05 · running (#2)", Active: true}},
		ArchivedOptions: []perfRunOption{{DeploymentID: 1, Label: "v0.5.22 · dd363f05 · archived (#1)", Active: false}},
		SelectedA:       1,
		SelectedB:       2,
		APIURL:          "/api/perf/compare?a=1&b=2&profile=gate-remote",
		Comparison:      view,
	}
	if err := uiTemplates.ExecuteTemplate(&buf, "compare", page); err != nil {
		t.Fatalf("ExecuteTemplate(compare): %v", err)
	}
	html := buf.String()

	for _, want := range []string{
		`aria-current="page"`,
		`id="compare-capture"`,
		`<h1 class="verdict"`,
		`data-compare-chart="cpu"`,
		`data-compare-chart="rss"`,
		`data-compare-chart="restore"`,
		`data-compare-chart="sync"`,
		`role="img"`,
		`aria-label="`,
		`id="chart-data"`,
		`Copy summary as Markdown`,
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("rendered compare v2 page missing %q", want)
		}
	}
	for _, forbid := range []string{`title="`, `attention-item`, `badge-`, `source-tab`} {
		if strings.Contains(html, forbid) {
			t.Fatalf("rendered compare v2 page must not contain %q", forbid)
		}
	}
}

func TestPerfCompareHandlersAndBenchmarkIngest(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	api := NewAPI(db, nil, nil, nil, nil, nil)
	mux := http.NewServeMux()
	api.RegisterRoutes(mux)

	depA, err := db.CreateDeployment(&model.Deployment{
		Source:        "rcbase-dd363f05-1",
		GitSHA:        "soak1",
		LitestreamSHA: "dd363f0500000000000000000000000000000000",
		Status:        "ready",
	})
	if err != nil {
		t.Fatalf("CreateDeployment A: %v", err)
	}
	depB, err := db.CreateDeployment(&model.Deployment{
		Source:        "rc-f5caac05-1",
		GitSHA:        "soak1",
		LitestreamSHA: "f5caac0500000000000000000000000000000000",
		Status:        "ready",
	})
	if err != nil {
		t.Fatalf("CreateDeployment B: %v", err)
	}

	// 1. No params -> 200 with picker.
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ui/compare", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `name="a"`) {
		t.Fatalf("GET /ui/compare = %d, want 200 with picker", rec.Code)
	}

	// 2. Non-numeric id -> 400.
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ui/compare?a=abc&b=2", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("GET /ui/compare?a=abc&b=2 = %d, want 400", rec.Code)
	}

	// 3. Unknown id -> 200 with notice inside capture.
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ui/compare?a=9999&b=9998", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Deployment not found") {
		t.Fatalf("unknown id = %d, want 200 with notice", rec.Code)
	}

	// 4. a == b -> 200 with notice.
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ui/compare?a=1&b=1", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "pick two distinct runs") {
		t.Fatalf("a==b = %d, want 200 with notice", rec.Code)
	}

	// 5. POST /api/perf/benchmarks for depA and depB.
	for _, tc := range []struct {
		id  int
		val float64
	}{{int(depA), 900.0}, {int(depB), 300.0}} {
		body, _ := json.Marshal(ingestPerfBenchmarksRequest{
			DeploymentID: tc.id,
			Provenance:   "local CLI E2E",
			Results: []model.PerfBenchResult{
				{Scenario: "first_copy", Metric: "duration_ms", Value: tc.val, Variant: "mixed"},
			},
		})
		rec = httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/perf/benchmarks", bytes.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /api/perf/benchmarks dep=%d -> %d: %s", tc.id, rec.Code, rec.Body.String())
		}
	}

	// 6. GET /api/perf/runs and /api/perf/compare.
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/perf/runs", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"runs"`) {
		t.Fatalf("GET /api/perf/runs = %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/perf/compare?a=1&b=2", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"3.0× faster"`) {
		t.Fatalf("GET /api/perf/compare = %d: %s", rec.Code, rec.Body.String())
	}
}
