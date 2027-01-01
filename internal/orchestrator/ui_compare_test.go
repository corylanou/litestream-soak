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
		name      string
		a, b      *float64
		mult      bool
		wantHas   bool
		wantDir   string
		wantSub   string
	}{
		{"nil a", nil, fptr(10), false, false, "", ""},
		{"zero a", fptr(0), fptr(10), false, false, "", ""},
		{"flat within 5%", fptr(100), fptr(103), false, true, "flat", "same"},
		{"lower is good", fptr(400), fptr(250), false, true, "good", "lower"},
		{"higher is bad", fptr(100), fptr(120), false, true, "bad", "higher"},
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
			if !tc.wantHas {
				return
			}
			if got.Direction != tc.wantDir || !strings.Contains(got.Text, tc.wantSub) {
				t.Fatalf("got = %+v, want dir=%q text containing %q", got, tc.wantDir, tc.wantSub)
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

func TestBuildPerfComparisonAlignmentWindowCaveatsAndBenchmarks(t *testing.T) {
	t.Parallel()

	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	startA := now.Add(-24 * time.Hour)
	endA := now
	startB := now.Add(-6 * time.Hour)

	ptsA := []model.PerfPoint{
		// Pre-start point must be dropped.
		{DeploymentID: 1, Profile: "gate-remote", At: startA.Add(-5 * time.Minute), CPUPct: fptr(99.0)},
	}
	ptsB := []model.PerfPoint{}
	for i := 0; i < 8; i++ {
		ptsA = append(ptsA, model.PerfPoint{
			DeploymentID: 1,
			Profile:      "gate-remote",
			At:           startA.Add(time.Duration(i*30) * time.Minute),
			CPUPct:       fptr(4.0),
			RSSMB:        fptr(120.0),
			HeapMB:       fptr(40.0),
			SyncP50MS:    fptr(200.0),
			SyncP95MS:    fptr(400.0),
			RestoreP50MS:     fptr(1000.0),
			RestoreP95MS:     fptr(1200.0),
			IntegrityCheckMS: fptr(400.0),
			CompareMS:        fptr(500.0),
			VerifyTotalMS:    fptr(2000.0),
			ChecksPassed:     1,
		})
		ptsB = append(ptsB, model.PerfPoint{
			DeploymentID: 2,
			Profile:      "gate-remote",
			At:           startB.Add(time.Duration(i*30) * time.Minute),
			CPUPct:       fptr(2.0),
			RSSMB:        fptr(80.0),
			HeapMB:       fptr(25.0),
			SyncP50MS:    fptr(100.0),
			SyncP95MS:    fptr(200.0),
			RestoreP50MS:     fptr(500.0),
			RestoreP95MS:     fptr(600.0),
			IntegrityCheckMS: fptr(395.0),
			CompareMS:        fptr(498.0),
			VerifyTotalMS:    fptr(1450.0),
			ChecksPassed:     1,
		})
	}
	// Late spike on A outside the 6h common window must NOT skew common-window headline deltas.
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
			Profiles:      []string{"gate-remote", "sentinel-vfs"},
		},
		Points: ptsA,
		Bench: []model.PerfBenchResult{
			{DeploymentID: 1, Scenario: "first_copy", Metric: "duration_ms", Value: 719, Variant: "mixed", Provenance: "darwin/arm64"},
			{DeploymentID: 1, Scenario: "snapshot_restore", Metric: "duration_ms", Value: 915, Variant: "mixed", Provenance: "darwin/arm64"},
		},
	}
	b := perfCompareInput{
		Run: model.PerfRun{
			DeploymentID:  2,
			Source:        "rc-f5caac05-1",
			LitestreamRef: "main",
			LitestreamSHA: "f5caac0500000000000000000000000000000000",
			GitSHA:        "harnessB",
			StartedAt:     startB,
			EndedAt:       nil, // active
			Profiles:      []string{"gate-remote"},
		},
		Points: ptsB,
		Bench: []model.PerfBenchResult{
			{DeploymentID: 2, Scenario: "first_copy", Metric: "duration_ms", Value: 220, Variant: "mixed", Provenance: "darwin/arm64"},
			{DeploymentID: 2, Scenario: "snapshot_restore", Metric: "duration_ms", Value: 300, Variant: "mixed", Provenance: "darwin/arm64"},
		},
	}

	view := buildPerfComparison(a, b, "", nil, now)
	if view.Profile != "gate-remote" {
		t.Fatalf("Profile = %q, want gate-remote", view.Profile)
	}
	if view.BucketMinutes != 15 {
		t.Fatalf("BucketMinutes = %d, want 15 (24h max)", view.BucketMinutes)
	}
	if view.CommonWindowText != "6h 00m" {
		t.Fatalf("CommonWindowText = %q, want 6h 00m", view.CommonWindowText)
	}
	// Check unmatched profile is listed in tabs as Unmatched.
	foundUnmatched := false
	for _, tab := range view.ProfileTabs {
		if tab.Name == "sentinel-vfs" && tab.Unmatched {
			foundUnmatched = true
		}
	}
	if !foundUnmatched {
		t.Fatalf("expected sentinel-vfs to be marked unmatched in %+v", view.ProfileTabs)
	}
	// Check caveats fire: duration diff >20%, harness SHA differs, active run.
	joinedCaveats := strings.Join(view.Caveats, " | ")
	for _, want := range []string{"Run durations differ", "Soak harness SHA differs", "still active"} {
		if !strings.Contains(joinedCaveats, want) {
			t.Fatalf("caveats missing %q: %s", want, joinedCaveats)
		}
	}
	// Peak RSS over common 6h window should be A=120 -> B=80 (NOT 900 from 18h!).
	for _, card := range view.SoakCards {
		if card.ID == "peak-rss" && !strings.Contains(card.Sub, "A 120.0 MB → B 80.0 MB") {
			t.Fatalf("peak-rss sub = %q, want common-window A 120.0 MB → B 80.0 MB", card.Sub)
		}
	}
	// Benchmark speedup multiplier >= 1.5x.
	if !view.HasBenchData || len(view.BenchBars) != 2 {
		t.Fatalf("HasBenchData=%v len(BenchBars)=%d, want true and 2", view.HasBenchData, len(view.BenchBars))
	}
	if !strings.Contains(view.BenchCards[0].Delta.Text, "× faster") {
		t.Fatalf("first_copy delta = %+v, want multiplier faster", view.BenchCards[0].Delta)
	}

	// Render template and verify key a11y/markup contracts.
	var buf bytes.Buffer
	page := perfComparePageData{
		ActiveOptions:   []perfRunOption{{DeploymentID: 2, Label: "#2 · main · active", Active: true}},
		ArchivedOptions: []perfRunOption{{DeploymentID: 1, Label: "#1 · v0.5.22 · archived", Active: false}},
		SelectedA:       1,
		SelectedB:       2,
		SwapURL:         "/ui/compare?a=2&b=1&profile=gate-remote",
		APIURL:          "/api/perf/compare?a=1&b=2&profile=gate-remote",
		Comparison:      view,
	}
	if err := uiTemplates.ExecuteTemplate(&buf, "compare", page); err != nil {
		t.Fatalf("ExecuteTemplate(compare): %v", err)
	}
	html := buf.String()
	for _, want := range []string{
		`<select id="compare-run-a" name="a"`,
		`<select id="compare-run-b" name="b"`,
		`<optgroup label="Active">`,
		`<optgroup label="Archived">`,
		`id="compare-capture"`,
		`data-compare-chart="cpu"`,
		`data-compare-chart="memory"`,
		`data-compare-chart="sync"`,
		`data-compare-chart="restore"`,
		`role="img"`,
		`aria-label="`,
		`id="chart-data"`,
		`data-label="Baseline"`,
		`<span class="visually-hidden">`,
		`bench-bar-a`,
		`bench-bar-b`,
		`run-strip`,
		`End-to-End Benchmarks`,
		`id="large-db"`,
		`Restore wall p50`,
		`≈ same`,
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("rendered compare page missing %q", want)
		}
	}
	if strings.Contains(html, `title="`) {
		t.Fatalf("rendered compare page must not use title= attributes")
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

	// 3. Unknown id -> 200 with warning banner.
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ui/compare?a=9999&b=9998", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "att-warn") {
		t.Fatalf("unknown id = %d, want 200 with att-warn", rec.Code)
	}

	// 4. a == b -> 200 with warning banner.
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ui/compare?a=1&b=1", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "att-warn") {
		t.Fatalf("a==b = %d, want 200 with att-warn", rec.Code)
	}

	// 5. POST /api/perf/benchmarks for depA and depB.
	for _, tc := range []struct {
		id  int
		val float64
	}{{int(depA), 900.0}, {int(depB), 300.0}} {
		body, _ := json.Marshal(ingestPerfBenchmarksRequest{
			DeploymentID: tc.id,
			Provenance:   "local macOS arm64",
			Results: []model.PerfBenchResult{
				{Scenario: "snapshot_restore", Metric: "duration_ms", Value: tc.val, Variant: "mixed"},
			},
		})
		rec = httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/perf/benchmarks", bytes.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /api/perf/benchmarks (%d) = %d: %s", tc.id, rec.Code, rec.Body.String())
		}
	}

	// 6. GET /api/perf/runs returns both deployments.
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/perf/runs", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "rc-f5caac05-1") {
		t.Fatalf("GET /api/perf/runs = %d: %s", rec.Code, rec.Body.String())
	}

	// 7. GET /api/perf/compare returns benchmark speedup matching page.
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/perf/compare?a=1&b=2", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "3.0× faster") {
		t.Fatalf("GET /api/perf/compare = %d: %s", rec.Code, rec.Body.String())
	}
}
