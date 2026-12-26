// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRatesSwitchStartsStopsAndClears(t *testing.T) {
	var running, starts, clears atomic.Int32
	run := func(ctx context.Context) {
		starts.Add(1)
		running.Add(1)
		<-ctx.Done()
		time.Sleep(10 * time.Millisecond) // a fetch finishing after the cancel
		running.Add(-1)
	}
	clear := func() {
		if running.Load() != 0 {
			t.Error("prices cleared while the fetcher still ran")
		}
		clears.Add(1)
	}
	r := newRatesSwitch(context.Background(), run, clear)

	r.Set(true)
	r.Set(true)
	if !r.On() {
		t.Fatal("not on")
	}
	deadline := time.Now().Add(time.Second)
	for running.Load() != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if starts.Load() != 1 {
		t.Fatalf("started %d fetchers", starts.Load())
	}
	r.Set(false)
	if r.On() || running.Load() != 0 || clears.Load() != 1 {
		t.Fatalf("on=%v running=%d clears=%d", r.On(), running.Load(), clears.Load())
	}
	r.Set(false)
	if clears.Load() != 1 {
		t.Fatal("stopping a stopped fetcher cleared again")
	}
	r.Set(true)
	for starts.Load() != 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if starts.Load() != 2 || !r.On() {
		t.Fatal("did not start again")
	}
	r.Set(false)
}

func TestExchangeRatesSettingDefaultsOnAndPersists(t *testing.T) {
	s := newBRSettingsStore(t.TempDir(), nil)
	if !s.behavior().ExchangeRates {
		t.Fatal("exchange rates off by default")
	}
	off := false
	if err := s.applyBehavior(brBehaviorUpdate{ExchangeRates: &off}); err != nil {
		t.Fatal(err)
	}
	if s.behavior().ExchangeRates {
		t.Fatal("off did not persist")
	}
	raw, _ := os.ReadFile(s.path)
	if !strings.Contains(string(raw), `"exchange_rates": false`) {
		t.Fatalf("settings.json %s", raw)
	}
	on := true
	if err := s.applyBehavior(brBehaviorUpdate{ExchangeRates: &on}); err != nil {
		t.Fatal(err)
	}
	if raw, _ := os.ReadFile(s.path); strings.Contains(string(raw), "exchange_rates") {
		t.Fatalf("the default was stored: %s", raw)
	}
}

func TestRatesOffAnswersZerosWithoutAskingKraken(t *testing.T) {
	var calls atomic.Int32
	kraken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
	}))
	defer kraken.Close()
	s := &StatusServer{Outbound: kraken.Client()}
	s.rateState.mu.Lock()
	s.rateState.dcrUSD, s.rateState.source = 20, "kraken"
	s.rateState.mu.Unlock()
	s.krakenRate.mu.Lock()
	s.krakenRate.dcrUSD = 20
	s.krakenRate.lastTry = time.Now()
	s.krakenRate.mu.Unlock()

	s.SetRatesSwitch(newRatesSwitch(context.Background(), func(context.Context) {}, s.ClearRatesCache))
	rec := httptest.NewRecorder()
	s.handleRates(rec, httptest.NewRequest(http.MethodGet, "/rates", nil))

	var out struct {
		DCRUSD float64 `json:"dcr_usd"`
		BTCUSD float64 `json:"btc_usd"`
		Source string  `json:"source"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if rec.Code != http.StatusOK || out.DCRUSD != 0 || out.BTCUSD != 0 || out.Source != "" || calls.Load() != 0 {
		t.Fatalf("status %d, %+v, %d outbound calls", rec.Code, out, calls.Load())
	}
	s.rateState.mu.Lock()
	stale := s.rateState.dcrUSD
	s.rateState.mu.Unlock()
	if stale != 0 {
		t.Fatal("the last served price was kept")
	}
	s.krakenRate.mu.Lock()
	staleKraken := s.krakenRate.dcrUSD
	s.krakenRate.mu.Unlock()
	if staleKraken != 0 {
		t.Fatal("the cached kraken fallback price was kept")
	}
}

func TestBehaviorEndpointSwitchesExchangeRatesLive(t *testing.T) {
	s := &StatusServer{Settings: newBRSettingsStore(t.TempDir(), nil), EffectiveBehavior: brBehavior{ExchangeRates: true}}
	r := newRatesSwitch(context.Background(), func(ctx context.Context) { <-ctx.Done() }, func() {})
	r.Set(true)
	s.SetRatesSwitch(r)

	rec := httptest.NewRecorder()
	s.handleBehavior(rec, httptest.NewRequest(http.MethodPost, "/settings/behavior", strings.NewReader(`{"exchangeRates":false}`)))
	if rec.Code != http.StatusNoContent || r.On() {
		t.Fatalf("status %d, fetcher on %v", rec.Code, r.On())
	}

	rec = httptest.NewRecorder()
	s.handleBehavior(rec, httptest.NewRequest(http.MethodGet, "/settings/behavior", nil))
	var got struct {
		Saved, Effective brBehavior
	}
	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.Saved.ExchangeRates || got.Effective.ExchangeRates {
		t.Fatalf("saved %v effective %v", got.Saved.ExchangeRates, got.Effective.ExchangeRates)
	}
}

// kraken answers every request with a DCR/USD ticker whose last price is price.
type kraken string

func (k kraken) RoundTrip(*http.Request) (*http.Response, error) {
	body := `{"error":[],"result":{"DCRUSD":{"c":["` + string(k) + `","1.0"]}}}`
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}, nil
}

func TestKrakenFallbackRefusesPricesThatAreNotFiniteAndPositive(t *testing.T) {
	for _, bad := range []string{"NaN", "Inf", "+Infinity", "1e400", "-5", "0"} {
		if p, err := fetchKrakenDCRUSD(context.Background(), &http.Client{Transport: kraken(bad)}); err == nil {
			t.Fatalf("%q accepted as %v", bad, p)
		}
	}
	if p, err := fetchKrakenDCRUSD(context.Background(), &http.Client{Transport: kraken("18.25")}); err != nil || p != 18.25 {
		t.Fatalf("18.25 read as %v, %v", p, err)
	}
}

func TestKrakenFallbackDoesNotRestorePricesAfterClearRatesCache(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	httpc := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		close(started)
		<-release
		body := `{"error":[],"result":{"DCRUSD":{"c":["18.25","1.0"]}}}`
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}, nil
	})}

	s := &StatusServer{Outbound: httpc}
	r := newRatesSwitch(context.Background(), func(ctx context.Context) { <-ctx.Done() }, s.ClearRatesCache)
	r.Set(true)
	s.SetRatesSwitch(r)

	done := make(chan float64, 1)
	go func() {
		done <- s.krakenDCRUSD(context.Background(), httpc)
	}()
	<-started

	// Disabling exchange rates while the Kraken request is in flight clears
	// both caches; the returning fetch must not repopulate krakenRate.
	r.Set(false)
	close(release)

	if got := <-done; got != 0 {
		t.Fatalf("in-flight krakenDCRUSD returned %v after ClearRatesCache, want 0", got)
	}
	s.krakenRate.mu.Lock()
	cached := s.krakenRate.dcrUSD
	lastTry := s.krakenRate.lastTry
	s.krakenRate.mu.Unlock()
	if cached != 0 || !lastTry.IsZero() {
		t.Fatalf("krakenRate repopulated after ClearRatesCache: dcrUSD=%v lastTry=%v", cached, lastTry)
	}
}
