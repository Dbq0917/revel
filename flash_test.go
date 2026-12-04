// Copyright (c) 2026 The Revel Framework Authors, All rights reserved.
// Revel Framework source code and usage is governed by a MIT style
// license that can be found in the LICENSE file.

package revel

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
)

// newFlashController builds a controller whose request carries the given raw
// flash cookie and whose response is recorded so the outgoing flash cookie can
// be inspected.
func newFlashController(t *testing.T, rawFlashCookie string) (*Controller, *httptest.ResponseRecorder) {
	t.Helper()
	httpRequest, err := http.NewRequest("GET", "/", nil)
	if err != nil {
		t.Fatal(err)
	}
	if rawFlashCookie != "" {
		httpRequest.AddCookie(&http.Cookie{Name: CookiePrefix + "_FLASH", Value: rawFlashCookie})
	}
	recorder := httptest.NewRecorder()
	controller := NewTestController(recorder, httpRequest)
	return controller, recorder
}

func recordedFlashCookie(t *testing.T, recorder *httptest.ResponseRecorder) *http.Cookie {
	t.Helper()
	cookie, err := getRecordedCookie(recorder, CookiePrefix+"_FLASH")
	if err != nil {
		t.Fatalf("expected a flash cookie to be set: %v", err)
	}
	return cookie
}

// Two requests arriving together with the same flash cookie must not both
// display the message: only the one that claims the generation sees it.
func TestFlashConcurrentClaimShowsOnce(t *testing.T) {
	raw := encodeFlashCookie(7, map[string]string{"success": "saved"})

	// Both requests park inside the filter chain until release is closed,
	// guaranteeing their claims overlap instead of running one after another.
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]bool, 2)
	viewResults := make([]bool, 2)

	for i := range results {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			controller, recorder := newFlashController(t, raw)
			chain := []Filter{func(_ *Controller, _ []Filter) {
				entered <- struct{}{}
				<-release
			}}
			FlashFilter(controller, chain)

			_, results[index] = controller.Flash.Data["success"]
			viewFlash, _ := controller.ViewArgs["flash"].(map[string]string)
			_, viewResults[index] = viewFlash["success"]

			// The consuming request advances the generation and clears the
			// cookie; the losing request must not write anything back.
			if cookies := recorder.HeaderMap["Set-Cookie"]; len(cookies) > 0 {
				cookie := recordedFlashCookie(t, recorder)
				if cookie.MaxAge >= 0 && cookie.Value != "" {
					t.Errorf("request %d unexpectedly kept flash cookie %q", index, cookie.Value)
				}
			}
		}(i)
	}

	<-entered
	<-entered
	close(release)
	wg.Wait()

	seen := 0
	for _, displayed := range results {
		if displayed {
			seen++
		}
	}
	if seen != 1 {
		t.Fatalf("flash should be displayed exactly once, was displayed %d times", seen)
	}
	viewSeen := 0
	for _, displayed := range viewResults {
		if displayed {
			viewSeen++
		}
	}
	if viewSeen != 1 {
		t.Fatalf("template flash should be exposed exactly once, was exposed %d times", viewSeen)
	}
}

// A 500 response must hand the claimed flash back at the same generation so a
// later request can still display it.
func TestFlashRestoredOnInternalServerError(t *testing.T) {
	raw := encodeFlashCookie(3, map[string]string{"error": "boom"})

	controller, recorder := newFlashController(t, raw)
	failingChain := []Filter{func(c *Controller, _ []Filter) {
		c.Response.Status = http.StatusInternalServerError
	}}
	FlashFilter(controller, failingChain)

	cookie := recordedFlashCookie(t, recorder)
	generation, payload, ok := parseFlashCookie(cookie.Value)
	if !ok {
		t.Fatalf("restored cookie is not a versioned flash cookie: %q", cookie.Value)
	}
	if generation != 3 {
		t.Fatalf("generation should be unchanged at 3, got %d", generation)
	}

	restored := map[string]string{}
	ParseKeyValueCookie(payload, func(key, val string) {
		restored[key] = val
	})
	if restored["error"] != "boom" {
		t.Fatalf("flash message was lost on 500, got %v", restored)
	}

	// The claim was released, so the next request displays the flash again.
	nextController, _ := newFlashController(t, cookie.Value)
	FlashFilter(nextController, NilChain)
	if nextController.Flash.Data["error"] != "boom" {
		t.Fatalf("flash should still be available after the 500 page, got %v", nextController.Flash.Data)
	}
}

// A 500 page from a request that never held the claim must not touch the
// existing flash at all.
func TestFlashNonClaimingInternalServerErrorLeavesCookie(t *testing.T) {
	raw := encodeFlashCookie(5, map[string]string{"success": "held"})

	holder, _ := newFlashController(t, raw)
	holderFlash := restoreFlash(holder.Request)
	if !holderFlash.claimed {
		t.Fatal("setup failed: expected the holder to claim the flash")
	}

	controller, recorder := newFlashController(t, raw)
	failingChain := []Filter{func(c *Controller, _ []Filter) {
		c.Response.Status = http.StatusInternalServerError
	}}
	FlashFilter(controller, failingChain)

	if cookies := recorder.HeaderMap["Set-Cookie"]; len(cookies) != 0 {
		t.Fatalf("non-claiming 500 response must not write a flash cookie, got %v", cookies)
	}

	releaseFlashGeneration(holderFlash.generation, holderFlash.rawValue)
}

// Legacy bare-text cookies are imported at generation zero and rewritten in
// the versioned format once the request produces output.
func TestFlashLegacyCookieImported(t *testing.T) {
	legacy := url.QueryEscape("\x00success:saved\x00")

	controller, recorder := newFlashController(t, legacy)
	chain := []Filter{func(c *Controller, _ []Filter) {
		c.Flash.Out["notice"] = "again"
	}}
	FlashFilter(controller, chain)

	if controller.Flash.Data["success"] != "saved" {
		t.Fatalf("legacy flash should be readable, got %v", controller.Flash.Data)
	}

	cookie := recordedFlashCookie(t, recorder)
	generation, payload, ok := parseFlashCookie(cookie.Value)
	if !ok {
		t.Fatalf("expected versioned cookie, got %q", cookie.Value)
	}
	if generation != 1 {
		t.Fatalf("legacy generation zero should advance to one, got %d", generation)
	}
	out := map[string]string{}
	ParseKeyValueCookie(payload, func(key, val string) {
		out[key] = val
	})
	if out["notice"] != "again" {
		t.Fatalf("outgoing flash missing new value, got %v", out)
	}
}

// A versioned cookie whose envelope cannot be parsed is kept verbatim instead
// of being discarded.
func TestFlashUnparsableCookiePreserved(t *testing.T) {
	garbage := flashCookieVersion + flashFieldSep + "not-a-generation"

	controller, recorder := newFlashController(t, garbage)
	FlashFilter(controller, NilChain)

	cookie := recordedFlashCookie(t, recorder)
	if cookie.Value != garbage {
		t.Fatalf("unparsable cookie must be echoed unchanged, got %q", cookie.Value)
	}
	if len(controller.Flash.Data) != 0 {
		t.Fatalf("unparsable cookie must not expose flash data, got %v", controller.Flash.Data)
	}
}
