// Copyright (c) 2012-2016 The Revel Framework Authors, All rights reserved.
// Revel Framework source code and usage is governed by a MIT style
// license that can be found in the LICENSE file.

package revel

import (
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
)

const (
	// flashCookieVersion is the version prefix of the versioned flash cookie
	// format. A versioned cookie looks like:
	//
	//	RV1|<generation>|<url escaped key/value payload>
	//
	// The generation allows concurrent requests carrying the same cookie to
	// coordinate: only the request that advances the generation consumes the
	// incoming flash, the others must leave it untouched.
	flashCookieVersion = "RV1"

	// flashFieldSep separates the version, generation and payload sections of
	// a versioned flash cookie. It cannot appear in the version or the
	// generation and the payload is URL escaped.
	flashFieldSep = "|"
)

// flashClaims tracks which flash generations are currently being served by an
// in-flight request. A claim is keyed by both the generation and the raw
// cookie content so independent sessions with the same generation number do
// not interfere with each other. A claimed generation is removed only by the
// request that advances it (a successful response), or handed back when the
// response fails so a later request can still display the flash.
var flashClaims = struct {
	sync.Mutex
	active map[string]int
}{active: map[string]int{}}

// claimFlashGeneration registers an in-flight claim for the given generation
// and raw cookie content. It returns true only for the first concurrent
// request; subsequent requests with the same cookie see false and must not
// expose the incoming flash.
func claimFlashGeneration(generation uint64, raw string) bool {
	key := flashClaimKey(generation, raw)
	flashClaims.Lock()
	defer flashClaims.Unlock()
	if _, claimed := flashClaims.active[key]; claimed {
		return false
	}
	flashClaims.active[key] = 1
	return true
}

// releaseFlashGeneration drops an in-flight claim, either because the flash
// was consumed by a successful response or because a failed response hands it
// back for a later request.
func releaseFlashGeneration(generation uint64, raw string) {
	key := flashClaimKey(generation, raw)
	flashClaims.Lock()
	defer flashClaims.Unlock()
	delete(flashClaims.active, key)
}

func flashClaimKey(generation uint64, raw string) string {
	return strconv.FormatUint(generation, 10) + flashFieldSep + raw
}

// Flash represents a cookie that is overwritten on each request.
// It allows data to be stored across one page at a time.
// This is commonly used to implement success or error messages.
// E.g. the Post/Redirect/Get pattern:
// http://en.wikipedia.org/wiki/Post/Redirect/Get
type Flash struct {
	// `Data` is the input which is read in `restoreFlash`, `Out` is the output which is set in a FLASH cookie at the end of the `FlashFilter()`
	Data, Out map[string]string

	// generation is the generation carried by the incoming flash cookie. New
	// outgoing flash is always written at generation+1 so a response that
	// carries flash advances the generation.
	generation uint64

	// rawValue holds the raw value of the incoming flash cookie. It is used as
	// part of the in-memory claim key and to echo back cookies that cannot be
	// parsed so their content is never silently dropped.
	rawValue string

	// claimed reports whether this request holds the in-memory claim for the
	// incoming generation. Only the claiming request may expose the incoming
	// flash and only it may retire that generation on the way out.
	claimed bool

	// hasCookie reports whether a flash cookie was present on the request.
	hasCookie bool

	// unparsable holds the raw value of a cookie whose versioned envelope could
	// not be parsed. It is written back unchanged instead of being discarded.
	unparsable string

	// unparsableClaimed reports whether this request holds the claim for an
	// unparsable cookie. Only the claiming request may echo it back.
	unparsableClaimed bool
}

// Error serializes the given msg and args to an "error" key within
// the Flash cookie.
func (f Flash) Error(msg string, args ...interface{}) {
	if len(args) == 0 {
		f.Out["error"] = msg
	} else {
		f.Out["error"] = fmt.Sprintf(msg, args...)
	}
}

// Success serializes the given msg and args to a "success" key within
// the Flash cookie.
func (f Flash) Success(msg string, args ...interface{}) {
	if len(args) == 0 {
		f.Out["success"] = msg
	} else {
		f.Out["success"] = fmt.Sprintf(msg, args...)
	}
}

// FlashFilter is a Revel Filter that retrieves and sets the flash cookie.
// Within Revel, it is available as a Flash attribute on Controller instances.
// The name of the Flash cookie is set as CookiePrefix + "_FLASH".
func FlashFilter(c *Controller, fc []Filter) {
	c.Flash = restoreFlash(c.Request)
	c.ViewArgs["flash"] = c.Flash.Data

	// Finalize in a defer so a panic that becomes a 500 error page still gets a
	// chance to return the claimed flash instead of losing it.
	defer c.storeFlash()
	fc[0](c, fc[1:])
}

// storeFlash writes the outgoing flash cookie, applying the generation claim
// rules:
//   - A failed response (500) hands the incoming flash back unchanged and
//     releases the claim so the next request can still display it.
//   - A successful response from the claiming request advances the generation,
//     which retires the incoming flash and releases the claim.
//   - A response from a request that never held the claim leaves the incoming
//     generation alone and only carries newly produced outgoing flash.

func (c *Controller) storeFlash() {
	flash := c.Flash

	// A cookie that could not be parsed is echoed back verbatim, but only by
	// the request that holds the claim, so racing responses cannot overwrite
	// each other.
	if flash.unparsable != "" {
		if flash.unparsableClaimed {
			releaseFlashGeneration(flash.generation, flash.rawValue)
			c.setFlashCookie(flash.unparsable)
		}
		return
	}

	if flash.claimed && c.Response.Status == http.StatusInternalServerError {
		// The error page must not swallow the flash: restore everything that
		// was claimed, at the same generation, and let another request claim it.
		releaseFlashGeneration(flash.generation, flash.rawValue)
		flash.claimed = false
		for key, value := range flash.Data {
			if _, exists := flash.Out[key]; !exists {
				flash.Out[key] = value
			}
		}
		c.setFlashCookie(encodeFlashCookie(flash.generation, flash.Out))
		return
	}

	outGeneration := flash.generation
	if flash.claimed {
		// Advancing the generation is what consumes the incoming flash.
		outGeneration = flash.generation + 1
		releaseFlashGeneration(flash.generation, flash.rawValue)
	} else if c.Response.Status == http.StatusInternalServerError {
		// This request never held the flash. Writing a cookie from a failed
		// response could overwrite the claiming request's restoration, so leave
		// the existing flash completely untouched.
		return
	}

	if len(flash.Out) == 0 {
		// Nothing new to carry and no error to recover from: expire the cookie
		// so the flash is not displayed again.
		if flash.claimed || !flash.hasCookie {
			c.setFlashCookie("")
		}
		// A non-claiming request with no new output leaves the existing cookie
		// untouched so it cannot overwrite the consuming request's response.
		return
	}

	c.setFlashCookie(encodeFlashCookie(outGeneration, flash.Out))
}

// setFlashCookie writes the flash cookie. An empty value expires the cookie.
func (c *Controller) setFlashCookie(value string) {
	cookie := &http.Cookie{
		Name:     CookiePrefix + "_FLASH",
		Value:    value,
		HttpOnly: true,
		Secure:   CookieSecure,
		SameSite: CookieSameSite,
		Path:     "/",
	}
	if value == "" {
		cookie.MaxAge = -1
	}
	c.SetCookie(cookie)
}

// encodeFlashCookie serializes a flash map into a versioned cookie value at the
// given generation. The key/value payload keeps the historical null-delimited
// framing and is URL escaped, matching the legacy on-the-wire encoding.
func encodeFlashCookie(generation uint64, data map[string]string) string {
	var payload string
	for key, value := range data {
		payload += "\x00" + key + ":" + value + "\x00"
	}
	return flashCookieVersion + flashFieldSep +
		strconv.FormatUint(generation, 10) + flashFieldSep +
		url.QueryEscape(payload)
}

// restoreFlash deserializes a Flash cookie struct from a request.
func restoreFlash(req *Request) Flash {
	flash := Flash{
		Data: map[string]string{},
		Out:  map[string]string{},
	}
	cookie, err := req.Cookie(CookiePrefix + "_FLASH")
	if err != nil {
		return flash
	}

	flash.hasCookie = true
	raw := cookie.GetValue()
	flash.rawValue = raw

	if strings.HasPrefix(raw, flashCookieVersion+flashFieldSep) {
		generation, payload, ok := parseFlashCookie(raw)
		if !ok {
			// Versioned but unreadable: keep the raw value so storeFlash can
			// echo it back instead of destroying it.
			flash.unparsable = raw
			flash.unparsableClaimed = claimFlashGeneration(flash.generation, raw)
			return flash
		}
		flash.generation = generation
		ParseKeyValueCookie(payload, func(key, val string) {
			flash.Data[key] = val
		})
	} else {
		// Legacy cookie: import its value as-is at generation zero. The null
		// delimited payload is still parsed with the historical parser.
		flash.generation = 0
		ParseKeyValueCookie(raw, func(key, val string) {
			flash.Data[key] = val
		})
	}

	// Only the first concurrent request for this exact cookie may display the
	// incoming flash. Racing requests keep an empty Data map.
	if len(flash.Data) > 0 {
		flash.claimed = claimFlashGeneration(flash.generation, raw)
	}
	if !flash.claimed {
		flash.Data = map[string]string{}
	}
	return flash
}

// parseFlashCookie splits a versioned flash cookie into its generation and
// escaped payload. It returns ok=false when the envelope cannot be parsed.
func parseFlashCookie(raw string) (generation uint64, payload string, ok bool) {
	parts := strings.SplitN(raw, flashFieldSep, 3)
	if len(parts) != 3 || parts[0] != flashCookieVersion {
		return 0, "", false
	}
	generation, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return 0, "", false
	}
	return generation, parts[2], true
}
