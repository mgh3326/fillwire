// Package tossapi is the embedded, read-only Toss Securities Open API client
// copied from github.com/mgh3326/go-toss at commit 3cb9bb915fac356d85ea59758172cf760aca8e3c.
//
// This package is kept separate from fillwire's existing Toss REST readers in
// internal/dailycandle and internal/sourcepool/tosschart, and websocket code
// in internal/tossws and internal/quote. See README.md for copied upstream
// usage and protocol notes.
package tossapi
