// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/companyzero/bisonrelay/rpc"
)

func TestEmbedDataAtIncremental(t *testing.T) {
	body := "intro --download[nick=a,name=b]-- --embed[type=image/png,data=QUFB]-- mid --embed[type=image/jpeg,data=QkJC]-- end"
	mime0, data0, ok0 := embedDataAt(body, 0)
	if !ok0 || mime0 != "image/png" || data0 != "QUFB" {
		t.Fatalf("idx 0: got (%q, %q, %v)", mime0, data0, ok0)
	}
	mime1, data1, ok1 := embedDataAt(body, 1)
	if !ok1 || mime1 != "image/jpeg" || data1 != "QkJC" {
		t.Fatalf("idx 1: got (%q, %q, %v)", mime1, data1, ok1)
	}
	if _, _, ok2 := embedDataAt(body, 2); ok2 {
		t.Fatal("idx 2 unexpectedly matched")
	}
}

func TestTruncateRunesDeriveTitleAndSnippetEquivalence(t *testing.T) {
	refTruncate := func(s string, max int) string {
		if max <= 0 {
			return ""
		}
		runes := []rune(s)
		if len(runes) <= max {
			return s
		}
		return string(runes[:max])
	}
	refTitle := func(attrs map[string]string, plain string) string {
		src := strings.TrimSpace(attrs[rpc.RMPTitle])
		if src == "" {
			src = plain
		}
		src = strings.ReplaceAll(src, "\r", "\n")
		for _, line := range strings.Split(src, "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			return refTruncate(line, feedTitleCap)
		}
		return ""
	}
	refSnippet := func(plain string, max int) (string, bool) {
		s := strings.Join(strings.Fields(plain), " ")
		if s == "" {
			return "", false
		}
		runes := []rune(s)
		if len(runes) <= max {
			return s, false
		}
		return strings.TrimSpace(string(runes[:max])) + "...", true
	}

	inputs := []string{
		"",
		"   \t\r\n  ",
		"hello",
		"hello world",
		"hello   world   ",
		"\r\n  \r  First Title  \r\nSecond line",
		"café naïve 🚀🔥🎉 日本語テスト",
		"a\u2003\u00a0b\tc\nd",
		"bad\xff\xfeutf8 text here",
		strings.Repeat("word ", 100),
		strings.Repeat("é", 300),
	}
	for _, s := range inputs {
		for _, max := range []int{0, 1, 2, 5, 6, 7, 10, 80, 280} {
			if got, want := truncateRunes(s, max), refTruncate(s, max); got != want {
				t.Errorf("truncateRunes(%q, %d) = %q, want %q", s, max, got, want)
			}
			gotSnip, gotMore := deriveSnippet(s, max)
			wantSnip, wantMore := refSnippet(s, max)
			if gotSnip != wantSnip || gotMore != wantMore {
				t.Errorf("deriveSnippet(%q, %d) = (%q, %v), want (%q, %v)", s, max, gotSnip, gotMore, wantSnip, wantMore)
			}
		}
		if got, want := deriveTitle(nil, s), refTitle(nil, s); got != want {
			t.Errorf("deriveTitle(nil, %q) = %q, want %q", s, got, want)
		}
	}

	// Verify 0 heap allocations on short strings under max.
	short := strings.Repeat("a", 120)
	allocs := testing.AllocsPerRun(50, func() {
		_ = truncateRunes(short, 255)
	})
	if allocs != 0 {
		t.Errorf("truncateRunes(120 bytes, 255) allocs = %v, want 0", allocs)
	}
}

func TestPostEnrichCapsEmbedMetadataCountAndFallbackTitle(t *testing.T) {
	bigName := strings.Repeat("n", 4096)
	bigAltEncoded := strings.Repeat("%C3%A9", 1000) // 1000 'é' runes percent-encoded
	bigMime := "image/" + strings.Repeat("x", 1024)
	bigDownload := strings.Repeat("a", 1024)

	var body strings.Builder
	body.WriteString("hello ")
	fmt.Fprintf(&body, "--embed[name=%s,alt=%s,type=%s,download=%s,data=AAAA]--",
		bigName, bigAltEncoded, bigMime, bigDownload)
	for i := 1; i < maxFeedEmbeds+40; i++ {
		fmt.Fprintf(&body, "--embed[type=image/png,name=f%d.png,data=BBBB]--", i)
	}
	body.WriteString(" world")

	plain, embeds := stripEmbeds(body.String())
	if plain != "hello  world" {
		t.Fatalf("plain = %q, want all embed tags stripped", plain)
	}
	if len(embeds) != maxFeedEmbeds {
		t.Fatalf("len(embeds) = %d, want cap %d", len(embeds), maxFeedEmbeds)
	}
	for i, e := range embeds {
		if e.Index != i {
			t.Fatalf("embeds[%d].Index = %d, want %d", i, e.Index, i)
		}
	}
	e0 := embeds[0]
	if len([]rune(e0.Filename)) != feedTitleCap {
		t.Fatalf("Filename rune len = %d, want %d", len([]rune(e0.Filename)), feedTitleCap)
	}
	if !utf8.ValidString(e0.Alt) || len([]rune(e0.Alt)) != feedTitleCap {
		t.Fatalf("Alt rune len = %d valid=%v, want %d valid UTF-8", len([]rune(e0.Alt)), utf8.ValidString(e0.Alt), feedTitleCap)
	}
	if len([]rune(e0.Mime)) != maxEmbedMimeLen {
		t.Fatalf("Mime rune len = %d, want %d", len([]rune(e0.Mime)), maxEmbedMimeLen)
	}
	if len([]rune(e0.Download)) != maxEmbedDownloadLen {
		t.Fatalf("Download rune len = %d, want %d", len([]rune(e0.Download)), maxEmbedDownloadLen)
	}
	if !e0.HasData {
		t.Fatal("expected HasData=true on embeds[0]")
	}

	// embedDataAt still extracts data cleanly on demand.
	if _, dataB64, ok := embedDataAt(body.String(), 0); !ok || dataB64 != "AAAA" {
		t.Fatalf("embedDataAt(0) = (%q, %v), want (AAAA, true)", dataB64, ok)
	}

	// fallbackEmbedTitle truncates oversized filenames directly too.
	for _, mime := range []string{"image/png", "application/octet-stream"} {
		got := fallbackEmbedTitle([]feedEmbed{{Mime: mime, Filename: bigName}})
		if len([]rune(got)) != feedTitleCap {
			t.Fatalf("fallbackEmbedTitle(%s) rune len = %d, want %d", mime, len([]rune(got)), feedTitleCap)
		}
	}
}
