// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"encoding/base64"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/companyzero/bisonrelay/rpc"
	"github.com/companyzero/bisonrelay/zkidentity"
)

// postEmbedRE matches BR's --embed[k=v,...]-- post body tag (and the parallel
// --download[...]-- chat-side tag, which posts drop). Mirrors the dashboard's
// brPostEmbedRE so author and consumer agree on the wire form.
var postEmbedRE = regexp.MustCompile(`--(embed|download)\[(.*?)\]--`)

const (
	// feedTitleCap matches clientdb's maxTitleLen.
	feedTitleCap        = 255
	feedDescriptionCap  = 1024
	feedSnippetCap      = 280
	maxFeedEmbeds       = 64
	maxEmbedMimeLen     = 255
	maxEmbedDownloadLen = 128
)

// feedEmbed describes one --embed[...]-- tag without its inline payload;
// bytes are served separately by /posts/embed-data.
type feedEmbed struct {
	Index    int    `json:"index"`
	Mime     string `json:"mime"`
	Alt      string `json:"alt,omitempty"`
	Filename string `json:"filename,omitempty"`
	Size     int    `json:"size,omitempty"`
	Cost     uint64 `json:"cost,omitempty"`
	Download string `json:"download,omitempty"`
	HasData  bool   `json:"has_data"`
}

type feedFirstImage struct {
	Index      int    `json:"index"`
	Mime       string `json:"mime"`
	Alt        string `json:"alt,omitempty"`
	HasData    bool   `json:"has_data"`
	IsDownload bool   `json:"is_download"`
}

type feedHeart struct {
	User string `json:"user"`
	Nick string `json:"nick"`
}

type feedPost struct {
	ID              string          `json:"id"`
	From            string          `json:"from"`
	AuthorID        string          `json:"author_id"`
	AuthorNick      string          `json:"author_nick"`
	Date            int64           `json:"date"`
	Published       int64           `json:"published,omitempty"`
	LastStatusTS    int64           `json:"last_status_ts"`
	Title           string          `json:"title"`
	Description     string          `json:"description,omitempty"`
	Snippet         string          `json:"snippet,omitempty"`
	HasMore         bool            `json:"has_more,omitempty"`
	Relayed         bool            `json:"relayed,omitempty"`
	RelayerNick     string          `json:"relayer_nick,omitempty"`
	HeartsCount     int             `json:"hearts_count"`
	HeartedByMe     bool            `json:"hearted_by_me"`
	HeartedBy       []feedHeart     `json:"hearted_by,omitempty"`
	CommentsCount   int             `json:"comments_count"`
	CommenterCount  int             `json:"commenter_count"`
	LastCommentTS   int64           `json:"last_comment_ts,omitempty"`
	LastCommentNick string          `json:"last_comment_nick,omitempty"`
	ReceiptCount    int             `json:"receipt_count,omitempty"`
	Embeds          []feedEmbed     `json:"embeds,omitempty"`
	FirstImage      *feedFirstImage `json:"first_image,omitempty"`
}

// parseEmbedArgs parses the comma-separated k=v list inside an --embed[...]--
// tag. data= payloads are flagged but not retained; /posts/embed-data
// re-extracts the bytes on demand. "part" is accepted as an alias for "name"
// because a relayed embed arrives re-serialized with part= (mdembeds
// EmbeddedArgs.String) where the author wrote name=.
//
// All retained string fields are clamped and cloned so cached feed projections
// never retain multi-megabyte values or pin the backing post body string.
func parseEmbedArgs(inner string) feedEmbed {
	var e feedEmbed
	for rest := inner; rest != ""; {
		part, after, _ := strings.Cut(rest, ",")
		rest = after
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		switch k {
		case "name", "part":
			if e.Filename == "" {
				e.Filename = v
			}
		case "filename":
			e.Filename = v
		case "type":
			e.Mime = v
		case "data":
			if v != "" {
				e.HasData = true
			}
		case "size":
			if n, err := strconv.Atoi(v); err == nil && n > 0 {
				e.Size = n
			}
		case "alt":
			// Clamp percent-encoded input before QueryUnescape so a multi-MB
			// alt= value cannot force a large temporary allocation. A UTF-8
			// rune is at most 4 bytes (12 bytes percent-encoded).
			rawAlt := v
			if maxEnc := feedTitleCap * 12; len(rawAlt) > maxEnc {
				rawAlt = rawAlt[:maxEnc]
				if n := len(rawAlt); n >= 1 && rawAlt[n-1] == '%' {
					rawAlt = rawAlt[:n-1]
				} else if n >= 2 && rawAlt[n-2] == '%' {
					rawAlt = rawAlt[:n-2]
				}
			}
			if dec, err := url.QueryUnescape(rawAlt); err == nil {
				e.Alt = dec
			} else {
				e.Alt = rawAlt
			}
		case "download":
			e.Download = v
		case "cost":
			if n, err := strconv.ParseUint(v, 10, 64); err == nil {
				e.Cost = n
			}
		}
	}
	e.Filename = cloneTruncateRunes(e.Filename, feedTitleCap)
	e.Alt = cloneTruncateRunes(e.Alt, feedTitleCap)
	e.Mime = cloneTruncateRunes(e.Mime, maxEmbedMimeLen)
	e.Download = cloneTruncateRunes(e.Download, maxEmbedDownloadLen)
	return e
}

// stripEmbeds removes every embed tag from a post body, returning the plain
// text between tags and the parsed embed list (capped at maxFeedEmbeds).
// Chat-side --download[...]-- tags are dropped without a feed entry, matching
// the dashboard renderer.
func stripEmbeds(main string) (string, []feedEmbed) {
	if main == "" {
		return "", nil
	}
	matches := postEmbedRE.FindAllStringSubmatchIndex(main, -1)
	if len(matches) == 0 {
		return main, nil
	}
	var b strings.Builder
	var embeds []feedEmbed
	last := 0
	for _, m := range matches {
		b.WriteString(main[last:m[0]])
		if main[m[2]:m[3]] == "embed" && len(embeds) < maxFeedEmbeds {
			e := parseEmbedArgs(main[m[4]:m[5]])
			e.Index = len(embeds)
			embeds = append(embeds, e)
		}
		last = m[1]
	}
	b.WriteString(main[last:])
	return b.String(), embeds
}

// embedDataAt returns the mime and inline base64 payload of the idx-th
// --embed[...]-- tag in a post body. Walked incrementally on demand so the
// feed path never holds payload bytes and scanning stops at idx.
func embedDataAt(main string, idx int) (mime, dataB64 string, ok bool) {
	n := 0
	rest := main
	for {
		m := postEmbedRE.FindStringSubmatchIndex(rest)
		if m == nil {
			return "", "", false
		}
		kind := rest[m[2]:m[3]]
		inner := rest[m[4]:m[5]]
		rest = rest[m[1]:]
		if kind != "embed" {
			continue
		}
		if n != idx {
			n++
			continue
		}
		for args := inner; args != ""; {
			part, after, _ := strings.Cut(args, ",")
			args = after
			k, v, hasEq := strings.Cut(part, "=")
			if !hasEq {
				continue
			}
			switch k {
			case "type":
				mime = v
			case "data":
				dataB64 = v
			}
		}
		return mime, dataB64, dataB64 != ""
	}
}

func cloneTruncateRunes(s string, max int) string {
	if s == "" {
		return ""
	}
	return strings.Clone(truncateRunes(s, max))
}

func truncateRunes(s string, max int) string {
	if max <= 0 {
		return ""
	}
	if len(s) <= max {
		return s
	}
	count := 0
	for i := range s {
		if count == max {
			p := s[:i]
			if !utf8.ValidString(p) {
				return string([]rune(p))
			}
			return strings.Clone(p)
		}
		count++
	}
	return s
}

// deriveTitle picks the feed title: the explicit title attribute when set,
// else the first non-empty line of the embed-stripped body. Mirrors BR's
// clientintf.PostTitle except shortcodes are removed first so a leading
// image embed cannot leak into the title.
func deriveTitle(attrs map[string]string, plain string) string {
	src := strings.TrimSpace(attrs[rpc.RMPTitle])
	if src == "" {
		src = plain
	}
	for len(src) > 0 {
		var line string
		if idx := strings.IndexAny(src, "\r\n"); idx >= 0 {
			line = src[:idx]
			src = src[idx+1:]
		} else {
			line = src
			src = ""
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		return strings.Clone(truncateRunes(line, feedTitleCap))
	}
	return ""
}

// fallbackEmbedTitle names a post whose body is only embeds.
func fallbackEmbedTitle(embeds []feedEmbed) string {
	for _, e := range embeds {
		if !strings.HasPrefix(e.Mime, "image/") {
			continue
		}
		if e.Alt != "" {
			return cloneTruncateRunes(e.Alt, feedTitleCap)
		}
		if e.Filename != "" {
			return cloneTruncateRunes(e.Filename, feedTitleCap)
		}
		return "(image)"
	}
	if len(embeds) > 0 {
		e := embeds[0]
		if e.Alt != "" {
			return cloneTruncateRunes(e.Alt, feedTitleCap)
		}
		if e.Filename != "" {
			return cloneTruncateRunes(e.Filename, feedTitleCap)
		}
		return "(attachment)"
	}
	return ""
}

// deriveSnippet collapses the embed-stripped body into a single-spaced
// preview capped at max runes. The bool reports whether content was cut.
func deriveSnippet(plain string, max int) (string, bool) {
	if plain == "" {
		return "", false
	}
	var b strings.Builder
	runeCount := 0
	inSpace := false
	hasWord := false
	hasInvalid := false
	finalizeTrunc := func() string {
		s := b.String()
		if hasInvalid {
			s = string([]rune(s))
		}
		return strings.TrimSpace(s) + "..."
	}
	for i := 0; i < len(plain); {
		r, size := utf8.DecodeRuneInString(plain[i:])
		invalid := r == utf8.RuneError && size == 1
		if !invalid && unicode.IsSpace(r) {
			if hasWord {
				inSpace = true
			}
			i += size
			continue
		}
		if max <= 0 {
			return "...", true
		}
		if inSpace {
			if runeCount == max {
				return finalizeTrunc(), true
			}
			b.WriteByte(' ')
			runeCount++
			inSpace = false
			if runeCount == max {
				return finalizeTrunc(), true
			}
		} else if runeCount == max {
			return finalizeTrunc(), true
		}
		if !hasWord {
			b.Grow(min(len(plain), max*2))
			hasWord = true
		}
		b.WriteString(plain[i : i+size])
		if invalid {
			hasInvalid = true
		}
		runeCount++
		i += size
	}
	if !hasWord {
		return "", false
	}
	return b.String(), false
}

// firstImage picks the first image embed for the feed card hero.
func firstImage(embeds []feedEmbed) *feedFirstImage {
	for _, e := range embeds {
		if !strings.HasPrefix(e.Mime, "image/") {
			continue
		}
		return &feedFirstImage{
			Index:      e.Index,
			Mime:       e.Mime,
			Alt:        e.Alt,
			HasData:    e.HasData,
			IsDownload: e.Download != "",
		}
	}
	return nil
}

// aggregateHearts folds time-ordered status updates into the current heart
// state: the last RMPSHeart per user is their toggle state (1 adds, 0
// removes; rpc/routedrpc.go). Same walk as handlePostHearts.
func aggregateHearts(updates []rpc.PostMetadataStatus, myID string) (count int, byMe bool, by []feedHeart) {
	type heartState struct {
		mode string
		nick string
	}
	last := make(map[string]heartState)
	order := make([]string, 0, len(updates))
	for _, u := range updates {
		if u.Attributes == nil {
			continue
		}
		mode, ok := u.Attributes[rpc.RMPSHeart]
		if !ok || (mode != rpc.RMPSHeartYes && mode != rpc.RMPSHeartNo) {
			continue
		}
		from := u.Attributes[rpc.RMPStatusFrom]
		if _, seen := last[from]; !seen {
			order = append(order, from)
		}
		last[from] = heartState{mode: mode, nick: u.Attributes[rpc.RMPFromNick]}
	}
	for _, from := range order {
		st := last[from]
		if st.mode != rpc.RMPSHeartYes {
			continue
		}
		if from == myID {
			byMe = true
		}
		by = append(by, feedHeart{User: from, Nick: st.nick})
	}
	return len(by), byMe, by
}

// aggregateComments counts comment status updates, distinct commenters and
// the newest comment, then merges sent-but-unreplicated own comments using
// the same text+parent dedupe as /posts/comments so feed counts match the
// detail thread.
func aggregateComments(updates []rpc.PostMetadataStatus, myID, myNick string,
	unrepl []unreplComment) (count, commenters int, lastTS int64, lastNick string) {

	seen := make(map[string]struct{})
	ownKeys := make(map[string]struct{})
	for _, u := range updates {
		if u.Attributes == nil {
			continue
		}
		body := u.Attributes[rpc.RMPSComment]
		if body == "" {
			continue
		}
		from := u.Attributes[rpc.RMPStatusFrom]
		count++
		seen[from] = struct{}{}
		if from == myID {
			ownKeys[body+"\x00"+u.Attributes[rpc.RMPParent]] = struct{}{}
		}
		var ts int64
		if tsStr := u.Attributes[rpc.RMPTimestamp]; tsStr != "" {
			// Status updates carry hex timestamps (BR client_posts.go
			// writes FormatInt(.., 16)); a base-10 parse turns all-digit
			// hex values into dates around 1972.
			if n, err := strconv.ParseInt(tsStr, 16, 64); err == nil {
				ts = n
			}
		}
		if ts >= lastTS {
			lastTS = ts
			lastNick = u.Attributes[rpc.RMPFromNick]
		}
	}
	for _, e := range unrepl {
		if _, dup := ownKeys[e.Comment+"\x00"+e.Parent]; dup {
			continue
		}
		count++
		seen[myID] = struct{}{}
		if e.Timestamp >= lastTS {
			lastTS = e.Timestamp
			lastNick = myNick
		}
	}
	return count, len(seen), lastTS, lastNick
}

// handlePostsEmbedData streams the inline payload of one --embed[...]-- tag
// from a post body, selected by ?uid=<author>&pid=<post>&index=<n>. Only
// data= embeds are served; download (paid file transfer) embeds 404 since
// those bytes are fetched via /content/get with explicit consent. Posts are
// content-addressed and immutable, so responses carry a long-lived cache
// header.
func (s *StatusServer) handlePostsEmbedData(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	c := s.currentClient()
	if c == nil {
		http.Error(w, "BR client not yet running", http.StatusServiceUnavailable)
		return
	}
	uidStr := strings.TrimSpace(r.URL.Query().Get("uid"))
	pidStr := strings.TrimSpace(r.URL.Query().Get("pid"))
	if uidStr == "" || pidStr == "" {
		http.Error(w, "uid and pid query params are required", http.StatusBadRequest)
		return
	}
	var uid zkidentity.ShortID
	if err := uid.FromString(uidStr); err != nil {
		http.Error(w, "invalid uid: "+err.Error(), http.StatusBadRequest)
		return
	}
	var pid zkidentity.ShortID
	if err := pid.FromString(pidStr); err != nil {
		http.Error(w, "invalid pid: "+err.Error(), http.StatusBadRequest)
		return
	}
	idx := 0
	if idxStr := strings.TrimSpace(r.URL.Query().Get("index")); idxStr != "" {
		n, err := strconv.Atoi(idxStr)
		if err != nil || n < 0 {
			http.Error(w, "invalid index", http.StatusBadRequest)
			return
		}
		idx = n
	}
	pm, err := c.ReadPost(uid, pid)
	if err != nil {
		http.Error(w, "read post: "+err.Error(), http.StatusNotFound)
		return
	}
	_, dataB64, ok := embedDataAt(pm.Attributes[rpc.RMPMain], idx)
	if !ok {
		http.Error(w, "no inline data at embed index", http.StatusNotFound)
		return
	}
	// Reject oversized payloads before decoding (+2 accounts for trailing
	// base64 padding slack; exact byte length is verified again below).
	if int64(base64.StdEncoding.DecodedLen(len(dataB64))) > brMaxPayloadBytes+2 {
		http.Error(w, "embed too large", http.StatusRequestEntityTooLarge)
		return
	}
	raw, err := base64.StdEncoding.DecodeString(dataB64)
	if err != nil {
		http.Error(w, "invalid embed data: "+err.Error(), http.StatusBadRequest)
		return
	}
	// The post this embed came out of already fit one BR payload, so anything
	// larger is a crafted body asking for an outsized allocation.
	if int64(len(raw)) > brMaxPayloadBytes {
		http.Error(w, "embed too large", http.StatusRequestEntityTooLarge)
		return
	}
	writeSafePeerEmbedResponse(w, raw)
}

// safeInlineEmbedMIMEs are the only raster formats served inline for
// peer-supplied post embed bytes. Active formats (HTML, SVG, scripts) and
// arbitrary peer-declared MIME types are forced to opaque downloads.
var safeInlineEmbedMIMEs = map[string]bool{
	"image/jpeg": true,
	"image/png":  true,
	"image/gif":  true,
	"image/webp": true,
}

func writeSafePeerEmbedResponse(w http.ResponseWriter, raw []byte) {
	detected := http.DetectContentType(raw)
	ctype := "application/octet-stream"
	if safeInlineEmbedMIMEs[detected] {
		ctype = detected
	} else {
		w.Header().Set("Content-Disposition", "attachment")
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
	w.Header().Set("Content-Type", ctype)
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.Header().Set("Cache-Control", "private, max-age=31536000, immutable")
	_, _ = w.Write(raw)
}
