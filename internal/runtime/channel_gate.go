// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/companyzero/bisonrelay/client"
	"github.com/decred/dcrlnd/lnrpc"
	"github.com/decred/slog"
)

const (
	seederURL = "https://bisonrelay.org/api/live"

	// maxSeederBodyBytes caps the JSON payload read from /api/live.
	maxSeederBodyBytes = 1 << 20

	// Hardcoded fallback used when the default mainnet seeder is unreachable.
	// Sourced from bisonrelay/client/client_onboard.go:209-210.
	fallbackHubPubkey = "03bd03386d7b2efe80ae46d6c8cfcfdfcf9c9297a465ac0d48c110d11ae58ed509"
	fallbackHubAddr   = "hub0.bisonrelay.org:9735"
)

type seederResponse struct {
	ServerGroups []struct {
		Brserver string `json:"brserver"`
		Lnd      string `json:"lnd"`
		IsMaster bool   `json:"isMaster"`
		Online   bool   `json:"online"`
	} `json:"serverGroups"`
}

// seederLiveURL derives the /api/live URL from the configured BRServer host,
// matching cachedSeederDialer.
func seederLiveURL(brServer string) string {
	s := strings.TrimSpace(brServer)
	if s == "" {
		return seederURL
	}
	if strings.HasPrefix(s, "https://") || strings.HasPrefix(s, "http://") {
		return strings.TrimRight(s, "/") + "/api/live"
	}
	return fmt.Sprintf("https://%s/api/live", s)
}

func isDefaultSeederServer(brServer string) bool {
	s := strings.ToLower(strings.TrimSpace(brServer))
	return s == "" || s == "bisonrelay.org" || s == "bisonrelay.org:443"
}

// resolveHubPeer queries the default seeder once for the recommended hub LN
// node. On any failure (network, rate limit, parse) it returns the hardcoded
// fallback values.
func resolveHubPeer(ctx context.Context, httpc *http.Client, log slog.Logger) (pubkey, uri string) {
	return resolveHubPeerURL(ctx, httpc, seederURL, true, log)
}

func resolveHubPeerURL(ctx context.Context, httpc *http.Client, liveURL string, allowMainnetFallback bool, log slog.Logger) (pubkey, uri string) {
	fallback := func() (string, string) {
		if allowMainnetFallback {
			return fallbackHubPubkey, fallbackHubPubkey + "@" + fallbackHubAddr
		}
		return "", ""
	}

	queryCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(queryCtx, http.MethodGet, liveURL, nil)
	if err != nil {
		log.Warnf("seeder request build failed (%s): %v", liveURL, err)
		return fallback()
	}
	resp, err := httpc.Do(req)
	if err != nil {
		log.Warnf("seeder query failed (%s): %v", liveURL, err)
		return fallback()
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		log.Warnf("seeder returned HTTP %d (%s)", resp.StatusCode, liveURL)
		return fallback()
	}

	var seed seederResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxSeederBodyBytes)).Decode(&seed); err != nil {
		log.Warnf("seeder response decode failed (%s): %v", liveURL, err)
		return fallback()
	}
	for _, g := range seed.ServerGroups {
		if !g.IsMaster || !g.Online {
			continue
		}
		idx := strings.Index(g.Lnd, "@")
		if idx <= 0 || idx >= len(g.Lnd)-1 {
			continue
		}
		log.Infof("Seeder returned hub LN node %s", g.Lnd)
		return g.Lnd[:idx], g.Lnd
	}
	log.Warnf("seeder returned no online master group (%s)", liveURL)
	return fallback()
}

// waitForChannelToHub polls dcrlnd's ListChannels until an active channel to
// the seeder-recommended hub exists. The seeder is queried once at the
// start; subsequent retries only touch the local dcrlnd, so this gate
// cannot trip the seeder rate limit. When brServerDirect is set, no seeder
// exists to query so this gate passes immediately and CheckServerSession
// validates LN usability against the relay's own LN node upon connect.
func waitForChannelToHub(ctx context.Context, pc *client.DcrlnPaymentClient, tracker *Tracker, httpc *http.Client, brServer string, brServerDirect bool, log slog.Logger) error {
	if brServerDirect {
		log.Infof("Skipping seeder hub-channel gate on brserverdirect (%s)", brServer)
		tracker.MarkChannelReady()
		return nil
	}
	hubPubkey, hubURI := resolveHubPeerURL(ctx, httpc, seederLiveURL(brServer), isDefaultSeederServer(brServer), log)
	if hubPubkey == "" {
		log.Warnf("No hub peer resolved from seeder %s; skipping pre-connect hub channel gate", brServer)
		tracker.MarkChannelReady()
		return nil
	}
	tracker.SetRecommendedPeer(hubURI)

	const (
		probeTimeout = 5 * time.Second
		minBackoff   = 10 * time.Second
		maxBackoff   = 30 * time.Second
	)

	backoff := minBackoff
	for {
		probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
		resp, err := pc.LNRPC().ListChannels(probeCtx, &lnrpc.ListChannelsRequest{ActiveOnly: true})
		cancel()

		if err == nil {
			for _, ch := range resp.Channels {
				if strings.EqualFold(ch.RemotePubkey, hubPubkey) {
					log.Infof("Found active channel to hub (%s)", ch.ChannelPoint)
					tracker.MarkChannelReady()
					return nil
				}
			}
			tracker.SetChannelWaiting(fmt.Sprintf("no active channel to recommended hub; %d active channels total", len(resp.Channels)))
		} else {
			tracker.SetChannelWaiting(fmt.Sprintf("ListChannels: %v", err))
		}

		select {
		case <-time.After(backoff):
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
