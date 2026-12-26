// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"errors"
	"testing"

	"github.com/companyzero/bisonrelay/client"
)

func TestSendFinished(t *testing.T) {
	failed := errors.New("failed")
	tests := []struct {
		name string
		last client.SendProgress
		err  error
		want bool
	}{
		{"every item sent", client.SendProgress{Sent: 5, Total: 5}, nil, true},
		{"cut short", client.SendProgress{Sent: 2, Total: 5}, nil, false},
		{"no progress", client.SendProgress{}, nil, false},
		{"progress error", client.SendProgress{Sent: 5, Total: 5, Err: failed}, nil, false},
		{"send error", client.SendProgress{Sent: 5, Total: 5}, failed, false},
	}
	for _, tc := range tests {
		if got := sendFinished(tc.last, tc.err); got != tc.want {
			t.Errorf("%s: sendFinished = %v, want %v", tc.name, got, tc.want)
		}
	}
}
