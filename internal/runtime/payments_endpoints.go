// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/decred/dcrlnd/lnrpc"
)

const (
	maxInvoiceAtoms     = math.MaxInt64 / 1000
	maxInvoiceMemoBytes = 639 // BOLT-11 description field maximum length
)

func parseMinAtomsQuery(raw string) (int64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid minAtoms: %w", err)
	}
	if v < 0 || v > maxInvoiceAtoms {
		return 0, fmt.Errorf("minAtoms out of range")
	}
	return v, nil
}

// mintInvoiceReq is the POST /payments/invoice body.
type mintInvoiceReq struct {
	AmountAtoms int64  `json:"amountAtoms"`
	Memo        string `json:"memo,omitempty"`
}

// mintInvoiceResp is the minted invoice: the bolt11 to pay, the lnpay:// URI a
// BR client renders, and the payment hash that binds settlement to the order.
type mintInvoiceResp struct {
	PayReq      string `json:"payReq"`
	LNPayURI    string `json:"lnpayUri"`
	RHash       string `json:"rHash,omitempty"`
	AmountAtoms int64  `json:"amountAtoms"`
	Expiry      string `json:"expiry,omitempty"`
}

// invoiceStatusResp reports whether an invoice has settled.
type invoiceStatusResp struct {
	Paid      bool   `json:"paid"`
	AtomsPaid int64  `json:"atomsPaid,omitempty"`
	Error     string `json:"error,omitempty"`
}

func buildAddInvoiceReq(req mintInvoiceReq) (*lnrpc.Invoice, error) {
	if req.AmountAtoms <= 0 || req.AmountAtoms > maxInvoiceAtoms {
		return nil, fmt.Errorf("amountAtoms must be positive and within range")
	}
	if len(req.Memo) > maxInvoiceMemoBytes {
		return nil, fmt.Errorf("memo exceeds %d bytes", maxInvoiceMemoBytes)
	}
	return &lnrpc.Invoice{
		ValueMAtoms: req.AmountAtoms * 1000,
		Memo:        req.Memo,
	}, nil
}

// handlePaymentsInvoice mints an LN invoice for a docked service's page order.
// The HTTP surface (mTLS) is the trust boundary; this endpoint only creates an
// invoice - it moves no funds and reads no wallet state.
func (s *StatusServer) handlePaymentsInvoice(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	pc := s.currentLNPay()
	if pc == nil {
		http.Error(w, "lightning not available", http.StatusServiceUnavailable)
		return
	}
	var req mintInvoiceReq
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		http.Error(w, "invalid request: "+err.Error(), http.StatusBadRequest)
		return
	}
	addReq, err := buildAddInvoiceReq(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	// Mint directly via AddInvoice when LNRPC is available so req.Memo is
	// preserved on the BOLT-11 invoice without spawning an unused watchInvoice
	// goroutine; TrackInvoice tracks settlement directly via dcrlnd.
	var payReq string
	if lnRPC := pc.LNRPC(); lnRPC != nil {
		invRes, err := lnRPC.AddInvoice(ctx, addReq)
		if err != nil {
			http.Error(w, "mint invoice: "+err.Error(), http.StatusBadGateway)
			return
		}
		payReq = invRes.PaymentRequest
	} else {
		var err error
		payReq, err = pc.GetInvoice(ctx, addReq.ValueMAtoms, nil)
		if err != nil {
			http.Error(w, "mint invoice: "+err.Error(), http.StatusBadGateway)
			return
		}
	}
	resp := mintInvoiceResp{
		PayReq:      payReq,
		LNPayURI:    "lnpay://" + payReq,
		AmountAtoms: req.AmountAtoms,
	}
	if dec, derr := pc.DecodeInvoice(ctx, payReq); derr == nil {
		resp.RHash = hex.EncodeToString(dec.ID)
		if !dec.ExpiryTime.IsZero() {
			resp.Expiry = dec.ExpiryTime.UTC().Format(time.RFC3339)
		}
	}
	writeJSONResp(w, resp)
}

// handlePaymentsInvoiceWait long-polls until the invoice settles, expires, or
// is canceled (or the caller disconnects). Wraps DcrlnPaymentClient.TrackInvoice.
func (s *StatusServer) handlePaymentsInvoiceWait(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	pc := s.currentLNPay()
	if pc == nil {
		http.Error(w, "lightning not available", http.StatusServiceUnavailable)
		return
	}
	invoice := r.URL.Query().Get("invoice")
	if invoice == "" {
		http.Error(w, "invoice is required", http.StatusBadRequest)
		return
	}
	minAtoms, err := parseMinAtomsQuery(r.URL.Query().Get("minAtoms"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	waitCtx, waitCancel := context.WithCancel(r.Context())
	defer waitCancel()
	stop := s.stopping()
	go func() {
		select {
		case <-stop:
			waitCancel()
		case <-waitCtx.Done():
		}
	}()
	paid, err := pc.TrackInvoice(waitCtx, invoice, minAtoms*1000)
	resp := invoiceStatusResp{}
	if err != nil {
		resp.Error = err.Error()
	} else {
		resp.Paid = true
		resp.AtomsPaid = paid / 1000
	}
	writeJSONResp(w, resp)
}

// handlePaymentsInvoiceStatus is a one-shot settlement poll (IsInvoicePaid).
func (s *StatusServer) handlePaymentsInvoiceStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	pc := s.currentLNPay()
	if pc == nil {
		http.Error(w, "lightning not available", http.StatusServiceUnavailable)
		return
	}
	invoice := r.URL.Query().Get("invoice")
	if invoice == "" {
		http.Error(w, "invoice is required", http.StatusBadRequest)
		return
	}
	minAtoms, err := parseMinAtomsQuery(r.URL.Query().Get("minAtoms"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	resp := invoiceStatusResp{}
	if err := pc.IsInvoicePaid(r.Context(), minAtoms*1000, invoice); err != nil {
		resp.Error = err.Error()
	} else {
		resp.Paid = true
	}
	writeJSONResp(w, resp)
}

func writeJSONResp(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
