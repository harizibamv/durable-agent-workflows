// Package fakes imitates the bank, OCR, accounting and notification systems. It keeps its own records in memory, so
// stopping a worker cannot change what the bank believes.
package fakes

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"durable-agent-workflows/apps/backend/internal/lib/external"
)

// Behaviour controls how the fake systems misbehave.
type Behaviour struct {
	IgnoreKeys        bool          `json:"ignore_keys"`        // every request moves money again
	NoLookup          bool          `json:"no_lookup"`          // lookups fail
	Delay             time.Duration `json:"delay"`              // before every answer
	LoseReplies       int           `json:"lose_replies"`       // accept this many payouts but answer 504
	RejectAccounting  bool          `json:"reject_accounting"`  // refuse accounting entries for good
	RejectBeneficiary string        `json:"reject_beneficiary"` // refuse payouts to this beneficiary
}

// Movement is one entry in the bank's ledger. This is the ground truth in tests.
type Movement struct {
	Kind        string `json:"kind"` // payout or reversal
	Key         string `json:"key"`
	Reference   string `json:"reference"`
	TxnRef      string `json:"txn_ref"`
	AmountPaise int64  `json:"amount_paise"`
}

type stored struct {
	body  string
	reply any
}

// Server is the set of fakes.
type Server struct {
	mu            sync.Mutex
	behaviour     Behaviour
	byKey         map[string]stored
	ledger        []Movement
	notifications map[string]json.RawMessage
	calls         map[string]int
}

// New creates fakes that behave well.
func New() *Server {
	return &Server{byKey: map[string]stored{}, notifications: map[string]json.RawMessage{}, calls: map[string]int{}}
}

// Set changes the behaviour.
func (s *Server) Set(b Behaviour) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.behaviour = b
}

// Ledger returns the movements for a reference, or all of them for an empty reference.
func (s *Server) Ledger(reference string) []Movement {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []Movement{}
	for _, m := range s.ledger {
		if reference == "" || m.Reference == reference {
			out = append(out, m)
		}
	}
	return out
}

// Calls returns how many requests a path prefix received.
func (s *Server) Calls(name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[name]
}

// Notifications returns the IDs of delivered events.
func (s *Server) Notifications() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0, len(s.notifications))
	for id := range s.notifications {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// Handler serves all fakes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /ocr/parse", s.parse)
	mux.HandleFunc("POST /bank/payouts", s.payout)
	mux.HandleFunc("GET /bank/payouts/{key}", s.lookup("payout"))
	mux.HandleFunc("POST /bank/reversals", s.reversal)
	mux.HandleFunc("GET /bank/reversals/{key}", s.lookup("reversal"))
	mux.HandleFunc("GET /bank/ledger", func(w http.ResponseWriter, r *http.Request) {
		answer(w, http.StatusOK, s.Ledger(r.URL.Query().Get("reference")))
	})
	mux.HandleFunc("PUT /behaviour", func(w http.ResponseWriter, r *http.Request) {
		var b Behaviour
		if !read(w, r, &b) {
			return
		}
		s.Set(b)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /accounting/entries", s.accounting)
	mux.HandleFunc("GET /accounting/entries/{key}", s.lookup("accounting"))
	mux.HandleFunc("POST /notifications", s.notify)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.calls[r.Method+" "+strings.Join(strings.SplitN(r.URL.Path, "/", 4)[:min(3, strings.Count(r.URL.Path, "/")+1)], "/")]++
		delay := s.behaviour.Delay
		s.mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		mux.ServeHTTP(w, r)
	})
}

func answer(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func refuse(w http.ResponseWriter, status int, message string) {
	answer(w, status, map[string]string{"message": message})
}

func read(w http.ResponseWriter, r *http.Request, into any) bool {
	const limit = 2 << 20
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit)).Decode(into); err != nil {
		refuse(w, http.StatusBadRequest, "unreadable body")
		return false
	}
	return true
}

// parse reads lines such as "Order 1: 185.00" and "TOTAL: 18500.00".
func (s *Server) parse(w http.ResponseWriter, r *http.Request) {
	var in external.DocumentRequest
	if !read(w, r, &in) {
		return
	}
	out := external.ParsedInvoice{TotalPaise: -1, Lines: []external.InvoiceLine{}}
	for line := range strings.Lines(in.InvoiceText) {
		label, value, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok {
			continue
		}
		paise, err := parsePaise(strings.TrimSpace(value))
		if err != nil {
			continue
		}
		if strings.EqualFold(label, "total") {
			out.TotalPaise = paise
		} else {
			out.Lines = append(out.Lines, external.InvoiceLine{Description: label, AmountPaise: paise})
		}
	}
	if out.TotalPaise < 0 {
		refuse(w, http.StatusUnprocessableEntity, "the invoice has no total")
		return
	}
	answer(w, http.StatusOK, out)
}

func parsePaise(s string) (int64, error) {
	rupees, paise, _ := strings.Cut(s, ".")
	return strconv.ParseInt(rupees+(paise + "00")[:2], 10, 64)
}

// once applies the idempotency contract. Callers hold no lock. record runs only for a new key.
func (s *Server) once(w http.ResponseWriter, kind, key string, in any, record func() any) {
	body := fmt.Sprintf("%+v", in)
	s.mu.Lock()
	prev, seen := s.byKey[kind+"/"+key]
	switch {
	case key == "":
		s.mu.Unlock()
		refuse(w, http.StatusBadRequest, "the idempotency key is missing")
		return
	case seen && !s.behaviour.IgnoreKeys:
		s.mu.Unlock()
		if prev.body != body {
			refuse(w, http.StatusConflict, "the idempotency key was used for a different request")
			return
		}
		answer(w, http.StatusOK, prev.reply)
		return
	}
	reply := record()
	s.byKey[kind+"/"+key] = stored{body: body, reply: reply}
	lose := kind == "payout" && s.behaviour.LoseReplies > 0
	if lose {
		s.behaviour.LoseReplies--
	}
	s.mu.Unlock()
	if lose {
		refuse(w, http.StatusGatewayTimeout, "gateway timeout")
		return
	}
	answer(w, http.StatusOK, reply)
}

func (s *Server) payout(w http.ResponseWriter, r *http.Request) {
	var in external.PayoutRequest
	if !read(w, r, &in) {
		return
	}
	s.mu.Lock()
	rejected := s.behaviour.RejectBeneficiary != "" && in.BeneficiaryRef == s.behaviour.RejectBeneficiary
	s.mu.Unlock()
	if rejected || in.AmountPaise <= 0 {
		refuse(w, http.StatusUnprocessableEntity, "the beneficiary account is closed")
		return
	}
	key := r.Header.Get(external.KeyHeader)
	s.once(w, "payout", key, in, func() any {
		ref := fmt.Sprintf("tx_%06d", len(s.ledger)+1)
		s.ledger = append(s.ledger, Movement{"payout", key, in.Reference, ref, in.AmountPaise})
		return external.Receipt{TxnRef: ref, AmountPaise: in.AmountPaise}
	})
}

func (s *Server) reversal(w http.ResponseWriter, r *http.Request) {
	var in external.ReversalRequest
	if !read(w, r, &in) {
		return
	}
	key := r.Header.Get(external.KeyHeader)
	s.once(w, "reversal", key, in, func() any {
		reference := ""
		for _, m := range s.ledger {
			if m.TxnRef == in.TxnRef {
				reference = m.Reference
			}
		}
		ref := fmt.Sprintf("tx_%06d", len(s.ledger)+1)
		s.ledger = append(s.ledger, Movement{"reversal", key, reference, ref, -in.AmountPaise})
		return external.Receipt{TxnRef: ref, AmountPaise: in.AmountPaise}
	})
}

func (s *Server) accounting(w http.ResponseWriter, r *http.Request) {
	var in external.AccountingEntry
	if !read(w, r, &in) {
		return
	}
	s.mu.Lock()
	rejected := s.behaviour.RejectAccounting
	s.mu.Unlock()
	if rejected {
		refuse(w, http.StatusUnprocessableEntity, "the accounting period is closed")
		return
	}
	key := r.Header.Get(external.KeyHeader)
	s.once(w, "accounting", key, in, func() any {
		return external.AccountingReceipt{EntryID: fmt.Sprintf("entry_%06d", len(s.byKey)+1)}
	})
}

func (s *Server) lookup(kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		prev, ok := s.byKey[kind+"/"+r.PathValue("key")]
		disabled := s.behaviour.NoLookup
		s.mu.Unlock()
		switch {
		case disabled:
			refuse(w, http.StatusNotImplemented, "lookup is not supported")
		case !ok:
			refuse(w, http.StatusNotFound, "unknown key")
		default:
			answer(w, http.StatusOK, prev.reply)
		}
	}
}

func (s *Server) notify(w http.ResponseWriter, r *http.Request) {
	var body json.RawMessage
	if !read(w, r, &body) {
		return
	}
	s.mu.Lock()
	s.notifications[r.Header.Get(external.KeyHeader)] = body
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}
