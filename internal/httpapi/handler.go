package httpapi

import (
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/m1sol/queue-broker/internal/broker"
)

// Handler exposes Broker over a small HTTP API.
type Handler struct {
	broker *broker.Broker
}

// NewHandler creates an HTTP handler backed by b.
func NewHandler(b *broker.Broker) *Handler {
	return &Handler{broker: b}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	queue := strings.TrimPrefix(r.URL.Path, "/")
	if queue == "" || strings.Contains(queue, "/") {
		http.Error(w, "queue name is required", http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodPut:
		h.handlePut(w, r, queue)
	case http.MethodGet:
		h.handleGet(w, r, queue)
	default:
		w.Header().Set("Allow", "GET, PUT")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (h *Handler) handlePut(w http.ResponseWriter, r *http.Request, queue string) {
	values, ok := r.URL.Query()["v"]
	if !ok || len(values) == 0 {
		http.Error(w, "query parameter v is required", http.StatusBadRequest)
		return
	}

	h.broker.Put(queue, values[0])
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request, queue string) {
	timeout := time.Duration(0)
	if raw := r.URL.Query().Get("timeout"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			http.Error(w, "timeout must be a non-negative integer number of seconds", http.StatusBadRequest)
			return
		}
		timeout = time.Duration(n) * time.Second
	}

	msg, ok := h.broker.Get(r.Context(), queue, timeout)
	if !ok {
		http.Error(w, "message not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = io.WriteString(w, msg)
}
