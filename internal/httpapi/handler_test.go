package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/m1sol/queue-broker/internal/broker"
)

func TestPutAndGetMessage(t *testing.T) {
	h := NewHandler(broker.New())

	put := httptest.NewRequest(http.MethodPut, "/events?v=hello", nil)
	putResponse := httptest.NewRecorder()
	h.ServeHTTP(putResponse, put)
	if putResponse.Code != http.StatusOK {
		t.Fatalf("expected PUT 200, got %d", putResponse.Code)
	}

	get := httptest.NewRequest(http.MethodGet, "/events", nil)
	getResponse := httptest.NewRecorder()
	h.ServeHTTP(getResponse, get)
	if getResponse.Code != http.StatusOK {
		t.Fatalf("expected GET 200, got %d", getResponse.Code)
	}
	if got := getResponse.Body.String(); got != "hello" {
		t.Fatalf("expected hello, got %q", got)
	}
}

func TestGetEmptyQueueReturnsNotFound(t *testing.T) {
	h := NewHandler(broker.New())

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)

	if res.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", res.Code)
	}
}

func TestInvalidTimeoutReturnsBadRequest(t *testing.T) {
	h := NewHandler(broker.New())

	req := httptest.NewRequest(http.MethodGet, "/events?timeout=-1", nil)
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)

	if res.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", res.Code)
	}
}
