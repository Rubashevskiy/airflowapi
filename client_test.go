package airflowapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func setupTestServer(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *Client) {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/auth/token" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"initial-token"}`))
			return
		}
		handler(w, r)
	}))
	t.Cleanup(srv.Close)

	client, logMsg := NewClient(ClientConfig{
		BaseURL:        srv.URL,
		User:           "admin",
		Password:       "admin",
		MaxRetries:     3,
		RetryDelay:     10 * time.Millisecond,
		RequestTimeout: 500 * time.Millisecond,
	})
	if logMsg != nil {
		t.Fatalf("не ожидали ошибку при создании клиента: %s", logMsg.String())
	}

	return srv, client
}

func TestNewClient_AuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"title":"Unauthorized","detail":"Invalid credentials"}`))
	}))
	defer srv.Close()

	_, logMsg := NewClient(ClientConfig{
		BaseURL:  srv.URL,
		User:     "wrong",
		Password: "wrong",
	})
	if logMsg == nil {
		t.Fatal("ожидали ошибку авторизации, но получили nil")
	}
	if logMsg.Code != http.StatusUnauthorized {
		t.Fatalf("ожидали код 401, получили %d", logMsg.Code)
	}
	if logMsg.Msg != "Invalid credentials" {
		t.Fatalf("ожидали сообщение 'Invalid credentials', получили %q", logMsg.Msg)
	}
}

func TestGetDag_And_SetPaused(t *testing.T) {
	_, client := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer initial-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v2/dags/etl_daily":
			_, _ = w.Write([]byte(`{"dag_id":"etl_daily","is_paused":true,"is_stale":false,"has_import_errors":false}`))

		case r.Method == http.MethodPatch && r.URL.Path == "/api/v2/dags/etl_daily":
			if r.URL.RawQuery != "update_mask=is_paused" {
				t.Errorf("неожиданный query: %s", r.URL.RawQuery)
			}
			var body map[string]bool
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["is_paused"] != false {
				t.Errorf("ожидали is_paused=false, получили %v", body["is_paused"])
			}
			w.WriteHeader(http.StatusOK)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	ctx := context.Background()

	dag, logMsg := client.GetDag(ctx, "etl_daily")
	if logMsg != nil {
		t.Fatalf("ошибка GetDag: %s", logMsg.String())
	}
	if dag.DagID != "etl_daily" || !dag.IsPaused {
		t.Fatalf("неожиданный ответ GetDag: %+v", dag)
	}

	if logMsg := client.SetPaused(ctx, "etl_daily", false); logMsg != nil {
		t.Fatalf("ошибка SetPaused: %s", logMsg.String())
	}
}

func TestTriggerDag_And_Idempotency409(t *testing.T) {
	var attempts atomic.Int32

	_, client := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v2/dags/my_dag/dagRuns" {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		var payload dagRunTriggerPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Fatalf("ошибка декодирования тела TriggerDag: %v", err)
		}
		if !strings.HasPrefix(payload.DagRunID, "go_client__") {
			t.Errorf("ожидали префикс go_client__, получили %s", payload.DagRunID)
		}

		// Эмулируем ситуацию: на 1-й попытке Airflow создал run, но оборвал соединение (502),
		// а на 2-й попытке вернул 409 Conflict.
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}

		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"title":"Conflict","detail":"DAGRun already exists"}`))
	})

	run, logMsg := client.TriggerDag(context.Background(), "my_dag", map[string]string{"env": "prod"})
	if logMsg != nil {
		t.Fatalf("не ожидали ошибку при идемпотентном 409: %s", logMsg.String())
	}
	if !strings.HasPrefix(run.DagRunID, "go_client__") || run.State != "queued" || run.DagID != "my_dag" {
		t.Fatalf("неожиданный DagRun после 409: %+v", run)
	}
}

func TestTokenAutoRefreshOn401(t *testing.T) {
	var authCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/auth/token" {
			n := authCalls.Add(1)
			token := "expired-token"
			if n > 1 {
				token = "fresh-token"
			}
			_, _ = w.Write([]byte(`{"access_token":"` + token + `"}`))
			return
		}

		if r.Header.Get("Authorization") != "Bearer fresh-token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"title":"Unauthorized","detail":"Token expired"}`))
			return
		}

		_, _ = w.Write([]byte(`{"dag_id":"test_dag","is_paused":false}`))
	}))
	defer srv.Close()

	client, logMsg := NewClient(ClientConfig{
		BaseURL:    srv.URL,
		User:       "user",
		Password:   "pass",
		RetryDelay: 5 * time.Millisecond,
	})
	if logMsg != nil {
		t.Fatalf("ошибка создания клиента: %s", logMsg.String())
	}

	dag, logMsg := client.GetDag(context.Background(), "test_dag")
	if logMsg != nil {
		t.Fatalf("ожидали успешный рефреш токена, но получили ошибку: %s", logMsg.String())
	}
	if dag.DagID != "test_dag" {
		t.Fatalf("неожиданный DagID: %s", dag.DagID)
	}
	if authCalls.Load() != 2 {
		t.Fatalf("ожидали 2 запроса на авторизацию, было %d", authCalls.Load())
	}
}

func TestWaitForCompletion_SuccessAndTimeout(t *testing.T) {
	var polls atomic.Int32

	_, client := setupTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		state := "running"
		if polls.Add(1) >= 3 {
			state = "success"
		}
		_, _ = w.Write([]byte(`{"dag_run_id":"run_1","dag_id":"dag_1","state":"` + state + `"}`))
	})

	// 1. Успешное завершение
	run, logMsg := client.WaitForCompletion(context.Background(), "dag_1", "run_1", 10*time.Millisecond)
	if logMsg != nil {
		t.Fatalf("не ожидали ошибку WaitForCompletion: %s", logMsg.String())
	}
	if run.State != "success" {
		t.Fatalf("ожидали state=success, получили %s", run.State)
	}

	// 2. Отмена по таймауту контекста
	polls.Store(0)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()

	_, timeoutLog := client.WaitForCompletion(ctx, "dag_1", "run_1", 50*time.Millisecond)
	if timeoutLog == nil {
		t.Fatal("ожидали ошибку таймаута контекста")
	}
	if !strings.Contains(timeoutLog.Debug, "DEADLINE_EXCEEDED") {
		t.Fatalf("ожидали DEADLINE_EXCEEDED в Debug, получили: %s", timeoutLog.Debug)
	}
}