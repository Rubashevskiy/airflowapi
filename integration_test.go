//go:build integration

package airflowapi

import (
	"context"
	"os"
	"testing"
	"time"
)

func getEnvOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func setupIntegrationClient(t *testing.T) (*Client, string) {
	t.Helper()

	baseURL := getEnvOrDefault("AIRFLOW_URL", "http://localhost:8080")
	user := getEnvOrDefault("AIRFLOW_USER", "admin")
	pass := getEnvOrDefault("AIRFLOW_PASSWORD", "Zp8UT4ZxRBynAxqE")
	dagID := getEnvOrDefault("AIRFLOW_TEST_DAG", "wf_test_params_dag_01")

	client, logMsg := NewClient(ClientConfig{
		BaseURL:        baseURL,
		User:           user,
		Password:       pass,
		MaxRetries:     3,
		RetryDelay:     500 * time.Millisecond,
		RequestTimeout: 10 * time.Second,
	})
	if logMsg != nil {
		t.Fatalf("не удалось подключиться к локальному Airflow (%s): %s", baseURL, logMsg.String())
	}

	return client, dagID
}

func TestIntegration_AuthError(t *testing.T) {
	baseURL := getEnvOrDefault("AIRFLOW_URL", "http://localhost:8080")

	_, logMsg := NewClient(ClientConfig{
		BaseURL:  baseURL,
		User:     "wrong_user",
		Password: "wrong_password",
	})
	if logMsg == nil {
		t.Fatal("ожидали ошибку авторизации от реального сервера, но получили nil")
	}
	if logMsg.Code != 401 {
		t.Fatalf("ожидали HTTP 401, получили %d (%s)", logMsg.Code, logMsg.String())
	}
}

func TestIntegration_GetDag_And_TogglePause(t *testing.T) {
	client, dagID := setupIntegrationClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Получаем текущее состояние DAG
	dag, logMsg := client.GetDag(ctx, dagID)
	if logMsg != nil {
		t.Fatalf("ошибка GetDag(%s): %s", dagID, logMsg.String())
	}
	if dag.DagID != dagID {
		t.Fatalf("ожидали dag_id=%s, получили %s", dagID, dag.DagID)
	}

	initialPaused := dag.IsPaused

	// Возвращаем исходное состояние паузы после теста, чтобы не сломать стенд
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_ = client.SetPaused(cleanupCtx, dagID, initialPaused)
	})

	// 2. Меняем состояние паузы на противоположное
	targetPaused := !initialPaused
	if logMsg := client.SetPaused(ctx, dagID, targetPaused); logMsg != nil {
		t.Fatalf("ошибка SetPaused(%v): %s", targetPaused, logMsg.String())
	}

	// 3. Проверяем, что изменение применилось на сервере
	updatedDag, logMsg := client.GetDag(ctx, dagID)
	if logMsg != nil {
		t.Fatalf("ошибка повторного GetDag: %s", logMsg.String())
	}
	if updatedDag.IsPaused != targetPaused {
		t.Fatalf("ожидали is_paused=%v, получили %v", targetPaused, updatedDag.IsPaused)
	}
}

func TestIntegration_TriggerAndWait(t *testing.T) {
	client, dagID := setupIntegrationClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Убеждаемся, что DAG не на паузе, иначе Scheduler не запустит его
	dag, logMsg := client.GetDag(ctx, dagID)
	if logMsg != nil {
		t.Fatalf("ошибка GetDag: %s", logMsg.String())
	}
	if dag.IsPaused {
		if logMsg := client.SetPaused(ctx, dagID, false); logMsg != nil {
			t.Fatalf("не удалось снять DAG с паузы: %s", logMsg.String())
		}
		t.Cleanup(func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cleanupCancel()
			_ = client.SetPaused(cleanupCtx, dagID, true)
		})
	}

	// 1. Запускаем DAG Run
	conf := map[string]any{
		"sleep":  10,
		"status": true,
	}
	run, logMsg := client.TriggerDag(ctx, dagID, conf)
	if logMsg != nil {
		t.Fatalf("ошибка TriggerDag: %s", logMsg.String())
	}
	t.Logf("Запущен DAG Run: %s (начальный статус: %s)", run.DagRunID, run.State)

	// 2. Ждём завершения реального выполнения
	finalRun, logMsg := client.WaitForCompletion(ctx, dagID, run.DagRunID, 2*time.Second)
	if logMsg != nil {
		t.Fatalf("ошибка WaitForCompletion: %s", logMsg.String())
	}

	if finalRun.State != "success" {
		t.Fatalf("DAG Run завершился со статусом %q, ожидали 'success'", finalRun.State)
	}
}