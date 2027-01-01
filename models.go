package airflowapi

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// ClientConfig содержит параметры инициализации и работы HTTP-клиента Airflow.
type ClientConfig struct {
	BaseURL        string        `json:"base_url" yaml:"base_url"`
	User           string        `json:"user" yaml:"user"`
	Password       string        `json:"password" yaml:"password"`
	MaxRetries     int           `json:"max_retries,omitempty" yaml:"max_retries,omitempty"`
	RetryDelay     time.Duration `json:"retry_delay,omitempty" yaml:"retry_delay,omitempty"`
	RequestTimeout time.Duration `json:"request_timeout,omitempty" yaml:"request_timeout,omitempty"`
}

// DagInfo содержит основную информацию о состоянии DAG.
type DagInfo struct {
	DagID           string `json:"dag_id"`
	IsPaused        bool   `json:"is_paused"`
	IsStale         bool   `json:"is_stale"`
	HasImportErrors bool   `json:"has_import_errors"`
}

// DagRun представляет конкретный запуск DAG.
type DagRun struct {
	DagRunID    string          `json:"dag_run_id"`
	DagID       string          `json:"dag_id"`
	State       string          `json:"state"` // queued, running, success, failed
	LogicalDate *string         `json:"logical_date"`
	StartDate   *string         `json:"start_date"`
	EndDate     *string         `json:"end_date"`
	Conf        json.RawMessage `json:"conf"`
}

// TaskInstance описывает состояние отдельной задачи внутри запуска DAG.
type TaskInstance struct {
	TaskID    string `json:"task_id"`
	State     string `json:"state"`
	TryNumber int    `json:"try_number"`
}

// LogEntry представляет отдельную запись в логе задачи Airflow.
type LogEntry struct {
	Timestamp string `json:"timestamp"`
	Level     string `json:"level"`
	Event     string `json:"event"`
}

// LogResponse содержит список записей лога задачи.
type LogResponse struct {
	Content []LogEntry `json:"content"`
}

// LogMsg представляет структурированную ошибку/событие библиотеки.
// Реализует стандартный интерфейс error.
type LogMsg struct {
	Layer string
	Level string
	Code  int
	Msg   string
	Debug string
}

// NewLogMsg создает новый экземпляр LogMsg.
func NewLogMsg(layer, level, msg string, code int, debug string) *LogMsg {
	return &LogMsg{
		Layer: layer,
		Level: level,
		Code:  code,
		Msg:   msg,
		Debug: debug,
	}
}

// Error реализует стандартный интерфейс error из Go stdlib.
func (l *LogMsg) Error() string {
	return l.String()
}

// String форматирует сообщение в читабельный вид для консоли.
func (l *LogMsg) String() string {
	return fmt.Sprintf("%s [%s] <%s>: %s (%d) >> %s",
		time.Now().Format("2006-01-02 15:04:05"),
		l.Level, l.Layer, l.Msg, l.Code, l.Debug,
	)
}

// Fatal выводит сообщение в stdout и завершает приложение с кодом 1.
func (l *LogMsg) Fatal() {
	fmt.Printf("%s\n", l.String())
	os.Exit(1)
}