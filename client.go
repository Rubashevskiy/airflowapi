package airflowapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	defaultMaxRetries     = 5
	defaultRetryDelay     = 150 * time.Millisecond
	defaultRequestTimeout = 4 * time.Second
)

// Client предоставляет потокобезопасный доступ к REST API Apache Airflow v2.
type Client struct {
	baseURL        string
	user           string
	password       string
	token          string
	maxRetries     int
	retryDelay     time.Duration
	requestTimeout time.Duration

	mu         sync.RWMutex
	httpClient *http.Client
}

// NewClient инициализирует клиент Airflow и выполняет первичную аутентификацию.
func NewClient(cfg ClientConfig) (*Client, *LogMsg) {
	maxRetries := cfg.MaxRetries
	if maxRetries <= 0 {
		maxRetries = defaultMaxRetries
	}

	retryDelay := cfg.RetryDelay
	if retryDelay <= 0 {
		retryDelay = defaultRetryDelay
	}

	requestTimeout := cfg.RequestTimeout
	if requestTimeout <= 0 {
		requestTimeout = defaultRequestTimeout
	}

	transport := &http.Transport{
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   20,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: requestTimeout + time.Second,
		DialContext: (&net.Dialer{
			Timeout:   2 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout: 2 * time.Second,
	}

	c := &Client{
		baseURL:        strings.TrimRight(cfg.BaseURL, "/"),
		user:           cfg.User,
		password:       cfg.Password,
		maxRetries:     maxRetries,
		retryDelay:     retryDelay,
		requestTimeout: requestTimeout,
		httpClient:     &http.Client{Transport: transport},
	}

	if logMsg := c.refreshToken(""); logMsg != nil {
		return nil, logMsg
	}

	return c, nil
}

// GetDag возвращает информацию о состоянии потока.
func (c *Client) GetDag(ctx context.Context, dagID string) (*DagInfo, *LogMsg) {
	path := fmt.Sprintf("/dags/%s", url.PathEscape(dagID))
	raw, logMsg := c.sendRequest(ctx, http.MethodGet, path, "", nil)
	if logMsg != nil {
		return nil, logMsg
	}

	var info DagInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		return nil, unmarshalError(err, "ошибка парсинга ответа GetDag", raw)
	}
	return &info, nil
}

// SetPaused ставит поток на паузу (true) или снимает с неё (false).
func (c *Client) SetPaused(ctx context.Context, dagID string, paused bool) *LogMsg {
	path := fmt.Sprintf("/dags/%s", url.PathEscape(dagID))
	body, err := json.Marshal(map[string]bool{"is_paused": paused})
	if err != nil {
		return marshalError(err, fmt.Sprintf("ошибка сериализации параметров SetPaused (dag=%s, paused=%v)", dagID, paused))
	}

	if _, logMsg := c.sendRequest(ctx, http.MethodPatch, path, "update_mask=is_paused", body); logMsg != nil {
		logMsg.Debug = fmt.Sprintf("SetPaused(dag=%s, paused=%v) | %s", dagID, paused, logMsg.Debug)
		return logMsg
	}
	return nil
}

// TriggerDag запускает поток с переданными параметрами conf.
func (c *Client) TriggerDag(ctx context.Context, dagID string, conf any) (*DagRun, *LogMsg) {
	var rawConf json.RawMessage
	if conf != nil {
		var err error
		rawConf, err = json.Marshal(conf)
		if err != nil {
			return nil, marshalError(err, fmt.Sprintf("ошибка сериализации conf для TriggerDag (dag=%s)", dagID))
		}
	}

	path := fmt.Sprintf("/dags/%s/dagRuns", url.PathEscape(dagID))
	raw, logMsg := c.sendRequest(ctx, http.MethodPost, path, "", rawConf)
	if logMsg != nil {
		logMsg.Debug = fmt.Sprintf("TriggerDag(dag=%s) | %s", dagID, logMsg.Debug)
		return nil, logMsg
	}

	var run DagRun
	if err := json.Unmarshal(raw, &run); err != nil {
		return nil, unmarshalError(err, fmt.Sprintf("ошибка парсинга ответа TriggerDag (dag=%s)", dagID), raw)
	}
	if run.DagID == "" {
		run.DagID = dagID
	}
	return &run, nil
}

// GetDagRunStatus получает текущий статус конкретного запуска.
func (c *Client) GetDagRunStatus(ctx context.Context, dagID, dagRunID string) (*DagRun, *LogMsg) {
	path := fmt.Sprintf("/dags/%s/dagRuns/%s", url.PathEscape(dagID), url.PathEscape(dagRunID))
	raw, logMsg := c.sendRequest(ctx, http.MethodGet, path, "", nil)
	if logMsg != nil {
		logMsg.Debug = fmt.Sprintf("GetDagRunStatus(dag=%s, run=%s) | %s", dagID, dagRunID, logMsg.Debug)
		return nil, logMsg
	}

	var run DagRun
	if err := json.Unmarshal(raw, &run); err != nil {
		return nil, unmarshalError(err, fmt.Sprintf("ошибка парсинга ответа GetDagRunStatus (dag=%s, run=%s)", dagID, dagRunID), raw)
	}
	return &run, nil
}

// WaitForCompletion ожидает завершения DAG Run с учетом отмены контекста.
func (c *Client) WaitForCompletion(ctx context.Context, dagID, dagRunID string, pollInterval time.Duration) (*DagRun, *LogMsg) {
	if pollInterval <= 0 {
		pollInterval = 2 * time.Second
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		run, logMsg := c.GetDagRunStatus(ctx, dagID, dagRunID)
		if logMsg != nil {
			return nil, logMsg
		}

		if run.State != "queued" && run.State != "running" {
    		return run, nil
		}

		select {
		case <-ctx.Done():
			return nil, parseNetworkError(ctx.Err()).toLogMsg(
				fmt.Sprintf("WaitForCompletion(dag=%s, run=%s): ожидание прервано контекстом", dagID, dagRunID),
			)
		case <-ticker.C:
		}
	}
}