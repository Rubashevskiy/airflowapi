package airflowapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type dagRunTriggerPayload struct {
	DagRunID    string          `json:"dag_run_id"`
	LogicalDate *string         `json:"logical_date"`
	Conf        json.RawMessage `json:"conf"`
}

// refreshToken потокобезопасно обновляет JWT-токен.
// failedToken — токен, который использовался в упавшем запросе (или "" при первом запуске).
func (c *Client) refreshToken(failedToken string) *LogMsg {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.token != failedToken && failedToken != "" {
		return nil
	}

	payload, err := json.Marshal(map[string]string{
		"username": c.user,
		"password": c.password,
	})
	if err != nil {
		return marshalError(err, "Ошибка сериализации данных авторизации")
	}

	// Независимый контекст, чтобы отмена внешнего запроса не сорвала обновление токена
	reqCtx, cancel := context.WithTimeout(context.Background(), c.requestTimeout+time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, c.baseURL+"/auth/token", bytes.NewReader(payload))
	if err != nil {
		return &LogMsg{
			Layer: "TRANSPORT",
			Level: "ERROR",
			Code:  -1,
			Msg:   err.Error(),
			Debug: "Ошибка создания запроса авторизации",
		}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return parseNetworkError(err).toLogMsg("Ошибка отправки запроса авторизации")
	}
	defer resp.Body.Close()

	if err := checkHTTPResponse(resp); err != nil {
		if httpErr, ok := errors.AsType[*httpError](err); ok {
			return httpErr.toLogMsg("API вернул ошибку при авторизации")
		}
		return &LogMsg{
			Layer: "APPLICATION",
			Level: "ERROR",
			Code:  resp.StatusCode,
			Msg:   err.Error(),
			Debug: "Неожиданная ошибка проверки HTTP-ответа",
		}
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if err != nil {
		return parseNetworkError(err).toLogMsg("Ошибка чтения тела ответа авторизации")
	}

	var authResp struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(body, &authResp); err != nil || authResp.AccessToken == "" {
		return &LogMsg{
			Layer: "APPLICATION",
			Level: "ERROR",
			Code:  -1,
			Msg:   "API вернул пустой токен или неизвестный формат",
			Debug: string(body),
		}
	}

	c.token = authResp.AccessToken
	return nil
}

// getToken потокобезопасно возвращает текущий токен.
func (c *Client) getToken() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.token
}

func wrapConfForAirflow3(rawConf json.RawMessage, customRunID string) (json.RawMessage, error) {
	if len(rawConf) == 0 {
		rawConf = json.RawMessage(`{}`)
	}
	payload := dagRunTriggerPayload{
		DagRunID:    customRunID,
		LogicalDate: nil,
		Conf:        rawConf,
	}
	return json.Marshal(payload)
}

func (c *Client) sendRequest(ctx context.Context, method, path, queryParams string, bodyParams json.RawMessage) ([]byte, *LogMsg) {
	if c.getToken() == "" {
		if logMsg := c.refreshToken(""); logMsg != nil {
			logMsg.Debug = "Первичная авторизация не удалась | " + logMsg.Debug
			return nil, logMsg
		}
	}

	var customRunID string
	cleanPath := strings.Trim(path, "/")
	if method == http.MethodPost && strings.HasSuffix(cleanPath, "/dagRuns") {
		customRunID = fmt.Sprintf("go_client__%d", time.Now().UnixNano())
		var err error
		bodyParams, err = wrapConfForAirflow3(bodyParams, customRunID)
		if err != nil {
			return nil, marshalError(err, "Ошибка упаковки параметров запуска DAG")
		}
	}

	var lastErr error
	for attempt := 1; attempt <= c.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, parseNetworkError(err).toLogMsg("Контекст отменен перед попыткой запроса")
		}

		usedToken := c.getToken()
		body, err := c.executeRequest(ctx, usedToken, method, cleanPath, queryParams, bodyParams)
		if err == nil {
			return body, nil
		}

		lastErr = err

		if httpErr, ok := errors.AsType[*httpError](err); ok {
			// 401 Unauthorized -> обновляем токен и повторяем запрос
			if httpErr.StatusCode == http.StatusUnauthorized {
				if refreshLog := c.refreshToken(usedToken); refreshLog != nil {
					refreshLog.Debug = "Не удалось обновить токен после 401 | " + refreshLog.Debug
					return nil, refreshLog
				}
				continue
			}

			// 409 Conflict -> DAG run уже создан на прошлой попытке (идемпотентность)
			if httpErr.StatusCode == http.StatusConflict && customRunID != "" {
				fallbackJSON, _ := json.Marshal(map[string]string{
					"dag_run_id": customRunID,
					"state":      "queued",
				})
				return fallbackJSON, nil
			}

			// Клиентские ошибки 4xx (кроме 408 и 429) не ретраим
			if httpErr.StatusCode >= 400 && httpErr.StatusCode < 500 &&
				httpErr.StatusCode != http.StatusRequestTimeout &&
				httpErr.StatusCode != http.StatusTooManyRequests {
				break
			}
		}

		if attempt < c.maxRetries {
			select {
			case <-ctx.Done():
				return nil, parseNetworkError(ctx.Err()).toLogMsg("Контекст отменен во время ожидания ретрая")
			case <-time.After(c.retryDelay):
			}
		}
	}

	return nil, errorToLogMsg(lastErr, fmt.Sprintf("Запрос %s %s завершился ошибкой", method, cleanPath))
}

func (c *Client) executeRequest(ctx context.Context, token, method, cleanPath, queryParams string, bodyParams json.RawMessage) ([]byte, error) {
	reqCtx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()

	fullURL := c.baseURL + "/api/v2/" + cleanPath

	var bodyReader io.Reader
	if len(bodyParams) > 0 {
		bodyReader = bytes.NewReader(bodyParams)
	}

	req, err := http.NewRequestWithContext(reqCtx, method, fullURL, bodyReader)
	if err != nil {
		return nil, err
	}

	if queryParams != "" {
		req.URL.RawQuery = queryParams
	}
	if len(bodyParams) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "airflow/go/api")

	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if err := checkHTTPResponse(resp); err != nil {
		return nil, err
	}

	return io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024))
}